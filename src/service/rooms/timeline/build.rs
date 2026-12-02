use std::{collections::HashSet, iter::once};

use conduwuit::{debug, info, trace};
use conduwuit_core::{
	Err, PduEvent, Result, err, implement,
	matrix::{
		event::Event,
		pdu::{PduBuilder, RawPduId},
	},
	utils::{IterStream, ReadyExt},
};
use futures::{FutureExt, StreamExt};
use slipstream::{
	OwnedEventId, OwnedServerName, RoomId, UserId,
	events::{
		TimelineEventType,
		room::member::{MembershipState, RoomMemberEventContent},
	},
};

use super::{ExtractBody, RoomMutexGuard};

/// Creates a new persisted data unit and adds it to a room. This function
/// requires the caller's room state lock. `room_id` may be omitted when the
/// room ID is derived from the created event. Returns the new event ID after
/// appending, queueing federation sends, and notifying reconciliation
/// listeners.
///
/// # Errors
/// Propagates event construction, authorization, content parsing, state,
/// storage, admin command dispatch, and federation queue errors. An error after
/// append does not undo the persisted event.
#[implement(super::Service)]
pub async fn build_and_append_pdu(
	&self,
	pdu_builder: PduBuilder,
	sender: &UserId,
	room_id: Option<&RoomId>,
	state_lock: &RoomMutexGuard,
) -> Result<OwnedEventId> {
	self.build_and_append_pdu_tracked(pdu_builder, sender, room_id, state_lock, None)
		.boxed()
		.await
}

/// Build and append a PDU while exposing its ID as soon as it has been
/// constructed. Retrying callers can persist this ID and determine whether a
/// later error happened before or after the timeline append.
#[implement(super::Service)]
pub async fn build_and_append_pdu_tracked(
	&self,
	pdu_builder: PduBuilder,
	sender: &UserId,
	room_id: Option<&RoomId>,
	state_lock: &RoomMutexGuard,
	pending: Option<&mut Option<OwnedEventId>>,
) -> Result<OwnedEventId> {
	let (pdu, pdu_json) = self
		.create_hash_and_sign_event(pdu_builder, sender, room_id, state_lock)
		.await?;

	if let Some(slot) = pending {
		*slot = Some(pdu.event_id().to_owned());
	}

	let room_id = room_id.map_or_else(
		|| pdu.room_id_or_hash().expect("built PDU has a room ID"),
		ToOwned::to_owned,
	);
	if self.services.admin.is_admin_room(&room_id).await {
		self.check_pdu_for_admin_room(&pdu, sender).boxed().await?;
	}

	// If redaction event is not authorized, do not append it to the timeline
	if *pdu.kind() == TimelineEventType::RoomRedaction {
		trace!("Running redaction checks for room {room_id}");
		let room_version_id = self.services.state.get_room_version(&room_id).await?;
		if let Some(redact_id) = pdu.redacts_id(&room_version_id) {
			if !self
				.services
				.state_accessor
				.user_can_redact(&redact_id, pdu.sender(), &room_id, false)
				.await?
			{
				return Err!(Request(Forbidden("User cannot redact this event.")));
			}
		}
	}

	if *pdu.kind() == TimelineEventType::RoomMember {
		trace!("Running room member checks for room {room_id}");
		let content: RoomMemberEventContent = pdu.get_content()?;

		if content.join_authorized_via_users_server.is_some()
			&& content.membership != MembershipState::Join
		{
			return Err!(Request(BadJson(
				"join_authorised_via_users_server is only for member joins"
			)));
		}

		if content
			.join_authorized_via_users_server
			.as_ref()
			.is_some_and(|authorising_user| {
				!self.services.globals.user_is_local(authorising_user)
			}) {
			return Err!(Request(InvalidParam(
				"Authorising user does not belong to this homeserver"
			)));
		}
	}
	if *pdu.kind() == TimelineEventType::RoomCreate {
		trace!("Creating shortroomid for {room_id}");
		self.services
			.short
			.get_or_create_shortroomid(&room_id)
			.await;
		// Persist the create event and its room-version record together before
		// state insertion needs to resolve the room version. Take the insert lock
		// for the write: it updates the room-global auth-closure collection, and
		// same-room appends must be serialized before that compare-and-swap.
		let _insert_lock = self.mutex_insert.lock(&room_id).await;
		self.db.write_event_to_mtxdb(&pdu, &pdu_json).await?;
	}

	let previous_root_handle = self.services.state.get_room_state_hamt(&room_id).await.ok();

	// We append to state before appending the pdu, so we don't have a moment in
	// time with the pdu without it's state. This is okay because append_pdu can't
	// fail. Only state events mutate the room state; a non-state event must not be
	// routed through append_to_state, which rejects non-state PDUs.
	let (state_root_handle, pending_nodes) = if pdu.state_key().is_some() {
		trace!("Appending {} state for room {room_id}", pdu.event_id());
		self.services
			.state
			.append_to_state(&pdu, &room_id, state_lock, None)
			.await
			.map(|(handle, _node, nodes)| (handle, nodes))?
	} else {
		// A non-state event does not change the room state, so reuse the current
		// room root and do not persist any new HAMT node.
		let root = previous_root_handle
			.clone()
			.ok_or_else(|| err!(Request(NotFound("Room has no state to append"))))?;
		(root, Vec::new())
	};

	trace!("Generating raw ID for PDU {}", pdu.event_id());
	let pdu_id = self
		.append_pdu(
			&pdu,
			pdu_json,
			// Since this PDU references all pdu_leaves we can update the leaves
			// of the room
			once(pdu.event_id()),
			*pdu.kind() != TimelineEventType::RoomMember,
			crate::rooms::timeline::AppendPduContext {
				state_lock,
				room_id: &room_id,
				state_root_handle: Some(state_root_handle.clone()),
				pending_nodes,
				prev_state_root_handle: previous_root_handle,
				advance_current_state: false,
				was_joined_before_state_install: None,
				mtxdb_prewritten: *pdu.kind() == TimelineEventType::RoomCreate,
				keys_pinned: false,
			},
		)
		.boxed()
		.await?;

	// Process admin commands for locally sent events
	if *pdu.kind() == TimelineEventType::RoomMessage {
		let content: ExtractBody = pdu.get_content()?;
		if let Some(body) = content.body {
			if let Some(source) = self
				.services
				.admin
				.is_admin_command(&pdu, &body, true)
				.await
			{
				self.services.admin.command_with_sender(
					body,
					Some(pdu.event_id().into()),
					source,
					pdu.sender.clone().into(),
				)?;
			}
		}
	}

	// The room pointer is advanced inside `append_pdu`'s atomic batch for state
	// events, together with the timeline write, so a flush can never expose the
	// PDU without its state root. Only a non-state event still needs it set here.
	if !crate::rooms::state::is_state_event(&pdu) {
		self.services
			.state
			.set_room_state_hamt(&room_id, &state_root_handle, state_lock)
			.await?;
	}

	self.queue_pdu_federation(&pdu, &room_id, pdu_id).await?;

	trace!("Event {} in room {:?} has been appended", pdu.event_id(), room_id);
	Ok(pdu.event_id().to_owned())
}

/// Queue an already-appended local PDU for federation to the room's remote
/// servers (plus the affected server for membership events), notify
/// reconciliation listeners, and record partial-state sends. Also used to
/// finish a send whose append succeeded in an earlier, interrupted attempt.
///
/// # Errors
/// Propagates sending-queue errors.
#[implement(super::Service)]
pub async fn queue_pdu_federation(
	&self,
	pdu: &PduEvent,
	room_id: &RoomId,
	pdu_id: RawPduId,
) -> Result {
	let mut servers: HashSet<OwnedServerName> = self
		.services
		.state_cache
		.room_servers(room_id)
		.collect()
		.await;

	// A partial-state room has an incomplete member list, so the server we
	// joined through may be missing from `room_servers`.
	if let Ok(Some(partial_server)) = self.services.state_partial.partial_server(room_id).await {
		servers.insert(partial_server);
	}

	// In case we are kicking or banning a user, we need to inform their server of
	// the change
	//
	// This block's logging is `debug!`, not `info!`: it runs unconditionally on
	// every locally-created PDU (not just RoomMember ones), and `?servers`
	// formats the whole destination set. At `info!` it would run at full cost
	// on every send in the default log config (`info,memory_serve=warn` in
	// release builds, `debug` in dev builds) -- `debug!` keeps it opt-in via
	// the `membership_destination_debug` target (e.g.
	// `RUST_LOG=membership_destination_debug=debug`) without paying that cost
	// by default.
	debug!(
		target: "membership_destination_debug",
		event_id = %pdu.event_id(), kind = ?pdu.kind(), state_key = ?pdu.state_key,
		room_servers_count = servers.len(),
		"build_and_append_pdu: pre-special-case servers"
	);
	if *pdu.kind() == TimelineEventType::RoomMember {
		if let Some(state_key_uid) = &pdu
			.state_key
			.as_ref()
			.and_then(|state_key| UserId::parse(state_key.as_str()).ok())
		{
			debug!(
				target: "membership_destination_debug",
				event_id = %pdu.event_id(), %state_key_uid,
				"build_and_append_pdu: inserting affected user's server as destination"
			);
			servers.insert(state_key_uid.server_name());
		} else {
			debug!(
				target: "membership_destination_debug",
				event_id = %pdu.event_id(), state_key = ?pdu.state_key,
				"build_and_append_pdu: RoomMember event but state_key didn't parse as a UserId"
			);
		}
	}

	// Remove our server from the server list since it will be added to it by
	// room_servers() and/or the if statement above
	servers.remove(self.services.globals.server_name());

	debug!(
		target: "membership_destination_debug",
		event_id = %pdu.event_id(), final_servers = ?servers,
		"build_and_append_pdu: final destination set"
	);
	trace!("Sending PDU {} to {} servers", pdu.event_id(), servers.len());
	let send_queued_at = std::time::Instant::now();
	let num_sent = self
		.services
		.sending
		.send_pdu_servers(servers.iter().cloned().stream(), &pdu_id)
		.await?;
	debug!(
		target: "sender_debug",
		event_id = %pdu.event_id(),
		destinations = ?servers,
		elapsed = ?send_queued_at.elapsed(),
		"federation PDU queue dispatch completed"
	);

	if num_sent > 0 {
		info!("Sending to federation");
	}

	// Tell reconciliation a local write happened. No receiver is not an error.
	let _ = self.activity.send(room_id.to_owned());

	// Our member list is incomplete until the resync finishes; send this event to
	// the remaining servers then.
	if self
		.services
		.state_partial
		.partial_server(room_id)
		.await
		.is_ok_and(|s| s.is_some())
	{
		self.services
			.state_partial
			.record_partial_send(room_id, pdu_id, &servers);
	}

	Ok(())
}

/// Assert invariants about the admin room, to prevent (for example) all admins
/// from leaving or being banned from the room
#[implement(super::Service)]
async fn check_pdu_for_admin_room<Pdu>(&self, pdu: &Pdu, sender: &UserId) -> Result
where
	Pdu: Event + Send + Sync,
{
	match pdu.kind() {
		| TimelineEventType::RoomEncryption => {
			return Err!(Request(Forbidden(error!("Encryption not supported in admins room."))));
		},
		| TimelineEventType::RoomMember => {
			let target = pdu
				.state_key()
				.filter(|v| v.starts_with('@'))
				.unwrap_or(sender.as_str());

			let server_user = &self.services.globals.server_user.to_string();

			let content: RoomMemberEventContent = pdu.get_content()?;
			let room_id = pdu
				.room_id_or_hash()
				.ok_or_else(|| err!(Request(Forbidden("Event has no room_id"))))?;

			match content.membership {
				| MembershipState::Leave => {
					if target == server_user {
						return Err!(Request(Forbidden(error!(
							"Server user cannot leave the admins room."
						))));
					}

					let count = self
						.services
						.state_cache
						.room_members(&room_id) // Avoid redundant re-evaluation
						.ready_filter(|user| self.services.globals.user_is_local(user))
						.ready_filter(|user| *user != target)
						.boxed()
						.count()
						.await;

					if count < 2 {
						return Err!(Request(Forbidden(error!(
							"Last admin cannot leave the admins room."
						))));
					}
				},

				| MembershipState::Ban if pdu.state_key().is_some() => {
					if target == server_user {
						return Err!(Request(Forbidden(error!(
							"Server cannot be banned from admins room."
						))));
					}

					let count = self
						.services
						.state_cache
						.room_members(&room_id) // Avoid redundant re-evaluation
						.ready_filter(|user| self.services.globals.user_is_local(user))
						.ready_filter(|user| *user != target)
						.boxed()
						.count()
						.await;

					if count < 2 {
						return Err!(Request(Forbidden(error!(
							"Last admin cannot be banned from admins room."
						))));
					}
				},
				| _ => {},
			}
		},
		| _ => {},
	}

	Ok(())
}
