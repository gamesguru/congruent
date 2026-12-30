use std::{cmp, collections::HashMap};

use conduwuit::{info, smallstr::SmallString, trace};
use conduwuit_core::{
	Err, Error, Result, err, implement,
	matrix::{
		event::{Event, gen_event_id},
		pdu::{EventHash, PduBuilder, PduEvent, RawJson},
		state_res::RoomVersion,
	},
	utils, warn,
};
use futures::StreamExt;
use slipstream::{
	CanonicalJsonObject, CanonicalJsonValue, OwnedEventId, OwnedRoomId, RoomId, RoomVersionId,
	UInt, UserId,
	events::{StateEventType, TimelineEventType, room::create::RoomCreateEventContent},
	uint,
};

use super::RoomMutexGuard;

/// The greatest integer that canonical JSON can contain, 2^53 - 1.
const MAX_DEPTH: UInt = 9_007_199_254_740_991;

pub fn pdu_fits(owned_obj: &mut CanonicalJsonObject) -> bool {
	// room IDs, event IDs, senders, types, and state keys should ideally be <= 255
	// bytes but legacy DAGs (e.g. matrix.org) contain events with much larger
	// fields (e.g. 320+ bytes). We relax these to 1024 to prevent DAG splits,
	// relying on the overall 64KiB limit.
	if let Some(CanonicalJsonValue::String(room_id)) = owned_obj.get("room_id") {
		if room_id.len() > 1024 {
			return false;
		}
	}
	if let Some(CanonicalJsonValue::String(event_id)) = owned_obj.get("event_id") {
		if event_id.len() > 1024 {
			return false;
		}
	}
	if let Some(CanonicalJsonValue::String(sender)) = owned_obj.get("sender") {
		if sender.len() > 1024 {
			return false;
		}
	}
	if let Some(CanonicalJsonValue::String(kind)) = owned_obj.get("type") {
		if kind.len() > 1024 {
			return false;
		}
	}
	if let Some(CanonicalJsonValue::String(state_key)) = owned_obj.get("state_key") {
		if state_key.len() > 1024 {
			return false;
		}
	}
	// Now check the full PDU size
	slipstream::codec::to_string(owned_obj).len() <= 65535
}

/// Pulls the room version ID out of the given (create) event.
fn room_version_from_event(
	room_id: OwnedRoomId,
	event_type: &TimelineEventType,
	content: &RawJson,
) -> Result<RoomVersionId> {
	if event_type == &TimelineEventType::RoomCreate {
		let content: RoomCreateEventContent = slipstream::codec::from_str(content.get())?;
		Ok(content.room_version)
	} else {
		Err(Error::InconsistentRoomState(
			"non-create event for room of unknown version",
			room_id,
		))
	}
}

/// Creates, hashes, signs, and auth-checks an event.
///
/// The returned PDU has its real event_id (computed from the content hash),
/// not a placeholder.
#[implement(super::Service)]
pub async fn create_event(
	&self,
	pdu_builder: PduBuilder,
	sender: &UserId,
	room_id: Option<&RoomId>,
	_mutex_lock: &RoomMutexGuard,
) -> Result<(PduEvent, CanonicalJsonObject)> {
	let PduBuilder {
		event_type,
		content,
		unsigned,
		state_key,
		redacts,
		timestamp,
	} = pdu_builder;
	// If there was no create event yet, assume we are creating a room
	trace!(
		"Creating event of type {} in room {}",
		event_type,
		room_id.as_ref().map_or("None", |id| id.as_str())
	);
	let room_version_id = match room_id {
		| Some(room_id) => {
			trace!(%room_id, "Looking up existing room ID");
			self.services
				.state
				.get_room_version(room_id)
				.await
				.or_else(|_| {
					room_version_from_event(
						room_id.to_owned(),
						&event_type.clone(),
						&content.clone(),
					)
				})?
		},
		| None => {
			trace!("No room ID, assuming room creation");
			room_version_from_event(
				OwnedRoomId::new_v1(self.services.globals.server_name()),
				&event_type.clone(),
				&content.clone(),
			)?
		},
	};

	let room_version = RoomVersion::new(&room_version_id).expect("room version is supported");

	let prev_events: Vec<OwnedEventId> = match room_id {
		| Some(room_id) =>
			self.services
				.state
				.get_forward_extremities(room_id)
				.take(20)
				.collect()
				.await,
		| None => Vec::new(),
	};

	let mut auth_events: HashMap<(StateEventType, SmallString<[u8; 48]>), PduEvent> =
		match room_id {
			| Some(room_id) =>
				self.services
					.state
					.get_auth_events(
						room_id,
						&event_type,
						sender,
						state_key.as_deref(),
						&content,
						&room_version,
						&room_version_id,
					)
					.await?,
			| None => HashMap::new(),
		};

	// When a room has diverged (multiple forward extremities), we MUST resolve the
	// state across all forks to determine the true current state for this new
	// event. Relying solely on `roomid_shortstatehash` (which `get_auth_events`
	// uses) is vulnerable to a TOCTOU race: if federation is concurrently
	// processing a fork, it may have temporarily forced the room state to that
	// fork's state, causing local users to fail auth against missing memberships.
	if let Some(room_id) = room_id {
		if prev_events.len() > 1 {
			info!(
				"DAG fork detected ({} extremities). Resolving state for new local event.",
				prev_events.len()
			);
			if let Ok(Some(root_handle)) = self
				.services
				.event_handler
				.resolve_extremities(
					prev_events.iter().map(AsRef::as_ref),
					room_id,
					&room_version_id,
				)
				.await
			{
				let content_val = rezzy::JsonValue::parse(content.get())
					.expect("PDU content must be valid JSON");
				let auth_types = rezzy::auth::auth_types_for_event(
					event_type.as_ref(),
					sender.as_str(),
					state_key.as_deref(),
					&content_val,
					crate::rooms::auth_adapter::to_state_res_version(&room_version_id),
					// The actual room version; rezzy gates the restricted-join
					// auth rule on it being v8+.
					crate::rooms::auth_adapter::auth_selection_version(&room_version_id),
				);

				let mut new_auth_events = HashMap::new();
				for (ty, sk) in &auth_types {
					let state_ty: StateEventType = ty.as_str().into();
					let state_key = conduwuit_core::matrix::StateKey::from(sk.as_str());
					if let Ok(pdu) = self
						.services
						.state_accessor
						.state_get_in_room_hamt(
							room_id,
							&root_handle,
							&state_ty,
							state_key.as_str(),
						)
						.await
					{
						new_auth_events.insert((state_ty, state_key), pdu);
					}
				}
				auth_events = new_auth_events;
			}
		}
	}
	// Our depth is the maximum depth of prev_events + 1, up to the greatest integer
	// that events may contain. Beyond that, the event could not be signed, so that a
	// single event of that depth would keep everyone here from sending any more.
	//
	// A missing or cross-room prev_event is an error, never silently skipped.
	let depth = match room_id {
		| Some(room_id) => {
			let mut max_depth = uint!(0);
			for prev_event_id in &prev_events {
				let prev_pdu = self.get_pdu_in_room(room_id, prev_event_id)?;
				max_depth = cmp::max(max_depth, prev_pdu.depth);
			}
			max_depth.saturating_add(uint!(1)).min(MAX_DEPTH)
		},
		| None => uint!(1),
	};

	// A relation, reply, pin or redaction may not point into another room. An unknown
	// target is allowed: a local user can react to an event we have not backfilled.
	if let Some(room_id) = room_id {
		let body = slipstream::json::Value::parse(content.get()).ok();
		let body = body.as_ref().and_then(|body| body.as_object());
		let relation = body.and_then(|body| body.get("m.relates_to")?.as_object());
		let id = |value: Option<&slipstream::json::Value>| {
			value
				.and_then(slipstream::json::Value::as_str)
				.and_then(|id| OwnedEventId::parse(id).ok())
		};
		// Pins live in `content.pinned[]`, but only for pinned-events state.
		let pinned = (event_type.as_str() == "m.room.pinned_events")
			.then(|| body.and_then(|body| body.get("pinned")?.as_array()))
			.flatten();
		// Nheko mirrors `m.relates_to` here for encrypted rooms. Entries that are
		// not event ids are skipped, like any other malformed relation.
		let nheko = body.and_then(|body| {
			body.get("im.nheko.relations.v1")?
				.as_object()?
				.get("relations")?
				.as_array()
		});
		let listed = pinned.into_iter().flatten().map(|pin| id(Some(pin)));
		let mirrored = nheko
			.into_iter()
			.flatten()
			.map(|rel| id(rel.as_object().and_then(|rel| rel.get("event_id"))));
		// Room v11+ keeps the canonical redaction target in content, but only
		// redaction events may carry it. Other event types can have an unrelated
		// `redacts`-shaped field, which must not be treated as an edge.
		let content_redacts = (event_type.as_str() == "m.room.redaction")
			.then(|| body.and_then(|body| body.get("redacts")))
			.flatten();
		let targets = [
			id(relation.and_then(|rel| rel.get("event_id"))),
			id(relation.and_then(|rel| rel.get("m.in_reply_to")?.as_object()?.get("event_id"))),
			id(content_redacts),
		]
		.into_iter()
		.chain(listed)
		.chain(mirrored)
		.flatten()
		.chain(redacts.clone());
		for target in targets {
			match self.get_pdu_in_room(room_id, &target) {
				| Err(error) if error.is_not_found() => {},
				| Err(error) => return Err(error),
				| Ok(_) => {},
			}
		}
	}

	let mut unsigned = unsigned.unwrap_or_default();

	if let Some(room_id) = room_id {
		if let Some(state_key) = &state_key {
			if let Ok(prev_pdu) = self
				.services
				.state_accessor
				.room_state_get(room_id, &event_type.clone().to_string().into(), state_key)
				.await
			{
				unsigned.insert(
					"prev_content".to_owned(),
					slipstream::json::Value::parse(prev_pdu.content().get()).unwrap_or_default(),
				);
				unsigned.insert(
					"prev_sender".to_owned(),
					slipstream::codec::Serialize::to_json(prev_pdu.sender()),
				);
				unsigned.insert(
					"replaces_state".to_owned(),
					slipstream::codec::Serialize::to_json(prev_pdu.event_id()),
				);
			}
		}
	}

	let mut pdu = PduEvent {
		event_id: slipstream::event_id!("$thiswillbefilledinlater"),
		room_id: room_id.map(ToOwned::to_owned),
		sender: sender.to_owned(),
		origin: None,
		origin_server_ts: timestamp.map_or_else(
			utils::millis_since_unix_epoch,
			slipstream::MilliSecondsSinceUnixEpoch::get,
		),
		kind: event_type,
		content,
		state_key,
		prev_events,
		depth,
		auth_events: auth_events
			.values()
			.map(|pdu| pdu.event_id.clone())
			.collect(),
		redacts,
		unsigned: if unsigned.is_empty() {
			None
		} else {
			Some(RawJson::from_value(&unsigned))
		},
		hashes: EventHash { sha256: String::new() },
		signatures: None,
		rejected: false,
	};

	// Hash, sign, and compute the real event_id immediately so all
	// downstream logging and auth checks see the real ID, not the
	// placeholder.
	let pdu_json = self.hash_sign_and_finalize(&mut pdu, &room_version_id)?;

	info!(
		"auth_events keys for new {} at PDU {}: {:?}",
		pdu.kind,
		pdu.event_id,
		auth_events.keys().collect::<Vec<_>>()
	);

	let create_event = if let Some(room_id) = room_id {
		self.services
			.state_accessor
			.room_state_get(room_id, &StateEventType::RoomCreate, "")
			.await
			.ok()
	} else {
		None
	};

	let state_provider =
		crate::rooms::auth_adapter::PduStateProvider::from_smallstr_map(&auth_events)
			.with_create_event(create_event.as_ref());
	if !crate::rooms::auth_adapter::rezzy_auth_check(&pdu, &state_provider, &room_version_id) {
		info!(
			event_id = %pdu.event_id,
			kind = %pdu.kind,
			sender = %pdu.sender,
			state_key = ?pdu.state_key,
			auth_event_ids = ?auth_events.iter().map(|(k, v)| (format!("{k:?}"), v.event_id.to_string())).collect::<Vec<_>>(),
			"event failed auth check"
		);
		return Err!(Request(Forbidden("Event is not authorized.")));
	}
	trace!(
		"Event {} in room {} is authorized",
		pdu.event_id,
		pdu.room_id.as_ref().map_or("None", |id| id.as_str())
	);

	// MSC4291: ensure `room_id` in internal representation even for v12+
	if pdu.room_id.is_none() {
		let internal_room_id = pdu
			.room_id_or_hash()
			.ok_or_else(|| err!(Request(Forbidden("Event has no room_id"))))?;
		pdu.room_id = Some(internal_room_id);
	}
	Ok((pdu, pdu_json))
}

#[implement(super::Service)]
pub async fn create_hash_and_sign_event(
	&self,
	pdu_builder: PduBuilder,
	sender: &UserId,
	room_id: Option<&RoomId>,
	mutex_lock: &RoomMutexGuard, /* Take mutex guard to make sure users get the room
	                              * state mutex */
) -> Result<(PduEvent, CanonicalJsonObject)> {
	if !self.services.globals.user_is_local(sender) {
		return Err!(Request(Forbidden("Sender must be a local user")));
	}
	let (pdu, mut pdu_json) = self
		.create_event(pdu_builder, sender, room_id, mutex_lock)
		.await?;

	// Verify that the *full* PDU isn't over 64KiB.
	// Ruma only validates that it's under 64KiB before signing and hashing.
	// Has to be cloned to prevent mutating pdu_json itself :(
	if !pdu_fits(&mut pdu_json.clone()) {
		// feckin huge PDU mate
		return Err!(Request(TooLarge("Message/PDU is too long (exceeds 65535 bytes)")));
	}

	// Check with the policy server
	if pdu.room_id.is_some() {
		trace!(
			"Checking event in room {} with policy server",
			pdu.room_id.as_ref().map_or("None", |id| id.as_str())
		);
		let policy_room_id = pdu.room_id_or_hash();
		let policy_room_id = policy_room_id.as_ref().expect("has room ID");
		match self
			.services
			.event_handler
			.ask_policy_server(&pdu, &mut pdu_json, policy_room_id, false)
			.await
		{
			| Ok(true) => {},
			| Ok(false) => {
				return Err!(Request(Forbidden(debug_warn!(
					"Policy server marked this event as spam"
				))));
			},
			| Err(e) => {
				// fail open
				warn!("Failed to check event with policy server: {e}");
			},
		}
	}

	// Generate short event id
	trace!(
		"Generating short event ID for {} in room {}",
		pdu.event_id,
		pdu.room_id.as_ref().map_or("None", |id| id.as_str())
	);
	let _shorteventid = self
		.services
		.short
		.get_or_create_shorteventid(&pdu.event_id)
		.await;

	trace!("New PDU created: {pdu:?}");
	Ok((pdu, pdu_json))
}

/// Serialize a PDU to canonical JSON, hash and sign it, then compute and
/// set the real `event_id`.  Returns the signed canonical JSON object.
#[implement(super::Service)]
pub fn hash_sign_and_finalize(
	&self,
	pdu: &mut PduEvent,
	room_version_id: &RoomVersionId,
) -> Result<CanonicalJsonObject> {
	// Sort keys canonically and purge "placeholder" `event_id`
	let mut pdu_json = pdu.to_canonical_object();
	if conduwuit_core::matrix::event::has_opaque_event_ids(room_version_id) {
		// Room versions 1 and 2: the event ID is assigned here, and is part of
		// the hashed and signed event.
		let event_id =
			format!("${}:{}", utils::random_string(18), self.services.globals.server_name());
		pdu_json.insert("event_id".into(), CanonicalJsonValue::String(event_id));
	} else {
		pdu_json.remove("event_id");
	}

	// Sign
	if let Err(e) = self
		.services
		.server_keys
		.hash_and_sign_event(&mut pdu_json, room_version_id)
	{
		return match e {
			| Error::Signatures(slipstream::signatures::Error::PduSize) => {
				Err!(Request(TooLarge("Message/PDU is too long (exceeds 65535 bytes)")))
			},
			| _ => Err!(Request(BadJson(warn!("Signing event failed: {e}")))),
		};
	}

	pdu.event_id = gen_event_id(&pdu_json, room_version_id)?;
	pdu_json.insert("event_id".into(), CanonicalJsonValue::String(pdu.event_id.clone().into()));

	// Rehydrate the persisted event from the finalized JSON so the stored PDU
	// carries the same hashes/signatures as the canonical representation.
	*pdu = PduEvent::from_id_val(&pdu.event_id, pdu_json.clone(), pdu.room_id.as_ref())?;

	Ok(pdu_json)
}

#[cfg(test)]
mod tests {
	use slipstream::{CanonicalJsonObject, CanonicalJsonValue};

	use super::*;

	#[test]
	fn test_pdu_fits() {
		let mut obj = CanonicalJsonObject::new();
		obj.insert("type".into(), CanonicalJsonValue::String("m.room.message".into()));
		assert!(pdu_fits(&mut obj));

		// Test exact size limit boundary (65535 bytes)
		let large_string = "a".repeat(65400);
		obj.insert("content".into(), CanonicalJsonValue::String(large_string));
		assert!(pdu_fits(&mut obj));

		// Test oversized PDU (>65535 bytes)
		let huge_string = "a".repeat(66000);
		obj.insert("content".into(), CanonicalJsonValue::String(huge_string));
		assert!(!pdu_fits(&mut obj));

		// Test oversized individual field (>1024 chars for room_id)
		let mut obj2 = CanonicalJsonObject::new();
		obj2.insert("room_id".into(), CanonicalJsonValue::String("a".repeat(1025)));
		assert!(!pdu_fits(&mut obj2));
	}
}
