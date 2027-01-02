use std::collections::HashSet;

use conduwuit::{Err, Event, Pdu, Result, implement, info, is_not_empty, utils::ReadyExt, warn};
use database::{Batch, Json, serialize_key};
use futures::{StreamExt, TryStreamExt};
use slipstream::{
	OwnedServerName, OwnedUserId, RoomId, UserId,
	codec::Serialize,
	events::{
		AnyStrippedStateEvent, GlobalAccountDataEventType, RoomAccountDataEventType,
		StateEventType, TimelineEventType,
		direct::DirectEvent,
		invite_permission_config::FilterLevel,
		room::{
			create::RoomCreateEventContent,
			member::{MembershipState, RoomMemberEventContent},
		},
	},
	sswire::Raw,
};

/// Update current membership data.
#[implement(super::Service)]
#[allow(clippy::too_many_arguments)]
pub async fn update_membership(
	&self,
	room_id: &RoomId,
	user_id: &UserId,
	pdu: &Pdu,
	update_joined_count: bool,
) -> Result {
	// A redacted member event carries empty content. Per the spec a missing
	// `membership` is treated as "leave", so do not fail the whole cache update
	// on it.
	let membership = pdu
		.get_content::<RoomMemberEventContent>()
		.unwrap_or_else(|_| RoomMemberEventContent::new(MembershipState::Leave));

	// Keep track what remote users exist by adding them as "deactivated" users
	//
	// TODO: use futures to update remote profiles without blocking the membership
	// update
	#[allow(clippy::collapsible_if)]
	if !self.services.globals.user_is_local(user_id) {
		if !self.services.users.exists(user_id).await {
			self.services.users.create(user_id, None, None).await?;
		}
		// A change that starts or stops us hearing about their device list means an
		// earlier /keys/query answer can no longer be trusted. If another room
		// already kept us subscribed, the cached answer stays valid.
		let mut others = self.services.users.tracked_remote_rooms(user_id);
		others.extend(self.rooms_joined(user_id).collect::<Vec<_>>().await);
		let mut subscribed_elsewhere = false;
		// A join by someone already believed to be in this very room (a profile
		// update, or a rejoin we never saw them leave) changes nothing.
		let already_here = matches!(membership.membership, MembershipState::Join)
			&& (self.is_joined(user_id, room_id).await
				|| self
					.services
					.users
					.tracked_remote_rooms(user_id)
					.contains(&room_id.to_owned()));
		if already_here && self.local_users_in_room(room_id).next().await.is_some() {
			subscribed_elsewhere = true;
		}
		for other in others.iter().filter(|other| *other != room_id) {
			if self.local_users_in_room(other).next().await.is_some() {
				subscribed_elsewhere = true;
				break;
			}
		}
		if !subscribed_elsewhere {
			self.services.users.invalidate_remote_keys(user_id);
		}
	}

	// When the last local user leaves, we stop hearing about the room's remote
	// users' device lists. Their cached keys would go stale unnoticed and be
	// served again after a rejoin, so drop them unless another room keeps us
	// subscribed.
	if self.services.globals.user_is_local(user_id)
		&& !matches!(membership.membership, MembershipState::Join)
		&& !self
			.local_users_in_room(room_id)
			.ready_any(|local| local != user_id)
			.await
	{
		let remote_members: Vec<_> = self
			.room_members(room_id)
			.ready_filter(|member| !self.services.globals.user_is_local(member))
			.collect()
			.await;
		for member in remote_members {
			let mut others = self.services.users.tracked_remote_rooms(&member);
			others.extend(self.rooms_joined(&member).collect::<Vec<_>>().await);
			let mut subscribed_elsewhere = false;
			for other in others.iter().filter(|other| *other != room_id) {
				if self.local_users_in_room(other).next().await.is_some() {
					subscribed_elsewhere = true;
					break;
				}
			}
			if !subscribed_elsewhere {
				self.services.users.invalidate_remote_keys(&member);
			}
		}
	}

	match &membership.membership {
		| MembershipState::Join => {
			// Check if the user never joined this room
			if !self.once_joined(user_id, room_id).await {
				// Add the user ID to the join list then
				self.mark_as_once_joined(user_id, room_id);

				// Check if the room has a predecessor
				if let Ok(Some(predecessor)) = self
					.services
					.state_accessor
					.room_state_get_content(room_id, &StateEventType::RoomCreate, "")
					.await
					.map(|content: RoomCreateEventContent| content.predecessor)
				{
					// Copy old tags to new room
					if let Ok(tag_event) = self
						.services
						.account_data
						.get_room(&predecessor.room_id, user_id, RoomAccountDataEventType::Tag)
						.await
					{
						self.services
							.account_data
							.update(
								Some(room_id),
								user_id,
								RoomAccountDataEventType::Tag,
								&tag_event,
							)
							.await
							.ok();
					}

					// Copy direct chat flag
					if let Ok(mut direct_event) = self
						.services
						.account_data
						.get_global::<DirectEvent>(user_id, GlobalAccountDataEventType::Direct)
						.await
					{
						let mut room_ids_updated = false;
						for room_ids in direct_event.content.0.values_mut() {
							if room_ids.iter().any(|r| r == &predecessor.room_id) {
								room_ids.push(room_id.to_owned());
								room_ids_updated = true;
							}
						}

						if room_ids_updated {
							self.services
								.account_data
								.update(
									None,
									user_id,
									GlobalAccountDataEventType::Direct.to_string().into(),
									&direct_event.to_json(),
								)
								.await?;
						}
					}
				}
			}

			self.mark_as_joined(user_id, room_id).await;
		},
		| MembershipState::Invite => {
			// Replayed older events (partial-state join promotion, resync) can carry
			// an invite for a user who has since joined; never undo that join.
			let already_joined = self.is_joined(user_id, room_id).await;
			conduwuit::info!(
				target: "invite_debug",
				%user_id, %room_id, already_joined, event_id = %pdu.event_id(),
				"update_membership: invite"
			);
			if already_joined {
				return Ok(());
			}
			let invite_state = self.services.state.summary_stripped(pdu, room_id).await;
			self.mark_as_invited(user_id, room_id, pdu.sender(), Some(invite_state), None)
				.await?;
		},
		| MembershipState::Leave | MembershipState::Ban => {
			self.mark_as_left(user_id, room_id, Some(pdu.clone())).await;
		},
		| MembershipState::Knock => {
			let mut knock_state = self.services.state.summary_stripped(pdu, room_id).await;
			// A remote knock can be observed once through the federation response
			// (with the complete stripped state) and again while applying the local
			// membership event (where the local state cache may only contain that
			// member event). Do not overwrite the complete state with that partial
			// second summary.
			let has_create = knock_state.iter().any(|event| {
				event
					.json()
					.ok()
					.and_then(|value| {
						value
							.get("type")
							.and_then(|value| value.as_str())
							.map(str::to_owned)
					})
					.as_deref() == Some("m.room.create")
			});
			if !has_create {
				if let Ok(previous) = self.knock_state(user_id, room_id).await {
					if previous.iter().any(|event| {
						event
							.json()
							.ok()
							.and_then(|value| {
								value
									.get("type")
									.and_then(|value| value.as_str())
									.map(str::to_owned)
							})
							.as_deref() == Some("m.room.create")
					}) {
						knock_state = previous;
					}
				}
			}
			let has_create = knock_state.iter().any(|event| {
				event
					.json()
					.ok()
					.and_then(|value| {
						value
							.get("type")
							.and_then(|value| value.as_str())
							.map(str::to_owned)
					})
					.as_deref() == Some("m.room.create")
			});
			if has_create {
				self.mark_as_knocked(user_id, room_id, Some(knock_state))
					.await;
			}
		},
	}

	if update_joined_count {
		self.update_joined_count(room_id).await;
	}

	Ok(())
}

#[implement(super::Service)]
pub async fn update_joined_count(&self, room_id: &RoomId) {
	let mut joinedcount = 0_u64;
	let mut invitedcount = 0_u64;
	let mut joined_servers = HashSet::new();

	self.room_members(room_id)
		.ready_for_each(|joined| {
			joined_servers.insert(joined.server_name());
			joinedcount = joinedcount.saturating_add(1);
		})
		.await;

	invitedcount = invitedcount.saturating_add(
		self.room_members_invited(room_id)
			.count()
			.await
			.try_into()
			.unwrap_or(0),
	);

	self.db.roomid_joinedcount.raw_put(room_id, joinedcount);
	self.db.roomid_invitedcount.raw_put(room_id, invitedcount);

	info!(
		"update_joined_count: room={room_id} joined={joinedcount} invited={invitedcount} \
		 n_servers={}",
		joined_servers.len()
	);

	let mut removed_servers = Vec::new();
	self.room_servers(room_id)
		.ready_for_each(|old_joined_server| {
			if joined_servers.remove(&old_joined_server) {
				return;
			}

			removed_servers.push(old_joined_server.clone());
			// Server not in room anymore
			let roomserver_id = (room_id, old_joined_server.clone());
			let serverroom_id = (old_joined_server, room_id);

			self.db.roomserverids.del(roomserver_id);
			self.db.serverroomids.del(serverroom_id);
		})
		.await;

	if joinedcount > 100 {
		if !removed_servers.is_empty() || !joined_servers.is_empty() {
			self.server_visibility_cache.invalidate_all();
		}

		for server in &joined_servers {
			let roomserver_id = (room_id, server);
			let serverroom_id = (server, room_id);

			self.db.roomserverids.put_raw(roomserver_id, []);
			self.db.serverroomids.put_raw(serverroom_id, []);
		}
	} else {
		for removed_server in removed_servers {
			self.room_members(room_id)
				.ready_for_each(|user_id| {
					self.server_visibility_cache
						.invalidate(&(removed_server.clone(), user_id));
				})
				.await;
		}

		// Now only new servers are in joined_servers anymore
		for server in &joined_servers {
			let roomserver_id = (room_id, server);
			let serverroom_id = (server, room_id);

			self.db.roomserverids.put_raw(roomserver_id, []);
			self.db.serverroomids.put_raw(serverroom_id, []);

			self.room_members(room_id)
				.ready_for_each(|user_id| {
					self.server_visibility_cache
						.invalidate(&(server.clone(), user_id));
				})
				.await;
		}
	}

	self.appservice_in_room_cache.write().remove(room_id);
}

/// Which `userroomid_*`/`roomuserid_*` table currently holds a user's
/// membership in a room. Used by `set_other_membership_states` to clear
/// the tables that don't apply once one of these becomes current.
#[derive(Clone, Copy, PartialEq, Eq)]
enum MembershipKind {
	Joined,
	Left,
	Knocked,
	Invited,
}

#[implement(super::Service)]
fn set_other_membership_states_into_batch<'a>(
	&'a self,
	batch: &mut Batch<'a>,
	userroom_id: &[u8],
	roomuser_id: &[u8],
	room_id: &RoomId,
	keep: MembershipKind,
	preserve_invite: bool,
) {
	// Keep this matrix in one place. The silent and non-silent invite/leave/
	// join/knock paths all route through this helper.
	if keep != MembershipKind::Joined {
		self.db.userroomid_joined.batch_delete(batch, userroom_id);
		self.db.roomuserid_joined.batch_delete(batch, roomuser_id);
	}

	if keep != MembershipKind::Invited && !preserve_invite {
		self.db
			.userroomid_invitestate
			.batch_delete(batch, userroom_id);
		self.db
			.roomuserid_invitecount
			.batch_delete(batch, roomuser_id);
		self.db
			.userroomid_invitesender
			.batch_delete(batch, userroom_id);
		self.db.roomid_inviteviaservers.batch_delete(batch, room_id);
	}

	if keep != MembershipKind::Left {
		self.db
			.userroomid_leftstate
			.batch_delete(batch, userroom_id);
		self.db
			.roomuserid_leftcount
			.batch_delete(batch, roomuser_id);
	}

	if keep != MembershipKind::Knocked {
		self.db
			.userroomid_knockedstate
			.batch_delete(batch, userroom_id);
		self.db
			.roomuserid_knockedcount
			.batch_delete(batch, roomuser_id);
	}
}

/// Direct DB function to directly mark a user as joined. It is not
/// recommended to use this directly. You most likely should use
/// `update_membership` instead
#[implement(super::Service)]
pub async fn mark_as_joined(&self, user_id: &UserId, room_id: &RoomId) {
	conduwuit::info!(
		target: "knock_debug",
		"mark_as_joined called for user_id={} room_id={}",
		user_id,
		room_id
	);
	let userroom_id = (user_id, room_id);
	let userroom_id = serialize_key(userroom_id).expect("failed to serialize userroom_id");

	let roomuser_id = (room_id, user_id);
	let roomuser_id = serialize_key(roomuser_id).expect("failed to serialize roomuser_id");
	let _membership_guard = self.membership_mutex.lock(room_id).await;
	let mut batch = Batch::new();

	self.db
		.userroomid_joined
		.batch_put(&mut batch, &userroom_id, []);
	self.db
		.roomuserid_joined
		.batch_put(&mut batch, &roomuser_id, []);
	self.set_other_membership_states_into_batch(
		&mut batch,
		&userroom_id,
		&roomuser_id,
		room_id,
		MembershipKind::Joined,
		false,
	);
	self.db
		.roomuserid_forgotten
		.batch_delete(&mut batch, &roomuser_id);
	self.db.userroomid_joined.apply_batch(batch);
	self.unforget(room_id, user_id);

	self.invalidate_user_visibility(user_id, room_id).await;
	self.invalidate_server_visibility(user_id, room_id).await;
}

/// Silent variant of `mark_as_joined` for admin healing operations.
/// Performs the exact same DB writes but does NOT trigger
/// `update_membership`, presence updates, or device list notifications.
/// The caller MUST call `update_joined_count` after the batch completes.
#[implement(super::Service)]
pub async fn mark_as_joined_silent(&self, user_id: &UserId, room_id: &RoomId) {
	// Remote users are tracked as deactivated accounts (see `update_membership`);
	// a silent join must still make them enumerable, e.g. for the user directory.
	if !self.services.globals.user_is_local(user_id) && !self.services.users.exists(user_id).await
	{
		self.services.users.create(user_id, None, None).await.ok();
	}

	let userroom_id = (user_id, room_id);
	let userroom_id = serialize_key(userroom_id).expect("failed to serialize userroom_id");

	let roomuser_id = (room_id, user_id);
	let roomuser_id = serialize_key(roomuser_id).expect("failed to serialize roomuser_id");
	let _membership_guard = self.membership_mutex.lock(room_id).await;
	let mut batch = Batch::new();

	self.db
		.userroomid_joined
		.batch_put(&mut batch, &userroom_id, []);
	self.db
		.roomuserid_joined
		.batch_put(&mut batch, &roomuser_id, []);
	self.set_other_membership_states_into_batch(
		&mut batch,
		&userroom_id,
		&roomuser_id,
		room_id,
		MembershipKind::Joined,
		false,
	);
	self.db
		.roomuserid_forgotten
		.batch_delete(&mut batch, &roomuser_id);
	self.db.userroomid_joined.apply_batch(batch);
	self.unforget(room_id, user_id);

	self.invalidate_user_visibility(user_id, room_id).await;
	self.invalidate_server_visibility(user_id, room_id).await;
}

/// Silent variant of `mark_as_invited` for admin healing operations.
/// Performs the invite-state DB writes without invite filtering, device list
/// notifications, or sync-side side effects beyond the raw membership tables.
/// The caller MUST call `update_joined_count` after the batch completes.
#[implement(super::Service)]
pub async fn mark_as_invited_silent(
	&self,
	user_id: &UserId,
	room_id: &RoomId,
	last_state: Option<Vec<Raw<AnyStrippedStateEvent>>>,
	sender_user: Option<&UserId>,
	invite_via: Option<Vec<OwnedServerName>>,
) {
	let roomuser_id = (room_id, user_id);
	let roomuser_id = serialize_key(roomuser_id).expect("failed to serialize roomuser_id");

	let userroom_id = (user_id, room_id);
	let userroom_id = serialize_key(userroom_id).expect("failed to serialize userroom_id");
	let _membership_guard = self.membership_mutex.lock(room_id).await;
	let mut batch = Batch::new();

	self.db.userroomid_invitestate.batch_raw_put(
		&mut batch,
		&userroom_id,
		Json(last_state.unwrap_or_default()),
	);
	self.db.roomuserid_invitecount.batch_raw_put(
		&mut batch,
		&roomuser_id,
		self.services
			.globals
			.next_count()
			.unwrap()
			.saturating_add(1),
	);
	if let Some(sender_user) = sender_user {
		self.db
			.userroomid_invitesender
			.batch_put(&mut batch, &userroom_id, sender_user);
	}

	self.set_other_membership_states_into_batch(
		&mut batch,
		&userroom_id,
		&roomuser_id,
		room_id,
		MembershipKind::Invited,
		false,
	);
	self.db
		.roomuserid_forgotten
		.batch_delete(&mut batch, &roomuser_id);
	self.db.userroomid_joined.apply_batch(batch);
	self.unforget(room_id, user_id);

	if let Some(servers) = invite_via.filter(is_not_empty!()) {
		self.add_servers_invite_via(room_id, servers).await;
	}

	self.invalidate_user_visibility(user_id, room_id).await;
	self.invalidate_server_visibility(user_id, room_id).await;
}

/// Silent variant of `mark_as_left` for admin healing operations.
/// Does NOT trigger `update_membership`, presence updates, or device list
/// notifications. The caller MUST call `update_joined_count` after the
/// batch completes.
///
/// Unlike `mark_as_left`, there is no `leave_pdu` here (this path runs for
/// admin/reconcile-triggered removals with no real leave event), so there's
/// no `origin_server_ts` to compare a pending invite against. Rather than
/// guess, we conservatively preserve any existing invite unconditionally:
/// clearing it here previously reproduced the `c8a7dcd5c` "stale invite
/// clear" bug through `reconcile_membership`, which calls this whenever its
/// room-state snapshot doesn't (yet) reflect a just-landed invite.
#[implement(super::Service)]
pub async fn mark_as_left_silent(&self, user_id: &UserId, room_id: &RoomId) {
	let userroom_id = (user_id, room_id);
	let userroom_id = serialize_key(userroom_id).expect("failed to serialize userroom_id");

	let roomuser_id = (room_id, user_id);
	let roomuser_id = serialize_key(roomuser_id).expect("failed to serialize roomuser_id");
	let _membership_guard = self.membership_mutex.lock(room_id).await;
	let mut batch = Batch::new();

	// Write left state with no PDU (admin operation, no actual leave event)
	self.db.userroomid_leftstate.batch_raw_put(
		&mut batch,
		&userroom_id,
		Json(Option::<Pdu>::None),
	);
	self.db.roomuserid_leftcount.batch_raw_put(
		&mut batch,
		&roomuser_id,
		self.services.globals.next_count().unwrap(),
	);

	let has_pending_invite = self.invite_state(user_id, room_id).await.is_ok();
	self.set_other_membership_states_into_batch(
		&mut batch,
		&userroom_id,
		&roomuser_id,
		room_id,
		MembershipKind::Left,
		has_pending_invite,
	);
	self.db.userroomid_joined.apply_batch(batch);

	self.invalidate_user_visibility(user_id, room_id).await;
	self.invalidate_server_visibility(user_id, room_id).await;
}

/// Like `mark_as_left_silent`, but also updates device-list-left markers for
/// other local users, matching `mark_as_left`'s side effect for that.
///
/// Used by production state reconciliation, where a
/// member disappears from state with no real leave PDU to build a
/// timestamp-based `preserve_newer_invite` comparison from (see
/// `mark_as_left_silent`'s docs for why an unconditional invite-preserve is
/// used instead), but other local users' device lists must still be notified
/// that this member is gone -- otherwise E2EE device tracking silently goes
/// stale for every membership removal that flows through state resolution
/// instead of a real `/leave`.
#[implement(super::Service)]
pub async fn mark_as_left_reconciled(&self, user_id: &UserId, room_id: &RoomId) -> u64 {
	let userroom_id = (user_id, room_id);
	let userroom_id = serialize_key(userroom_id).expect("failed to serialize userroom_id");

	let roomuser_id = (room_id, user_id);
	let roomuser_id = serialize_key(roomuser_id).expect("failed to serialize roomuser_id");
	let _membership_guard = self.membership_mutex.lock(room_id).await;
	let left_count = self.services.globals.next_count().unwrap();
	let mut batch = Batch::new();

	// Write left state with no PDU (reconciliation, no actual leave event)
	self.db.userroomid_leftstate.batch_raw_put(
		&mut batch,
		&userroom_id,
		Json(Option::<Pdu>::None),
	);
	self.db
		.roomuserid_leftcount
		.batch_raw_put(&mut batch, &roomuser_id, left_count);

	let has_pending_invite = self.invite_state(user_id, room_id).await.is_ok();
	self.set_other_membership_states_into_batch(
		&mut batch,
		&userroom_id,
		&roomuser_id,
		room_id,
		MembershipKind::Left,
		has_pending_invite,
	);
	self.db.userroomid_joined.apply_batch(batch);

	self.invalidate_user_visibility(user_id, room_id).await;
	self.invalidate_server_visibility(user_id, room_id).await;
	left_count
}

/// Mark a user as having left a room.
///
/// `leave_pdu` represents the m.room.member event which the user sent to leave
/// the room. If this is None, no event was actually sent, but we must still
/// behave as if the user is no longer in the room. This may occur, for example,
/// if the room being left has been server-banned by an administrator.
#[implement(super::Service)]
pub async fn mark_as_left(&self, user_id: &UserId, room_id: &RoomId, leave_pdu: Option<Pdu>) {
	conduwuit::info!(
		target: "knock_debug",
		"mark_as_left called for user_id={} room_id={}", user_id, room_id
	);
	let prior_members = self.room_members(room_id).collect::<Vec<_>>().await;
	let userroom_id = (user_id, room_id);
	let userroom_id = serialize_key(userroom_id).expect("failed to serialize userroom_id");

	let roomuser_id = (room_id, user_id);
	let roomuser_id = serialize_key(roomuser_id).expect("failed to serialize roomuser_id");
	let left_count = self.services.globals.next_count().unwrap();
	let mut batch = Batch::new();

	// Hold the room's membership lock from the pending-invite read to the batch
	// write, so a concurrent `mark_as_invited` cannot land in between and then
	// be deleted by a decision made before it existed.
	let membership_guard = self.membership_mutex.lock(room_id).await;

	let leave_origin_server_ts = leave_pdu
		.as_ref()
		.map(|leave_pdu| leave_pdu.origin_server_ts().0);
	let preserve_newer_invite =
		if let Some(leave_pdu) = leave_pdu.as_ref() {
			self.left_state(user_id, room_id)
				.await
				.ok()
				.flatten()
				.is_some_and(|existing_leave| existing_leave.event_id() == leave_pdu.event_id())
		} else {
			false
		} || match (leave_origin_server_ts, self.invite_state(user_id, room_id).await) {
			| (Some(leave_origin_server_ts), Ok(pending_invite_state)) =>
				pending_invite_state.into_iter().any(|event| {
					event
						.get_field::<String>("type")
						.ok()
						.flatten()
						.is_some_and(|t| t == "m.room.member")
						&& event
							.get_field::<OwnedUserId>("state_key")
							.ok()
							.flatten()
							.is_some_and(|s| s == *user_id)
						&& event
							.get_field::<RoomMemberEventContent>("content")
							.ok()
							.flatten()
							.is_some_and(|c| c.membership == MembershipState::Invite)
						&& event
							.get_field::<u64>("origin_server_ts")
							.ok()
							.flatten()
							.is_some_and(|invite_origin_server_ts| {
								invite_origin_server_ts > leave_origin_server_ts
							})
				}),
			| (_, Err(_)) | (None, _) => false,
		};

	self.db
		.userroomid_leftstate
		.batch_raw_put(&mut batch, &userroom_id, Json(leave_pdu));
	self.db
		.roomuserid_leftcount
		.batch_raw_put(&mut batch, &roomuser_id, left_count);

	self.set_other_membership_states_into_batch(
		&mut batch,
		&userroom_id,
		&roomuser_id,
		room_id,
		MembershipKind::Left,
		preserve_newer_invite,
	);
	self.db.userroomid_joined.apply_batch(batch);
	drop(membership_guard);

	self.invalidate_user_visibility(user_id, room_id).await;
	self.invalidate_server_visibility(user_id, room_id).await;
	self.mark_device_list_lefts(user_id, &prior_members, left_count)
		.await;

	if self.services.globals.user_is_local(user_id)
		&& (self.services.config.forget_forced_upon_leave
			|| self.services.metadata.is_banned(room_id).await
			|| self.services.metadata.is_disabled(room_id).await)
	{
		self.forget(room_id, user_id);
	}
}

#[implement(super::Service)]
async fn mark_device_list_lefts(
	&self,
	user_id: &UserId,
	prior_members: &[OwnedUserId],
	count: u64,
) {
	for member in prior_members {
		if member == user_id {
			continue;
		}

		if self.services.globals.user_is_local(member)
			&& !self.user_sees_user(member, user_id).await
		{
			self.services
				.users
				.mark_device_list_left(member, user_id, count);
		}

		if self.services.globals.user_is_local(user_id)
			&& !self.user_sees_user(user_id, member).await
		{
			self.services
				.users
				.mark_device_list_left(user_id, member, count);
		}
	}
}

/// Bulk device-list-left reconciliation for many removed members.
///
/// `removed_members` must carry the same per-user count returned by
/// `mark_as_left_reconciled`, so the resulting left markers preserve the
/// original ordering semantics while allowing the expensive visibility work
/// to be batched at the caller.
#[implement(super::Service)]
pub async fn mark_device_list_lefts_batch(
	&self,
	removed_members: &[(OwnedUserId, u64)],
	prior_members: &[OwnedUserId],
	local_prior_members: &[&OwnedUserId],
) {
	for (user_id, count) in removed_members {
		if self.services.globals.user_is_local(user_id) {
			for member in prior_members {
				if member == user_id {
					continue;
				}

				if self.services.globals.user_is_local(member)
					&& !self.user_sees_user(member, user_id).await
				{
					self.services
						.users
						.mark_device_list_left(member, user_id, *count);
				}

				if !self.user_sees_user(user_id, member).await {
					self.services
						.users
						.mark_device_list_left(user_id, member, *count);
				}
			}
		} else {
			for &member in local_prior_members {
				if member == user_id {
					continue;
				}

				if !self.user_sees_user(member, user_id).await {
					self.services
						.users
						.mark_device_list_left(member, user_id, *count);
				}
			}
		}
	}
}

/// Direct DB function to directly mark a user as knocked. It is not
/// recommended to use this directly. You most likely should use
/// `update_membership` instead
#[implement(super::Service)]
pub async fn mark_as_knocked(
	&self,
	user_id: &UserId,
	room_id: &RoomId,
	knocked_state: Option<Vec<Raw<AnyStrippedStateEvent>>>,
) {
	let userroom_id = (user_id, room_id);
	let userroom_id = serialize_key(userroom_id).expect("failed to serialize userroom_id");

	let roomuser_id = (room_id, user_id);
	let roomuser_id = serialize_key(roomuser_id).expect("failed to serialize roomuser_id");
	let _membership_guard = self.membership_mutex.lock(room_id).await;

	let new_count = self
		.services
		.globals
		.next_count()
		.unwrap()
		.saturating_add(1);
	conduwuit::info!(
		target: "knock_debug",
		"mark_as_knocked called for user_id={} room_id={} new_count={} knocked_state={:?}",
		user_id, room_id, new_count, knocked_state
	);
	let mut batch = Batch::new();

	self.db.userroomid_knockedstate.batch_raw_put(
		&mut batch,
		&userroom_id,
		Json(knocked_state.unwrap_or_default()),
	);
	self.db
		.roomuserid_knockedcount
		.batch_raw_put(&mut batch, &roomuser_id, new_count);

	self.set_other_membership_states_into_batch(
		&mut batch,
		&userroom_id,
		&roomuser_id,
		room_id,
		MembershipKind::Knocked,
		false,
	);
	self.db.userroomid_joined.apply_batch(batch);
	self.unforget(room_id, user_id);
}

/// Makes a user forget a room.
///
/// This must NOT delete `userroomid_leftstate`/`roomuserid_leftcount`: other
/// devices of the user have no way of knowing the room was forgotten (see
/// forget_room_route's doc comment), so /sync still needs the real leave
/// position to surface the leave via `include_leave` on a later incremental
/// sync. Forgetting is tracked as an independent flag instead; callers that
/// need to gate access on "did this user forget this room" (e.g. /messages)
/// should check `is_forgotten()`, not infer it from `is_left()` going false.
#[implement(super::Service)]
pub fn forget(&self, room_id: &RoomId, user_id: &UserId) {
	let roomuser_id = (room_id, user_id);

	self.db.roomuserid_forgotten.put_raw(roomuser_id, []);
}

#[implement(super::Service)]
pub fn unforget(&self, room_id: &RoomId, user_id: &UserId) {
	let roomuser_id = (room_id, user_id);
	let roomuser_id = serialize_key(roomuser_id).expect("failed to serialize roomuser_id");

	self.db.roomuserid_forgotten.remove(&roomuser_id);
}

#[implement(super::Service)]
pub fn mark_as_once_joined(&self, user_id: &UserId, room_id: &RoomId) {
	let key = (user_id, room_id);
	self.db.roomuseroncejoinedids.put_raw(key, []);
}

#[implement(super::Service)]
pub fn mark_as_once_joined_batch(
	&self,
	room_id: &RoomId,
	user_ids: &[OwnedUserId],
) -> Result<()> {
	let mut batch = Batch::new();
	for user_id in user_ids {
		let key = serialize_key((user_id, room_id)).expect("failed to serialize once-joined key");
		self.db
			.roomuseroncejoinedids
			.batch_put(&mut batch, &key, []);
	}
	if !user_ids.is_empty() {
		self.db.roomuseroncejoinedids.try_apply_batch(batch)?;
	}
	Ok(())
}

#[implement(super::Service)]
pub async fn mark_as_invited(
	&self,
	user_id: &UserId,
	room_id: &RoomId,
	sender_user: &UserId,
	last_state: Option<Vec<Raw<AnyStrippedStateEvent>>>,
	invite_via: Option<Vec<OwnedServerName>>,
) -> Result<()> {
	// return an error for blocked invites. ignored invites aren't handled here
	// since the recipient's membership should still be changed to `invite`.
	// they're filtered out in the individual /sync handlers
	if matches!(
		self.services
			.users
			.invite_filter_level(sender_user, user_id)
			.await,
		FilterLevel::Block
	) {
		return Err!(Request(InviteBlocked("{user_id} has blocked invites from {sender_user}.")));
	}

	let roomuser_id = (room_id, user_id);
	let roomuser_id = serialize_key(roomuser_id).expect("failed to serialize roomuser_id");

	let userroom_id = (user_id, room_id);
	let userroom_id = serialize_key(userroom_id).expect("failed to serialize userroom_id");
	let membership_guard = self.membership_mutex.lock(room_id).await;
	let mut batch = Batch::new();

	self.db.userroomid_invitestate.batch_raw_put(
		&mut batch,
		&userroom_id,
		Json(last_state.unwrap_or_default()),
	);
	self.db.roomuserid_invitecount.batch_raw_put(
		&mut batch,
		&roomuser_id,
		self.services
			.globals
			.next_count()
			.unwrap()
			.saturating_add(1),
	);
	self.db
		.userroomid_invitesender
		.batch_put(&mut batch, &userroom_id, sender_user);

	self.set_other_membership_states_into_batch(
		&mut batch,
		&userroom_id,
		&roomuser_id,
		room_id,
		MembershipKind::Invited,
		false,
	);
	self.db
		.roomuserid_forgotten
		.batch_delete(&mut batch, &roomuser_id);
	self.db.userroomid_joined.apply_batch(batch);
	self.unforget(room_id, user_id);

	if let Some(servers) = invite_via.filter(is_not_empty!()) {
		self.add_servers_invite_via(room_id, servers).await;
	}
	drop(membership_guard);

	Ok(())
}

/// Rebuild the membership cache from the current room state snapshot.
/// Extracted from the reorder_timeline logic for reuse.
#[implement(super::Service)]
pub async fn reconcile_membership(&self, room_id: &RoomId) {
	let mut members_synced = 0_usize;
	let mut state_joined: HashSet<OwnedUserId> = HashSet::new();
	let mut state_invited: HashSet<OwnedUserId> = HashSet::new();
	let cached_joined: HashSet<OwnedUserId> = self.room_members(room_id).collect().await;
	let cached_invited: HashSet<OwnedUserId> = self.room_members_invited(room_id).collect().await;

	let room_root_opt = self.services.state.get_room_state_hamt(room_id).await.ok();

	if let Some(room_root) = room_root_opt.as_ref() {
		// Fail closed: reconciling against a partial snapshot would remove
		// members whose PDUs were merely unavailable.
		let members: Vec<_> = match self
			.services
			.state_accessor
			.state_full_pdus_hamt_strict(room_id, room_root.clone())
			.try_collect()
			.await
		{
			| Ok(pdus) => pdus,
			| Err(e) => {
				warn!(%room_id, "Skipping membership reconcile, state is incomplete: {e}");
				return;
			},
		};
		for pdu in members {
			if *pdu.kind() != TimelineEventType::RoomMember {
				continue;
			}
			let Some(Ok(uid)) = pdu.state_key().map(OwnedUserId::parse) else {
				continue;
			};

			let content = pdu.get_content_as_value();
			let membership = content
				.get("membership")
				.and_then(|v| v.as_str())
				.unwrap_or("leave");

			match membership {
				| "join" => {
					state_joined.insert(uid);
				},
				| "invite" => {
					state_invited.insert(uid);
				},
				| _ => {},
			}
		}
	}

	for user_id in state_joined.difference(&cached_joined) {
		info!(%room_id, %user_id, "reconcile_membership: marking joined from state");
		self.mark_as_joined_silent(user_id, room_id).await;
		members_synced = members_synced.saturating_add(1);
	}
	for user_id in state_invited.difference(&cached_invited) {
		// The snapshot may predate a join we already made (e.g. a partial-state
		// resync at the join's prev events still shows our invite); don't
		// re-invite a joined user.
		if cached_joined.contains(user_id) {
			info!(%room_id, %user_id, "reconcile_membership: keeping joined user despite invite in state");
			continue;
		}
		info!(%room_id, %user_id, "reconcile_membership: marking invited from state");
		if let Some(room_root) = room_root_opt.as_ref() {
			if let Ok(pdu) = self
				.services
				.state_accessor
				.state_get_in_room_hamt(
					room_id,
					room_root,
					&StateEventType::RoomMember,
					user_id.as_str(),
				)
				.await
			{
				let last_state = self.services.state.summary_stripped(&pdu, room_id).await;
				self.mark_as_invited_silent(
					user_id,
					room_id,
					Some(last_state),
					Some(pdu.sender()),
					None,
				)
				.await;
			} else {
				self.mark_as_invited_silent(user_id, room_id, None, None, None)
					.await;
			}
		} else {
			self.mark_as_invited_silent(user_id, room_id, None, None, None)
				.await;
		}
		members_synced = members_synced.saturating_add(1);
	}

	let mut stale_removed = 0_usize;
	for user_id in cached_joined.difference(&state_joined) {
		if !state_invited.contains(user_id) {
			self.mark_as_left_silent(user_id, room_id).await;
			stale_removed = stale_removed.saturating_add(1);
		}
	}
	for user_id in cached_invited.difference(&state_invited) {
		if !state_joined.contains(user_id) {
			self.mark_as_left_silent(user_id, room_id).await;
			stale_removed = stale_removed.saturating_add(1);
		}
	}

	self.update_joined_count(room_id).await;
	info!(
		"heal_room: synced {members_synced} membership cache entries, removed {stale_removed} \
		 stale"
	);
}

/// Update caches based on a state replacement (delta between old and new
/// state).
///
/// This is used when `force_state` replaces the room state entirely. We must
/// update the derived caches to reflect the new state.
#[implement(super::Service)]
pub async fn update_caches_for_state_delta(
	&self,
	room_id: &RoomId,
	new_root_handle: &rezzy::hamt::RootHandle,
	removed_events: Vec<std::sync::Arc<conduwuit::PduEvent>>,
	added_events: Vec<std::sync::Arc<conduwuit::PduEvent>>,
) -> Result<()> {
	let mut memberships_changed = false;
	let mut users_to_mark_left = Vec::new();

	// 1. Invalidate derived caches for removed events.
	for pdu in removed_events {
		match pdu.kind() {
			| TimelineEventType::SpaceChild => {
				self.services
					.spaces
					.roomid_spacehierarchy_cache
					.lock()
					.await
					.remove(room_id);
			},
			| TimelineEventType::RoomEncryption => {
				self.services
					.state_accessor
					.encrypted_rooms_cache
					.write()
					.remove(room_id);
			},
			| TimelineEventType::RoomMember => {
				self.services
					.spaces
					.roomid_spacehierarchy_cache
					.lock()
					.await
					.remove(room_id);
				let Some(state_key) = pdu.state_key() else {
					warn!("Skipping member event without a state key while updating room caches");
					continue;
				};
				let Ok(target_user_id) = UserId::parse(state_key) else {
					warn!(
						"Skipping member event with an invalid state key while updating room \
						 caches"
					);
					continue;
				};

				// For removed memberships that have no corresponding added event in the delta,
				// mark the user as left. Replacements are handled by `added_events`.

				// Only test whether the member has an entry in the new root; do
				// not resolve the PDU. Resolving would conflate "no member event"
				// with "member entry present but its event mapping/PDU is missing",
				// causing us to mark a still-present user as left.
				match self
					.services
					.state_accessor
					.state_get_event_id_hamt(
						room_id,
						new_root_handle,
						&StateEventType::RoomMember,
						target_user_id.as_str(),
					)
					.await
				{
					| Ok(_) => {
						// The user has a member event in the new state,
						// added_events will handle it.
					},
					| Err(e) if e.is_not_found() => {
						// The user has no member event in the new state at all.
						users_to_mark_left.push(target_user_id.clone());
					},
					| Err(e) => return Err(e),
				}
			},
			| _ => {},
		}
	}
	for user_id in users_to_mark_left {
		self.mark_as_left(&user_id, room_id, None).await;
		memberships_changed = true;
	}

	// 2. Process added/changed events normally
	for pdu in added_events {
		match pdu.kind() {
			| TimelineEventType::SpaceChild => {
				self.services
					.spaces
					.roomid_spacehierarchy_cache
					.lock()
					.await
					.remove(room_id);
			},
			| TimelineEventType::RoomEncryption => {
				self.services
					.state_accessor
					.encrypted_rooms_cache
					.write()
					.remove(room_id);
			},
			| TimelineEventType::RoomMember => {
				let Some(state_key) = pdu.state_key() else {
					warn!("Skipping member event without a state key while updating room caches");
					continue;
				};
				let Ok(target_user_id) = UserId::parse(state_key) else {
					warn!(
						"Skipping member event with an invalid state key while updating room \
						 caches"
					);
					continue;
				};
				self.update_membership(room_id, &target_user_id, &pdu, false)
					.await?;
				// Membership changes can affect restricted-room accessibility.
				self.services
					.spaces
					.roomid_spacehierarchy_cache
					.lock()
					.await
					.remove(room_id);
				memberships_changed = true;
			},
			| _ => {},
		}
	}

	// 3. Recompute derived aggregate caches if needed
	if memberships_changed {
		self.update_joined_count(room_id).await;
	}

	Ok(())
}
