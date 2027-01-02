use std::{
	collections::BTreeSet,
	sync::{Arc, atomic::Ordering},
};

use conduwuit::{Event, Pdu, Result, debug, implement};
use futures::TryStreamExt;
use rezzy::hamt::RootHandle;
use slipstream::{
	OwnedEventId, OwnedRoomId, OwnedServerName, OwnedUserId, RoomId, ServerName, UserId,
	events::{
		StateEventType, TimelineEventType,
		room::{history_visibility::HistoryVisibility, member::MembershipState},
	},
};

use super::user_can::{is_invite, is_join};

/// Whether a server is allowed to see an event through federation, based on the
/// room's history_visibility and the memberships of its users when it was sent.
///
/// This goes for the content of the event. What other servers need to follow the
/// room is given to them in any case, see `/state` and `/event_auth`.
///
/// What the room allows today says nothing about its past. If that is not known,
/// a user of the server has to have been joined at the time.
#[implement(super::Service)]
pub async fn server_can_see_event(
	&self,
	origin: OwnedServerName,
	room_id: OwnedRoomId,
	event_id: OwnedEventId,
) -> bool {
	let Ok(event) = self.services.timeline.get_pdu_in_room(&room_id, &event_id) else {
		return false;
	};

	if self
		.services
		.state
		.is_state_association_quarantined(&event_id)
		|| self.services.state.is_state_repair_blocked(&room_id)
	{
		return false;
	}

	if is_from(&event, &origin) || event.kind == TimelineEventType::RoomCreate {
		return true;
	}

	let server_in_room = self
		.services
		.state_cache
		.server_in_room(&origin, &room_id)
		.await;

	// Servers in the room get these along with the state of the room.
	if server_in_room
		&& (authorizes_others(&event) || self.is_current_state(&room_id, &event).await)
	{
		return true;
	}

	let root_handle = Box::pin(self.recorded_state_before(&room_id, &event))
		.await
		.ok();
	let visibility = match &root_handle {
		| Some(root_handle) =>
			Box::pin(self.history_visibility_before(&room_id, &event, root_handle))
				.await
				.ok(),
		| None => None,
	};
	match visibility {
		| Some(HistoryVisibility::WorldReadable) => return true,
		| Some(HistoryVisibility::Shared) if server_in_room => return true,
		| _ => {},
	}

	// The state before events which are history to this server is that which others
	// gave for them, or of another moment. That could claim anything about the users
	// of the server that is asking, as could the depth of their memberships.
	let state_verified = self.received_live(&event_id).await
		|| self.services.state.is_state_association_verified(&event_id);
	if let (Some(root_handle), true) = (&root_handle, state_verified) {
		if visibility == Some(HistoryVisibility::Shared) {
			let Ok(members) = self.server_members(&room_id, &origin).await else {
				return false;
			};
			for user_id in members.iter() {
				let membership = self
					.membership_before(&room_id, &event, root_handle, user_id)
					.await;
				if self
					.departed_user_was_joined_since(user_id, &room_id, &event, membership)
					.await
				{
					return true;
				}
			}
		} else {
			match self
				.server_membership_before(&room_id, &event, root_handle, &origin)
				.await
			{
				| Ok(Some(MembershipState::Join)) => return true,
				| Ok(Some(MembershipState::Invite))
					if visibility == Some(HistoryVisibility::Invited) =>
					return true,
				| Ok(_) => {},
				| Err(_) => return false,
			}
		}
	}

	if visibility.is_none() || !state_verified {
		self.services
			.server
			.metrics
			.history_visibility_unknown
			.fetch_add(1, Ordering::Relaxed);
		debug!(
			%origin,
			%room_id,
			%event_id,
			?visibility,
			"Withholding an event without knowing which servers could see it when it was sent"
		);
	}

	false
}

/// Whether any user of a server was joined in the state before an event, or at
/// least invited. The event has to be one that was received live, for which this
/// depends on nothing but that state.
#[implement(super::Service)]
async fn server_membership_before(
	&self,
	room_id: &RoomId,
	event: &Pdu,
	root_handle: &RootHandle,
	server: &ServerName,
) -> Result<Option<MembershipState>> {
	let key = (room_id.to_owned(), root_handle.clone(), server.to_owned());
	if let Some(membership) = self.server_memberships.get(&key) {
		return Ok(membership);
	}

	let members = self.server_members(room_id, server).await?;
	let mut best = None;
	let mut complete = true;
	for user_id in members.iter() {
		match self
			.membership_before(room_id, event, root_handle, user_id)
			.await
		{
			| Ok(Some(membership)) if is_join(&membership) => {
				best = Some(MembershipState::Join);
				complete = true;
				break;
			},
			| Ok(Some(membership)) if is_invite(&membership) =>
				best = Some(MembershipState::Invite),
			| Ok(_) => {},
			| Err(_) => complete = false,
		}
	}

	if complete {
		self.server_memberships.insert(key, best.clone());
	}
	Ok(best)
}

/// The users of a server who have a membership of a room, or have had one. Those
/// who left or whose invite was withdrawn remain in the state of the room.
#[implement(super::Service)]
async fn server_members(
	&self,
	room_id: &RoomId,
	server: &ServerName,
) -> Result<Arc<[OwnedUserId]>> {
	let root_handle = self.services.state.get_room_state_hamt(room_id).await?;

	let key = (room_id.to_owned(), root_handle.clone(), server.to_owned());
	if let Some(members) = self.server_members.get(&key) {
		return Ok(members);
	}

	let members: BTreeSet<_> = self
		.state_full_entries_hamt(room_id, root_handle)
		.try_filter_map(|((event_type, state_key), _)| async move {
			Ok((event_type == StateEventType::RoomMember)
				.then_some(OwnedUserId::parse(state_key.as_str()).ok())
				.flatten())
		})
		.try_collect::<BTreeSet<_>>()
		.await?;
	let members: BTreeSet<_> = members
		.into_iter()
		.filter(|user_id| user_id.server_name() == server)
		.collect();
	let members: Arc<[_]> = members.into_iter().collect();
	self.server_members.insert(key, members.clone());

	Ok(members)
}

/// Whether an event is by a user of the server, or about their membership.
fn is_from(event: &Pdu, server: &ServerName) -> bool {
	event.sender.server_name() == server
		|| event.kind == TimelineEventType::RoomMember
			&& event
				.state_key()
				.and_then(|user_id| UserId::parse(user_id).ok())
				.is_some_and(|user_id| user_id.server_name() == server)
}

/// Whether an event is of a kind that others refer to as their auth events.
fn authorizes_others(event: &Pdu) -> bool {
	event.state_key.is_some()
		&& matches!(
			event.kind,
			TimelineEventType::RoomPowerLevels
				| TimelineEventType::RoomJoinRules
				| TimelineEventType::RoomMember
				| TimelineEventType::RoomThirdPartyInvite
		)
}
