use conduwuit::{Err, Pdu, Result, RoomVersion, debug_info, err, implement, matrix::Event};
use slipstream::{
	EventId, RoomId, UserId,
	events::{
		StateEventType, TimelineEventType,
		room::{
			create::RoomCreateEventContent,
			history_visibility::{HistoryVisibility, RoomHistoryVisibilityEventContent},
			member::{MembershipState, RoomMemberEventContent},
			power_levels::{RoomPowerLevels, RoomPowerLevelsEventContent},
		},
	},
};

/// How far back a user's membership events are followed.
const MAX_MEMBERSHIP_CHANGES: usize = 1000;

/// Checks if a given user can redact a given event
///
/// If federation is true, it allows redaction events from any user of the
/// same server as the original event sender
#[implement(super::Service)]
pub async fn user_can_redact(
	&self,
	redacts: &EventId,
	sender: &UserId,
	room_id: &RoomId,
	federation: bool,
) -> Result<bool> {
	let redacting_event = self.services.timeline.get_pdu(redacts);

	// Power in this room says nothing about events in another. This is a refusal
	// rather than an error so that callers soft-fail or skip the redaction instead
	// of aborting the event they are processing.
	if redacting_event
		.as_ref()
		.is_ok_and(|pdu| pdu.room_id_or_hash().as_deref() != Some(room_id))
	{
		return Ok(false);
	}

	if redacting_event
		.as_ref()
		.is_ok_and(|pdu| *pdu.kind() == TimelineEventType::RoomCreate)
	{
		return Err!(Request(Forbidden("Redacting m.room.create is not safe, forbidding.")));
	}

	if redacting_event
		.as_ref()
		.is_ok_and(|pdu| *pdu.kind() == TimelineEventType::RoomServerAcl)
	{
		return Err!(Request(Forbidden(
			"Redacting m.room.server_acl will result in the room being inaccessible for \
			 everyone (empty allow key), forbidding."
		)));
	}

	let room_create = self
		.room_state_get(room_id, &StateEventType::RoomCreate, "")
		.await?;
	let create_content: RoomCreateEventContent =
		slipstream::codec::from_str(room_create.content().get())
			.map_err(|e| err!(Database("Failed to decode room create content: {e}")))?;
	let room_features = RoomVersion::new(&create_content.room_version)?;
	if room_features.explicitly_privilege_room_creators {
		let sender_owned = sender.to_owned();
		if sender == room_create.sender()
			|| create_content
				.additional_creators
				.is_some_and(|cs| cs.contains(&sender_owned))
		{
			return Ok(true);
		}
	}

	match self
		.room_state_get_content::<RoomPowerLevelsEventContent>(
			room_id,
			&StateEventType::RoomPowerLevels,
			"",
		)
		.await
	{
		| Ok(pl_event_content) => {
			let pl_event: RoomPowerLevels = pl_event_content.into();
			Ok(pl_event.user_can_redact_event_of_other(sender)
				|| pl_event.user_can_redact_own_event(sender)
					&& match redacting_event {
						| Ok(redacting_event) =>
							if federation {
								redacting_event.sender().server_name() == sender.server_name()
							} else {
								redacting_event.sender() == sender
							},
						| _ => false,
					})
		},
		| _ => {
			// Falling back on m.room.create to judge power level
			Ok(room_create.sender() == sender
				|| redacting_event
					.as_ref()
					.is_ok_and(|redacting_event| redacting_event.sender() == sender))
		},
	}
}

/// Whether a user is allowed to see an event, based on
/// the room's history_visibility at that event's state.
#[implement(super::Service)]
pub async fn user_can_see_event(
	&self,
	user_id: &UserId,
	room_id: &RoomId,
	event_id: &EventId,
) -> bool {
	if let Ok(pdu) = self.services.timeline.get_pdu(event_id) {
		if pdu.sender == user_id {
			debug_info!("visibility {event_id}: sender match -> true");
			return true;
		}
	} else {
		debug_info!("visibility {event_id}: get_pdu failed");
	}

	let currently_member = self.services.state_cache.is_joined(user_id, room_id).await;

	if currently_member
		&& self
			.services
			.globals
			.allow_local_users_to_bypass_history_visibility()
		&& user_id.server_name() == self.services.globals.server_name()
	{
		return true;
	}

	let state_at_event = async {
		let root_handle = self.pdu_roothandle_before_event(event_id).await?;
		let history_visibility = self.history_visibility_hamt(room_id, &root_handle).await?;
		Ok::<_, conduwuit::Error>((root_handle, history_visibility))
	};

	let Ok((root_handle, history_visibility)) = state_at_event.await else {
		// Without the state at the event there is no telling who could see it when it
		// was sent. Members get the benefit of the doubt, as they would otherwise lose
		// backfilled history; nobody else does, whatever the room allows today.
		debug_info!("visibility {event_id}: no state, member={currently_member}");
		return currently_member
			&& matches!(
				self.current_history_visibility(room_id).await,
				HistoryVisibility::WorldReadable | HistoryVisibility::Shared
			);
	};

	debug_info!("visibility {event_id}: hv={history_visibility:?} member={currently_member}");
	match history_visibility {
		| HistoryVisibility::Invited => {
			// Allow if any member on requesting server was AT LEAST invited, else deny
			self.user_was_invited_hamt(room_id, &root_handle, user_id)
				.await
		},
		| HistoryVisibility::Joined => {
			// Allow if any member on requested server was joined, else deny
			self.user_was_joined_hamt(room_id, &root_handle, user_id)
				.await
		},
		| HistoryVisibility::WorldReadable => true,
		| HistoryVisibility::Shared | HistoryVisibility::Custom(_) =>
			currently_member
				|| self
					.departed_user_was_joined_since(user_id, room_id, event_id, &root_handle)
					.await,
	}
}

/// The history visibility in a room's state at a HAMT root, which is `shared`
/// unless the state says otherwise.
///
/// Fails if the state cannot be read, rather than mistaking that for a room
/// which has not set its visibility.
#[implement(super::Service)]
async fn history_visibility_hamt(
	&self,
	room_id: &RoomId,
	root_handle: &rezzy::hamt::RootHandle,
) -> Result<HistoryVisibility> {
	match self
		.state_get_id_hamt(room_id, root_handle, &StateEventType::RoomHistoryVisibility, "")
		.await
	{
		| Err(e) if e.is_not_found() => Ok(HistoryVisibility::Shared),
		| Err(e) => Err(e),
		| Ok(event_id) => Ok(self
			.services
			.timeline
			.get_pdu_in_room(room_id, &event_id)?
			.get_content()
			.map_or(HistoryVisibility::Shared, |c: RoomHistoryVisibilityEventContent| {
				c.history_visibility
			})),
	}
}

#[implement(super::Service)]
async fn current_history_visibility(&self, room_id: &RoomId) -> HistoryVisibility {
	self.room_state_get_content(room_id, &StateEventType::RoomHistoryVisibility, "")
		.await
		.map_or(HistoryVisibility::Shared, |c: RoomHistoryVisibilityEventContent| {
			c.history_visibility
		})
}

/// How a user who is no longer in a room last left it.
pub struct Departure {
	/// The event which ended the user's last joined period. This is not
	/// necessarily their latest membership: they may have been invited or banned
	/// since.
	pub departed: Pdu,
	/// The user's membership up to that point, which is always a join.
	pub joined: Pdu,
}

/// Finds how a user who is not in a room last left it.
///
/// `None` if the user has never joined, or if that cannot be established.
#[implement(super::Service)]
pub async fn last_departure(&self, user_id: &UserId, room_id: &RoomId) -> Option<Departure> {
	if self.services.state_cache.is_joined(user_id, room_id).await {
		return None;
	}

	let latest = self.latest_membership(user_id, room_id).await?;
	self.departure_before(user_id, room_id, latest)
}

/// The latest membership event of a user who is not in a room, as far as there is
/// one. This may still be a join, if they were taken out of the room without an
/// event.
#[implement(super::Service)]
async fn latest_membership(&self, user_id: &UserId, room_id: &RoomId) -> Option<Pdu> {
	// The room's state goes stale once the last local user is gone, while a leave
	// that another server helped with is only kept with the membership.
	match self.services.state_cache.left_state(user_id, room_id).await {
		| Ok(Some(leave)) => Some(leave),
		| _ => self
			.room_state_get(room_id, &StateEventType::RoomMember, user_id.as_str())
			.await
			.ok(),
	}
}

#[implement(super::Service)]
fn departure_before(
	&self,
	user_id: &UserId,
	room_id: &RoomId,
	mut later: Pdu,
) -> Option<Departure> {
	for _ in 0..MAX_MEMBERSHIP_CHANGES {
		let earlier = self.previous_membership(user_id, room_id, &later)?;
		if !is_join(&later) && is_join(&earlier) {
			return Some(Departure { departed: later, joined: earlier });
		}

		later = earlier;
	}

	None
}

/// Whether a user who has left a room was joined to it when an event was sent,
/// or at any point after that.
///
/// This follows the user's membership events back in time instead of comparing
/// positions in the timeline, because events that were backfilled after the
/// user left are positioned before their leave.
#[implement(super::Service)]
async fn departed_user_was_joined_since(
	&self,
	user_id: &UserId,
	room_id: &RoomId,
	event_id: &EventId,
	root_handle: &rezzy::hamt::RootHandle,
) -> bool {
	let Some(latest) = self.latest_membership(user_id, room_id).await else {
		return false;
	};

	let membership_at_event = match self
		.state_get_id_hamt(room_id, root_handle, &StateEventType::RoomMember, user_id.as_str())
		.await
	{
		| Ok(membership) => Some(membership),
		| Err(e) if e.is_not_found() => None,
		| Err(_) => return false,
	};
	let membership = membership_at_event.as_ref().and_then(|membership| {
		self.services
			.timeline
			.get_pdu_in_room(room_id, membership)
			.ok()
	});

	// A user who was joined needs no further proof, unless nothing is known to have
	// come after that join. They are out of the room, so they left at some point,
	// but there is no telling whether that was before the event.
	if membership.as_ref().is_some_and(is_join) {
		return membership_at_event.as_ref() != Some(&latest.event_id);
	}

	let Some(Departure { departed, joined }) = self.departure_before(user_id, room_id, latest)
	else {
		return false;
	};

	// The state before a merge event includes the event itself, in which case the
	// departure would appear to come after the departure.
	if departed.event_id == *event_id {
		return true;
	}

	// The user had no membership yet. A state reset can also remove one, but not
	// from the events that came before the join.
	let Some(membership_at_event) = membership_at_event else {
		return self
			.services
			.timeline
			.get_pdu_in_room(room_id, event_id)
			.is_ok_and(|event| event.depth() < joined.depth());
	};

	let depth_at_event = membership.map(|membership| membership.depth());

	let mut membership = joined;
	for _ in 0..MAX_MEMBERSHIP_CHANGES {
		if membership.event_id == membership_at_event {
			return true;
		}

		// Everything further back is older still.
		if depth_at_event.is_some_and(|depth| membership.depth() < depth) {
			return false;
		}

		let Some(earlier) = self.previous_membership(user_id, room_id, &membership) else {
			return false;
		};
		membership = earlier;
	}

	false
}

/// The membership of a user which a later membership event of theirs replaced.
#[implement(super::Service)]
fn previous_membership(&self, user_id: &UserId, room_id: &RoomId, later: &Pdu) -> Option<Pdu> {
	later
		.auth_events()
		.filter_map(|event_id| {
			self.services
				.timeline
				.get_pdu_in_room(room_id, event_id)
				.ok()
		})
		.find(|event| {
			event.kind == TimelineEventType::RoomMember
				&& event.state_key.as_deref() == Some(user_id.as_str())
		})
}

fn is_join(event: &Pdu) -> bool {
	event
		.get_content::<RoomMemberEventContent>()
		.is_ok_and(|content| content.membership == MembershipState::Join)
}

/// Whether a user is allowed to see the current state of a room.
///
/// Having been in the room before does not count, as this is the state of today
/// and not that of when the user left. See [`Service::last_departure`] for that.
///
/// [`Service::last_departure`]: super::Service::last_departure
#[implement(super::Service)]
pub async fn user_can_see_state_events(&self, user_id: &UserId, room_id: &RoomId) -> bool {
	if self.services.state_cache.is_joined(user_id, room_id).await {
		return true;
	}

	match self.current_history_visibility(room_id).await {
		| HistoryVisibility::WorldReadable => true,
		| HistoryVisibility::Invited =>
			self.services.state_cache.is_invited(user_id, room_id).await,
		| _ => false,
	}
}

#[implement(super::Service)]
pub async fn user_can_invite(&self, room_id: &RoomId, sender: &UserId) -> bool {
	let Ok(state) = crate::rooms::auth_adapter::RoomStateProvider::new(room_id, self).await
	else {
		return false;
	};
	rezzy::auth::user::user_can_invite(sender.as_str(), &state.provider, state.version)
}
