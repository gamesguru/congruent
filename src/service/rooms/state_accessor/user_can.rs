use std::sync::{Arc, atomic::Ordering};

use conduwuit::{
	Err, Pdu, PduCount, Result, RoomVersion, debug, debug_info, err, implement, matrix::Event,
};
use slipstream::{
	EventId, OwnedEventId, RoomId, UInt, UserId,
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

/// Whether a user is allowed to see an event, based on the room's
/// history_visibility and their membership when it was sent.
///
/// If that is not known, the user has to have been joined at the time, which is
/// enough whatever the visibility was. What the room allows today says nothing
/// about its past.
#[implement(super::Service)]
pub async fn user_can_see_event(
	&self,
	user_id: &UserId,
	room_id: &RoomId,
	event_id: &EventId,
) -> bool {
	let Ok(event) = self.services.timeline.get_pdu_in_room(room_id, event_id) else {
		debug_info!("visibility {event_id}: not an event of {room_id}");
		return false;
	};

	if self
		.services
		.state
		.is_state_association_quarantined(event_id)
		|| self.services.state.is_state_repair_blocked(room_id)
	{
		return false;
	}

	if event.sender == user_id {
		return true;
	}

	let joined = self.services.state_cache.is_joined(user_id, room_id).await;
	let currently_member = joined
		&& self
			.membership_is_established(user_id, room_id, &event)
			.await;

	if currently_member
		&& self
			.services
			.globals
			.allow_local_users_to_bypass_history_visibility()
		&& user_id.server_name() == self.services.globals.server_name()
	{
		return true;
	}

	let (visibility, membership) =
		match Box::pin(self.recorded_state_before(room_id, &event)).await {
			| Ok(root_handle) => (
				Box::pin(self.history_visibility_before(room_id, &event, &root_handle)).await,
				Box::pin(self.membership_before(room_id, &event, &root_handle, user_id)).await,
			),
			| Err(e) => (Err(e), Err(err!("There is no state for {event_id}"))),
		};

	debug_info!(
		"visibility {event_id}: hv={visibility:?} member={currently_member} known={}",
		membership.is_ok()
	);
	let was_joined_since = |membership| {
		Box::pin(self.departed_user_was_joined_since(user_id, room_id, &event, membership))
	};
	match (visibility, membership) {
		| (Ok(HistoryVisibility::WorldReadable), _) => true,
		| (Ok(HistoryVisibility::Shared | HistoryVisibility::Custom(_)), membership) =>
			currently_member
				|| joined && matches!(&membership, Ok(Some(membership)) if is_join(membership))
				|| was_joined_since(membership).await,
		| (Ok(HistoryVisibility::Joined), Ok(membership)) =>
			membership.is_some_and(|membership| is_join(&membership)),
		| (Ok(HistoryVisibility::Invited), Ok(membership)) =>
			membership.is_some_and(|membership| is_join(&membership) || is_invite(&membership)),
		| (Err(_), Ok(Some(membership))) if is_join(&membership) =>
			joined || was_joined_since(Ok(Some(membership))).await,
		| (visibility, membership) => {
			let seen = joined
				&& (membership.is_err()
					&& Box::pin(self.was_joined_by_depth(user_id, room_id, &event)).await
					|| Box::pin(self.is_current_state(room_id, &event)).await);
			if !seen {
				self.services
					.server
					.metrics
					.history_visibility_unknown
					.fetch_add(1, Ordering::Relaxed);
				debug!(
					%user_id,
					%room_id,
					%event_id,
					visibility = ?visibility.err(),
					membership = ?membership.err(),
					"Withholding an event without knowing who could see it when it was sent"
				);
			}

			seen
		},
	}
}

/// What is on record about the state before an event, for telling who could see it.
///
/// The state events which come with joining a room have no state of their own. The
/// state of today takes its place, of which only that counts which is older than the
/// event, see [`Self::state_event_before`]. This is never used to allow an event.
#[implement(super::Service)]
pub(super) async fn recorded_state_before(
	&self,
	room_id: &RoomId,
	event: &Pdu,
) -> Result<rezzy::hamt::RootHandle> {
	if self.services.state.is_state_repair_blocked(room_id) {
		return Err(err!(Request(Forbidden(
			"Room state is blocked by an incomplete historical state repair"
		))));
	}
	let missing = match self.pdu_roothandle_before_event(&event.event_id).await {
		| Err(e) if e.is_not_found() => e,
		| result => return result,
	};
	if !matches!(
		self.services.timeline.get_pdu_count(&event.event_id).await,
		Ok(PduCount::Backfilled(_))
	) {
		return Err(missing);
	}

	if self.services.state.is_room_state_provisional(room_id) {
		return Err(err!(Request(Forbidden(
			"Room current state is provisional and cannot establish historical visibility"
		))));
	}

	self.services.state.get_room_state_hamt(room_id).await
}

/// The history visibility in the state before an event, which is `shared` unless
/// the state says otherwise.
///
/// Fails if that is not known, rather than mistaking it for a room which has not
/// set its visibility.
#[implement(super::Service)]
pub(super) async fn history_visibility_before(
	&self,
	room_id: &RoomId,
	event: &Pdu,
	root_handle: &rezzy::hamt::RootHandle,
) -> Result<HistoryVisibility> {
	match self
		.state_get_id_hamt(room_id, root_handle, &StateEventType::RoomHistoryVisibility, "")
		.await
	{
		| Ok(event_id) => Ok(self
			.state_event_before(room_id, event, &event_id)
			.await?
			.get_content()
			.map_or(HistoryVisibility::Shared, |c: RoomHistoryVisibilityEventContent| {
				c.history_visibility
			})),
		| Err(e) if e.is_not_found() => {
			// Something is missing from a state which does not even have this.
			if event.kind != TimelineEventType::RoomCreate {
				self.state_get_id_hamt(room_id, root_handle, &StateEventType::RoomCreate, "")
					.await?;

				// A room which has a visibility may have had one back then, and it is only
				// missing from what another server gave as the state.
				if !self.received_live(&event.event_id).await
					&& !self
						.room_state_get_id(room_id, &StateEventType::RoomHistoryVisibility, "")
						.await
						.is_err_and(|e| e.is_not_found())
				{
					return Err(e);
				}
			}

			Ok(HistoryVisibility::Shared)
		},
		| Err(e) => Err(e),
	}
}

/// The membership of a user in the state before an event, if they had one. Fails
/// if that is not known.
#[implement(super::Service)]
pub(super) async fn membership_before(
	&self,
	room_id: &RoomId,
	event: &Pdu,
	root_handle: &rezzy::hamt::RootHandle,
	user_id: &UserId,
) -> Result<Option<Pdu>> {
	match self
		.state_get_id_hamt(room_id, root_handle, &StateEventType::RoomMember, user_id.as_str())
		.await
	{
		| Ok(event_id) => self
			.state_event_before(room_id, event, &event_id)
			.await
			.map(Some),
		| Err(e) if e.is_not_found() => Ok(None),
		| Err(e) => Err(e),
	}
}

/// An event from what is recorded as the state before another one. Fails if it is
/// not from before that.
///
/// Events which were fetched one by one, or which came with joining a room, are
/// recorded with the state that the room had at that moment. That is as good as
/// the state they were sent in only as far as it has not changed since.
#[implement(super::Service)]
async fn state_event_before(
	&self,
	room_id: &RoomId,
	event: &Pdu,
	state_event_id: &EventId,
) -> Result<Pdu> {
	let state_event = self
		.services
		.timeline
		.get_pdu_in_room(room_id, state_event_id)?;
	if self
		.services
		.state
		.is_state_association_quarantined(state_event.event_id())
	{
		return Err(err!(Request(Forbidden("State event association is quarantined"))));
	}

	// The state before a merge event includes the event itself. Events which were
	// received as they were sent always have their own state, so that a wrong depth
	// does not hide them. Of others with the same depth, the order is not known, such
	// as when a room has reached the greatest depth.
	if state_event.depth < event.depth
		|| state_event.event_id == event.event_id
		|| self.received_live(&event.event_id).await
	{
		return Ok(state_event);
	}

	Err(err!("{state_event_id} is not from before {}", event.event_id))
}

/// Whether an event was received as it was sent, so that the state before it is
/// what this server worked out at the time. Others came to it as history.
#[implement(super::Service)]
pub(crate) async fn received_live(&self, event_id: &EventId) -> bool {
	matches!(self.services.timeline.get_pdu_count(event_id).await, Ok(PduCount::Normal(_)))
}

/// Whether being joined to a room today may give access to an event from before.
///
/// It may not if that is only known from provisional state, unless the event is not
/// history at all, or the user verifiably joined after it. An earlier join does not
/// tell whether they had left by then, as provisional state may be out of date.
#[implement(super::Service)]
async fn membership_is_established(
	&self,
	user_id: &UserId,
	room_id: &RoomId,
	event: &Pdu,
) -> bool {
	let state = &self.services.state;
	if !state.is_room_state_provisional(room_id)
		|| state.is_after_provisional_state(room_id, event).await
	{
		return true;
	}

	self.room_state_get(room_id, &StateEventType::RoomMember, user_id.as_str())
		.await
		.is_ok_and(|current| {
			is_join(&current)
				&& current.depth > event.depth
				&& state.is_state_association_verified(&current.event_id)
		})
}

/// Whether a member of a room was joined when an event was sent, going by the
/// depth of their memberships. This is for when the state at the event is not
/// known.
///
/// Provisional state does not tell whether the user left in between and came back.
/// What does is a later membership of theirs which names the earlier one as the one
/// that it replaced, if both are verified.
#[implement(super::Service)]
async fn was_joined_by_depth(&self, user_id: &UserId, room_id: &RoomId, event: &Pdu) -> bool {
	let Ok(current) = self
		.room_state_get(room_id, &StateEventType::RoomMember, user_id.as_str())
		.await
	else {
		return false;
	};

	let history = self.membership_history(room_id, &current);
	let state = &self.services.state;
	if state.is_room_state_provisional(room_id)
		&& !state.is_after_provisional_state(room_id, event).await
	{
		return history.windows(2).any(|pair| {
			matches!(
				pair,
				[later, earlier] if earlier.is_join
					&& earlier.depth < event.depth
					&& event.depth < later.depth
					&& state.is_state_association_verified(&earlier.event_id)
					&& state.is_state_association_verified(&later.event_id)
			)
		});
	}

	let mut history = history
		.iter()
		.skip_while(|membership| membership.depth > event.depth);

	// One of the same depth may have come either before or after the event, so the
	// user has to have been joined both ways.
	loop {
		match history.next() {
			| Some(membership) if membership.is_join =>
				if membership.depth < event.depth {
					return true;
				},
			| _ => return false,
		}
	}
}

/// Whether an event is part of the current state of a room, which its members can
/// see anyway.
#[implement(super::Service)]
pub async fn is_current_state(&self, room_id: &RoomId, event: &Pdu) -> bool {
	let Some(state_key) = event.state_key() else {
		return false;
	};

	self.room_state_get_id(room_id, &event.kind.to_string().into(), state_key)
		.await
		.is_ok_and(|event_id| event_id == event.event_id)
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
	let history = self.membership_history(room_id, &latest);
	let left = departure(&history)?;
	let get = |membership: &Membership| {
		self.services
			.timeline
			.get_pdu_in_room(room_id, &membership.event_id)
			.ok()
	};

	Some(Departure {
		joined: get(history.get(left.saturating_add(1))?)?,
		departed: if left == 0 { latest } else { get(history.get(left)?)? },
	})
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
			.ok()
			.filter(|latest| {
				let state = &self.services.state;
				!state.is_room_state_provisional(room_id)
					|| state.is_state_association_verified(&latest.event_id)
			}),
	}
}

/// One of the memberships that a user has had of a room.
pub(super) struct Membership {
	event_id: OwnedEventId,
	depth: UInt,
	is_join: bool,
}

impl From<&Pdu> for Membership {
	fn from(event: &Pdu) -> Self {
		Self {
			event_id: event.event_id.clone(),
			depth: event.depth,
			is_join: is_join(event),
		}
	}
}

/// The memberships a user has had of a room, up to `latest` and starting from it.
///
/// This follows the events themselves back in time instead of comparing positions
/// in the timeline, because events that were backfilled after the user left are
/// positioned before their leave.
#[implement(super::Service)]
fn membership_history(&self, room_id: &RoomId, latest: &Pdu) -> Arc<[Membership]> {
	if let Some(history) = self.membership_histories.get(&latest.event_id) {
		return history;
	}

	let mut history = vec![Membership::from(latest)];
	let mut previous = self.previous_membership(room_id, latest);
	while let Ok(Some(membership)) = &previous {
		history.push(membership.into());
		if history.len() > MAX_MEMBERSHIP_CHANGES {
			break;
		}
		previous = self.previous_membership(room_id, membership);
	}

	// Memberships do not change afterwards, but a missing one may still arrive.
	let history: Arc<[_]> = history.into();
	if previous.is_ok() {
		self.membership_histories
			.insert(latest.event_id.clone(), history.clone());
	}

	history
}

/// Which of a user's memberships ended their last joined period, if any did. The
/// one after it is what they had joined with.
fn departure(history: &[Membership]) -> Option<usize> {
	history
		.windows(2)
		.position(|pair| matches!(pair, [later, earlier] if !later.is_join && earlier.is_join))
}

/// Whether a user who has left a room was joined to it when an event was sent,
/// or at any point after that. `membership` is what they had before the event.
#[implement(super::Service)]
pub(super) async fn departed_user_was_joined_since(
	&self,
	user_id: &UserId,
	room_id: &RoomId,
	event: &Pdu,
	membership: Result<Option<Pdu>>,
) -> bool {
	let (Ok(membership), Some(latest)) =
		(membership, self.latest_membership(user_id, room_id).await)
	else {
		return false;
	};

	// A user who was joined needs no further proof, unless nothing is known to have
	// come after that join. They are out of the room, so they left at some point,
	// but there is no telling whether that was before the event.
	if let Some(membership) = &membership {
		if is_join(membership) {
			return membership.event_id != latest.event_id;
		}
	}

	let history = self.membership_history(room_id, &latest);
	let Some((departed, stay)) =
		departure(&history).and_then(|left| history.get(left..)?.split_first())
	else {
		return false;
	};

	match membership {
		// The state before a merge event includes the event itself, in which case the
		// departure would appear to come after the departure.
		| _ if departed.event_id == event.event_id => true,
		| Some(membership) => stay
			.iter()
			.any(|earlier| earlier.event_id == membership.event_id),
		// The user had no membership yet. A state reset can also remove one, but not
		// from the events that came before the join.
		| None => stay
			.first()
			.is_some_and(|joined| event.depth < joined.depth),
	}
}

/// The membership of a user which a later membership event of theirs replaced, if
/// there was one. Fails if it is not known.
#[implement(super::Service)]
fn previous_membership(&self, room_id: &RoomId, later: &Pdu) -> Result<Option<Pdu>> {
	let mut missing = None;
	for event_id in later.auth_events() {
		match self.services.timeline.get_pdu_in_room(room_id, event_id) {
			| Ok(event)
				if event.kind == TimelineEventType::RoomMember
					&& event.state_key == later.state_key =>
				return Ok(Some(event)),
			| Ok(_) => {},
			| Err(e) => missing = Some(e),
		}
	}

	missing.map_or(Ok(None), Err)
}

pub(super) fn is_join(event: &Pdu) -> bool { has_membership(event, &MembershipState::Join) }

pub(super) fn is_invite(event: &Pdu) -> bool { has_membership(event, &MembershipState::Invite) }

fn has_membership(event: &Pdu, membership: &MembershipState) -> bool {
	event
		.get_content::<RoomMemberEventContent>()
		.is_ok_and(|content| content.membership == *membership)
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
