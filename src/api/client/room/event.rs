use conduwuit::{Event, PduEvent, Result, debug_warn, err};
use conduwuit_service::Services;
use futures::FutureExt;
use slipstream::{EventId, RoomId, UserId, api::client::room::get_room_event};

use crate::{
	Ruma,
	client::{is_ignored_pdu, sync::add_membership_to_unsigned},
	router::extract::State,
};

/// # `GET /_matrix/client/r0/rooms/{roomId}/event/{eventId}`
///
/// Gets a single event.
pub(crate) async fn get_room_event_route(
	State(ref services): State<crate::State>,
	ref body: Ruma<get_room_event::v3::Request>,
) -> Result<get_room_event::v3::Response> {
	let mut event =
		get_visible_event(services, body.sender_user(), &body.room_id, &body.event_id).await?;

	if let Err(e) = services
		.rooms
		.pdu_metadata
		.add_bundled_aggregations_to_pdu(body.sender_user(), &mut event)
		.await
	{
		debug_warn!("Failed to add bundled aggregations to event: {e}");
	}

	event.set_unsigned(body.sender_user_opt());
	if let Some(sender_user) = body.sender_user_opt() {
		add_membership_to_unsigned(services, sender_user, &mut event).await;
	}

	Ok(get_room_event::v3::Response { event: event.into_format() })
}

/// Loads an event of `room_id`, asking other servers if it is unknown.
///
/// Every refusal is the same "not found", so that a caller cannot learn that an
/// event exists in a room they have no access to.
async fn get_visible_event(
	services: &Services,
	sender_user: &UserId,
	room_id: &RoomId,
	event_id: &EventId,
) -> Result<PduEvent> {
	let not_found = || err!(Request(NotFound("Event not found.")));

	// Only ask other servers on behalf of users who have access to the room
	// or an established departure whose historical visibility still applies.
	if services.rooms.timeline.get_pdu(event_id).is_err()
		&& !services
			.rooms
			.state_accessor
			.user_can_see_state_events(sender_user, room_id)
			.await
		&& services
			.rooms
			.state_accessor
			.last_departure(sender_user, room_id)
			.await
			.is_none()
	{
		return Err(not_found());
	}

	let event = services
		.rooms
		.timeline
		.get_remote_pdu(room_id, event_id)
		.boxed()
		.await
		.map_err(|_| not_found())?;

	if event.room_id_or_hash().as_deref() != Some(room_id) {
		return Err(not_found());
	}

	// Visibility depends on the state at the event, which is only known once the
	// event has been stored.
	if !services
		.rooms
		.state_accessor
		.user_can_see_event(sender_user, room_id, event_id)
		.await || is_ignored_pdu(services, &event, sender_user).await?
		|| !services
			.rooms
			.pdu_metadata
			.is_event_visible_to_clients(event_id)
			.await
	{
		return Err(not_found());
	}

	Ok(event)
}

#[cfg(test)]
mod tests {
	use slipstream::events::room::join_rules::JoinRule;

	use super::get_visible_event;
	use crate::client::test_utils::TestServices;

	#[conduwuit_macros::async_test]
	async fn event_is_only_served_through_its_own_room() {
		let test = TestServices::new();
		let alice = test.user("alice").await;
		let mallory = test.user("mallory").await;
		let private = test.room(&alice, JoinRule::Invite).await;
		let own = test.room(&mallory, JoinRule::Invite).await;
		let secret = test.message(&alice, &private).await;
		let missing = slipstream::event_id!("$missing").to_owned();
		let services = &*test.services;

		get_visible_event(services, &alice, &private, &secret)
			.await
			.expect("a member can read the event");

		let foreign = get_visible_event(services, &mallory, &own, &secret)
			.await
			.expect_err("another room's event is not served");
		let outsider = get_visible_event(services, &mallory, &private, &secret)
			.await
			.expect_err("a non-member cannot read the event");
		let unknown = get_visible_event(services, &mallory, &own, &missing)
			.await
			.expect_err("the event does not exist");

		// The three cases must be indistinguishable to the caller.
		assert_eq!(foreign.to_string(), unknown.to_string());
		assert_eq!(outsider.to_string(), unknown.to_string());
	}
}
