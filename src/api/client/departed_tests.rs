//! What users can still read of a room after they are no longer in it.

use conduwuit::{Event, Result};
use slipstream::{
	EventId, OwnedEventId, RoomId, UserId,
	api::client::{
		membership::get_member_events,
		state::{get_state_events, get_state_events_for_key},
	},
	events::{
		StateEventType,
		room::{
			history_visibility::HistoryVisibility, join_rules::JoinRule, member::MembershipState,
		},
	},
};

use crate::{
	client::{
		get_member_events_route, get_state_events_for_key_route, get_state_events_route,
		test_utils::TestServices,
	},
	router::extract::State,
};

/// Calls a route handler, which takes its services as a [`State`].
macro_rules! call {
	($test:expr, $route:ident, $request:expr) => {{
		let (state, _guard) = conduwuit_service::state::create($test.services.clone());
		$route(State(state), $request).await
	}};
}

async fn sees(test: &TestServices, user: &UserId, room: &RoomId, event: &EventId) -> bool {
	test.services
		.rooms
		.state_accessor
		.user_can_see_event(user, room, event)
		.await
}

/// The members a user is shown, optionally as of an event.
async fn members(
	test: &TestServices,
	user: &UserId,
	room: &RoomId,
	at: Option<&EventId>,
) -> Result<Vec<String>> {
	let at = match at {
		| Some(event) => Some(
			test.services
				.rooms
				.timeline
				.get_pdu_count(event)
				.await?
				.to_string(),
		),
		| None => None,
	};
	let request = TestServices::request(user, get_member_events::v3::Request {
		room_id: room.to_owned(),
		at,
		membership: None,
		not_membership: None,
	});
	let mut members: Vec<_> = call!(test, get_member_events_route, request)?
		.chunk
		.iter()
		.map(|event| event.get_field::<String>("state_key").unwrap().unwrap())
		.collect();
	members.sort();
	Ok(members)
}

/// The event IDs of the state a user is shown.
async fn state(test: &TestServices, user: &UserId, room: &RoomId) -> Result<Vec<OwnedEventId>> {
	let request =
		TestServices::request(user, get_state_events::v3::Request { room_id: room.to_owned() });
	Ok(call!(test, get_state_events_route, request)?
		.room_state
		.iter()
		.map(|event| event.get_field("event_id").unwrap().unwrap())
		.collect())
}

async fn can_get_state_event(test: &TestServices, user: &UserId, room: &RoomId) -> bool {
	let request = TestServices::request(
		user,
		get_state_events_for_key::v3::Request::new(
			room.to_owned(),
			StateEventType::RoomJoinRules,
			String::new(),
		),
	);
	call!(test, get_state_events_for_key_route, request).is_ok()
}

#[conduwuit_macros::async_test]
async fn shared_history_ends_when_the_user_leaves() {
	let test = TestServices::new();
	let alice = test.user("alice").await;
	let bob = test.user("bob").await;

	for (sender, end) in [
		(&bob, MembershipState::Leave),
		(&alice, MembershipState::Leave),
		(&alice, MembershipState::Ban),
	] {
		let room = test.room(&alice, JoinRule::Public).await;
		let before = test.message(&alice, &room).await;
		test.membership(&bob, &bob, &room, MembershipState::Join)
			.await;
		let during = test.message(&alice, &room).await;
		let departure = test.membership(sender, &bob, &room, end).await;
		let after = test.message(&alice, &room).await;

		assert!(sees(&test, &bob, &room, &before).await, "shared history predates the join");
		assert!(sees(&test, &bob, &room, &during).await);
		assert!(sees(&test, &bob, &room, &departure).await);
		assert!(!sees(&test, &bob, &room, &after).await, "bob was gone by then");
		assert!(sees(&test, &alice, &room, &after).await);
	}
}

#[conduwuit_macros::async_test]
async fn later_memberships_do_not_extend_access() {
	let test = TestServices::new();
	let alice = test.user("alice").await;
	let bob = test.user("bob").await;
	let carol = test.user("carol").await;

	for later in [MembershipState::Ban, MembershipState::Invite] {
		let room = test.room(&alice, JoinRule::Public).await;
		test.membership(&bob, &bob, &room, MembershipState::Join)
			.await;
		let during = test.message(&alice, &room).await;
		test.membership(&bob, &bob, &room, MembershipState::Leave)
			.await;
		let between = test.message(&alice, &room).await;
		test.membership(&carol, &carol, &room, MembershipState::Join)
			.await;
		test.membership(&alice, &bob, &room, later.clone()).await;
		let after = test.message(&alice, &room).await;

		assert!(sees(&test, &bob, &room, &during).await);
		assert!(!sees(&test, &bob, &room, &between).await, "{later:?} moved the end of access");
		assert!(!sees(&test, &bob, &room, &after).await);

		if later == MembershipState::Ban {
			let expected = vec![alice.to_string(), bob.to_string()];
			assert_eq!(members(&test, &bob, &room, None).await.unwrap(), expected);
			assert_eq!(members(&test, &bob, &room, Some(&during)).await.unwrap(), expected);
			for at in [&between, &after] {
				members(&test, &bob, &room, Some(at))
					.await
					.expect_err("carol joined after bob left");
			}
			assert_eq!(
				members(&test, &alice, &room, Some(&after))
					.await
					.unwrap()
					.len(),
				3
			);
		}
	}
}

#[conduwuit_macros::async_test]
async fn state_is_frozen_when_the_user_leaves() {
	let test = TestServices::new();
	let alice = test.user("alice").await;
	let bob = test.user("bob").await;
	let room = test.room(&alice, JoinRule::Public).await;
	test.membership(&bob, &bob, &room, MembershipState::Join)
		.await;
	let old = test
		.history_visibility(&alice, &room, HistoryVisibility::Joined)
		.await;
	test.membership(&bob, &bob, &room, MembershipState::Leave)
		.await;
	let new = test
		.history_visibility(&alice, &room, HistoryVisibility::Shared)
		.await;
	test.membership(&alice, &bob, &room, MembershipState::Ban)
		.await;

	let state = state(&test, &bob, &room).await.unwrap();
	assert!(state.contains(&old));
	assert!(!state.contains(&new));
	assert!(can_get_state_event(&test, &bob, &room).await);
}

#[conduwuit_macros::async_test]
async fn each_joined_period_counts() {
	let test = TestServices::new();
	let alice = test.user("alice").await;
	let bob = test.user("bob").await;

	for (visibility, sees_gap) in
		[(HistoryVisibility::Shared, true), (HistoryVisibility::Joined, false)]
	{
		let room = test.room(&alice, JoinRule::Public).await;
		test.history_visibility(&alice, &room, visibility).await;
		let mut events = Vec::new();
		for _ in 0..2 {
			events.push((test.message(&alice, &room).await, sees_gap));
			test.membership(&bob, &bob, &room, MembershipState::Join)
				.await;
			events.push((test.message(&alice, &room).await, true));
			test.membership(&bob, &bob, &room, MembershipState::Leave)
				.await;
		}
		events.push((test.message(&alice, &room).await, false));

		for (i, (event, expected)) in events.iter().enumerate() {
			assert_eq!(sees(&test, &bob, &room, event).await, *expected, "event {i}");
		}
	}
}

#[conduwuit_macros::async_test]
async fn visibility_is_that_of_the_time_of_the_event() {
	let test = TestServices::new();
	let alice = test.user("alice").await;
	let bob = test.user("bob").await;
	let outsider = test.user("outsider").await;
	let room = test.room(&alice, JoinRule::Public).await;

	test.history_visibility(&alice, &room, HistoryVisibility::Joined)
		.await;
	let joined = test.message(&alice, &room).await;
	test.history_visibility(&alice, &room, HistoryVisibility::WorldReadable)
		.await;
	let world_readable = test.message(&alice, &room).await;
	test.history_visibility(&alice, &room, HistoryVisibility::Shared)
		.await;
	let shared = test.message(&alice, &room).await;
	test.membership(&bob, &bob, &room, MembershipState::Join)
		.await;
	test.membership(&bob, &bob, &room, MembershipState::Leave)
		.await;
	test.history_visibility(&alice, &room, HistoryVisibility::WorldReadable)
		.await;
	let after = test.message(&alice, &room).await;

	for (event, seen_by_bob, seen_by_outsider) in [
		(&joined, false, false),
		(&world_readable, true, true),
		(&shared, true, false),
		(&after, true, true),
	] {
		assert_eq!(sees(&test, &bob, &room, event).await, seen_by_bob);
		assert_eq!(sees(&test, &outsider, &room, event).await, seen_by_outsider);
	}
}

#[conduwuit_macros::async_test]
async fn declining_an_invite_grants_nothing() {
	let test = TestServices::new();
	let alice = test.user("alice").await;
	let bob = test.user("bob").await;
	let room = test.room(&alice, JoinRule::Invite).await;
	let before = test.message(&alice, &room).await;
	test.membership(&alice, &bob, &room, MembershipState::Invite)
		.await;
	let during = test.message(&alice, &room).await;
	test.membership(&bob, &bob, &room, MembershipState::Leave)
		.await;
	let after = test.message(&alice, &room).await;

	for event in [&before, &during, &after] {
		assert!(!sees(&test, &bob, &room, event).await);
	}
	state(&test, &bob, &room)
		.await
		.expect_err("bob was never in the room");
	members(&test, &bob, &room, None)
		.await
		.expect_err("bob was never in the room");
	assert!(!can_get_state_event(&test, &bob, &room).await);

	// Anyone may read the state of a world-readable room.
	test.history_visibility(&alice, &room, HistoryVisibility::WorldReadable)
		.await;
	state(&test, &bob, &room).await.unwrap();
	members(&test, &bob, &room, None).await.unwrap();
}

#[conduwuit_macros::async_test]
async fn unknown_history_is_only_shown_to_members() {
	let test = TestServices::new();
	let alice = test.user("alice").await;
	let bob = test.user("bob").await;
	let outsider = test.user("outsider").await;
	let room = test.room(&alice, JoinRule::Public).await;
	test.membership(&bob, &bob, &room, MembershipState::Join)
		.await;
	let message = test.message(&alice, &room).await;
	test.membership(&bob, &bob, &room, MembershipState::Leave)
		.await;

	// The same message again, without the state it was sent in.
	let timeline = &test.services.rooms.timeline;
	let unknown = slipstream::event_id!("$unknown").to_owned();
	let json = timeline.get_pdu(&message).unwrap().to_canonical_object();
	timeline.add_pdu_outlier(&unknown, &json, Some(&room)).await;

	for visibility in [HistoryVisibility::Shared, HistoryVisibility::WorldReadable] {
		test.history_visibility(&alice, &room, visibility).await;
		assert!(!sees(&test, &bob, &room, &unknown).await);
		assert!(!sees(&test, &outsider, &room, &unknown).await);
	}

	test.membership(&bob, &bob, &room, MembershipState::Join)
		.await;
	assert!(sees(&test, &bob, &room, &unknown).await);
}

#[conduwuit_macros::async_test]
async fn losing_a_membership_to_a_state_reset_grants_nothing() {
	let test = TestServices::new();
	let alice = test.user("alice").await;
	let bob = test.user("bob").await;
	let room = test.room(&alice, JoinRule::Public).await;
	let before = test.message(&alice, &room).await;
	test.membership(&bob, &bob, &room, MembershipState::Join)
		.await;
	test.membership(&bob, &bob, &room, MembershipState::Leave)
		.await;
	let after = test.message(&alice, &room).await;

	let rooms = &test.services.rooms;
	let root = rooms
		.state_accessor
		.pdu_roothandle_after_event(&before)
		.await
		.unwrap();
	rooms
		.state
		.set_event_roothandle(&room, &after, &root)
		.await
		.unwrap();

	assert!(sees(&test, &bob, &room, &before).await);
	assert!(!sees(&test, &bob, &room, &after).await);
}

#[conduwuit_macros::async_test]
async fn current_state_is_for_current_members() {
	// The bypass is only meant for users who have joined the room.
	for config in ["", "allow_local_users_to_bypass_history_visibility = true"] {
		let test = TestServices::with_config(config);
		let alice = test.user("alice").await;
		let bob = test.user("bob").await;
		let outsider = test.user("outsider").await;
		let room = test.room(&alice, JoinRule::Public).await;
		test.membership(&bob, &bob, &room, MembershipState::Join)
			.await;
		test.membership(&bob, &bob, &room, MembershipState::Leave)
			.await;

		let state_accessor = &test.services.rooms.state_accessor;
		for (visibility, expected) in [
			(HistoryVisibility::Shared, false),
			(HistoryVisibility::Invited, false),
			(HistoryVisibility::Joined, false),
			(HistoryVisibility::WorldReadable, true),
		] {
			test.history_visibility(&alice, &room, visibility).await;
			assert!(
				state_accessor
					.user_can_see_state_events(&alice, &room)
					.await
			);
			for user in [&bob, &outsider] {
				assert_eq!(state_accessor.user_can_see_state_events(user, &room).await, expected);
			}
		}
	}
}
