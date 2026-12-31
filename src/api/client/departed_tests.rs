//! What users can still read of a room after they are no longer in it.

use std::{collections::HashMap, sync::atomic::Ordering};

use conduwuit::{Event, Result, matrix::pdu::PduBuilder};
use futures::TryStreamExt;
use rezzy::hamt::RootHandle;
use slipstream::{
	EventId, OwnedEventId, RoomId, UserId,
	api::{
		Direction,
		client::{
			membership::get_member_events,
			relations::get_relating_events,
			room::get_room_event,
			state::{get_state_events, get_state_events_for_key},
		},
	},
	events::{
		AnyTimelineEvent, StateEventType,
		room::{
			history_visibility::HistoryVisibility, join_rules::JoinRule, member::MembershipState,
		},
	},
	json::Value,
	sswire::Raw,
};

use crate::{
	client::{
		get_member_events_route, get_relating_events_route, get_room_event_route,
		get_state_events_for_key_route, get_state_events_route, test_utils::TestServices,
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
async fn joined_periods_need_no_further_proof() {
	let test = TestServices::new();
	let alice = test.user("alice").await;
	let bob = test.user("bob").await;
	let room = test.room(&alice, JoinRule::Public).await;
	let before = test.message(&alice, &room).await;
	test.membership(&bob, &bob, &room, MembershipState::Join)
		.await;
	let during = test.message(&alice, &room).await;
	let leave = test
		.membership(&bob, &bob, &room, MembershipState::Leave)
		.await;
	let after = test.message(&alice, &room).await;

	// A leave which does not lead back to the join.
	let rooms = &test.services.rooms;
	let mut leave = rooms.timeline.get_pdu(&leave).unwrap();
	leave.auth_events = Vec::new();
	rooms
		.state_cache
		.mark_as_left(&bob, &room, Some(leave))
		.await;

	assert!(sees(&test, &bob, &room, &during).await);
	assert!(!sees(&test, &bob, &room, &before).await);
	assert!(!sees(&test, &bob, &room, &after).await);
}

#[conduwuit_macros::async_test]
async fn leaving_without_an_event_grants_nothing() {
	let test = TestServices::new();
	let alice = test.user("alice").await;
	let bob = test.user("bob").await;
	let room = test.room(&alice, JoinRule::Public).await;

	test.membership(&bob, &bob, &room, MembershipState::Join)
		.await;
	let first = test.message(&alice, &room).await;
	test.membership(&bob, &bob, &room, MembershipState::Leave)
		.await;
	test.membership(&bob, &bob, &room, MembershipState::Join)
		.await;
	test.services
		.rooms
		.state_cache
		.mark_as_left(&bob, &room, None)
		.await;
	let after = test.message(&alice, &room).await;

	assert!(sees(&test, &bob, &room, &first).await);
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

async fn get_event(
	test: &TestServices,
	user: &UserId,
	room: &RoomId,
	event: &EventId,
) -> Raw<AnyTimelineEvent> {
	let request = TestServices::request(
		user,
		get_room_event::v3::Request::new(room.to_owned(), event.to_owned()),
	);
	call!(test, get_room_event_route, request)
		.expect("the event is visible")
		.event
}

/// The summary of a thread, as served with its root.
async fn thread_summary(
	test: &TestServices,
	user: &UserId,
	room: &RoomId,
	root: &EventId,
) -> Option<Value> {
	get_event(test, user, room, root)
		.await
		.get_field::<Value>("unsigned")
		.unwrap()?
		.get("m.relations")?
		.get("m.thread")
		.cloned()
}

fn reply_to(root: &EventId, body: &str) -> String {
	format!(
		r#"{{"msgtype":"m.text","body":"{body}","m.relates_to":{{"rel_type":"m.thread","event_id":"{root}"}}}}"#
	)
}

#[conduwuit_macros::async_test]
async fn thread_summaries_follow_the_reply() {
	let test = TestServices::new();
	let alice = test.user("alice").await;
	let bob = test.user("bob").await;
	let room = test.room(&alice, JoinRule::Public).await;
	test.membership(&bob, &bob, &room, MembershipState::Join)
		.await;
	let root = test.message(&alice, &room).await;
	let early = test
		.message_with(&alice, &room, &reply_to(&root, "early words"))
		.await;
	let latest = |summary: &Value| {
		let event = summary.get("latest_event").unwrap();
		event
			.get("event_id")
			.and_then(|id| id.as_str())
			.unwrap()
			.to_owned()
	};

	let count = |summary: &Value| summary.get("count").and_then(Value::as_i64).unwrap();

	for user in [&alice, &bob] {
		let summary = thread_summary(&test, user, &room, &root).await.unwrap();
		assert_eq!(latest(&summary), early.as_str());
		assert!(slipstream::codec::to_string(&summary).contains("early words"));
	}

	// Bob is gone when the next reply is sent.
	test.membership(&bob, &bob, &room, MembershipState::Leave)
		.await;
	let late = test
		.message_with(&alice, &room, &reply_to(&root, "late words"))
		.await;
	assert_eq!(
		latest(&thread_summary(&test, &alice, &room, &root).await.unwrap()),
		late.as_str()
	);
	let summary = thread_summary(&test, &bob, &room, &root).await.unwrap();
	assert_eq!(latest(&summary), early.as_str(), "bob was sent a reply from after he left");
	assert_eq!(count(&summary), 1);

	// A redacted reply is no longer part of the thread, but remains as an event.
	test.redact(&alice, &room, &late).await;
	for user in [&alice, &bob] {
		let summary = thread_summary(&test, user, &room, &root).await.unwrap();
		assert_eq!(latest(&summary), early.as_str());
		assert_eq!(count(&summary), 1);
	}
	let skeleton = get_event(&test, &alice, &room, &late).await;
	assert!(!skeleton.get().contains("late words"));
	assert!(skeleton.get().contains("redacted_because"));

	// Redacting the root does not take the replies with it.
	test.redact(&alice, &room, &root).await;
	let summary = thread_summary(&test, &alice, &room, &root).await.unwrap();
	assert_eq!(latest(&summary), early.as_str());

	test.redact(&alice, &room, &early).await;
	assert!(thread_summary(&test, &alice, &room, &root).await.is_none());
	let stored = test.services.rooms.timeline.get_pdu_json(&root).unwrap();
	assert!(!slipstream::codec::to_string(&stored).contains("words"));
}

#[conduwuit_macros::async_test]
async fn stale_thread_summaries_are_not_served() {
	let test = TestServices::new();
	let alice = test.user("alice").await;
	let room = test.room(&alice, JoinRule::Public).await;
	let root = test.message(&alice, &room).await;
	let kept = test
		.message_with(&alice, &room, &reply_to(&root, "kept words"))
		.await;
	let redacted = test
		.message_with(&alice, &room, &reply_to(&root, "redacted words"))
		.await;

	// A summary from before redactions were taken out of them.
	let timeline = &test.services.rooms.timeline;
	let stale = timeline.get_pdu_json(&root).unwrap();
	assert!(slipstream::codec::to_string(&stale).contains("redacted words"));
	test.redact(&alice, &room, &redacted).await;
	let root_id = timeline.get_pdu_id(&root).await.unwrap();
	timeline.replace_pdu(&root_id, &stale, &root).await.unwrap();

	let summary = thread_summary(&test, &alice, &room, &root).await.unwrap();
	assert!(!slipstream::codec::to_string(&summary).contains("redacted words"));
	assert_eq!(summary.get("count").and_then(Value::as_i64), Some(1));
	assert!(slipstream::codec::to_string(&summary).contains(kept.as_str()));

	let threads = &test.services.rooms.threads;
	assert_eq!(threads.recount_replies().await.unwrap(), 1);
	let stored = timeline.get_pdu_json(&root).unwrap();
	assert!(!slipstream::codec::to_string(&stored).contains("redacted words"));
	assert!(slipstream::codec::to_string(&stored).contains("kept words"));
	assert_eq!(threads.recount_replies().await.unwrap(), 0);

	// Summaries are for clients, and other servers have their own.
	let federated = test
		.services
		.sending
		.convert_to_outgoing_federation_event(stale)
		.await;
	assert!(!federated.get().contains("words"));
}

#[conduwuit_macros::async_test]
async fn state_does_not_include_threads() {
	let test = TestServices::new();
	let alice = test.user("alice").await;
	let bob = test.user("bob").await;
	let room = test.room(&alice, JoinRule::Public).await;
	let root = test
		.membership(&bob, &bob, &room, MembershipState::Join)
		.await;
	test.membership(&bob, &bob, &room, MembershipState::Leave)
		.await;
	let visibility = test
		.history_visibility(&alice, &room, HistoryVisibility::Joined)
		.await;
	for root in [&root, &visibility] {
		test.message_with(&alice, &room, &reply_to(root, "secret words"))
			.await;
		let stored = test.services.rooms.timeline.get_pdu_json(root).unwrap();
		assert!(slipstream::codec::to_string(&stored).contains("secret words"));
	}

	let request =
		TestServices::request(&alice, get_state_events::v3::Request { room_id: room.clone() });
	let state = call!(test, get_state_events_route, request)
		.unwrap()
		.room_state;
	assert!(
		state
			.iter()
			.any(|event| event.get().contains(visibility.as_str()))
	);
	assert!(
		state
			.iter()
			.all(|event| !event.get().contains("secret words"))
	);

	let request = TestServices::request(&alice, get_state_events_for_key::v3::Request {
		format: Some("event".to_owned()),
		..get_state_events_for_key::v3::Request::new(
			room.clone(),
			StateEventType::RoomHistoryVisibility,
			String::new(),
		)
	});
	let event = call!(test, get_state_events_for_key_route, request)
		.unwrap()
		.event
		.unwrap();
	assert_eq!(event.get("event_id").and_then(|id| id.as_str()), Some(visibility.as_str()));
	assert!(!slipstream::codec::to_string(&event).contains("secret words"));

	let (services, _guard) = conduwuit_service::state::create(test.services.clone());
	let pdu = test.services.rooms.timeline.get_pdu(&root).unwrap();
	let event = crate::msc2836::to_raw_json_with_children(&services, &pdu).await;
	assert!(!event.get().contains("secret words"));

	// Bob may still see his own join, though not what was said about it later.
	let event = get_event(&test, &bob, &room, &root).await;
	assert!(!event.get().contains("secret words"));
}

#[conduwuit_macros::async_test]
async fn redacted_events_are_not_related() {
	let test = TestServices::new();
	let alice = test.user("alice").await;
	let room = test.room(&alice, JoinRule::Public).await;
	let root = test.message(&alice, &room).await;
	let kept = test
		.message_with(&alice, &room, &reply_to(&root, "kept words"))
		.await;
	let redacted = test
		.message_with(&alice, &room, &reply_to(&root, "redacted words"))
		.await;

	let related = async || {
		let request = TestServices::request(&alice, get_relating_events::v1::Request {
			room_id: room.clone(),
			event_id: root.clone(),
			from: None,
			to: None,
			limit: None,
			recurse: false,
			dir: Direction::Backward,
		});
		call!(test, get_relating_events_route, request)
			.unwrap()
			.chunk
			.iter()
			.map(|event| {
				event
					.get_field::<OwnedEventId>("event_id")
					.unwrap()
					.unwrap()
			})
			.collect::<Vec<_>>()
	};

	assert_eq!(related().await, [redacted.clone(), kept.clone()]);
	test.redact(&alice, &room, &redacted).await;
	assert_eq!(related().await, [kept]);
}

#[conduwuit_macros::async_test]
async fn threads_of_backfilled_events_survive_redactions() {
	let test = TestServices::new();
	let alice = test.user("alice").await;
	let room = test.room(&alice, JoinRule::Public).await;
	let root = test.backfilled_message(&alice, &room).await;
	let first = test
		.message_with(&alice, &room, &reply_to(&root, "first words"))
		.await;
	let second = test
		.message_with(&alice, &room, &reply_to(&root, "second words"))
		.await;
	let summary = async || thread_summary(&test, &alice, &room, &root).await;
	let is_second = |summary: Option<Value>, count| {
		let summary = summary.expect("the thread has replies left");
		assert!(slipstream::codec::to_string(&summary).contains(second.as_str()));
		assert_eq!(summary.get("count").and_then(Value::as_i64), Some(count));
	};
	is_second(summary().await, 2);

	test.redact(&alice, &room, &first).await;
	is_second(summary().await, 1);
	test.redact(&alice, &room, &root).await;
	is_second(summary().await, 1);

	test.redact(&alice, &room, &second).await;
	assert!(summary().await.is_none());
	let stored = test.services.rooms.timeline.get_pdu_json(&root).unwrap();
	assert!(!slipstream::codec::to_string(&stored).contains("words"));
}

#[conduwuit_macros::async_test]
async fn members_do_not_see_unknown_history_from_before_they_joined() {
	let test = TestServices::new();
	let alice = test.user("alice").await;
	let bob = test.user("bob").await;
	let carol = test.user("carol").await;

	for (then, now, seen_by_bob) in [
		(HistoryVisibility::Joined, HistoryVisibility::Joined, false),
		(HistoryVisibility::Joined, HistoryVisibility::Shared, false),
		(HistoryVisibility::Joined, HistoryVisibility::WorldReadable, false),
		(HistoryVisibility::Invited, HistoryVisibility::Shared, false),
		(HistoryVisibility::Shared, HistoryVisibility::Shared, true),
	] {
		let room = test.room(&alice, JoinRule::Public).await;
		test.history_visibility(&alice, &room, then.clone()).await;
		test.membership(&carol, &carol, &room, MembershipState::Join)
			.await;
		let [promoted, outlier] = [
			test.outlier(&alice, &room, TestServices::text("promoted"))
				.await,
			test.outlier(&alice, &room, TestServices::text("outlier"))
				.await,
		];
		if now != then {
			test.history_visibility(&alice, &room, now.clone()).await;
		}
		// Carol was in the room all along, though this is not the join she came with.
		for user in [&carol, &bob] {
			test.membership(user, user, &room, MembershipState::Join)
				.await;
		}
		test.promote(&room, &promoted).await;

		let case = format!("{then:?}, now {now:?}");
		assert_eq!(sees(&test, &bob, &room, &promoted).await, seen_by_bob, "{case}");
		assert!(sees(&test, &carol, &room, &promoted).await, "{case}");
		assert!(!sees(&test, &bob, &room, &outlier).await, "no state at all: {case}");
		assert!(sees(&test, &carol, &room, &outlier).await, "{case}");
	}
}

#[conduwuit_macros::async_test]
async fn members_do_not_see_unknown_history_from_while_they_were_gone() {
	let test = TestServices::new();
	let alice = test.user("alice").await;
	let bob = test.user("bob").await;
	let room = test.room(&alice, JoinRule::Public).await;
	test.history_visibility(&alice, &room, HistoryVisibility::Joined)
		.await;

	let mut events = Vec::new();
	for _ in 0..2 {
		events.push((
			test.outlier(&alice, &room, TestServices::text("gone"))
				.await,
			false,
		));
		test.membership(&bob, &bob, &room, MembershipState::Join)
			.await;
		events.push((
			test.outlier(&alice, &room, TestServices::text("there"))
				.await,
			true,
		));
		test.message(&alice, &room).await;
		// There is no telling whether he left before or after an event on the same level.
		events.push((
			test.outlier(&alice, &room, TestServices::text("there"))
				.await,
			false,
		));
		test.membership(&bob, &bob, &room, MembershipState::Leave)
			.await;
	}
	events.push((
		test.outlier(&alice, &room, TestServices::text("gone"))
			.await,
		false,
	));
	test.history_visibility(&alice, &room, HistoryVisibility::Shared)
		.await;
	test.membership(&bob, &bob, &room, MembershipState::Join)
		.await;

	let denied = || {
		test.services
			.server
			.metrics
			.history_visibility_unknown
			.load(Ordering::Relaxed)
	};
	for promoted in [false, true] {
		for (i, (event, expected)) in events.iter().enumerate() {
			if promoted {
				test.promote(&room, event).await;
			}
			let before = denied();
			assert_eq!(sees(&test, &bob, &room, event).await, *expected, "event {i} {promoted}");
			assert_eq!(
				denied().saturating_sub(before),
				u64::from(!expected),
				"event {i} {promoted}"
			);
		}
	}

	// Being denied for a known reason is not a gap in what the server knows.
	let before = denied();
	let known = test.room(&alice, JoinRule::Public).await;
	test.history_visibility(&alice, &known, HistoryVisibility::Joined)
		.await;
	let message = test.message(&alice, &known).await;
	test.membership(&bob, &bob, &known, MembershipState::Join)
		.await;
	assert!(!sees(&test, &bob, &known, &message).await);
	assert_eq!(denied(), before);
}

#[conduwuit_macros::async_test]
async fn incomplete_state_does_not_mean_shared_history() {
	let test = TestServices::new();
	let alice = test.user("alice").await;
	let bob = test.user("bob").await;
	let room = test.room(&alice, JoinRule::Public).await;
	let message = test.message(&alice, &room).await;
	test.membership(&bob, &bob, &room, MembershipState::Join)
		.await;
	assert!(sees(&test, &bob, &room, &message).await);

	let rooms = &test.services.rooms;
	let (root, nodes) = rooms
		.event_handler
		.state_map_to_root_handle(&room, &HashMap::new())
		.await
		.unwrap();
	rooms
		.state
		.set_event_roothandle_with_nodes(&room, &message, &root, &nodes)
		.await
		.unwrap();
	assert!(!sees(&test, &bob, &room, &message).await);
}

/// Makes one event take the place of another in the current state of a room.
async fn replace_state(
	test: &TestServices,
	room: &RoomId,
	replaced: &EventId,
	event_id: &OwnedEventId,
) -> RootHandle {
	let rooms = &test.services.rooms;
	let root = rooms.state.get_room_state_hamt(room).await.unwrap();
	let mut state: HashMap<_, _> = rooms
		.state_accessor
		.state_full_ids_hamt(room, &root)
		.try_collect()
		.await
		.unwrap();
	for event in state.values_mut().filter(|event| **event == *replaced) {
		*event = event_id.clone();
	}
	let (root, nodes) = rooms
		.event_handler
		.state_map_to_root_handle(room, &state)
		.await
		.unwrap();
	rooms
		.state
		.set_room_state_hamt_with_nodes(room, &root, &nodes)
		.await
		.unwrap();
	root
}

/// One event of the greatest depth must not be the last one of the room.
#[conduwuit_macros::async_test]
async fn rooms_go_on_at_the_greatest_depth() {
	let test = TestServices::new();
	let alice = test.user("alice").await;
	let room = test.room(&alice, JoinRule::Public).await;
	test.reach_greatest_depth(&alice, &room).await;

	for _ in 0..2 {
		let message = test.message(&alice, &room).await;
		let message = test.services.rooms.timeline.get_pdu(&message).unwrap();
		assert_eq!(message.depth, 9_007_199_254_740_991);
	}
}

/// Depths stop growing at some point, and then no longer tell what came first.
#[conduwuit_macros::async_test]
async fn the_greatest_depth_proves_nothing() {
	let test = TestServices::new();
	let alice = test.user("alice").await;
	let bob = test.user("bob").await;
	let room = test.room(&alice, JoinRule::Public).await;
	test.history_visibility(&alice, &room, HistoryVisibility::Joined)
		.await;
	test.reach_greatest_depth(&alice, &room).await;
	let before = test
		.outlier(&alice, &room, TestServices::text("before"))
		.await;
	let join = test
		.membership(&bob, &bob, &room, MembershipState::Join)
		.await;
	let after = test.message(&alice, &room).await;
	test.promote(&room, &before).await;

	for event in [&before, &join, &after] {
		let event = test.services.rooms.timeline.get_pdu(event).unwrap();
		assert_eq!(event.depth, 9_007_199_254_740_991);
	}
	assert!(!sees(&test, &bob, &room, &before).await);
	assert!(sees(&test, &bob, &room, &after).await);
}

/// Joining a room elsewhere starts with its state, which is mostly older than
/// its history visibility.
#[conduwuit_macros::async_test]
async fn members_see_the_state_a_room_began_with() {
	let test = TestServices::new();
	let alice = test.user("alice").await;
	let bob = test.user("bob").await;
	let room = test.room(&alice, JoinRule::Public).await;
	let rooms = &test.services.rooms;

	// These follow on an event which the server does not have.
	let join_rules = rooms
		.state_accessor
		.room_state_get(&room, &StateEventType::RoomJoinRules, "")
		.await
		.unwrap();
	let mut json = join_rules.to_canonical_object();
	json.insert(
		"prev_events".to_owned(),
		Value::Array(vec![Value::String("$missing".to_owned())]),
	);
	let [current, replaced] =
		[slipstream::event_id!("$current"), slipstream::event_id!("$replaced")];
	for event in [&current, &replaced] {
		rooms
			.timeline
			.add_pdu_outlier(event, &json, Some(&room))
			.await;
	}

	test.history_visibility(&alice, &room, HistoryVisibility::Shared)
		.await;
	test.membership(&bob, &bob, &room, MembershipState::Join)
		.await;
	let root = replace_state(&test, &room, &join_rules.event_id, &current).await;

	for event in [&current, &replaced] {
		rooms
			.state
			.set_event_roothandle(&room, event, &root)
			.await
			.unwrap();
		assert_eq!(sees(&test, &bob, &room, event).await, *event == current, "{event}");
	}
}

#[conduwuit_macros::async_test]
async fn missing_memberships_may_still_arrive() {
	let test = TestServices::new();
	let alice = test.user("alice").await;
	let bob = test.user("bob").await;
	let room = test.room(&alice, JoinRule::Public).await;
	let rooms = &test.services.rooms;
	let invite = test
		.membership(&alice, &bob, &room, MembershipState::Invite)
		.await;

	let [joined, left] = [slipstream::event_id!("$joined"), slipstream::event_id!("$left")];
	let mut json = rooms
		.timeline
		.get_pdu(&invite)
		.unwrap()
		.to_canonical_object();
	let mut membership = |membership: &str, after: &str| {
		json.insert(
			"content".to_owned(),
			slipstream::codec::from_str(&format!(r#"{{"membership":"{membership}"}}"#)).unwrap(),
		);
		json.insert(
			"auth_events".to_owned(),
			Value::Array(vec![Value::String(after.to_owned())]),
		);
		json.clone()
	};
	let leave = membership("leave", joined.as_str());
	let join = membership("join", invite.as_str());

	rooms
		.timeline
		.add_pdu_outlier(&left, &leave, Some(&room))
		.await;
	replace_state(&test, &room, &invite, &left).await;
	assert!(
		rooms
			.state_accessor
			.last_departure(&bob, &room)
			.await
			.is_none()
	);

	rooms
		.timeline
		.add_pdu_outlier(&joined, &join, Some(&room))
		.await;
	let departure = rooms
		.state_accessor
		.last_departure(&bob, &room)
		.await
		.expect("it is known what bob left");
	assert_eq!((departure.joined.event_id, departure.departed.event_id), (joined, left));
}

#[conduwuit_macros::async_test]
async fn replies_are_recounted() {
	let test = TestServices::new();
	let alice = test.user("alice").await;
	let room = test.room(&alice, JoinRule::Public).await;
	let rooms = &test.services.rooms;
	let stored = async |root: &EventId, summary: Option<&str>| {
		let mut json = rooms.timeline.get_pdu_json(root).unwrap();
		if let Some(summary) = summary {
			json.insert("unsigned".to_owned(), slipstream::codec::from_str(summary).unwrap());
			let root_id = rooms.timeline.get_pdu_id(root).await.unwrap();
			rooms
				.timeline
				.replace_pdu(&root_id, &json, root)
				.await
				.unwrap();
		}
		slipstream::codec::to_string(&json["unsigned"])
	};

	// The first reply was redacted while that did not change the count.
	let root = test.message(&alice, &room).await;
	let mut replies = Vec::new();
	for body in ["first", "second", "third"] {
		replies.push(
			test.message_with(&alice, &room, &reply_to(&root, body))
				.await,
		);
	}
	let stale = stored(&root, None).await;
	assert!(stale.contains(r#""count":3"#));
	test.redact(&alice, &room, &replies[0]).await;
	stored(&root, Some(&stale)).await;

	// It is not recorded that the latest reply to this one is a reply to it, so there
	// may be others.
	let unrecorded = test.message(&alice, &room).await;
	test.message_with(&alice, &room, &reply_to(&unrecorded, "recorded"))
		.await;
	let reply = test
		.outlier(&alice, &room, PduBuilder {
			content: Raw::from_json_string(reply_to(&unrecorded, "reply")).unwrap(),
			..TestServices::text("")
		})
		.await;
	let unrecorded_summary =
		stored(&unrecorded, Some(&stale.replace(replies[2].as_str(), reply.as_str()))).await;

	let backfilled = test.backfilled_message(&alice, &room).await;
	test.message_with(&alice, &room, &reply_to(&backfilled, "reply"))
		.await;
	let backfilled_summary = stored(&backfilled, None).await;

	assert_eq!(rooms.threads.recount_replies().await.unwrap(), 1);
	let corrected = stored(&root, None).await;
	assert!(corrected.contains(r#""count":2"#) && corrected.contains(replies[2].as_str()));
	assert_eq!(stored(&unrecorded, None).await, unrecorded_summary);
	assert_eq!(stored(&backfilled, None).await, backfilled_summary);
	assert_eq!(rooms.threads.recount_replies().await.unwrap(), 0);
}
