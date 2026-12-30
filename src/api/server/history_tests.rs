//! What other servers can add to the history of a room.

use conduwuit::matrix::pdu::PduBuilder;
use slipstream::{
	CanonicalJsonObject, CanonicalJsonValue, EventId, OwnedEventId, RoomId, UserId,
	events::{
		StateEventType, TimelineEventType,
		room::{
			history_visibility::HistoryVisibility,
			join_rules::JoinRule,
			member::{MembershipState, RoomMemberEventContent},
		},
	},
	sswire::Raw,
};

use crate::client::test_utils::{RemoteServer, TestServices};

pub(super) fn joins(user: &UserId) -> PduBuilder {
	PduBuilder::state(user.to_string(), &RoomMemberEventContent::new(MembershipState::Join))
}

pub(super) async fn join(
	test: &TestServices,
	server: &RemoteServer,
	user: &UserId,
	room: &RoomId,
) {
	test.receive_from(server, user, room, joins(user)).await;
}

/// The state event that a room has now.
async fn current(test: &TestServices, room: &RoomId, kind: StateEventType) -> OwnedEventId {
	test.services
		.rooms
		.state_accessor
		.room_state_get_id(room, &kind, "")
		.await
		.unwrap()
}

fn levels(content: &str) -> PduBuilder {
	PduBuilder {
		event_type: TimelineEventType::RoomPowerLevels,
		content: Raw::from_json_string(content.to_owned()).unwrap(),
		state_key: Some(String::new().into()),
		..Default::default()
	}
}

/// Which ways there are for an event of another server to become part of a room.
#[derive(Clone, Copy, Debug)]
enum Arrival {
	Sent,
	Backfilled,
	Fetched,
}

/// Has a room take in an event that another server made up, and tells whether it
/// is now part of the timeline.
async fn takes_in(
	test: &TestServices,
	server: &RemoteServer,
	room: &RoomId,
	made_up: CanonicalJsonObject,
	arrival: Arrival,
) -> (OwnedEventId, bool) {
	let (event_id, json) = test.sign_as(server, room, made_up).await;
	let rooms = &test.services.rooms;
	let version = rooms.state.get_room_version(room).await.unwrap();
	let (_, _, value) = rooms.event_handler.parse_incoming_pdu(&json).await.unwrap();
	let received = match arrival {
		| Arrival::Backfilled => rooms.timeline.backfill_pdu(&server.name, json, None).await,
		| Arrival::Sent | Arrival::Fetched => rooms
			.event_handler
			.handle_incoming_pdu(
				&server.name,
				room,
				&event_id,
				value,
				matches!(arrival, Arrival::Sent),
				&version,
			)
			.await
			.map(|_| ()),
	};
	if matches!(arrival, Arrival::Fetched) && received.is_ok() {
		let _ = rooms.timeline.get_remote_pdu(room, &event_id).await;
	}
	let taken = rooms.timeline.get_pdu_id(&event_id).await.is_ok();
	(event_id, taken)
}

/// Rewrites an event to follow on others, and to be allowed by others.
fn cites(event: &mut CanonicalJsonObject, key: &str, events: &[&EventId]) {
	let events = events
		.iter()
		.map(|id| CanonicalJsonValue::from(id.as_str()))
		.collect();
	event.insert(key.to_owned(), CanonicalJsonValue::Array(events));
}

/// A branch which was kept hidden is worth no more than what its events were
/// allowed to do at that point of the room.
#[conduwuit_macros::async_test]
async fn banned_users_cannot_make_up_history() {
	let mut taken = Vec::new();
	for arrival in [Arrival::Sent, Arrival::Backfilled, Arrival::Fetched] {
		let test = TestServices::new();
		let remote = test.remote_server("remote.conduwuit.local").await;
		let alice = test.user("alice").await;
		let bob = remote.user("bob");
		let room = test.room(&alice, JoinRule::Public).await;
		join(&test, &remote, &bob, &room).await;

		let mut forged = test.draft(&bob, &room, TestServices::text("forged")).await;
		test.membership(&alice, &bob, &room, MembershipState::Ban)
			.await;
		let latest = test
			.draft(&alice, &room, TestServices::text("latest"))
			.await;
		// It follows on the ban, but refers to the join from before.
		for key in ["prev_events", "depth"] {
			forged.insert(key.to_owned(), latest[key].clone());
		}

		if takes_in(&test, &remote, &room, forged, arrival).await.1 {
			taken.push(arrival);
		}
	}
	assert!(taken.is_empty(), "{taken:?}");
}

/// Without a mention of the power levels, an event which sets them looks like the
/// first one of the room, which anyone may send.
#[conduwuit_macros::async_test]
async fn users_cannot_promote_themselves_in_hidden_history() {
	let mut gains = Vec::new();
	for arrival in [Arrival::Sent, Arrival::Backfilled, Arrival::Fetched] {
		let test = TestServices::new();
		let remote = test.remote_server("remote.conduwuit.local").await;
		let alice = test.user("alice").await;
		let bob = remote.user("bob");
		let room = test.room(&alice, JoinRule::Public).await;
		test.history_visibility(&alice, &room, HistoryVisibility::Joined)
			.await;
		join(&test, &remote, &bob, &room).await;
		test.message(&alice, &room).await;

		let state = &test.services.rooms.state_accessor;
		let create = state
			.room_state_get_id(&room, &StateEventType::RoomCreate, "")
			.await
			.unwrap();
		let joined = state
			.room_state_get_id(&room, &StateEventType::RoomMember, bob.as_str())
			.await
			.unwrap();
		let levels = state
			.room_state_get_id(&room, &StateEventType::RoomPowerLevels, "")
			.await
			.unwrap();

		let mut coup = test.draft(&bob, &room, TestServices::text("")).await;
		coup.insert("type".to_owned(), "m.room.power_levels".into());
		coup.insert("state_key".to_owned(), "".into());
		coup.insert(
			"content".to_owned(),
			slipstream::codec::from_str(&format!(r#"{{"users":{{"{bob}":100}}}}"#)).unwrap(),
		);
		cites(&mut coup, "auth_events", &[&create, &joined]);
		let (coup, taken) = takes_in(&test, &remote, &room, coup, arrival).await;
		if taken {
			gains.push((arrival, "is in the history"));
		}

		// Anyone may send a message, which makes the hidden branch part of the room.
		let mut message = test
			.draft(&bob, &room, TestServices::text("innocent"))
			.await;
		cites(&mut message, "prev_events", &[&coup]);
		let (message, _) = takes_in(&test, &remote, &room, message, Arrival::Sent).await;
		if levels
			!= state
				.room_state_get_id(&room, &StateEventType::RoomPowerLevels, "")
				.await
				.unwrap()
		{
			gains.push((arrival, "sets the power levels of the room"));
		}

		let mut kick = test.draft(&bob, &room, TestServices::text("")).await;
		kick.insert("type".to_owned(), "m.room.member".into());
		kick.insert("state_key".to_owned(), alice.as_str().into());
		kick.insert(
			"content".to_owned(),
			slipstream::codec::from_str(r#"{"membership":"ban"}"#).unwrap(),
		);
		let alice_joined = state
			.room_state_get_id(&room, &StateEventType::RoomMember, alice.as_str())
			.await
			.unwrap();
		cites(&mut kick, "prev_events", &[&message]);
		cites(&mut kick, "auth_events", &[&create, &coup, &joined, &alice_joined]);
		takes_in(&test, &remote, &room, kick, Arrival::Sent).await;
		if !test.is_joined(&alice, &room).await {
			gains.push((arrival, "lets them ban the admin"));
		}
	}
	assert!(gains.is_empty(), "{gains:?}");
}

/// Events which someone did have the power to send may turn up late. There is no
/// telling those from ones that were held back, but all they do is to complete the
/// history.
#[conduwuit_macros::async_test]
async fn withheld_events_do_not_change_the_room() {
	for arrival in [Arrival::Backfilled, Arrival::Fetched] {
		let test = TestServices::new();
		let remote = test.remote_server("remote.conduwuit.local").await;
		let alice = test.user("alice").await;
		let (bob, carol) = (remote.user("bob"), remote.user("carol"));
		let room = test.room(&alice, JoinRule::Public).await;
		join(&test, &remote, &bob, &room).await;
		join(&test, &remote, &carol, &room).await;
		let set = |bob_level: i64| {
			levels(&format!(r#"{{"users":{{"{alice}":100,"{bob}":{bob_level}}}}}"#))
		};
		test.append(&alice, &room, set(50)).await;
		let held_back = test.draft(&bob, &room, TestServices::topic("bob's")).await;
		test.append(&alice, &room, set(0)).await;
		let topic = test
			.append(&alice, &room, TestServices::topic("alice's"))
			.await;

		let (held_back, taken) = takes_in(&test, &remote, &room, held_back, arrival).await;
		assert!(taken, "{arrival:?}");
		assert_eq!(current(&test, &room, StateEventType::RoomTopic).await, topic, "{arrival:?}");

		// It has the state of its time, and not that of today.
		let state = &test.services.rooms.state_accessor;
		let root = state.pdu_roothandle_after_event(&held_back).await.unwrap();
		let topic_then = state
			.state_get_id_hamt(&room, &root, &StateEventType::RoomTopic, "")
			.await
			.unwrap();
		assert_eq!(topic_then, held_back, "{arrival:?}");

		// Someone else follows up on it, which makes it part of the room.
		let mut message = test.draft(&carol, &room, TestServices::text("hi")).await;
		cites(&mut message, "prev_events", &[&held_back]);
		let (_, taken) = takes_in(&test, &remote, &room, message, Arrival::Sent).await;
		assert!(taken, "{arrival:?}");
		assert_eq!(current(&test, &room, StateEventType::RoomTopic).await, topic, "{arrival:?}");
	}
}

/// A message which was not allowed anymore when it arrived does not get in by being
/// presented as history afterwards.
#[conduwuit_macros::async_test]
async fn late_messages_of_banned_users_stay_hidden() {
	let test = TestServices::new();
	let remote = test.remote_server("remote.conduwuit.local").await;
	let alice = test.user("alice").await;
	let bob = remote.user("bob");
	let room = test.room(&alice, JoinRule::Public).await;
	join(&test, &remote, &bob, &room).await;

	let late = test.draft(&bob, &room, TestServices::text("late")).await;
	test.membership(&alice, &bob, &room, MembershipState::Ban)
		.await;
	for arrival in [Arrival::Sent, Arrival::Backfilled, Arrival::Fetched] {
		let (event_id, _) = takes_in(&test, &remote, &room, late.clone(), arrival).await;
		assert!(
			!test
				.services
				.rooms
				.pdu_metadata
				.is_event_visible_to_clients(&event_id)
				.await,
			"{arrival:?}"
		);
	}
}

/// What comes with joining a room has the state of that moment on record. That is no
/// reason to dismiss messages from before for good.
#[conduwuit_macros::async_test]
async fn state_of_another_moment_does_not_invalidate_history() {
	let test = TestServices::new();
	let remote = test.remote_server("remote.conduwuit.local").await;
	let alice = test.user("alice").await;
	let bob = remote.user("bob");
	let room = test.room(&alice, JoinRule::Public).await;
	join(&test, &remote, &bob, &room).await;

	let came_with_join = test
		.outlier(&alice, &room, TestServices::topic("old"))
		.await;
	let mut message = test.draft(&bob, &room, TestServices::text("old")).await;
	cites(&mut message, "prev_events", &[&came_with_join]);
	test.membership(&alice, &bob, &room, MembershipState::Leave)
		.await;
	test.promote(&room, &came_with_join).await;

	let (message, taken) = takes_in(&test, &remote, &room, message, Arrival::Backfilled).await;
	assert!(!taken, "there is no other server to ask for the state");
	assert!(
		!test
			.services
			.rooms
			.pdu_metadata
			.is_event_rejected(&message)
			.unwrap()
	);
}

/// Nor is it a reason to believe that someone who has joined since was there before.
#[conduwuit_macros::async_test]
async fn state_of_another_moment_does_not_prove_history() {
	let test = TestServices::new();
	let remote = test.remote_server("remote.conduwuit.local").await;
	let alice = test.user("alice").await;
	let bob = remote.user("bob");
	let room = test.room(&alice, JoinRule::Public).await;
	let came_with_join = test
		.outlier(&alice, &room, TestServices::topic("old"))
		.await;
	join(&test, &remote, &bob, &room).await;
	test.promote(&room, &came_with_join).await;

	for arrival in [Arrival::Backfilled, Arrival::Fetched] {
		let mut message = test
			.draft(&bob, &room, TestServices::text("I was here"))
			.await;
		cites(&mut message, "prev_events", &[&came_with_join]);
		let (_, taken) = takes_in(&test, &remote, &room, message, arrival).await;
		assert!(!taken, "{arrival:?}");
	}
}

/// Events are judged by the state before them. That includes the event which they
/// follow on, no matter what has won against it since, or which state is on record
/// for it. But none of this gives them power over the room as it is now.
#[conduwuit_macros::async_test]
async fn lost_power_does_not_carry_over() {
	for came_with_join in [false, true] {
		let test = TestServices::new();
		let remote = test.remote_server("remote.conduwuit.local").await;
		let alice = test.user("alice").await;
		let (bob, carol) = (remote.user("bob"), remote.user("carol"));
		let room = test.room(&alice, JoinRule::Public).await;
		join(&test, &remote, &bob, &room).await;
		join(&test, &remote, &carol, &room).await;
		let set = |others: String| {
			levels(&format!(
				r#"{{"users":{{"{alice}":100{others}}},"events":{{"m.room.power_levels":50}}}}"#
			))
		};
		test.append(&alice, &room, set(format!(r#","{bob}":50"#)))
			.await;

		// While bob is making carol a moderator, alice dismisses bob.
		let grant = test
			.draft(&bob, &room, set(format!(r#","{bob}":50,"{carol}":50"#)))
			.await;
		let dismissal = test.append(&alice, &room, set(String::new())).await;
		let topic = test
			.append(&alice, &room, TestServices::topic("alice's"))
			.await;
		let grant = if came_with_join {
			let (grant, json) = test.sign_as(&remote, &room, grant).await;
			let rooms = &test.services.rooms;
			let (.., json) = rooms.event_handler.parse_incoming_pdu(&json).await.unwrap();
			rooms
				.timeline
				.add_pdu_outlier(&grant, &json, Some(&room))
				.await;
			test.promote(&room, &grant).await;
			grant
		} else {
			takes_in(&test, &remote, &room, grant, Arrival::Sent)
				.await
				.0
		};

		let create = current(&test, &room, StateEventType::RoomCreate).await;
		let joined = test
			.services
			.rooms
			.state_accessor
			.room_state_get_id(&room, &StateEventType::RoomMember, carol.as_str())
			.await
			.unwrap();
		let mut takeover = test
			.draft(&alice, &room, TestServices::topic("carol's"))
			.await;
		takeover.insert("sender".to_owned(), carol.as_str().into());
		cites(&mut takeover, "prev_events", &[&grant]);
		cites(&mut takeover, "auth_events", &[&create, &grant, &joined]);
		let (takeover, _) = takes_in(&test, &remote, &room, takeover, Arrival::Sent).await;

		let metadata = &test.services.rooms.pdu_metadata;
		// It is valid where it was sent, which other servers rely on.
		assert!(!metadata.is_event_rejected(&takeover).unwrap(), "{came_with_join}");
		assert!(!metadata.is_event_visible_to_clients(&takeover).await, "{came_with_join}");

		// Someone else follows up on both.
		let mut message = test.draft(&bob, &room, TestServices::text("hi")).await;
		cites(&mut message, "prev_events", &[&takeover, &topic]);
		let (_, taken) = takes_in(&test, &remote, &room, message, Arrival::Sent).await;
		assert!(taken, "{came_with_join}");
		let levels = current(&test, &room, StateEventType::RoomPowerLevels).await;
		assert_eq!(levels, dismissal, "{came_with_join}");
		let latest_topic = current(&test, &room, StateEventType::RoomTopic).await;
		assert_eq!(latest_topic, topic, "{came_with_join}");
	}
}
