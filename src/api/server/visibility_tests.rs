//! What other servers can fetch of the history of a room.

use conduwuit::matrix::pdu::PduBuilder;
use slipstream::{
	EventId, OwnedEventId, OwnedRoomId, RoomId, UserId,
	api::federation::{
		authorization::get_event_authorization,
		backfill::get_backfill,
		event::{event_relationships, get_event, get_missing_events, get_room_state_ids},
	},
	events::{
		StateEventType, TimelineEventType,
		room::{
			history_visibility::HistoryVisibility,
			join_rules::JoinRule,
			member::{MembershipState, RoomMemberEventContent},
			server_acl::RoomServerAclEventContent,
		},
	},
	sswire::Raw,
	uint,
};

use super::{
	get_backfill_route, get_event_authorization_route, get_event_relationships_route,
	get_event_route, get_missing_events_route, get_room_state_ids_route, history_tests::join,
};
use crate::{
	Ruma,
	client::test_utils::{RemoteServer, TestServices},
	router::extract::State,
};

/// Calls a route handler, which takes its services as a [`State`].
macro_rules! call {
	($test:expr, $route:ident, $request:expr) => {{
		let (state, _guard) = conduwuit_service::state::create($test.services.clone());
		$route(State(state), $request).await
	}};
}

fn request<T>(server: &RemoteServer, body: T) -> Ruma<T> {
	Ruma {
		body,
		origin: Some(server.name.clone()),
		sender_user: None,
		sender_device: None,
		appservice_info: None,
		json_body: None,
		delay: None,
	}
}

/// Whether a server is given the content of an event.
async fn fetches(test: &TestServices, server: &RemoteServer, event: &EventId) -> bool {
	let request = request(server, get_event::v1::Request {
		event_id: event.to_owned(),
		include_unredacted_content: None,
	});
	call!(test, get_event_route, request).is_ok()
}

/// The events a server is given of the history before `from`, and `from` itself.
async fn backfill(
	test: &TestServices,
	server: &RemoteServer,
	room: &RoomId,
	from: &EventId,
) -> Vec<String> {
	let request = request(server, get_backfill::v1::Request {
		room_id: room.to_owned(),
		v: vec![from.to_owned()],
		limit: uint!(100),
	});
	call!(test, get_backfill_route, request)
		.unwrap()
		.pdus
		.iter()
		.map(|pdu| pdu.get().to_owned())
		.collect()
}

fn bodies(bodies: &[&str], events: &[String]) -> Vec<bool> {
	bodies
		.iter()
		.map(|body| {
			events
				.iter()
				.any(|event| event.contains(&format!(r#""body":"{body}""#)))
		})
		.collect()
}

async fn say(test: &TestServices, sender: &UserId, room: &RoomId, body: &str) -> OwnedEventId {
	test.message_with(sender, room, &format!(r#"{{"msgtype":"m.text","body":"{body}"}}"#))
		.await
}

/// What applies today says nothing about the messages from before.
#[conduwuit_macros::async_test]
async fn servers_do_not_get_what_was_sent_before_they_joined() {
	for today in [HistoryVisibility::Shared, HistoryVisibility::WorldReadable] {
		let test = TestServices::new();
		let remote = test.remote_server("remote.conduwuit.local").await;
		let alice = test.user("alice").await;
		let bob = remote.user("bob");
		let room = test.room(&alice, JoinRule::Public).await;
		test.history_visibility(&alice, &room, HistoryVisibility::Joined)
			.await;
		let past_topic = test
			.append(&alice, &room, TestServices::topic("past"))
			.await;
		let topic = test
			.append(&alice, &room, TestServices::topic("current"))
			.await;
		let before = say(&test, &alice, &room, "before").await;
		join(&test, &remote, &bob, &room).await;
		let during = say(&test, &alice, &room, "during").await;
		test.history_visibility(&alice, &room, today.clone()).await;
		let after = say(&test, &alice, &room, "after").await;

		assert!(!fetches(&test, &remote, &before).await, "{today:?}");
		assert!(fetches(&test, &remote, &during).await);
		assert!(fetches(&test, &remote, &after).await);
		// The state of the room is given to every server that joins.
		assert!(fetches(&test, &remote, &topic).await);
		assert!(!fetches(&test, &remote, &past_topic).await);
		let events = backfill(&test, &remote, &room, &after).await;
		assert_eq!(bodies(&["before", "during", "after"], &events), [false, true, true]);

		// The event is still there, for what comes after it to make sense.
		let missing = call!(
			test,
			get_missing_events_route,
			request(&remote, get_missing_events::v1::Request {
				room_id: room.clone(),
				limit: uint!(20),
				min_depth: uint!(0),
				earliest_events: Vec::new(),
				latest_events: vec![after.clone()],
			})
		)
		.unwrap()
		.events
		.iter()
		.map(|pdu| pdu.get().to_owned())
		.collect::<Vec<_>>();
		assert_eq!(bodies(&["before", "during"], &missing), [false, true]);
		let messages = missing
			.iter()
			.filter(|event| event.contains(r#""type":"m.room.message""#))
			.collect::<Vec<_>>();
		assert_eq!(messages.len(), 2);
		assert!(
			messages
				.iter()
				.all(|event| event.contains("prev_events") && event.contains("auth_events"))
		);

		// Neither does authorizing an event depend on seeing it.
		let auth = call!(
			test,
			get_event_authorization_route,
			request(&remote, get_event_authorization::v1::Request {
				room_id: room.clone(),
				event_id: before.clone(),
			})
		)
		.unwrap();
		assert!(!auth.auth_chain.is_empty());
		let state = call!(
			test,
			get_room_state_ids_route,
			request(&remote, get_room_state_ids::v1::Request {
				room_id: room.clone(),
				event_id: before,
			})
		)
		.unwrap();
		assert!(!state.pdu_ids.is_empty() && !state.auth_chain_ids.is_empty());
	}
}

#[conduwuit_macros::async_test]
async fn servers_get_all_of_a_shared_history() {
	for visibility in [None, Some(HistoryVisibility::Shared)] {
		let test = TestServices::new();
		let remote = test.remote_server("remote.conduwuit.local").await;
		let alice = test.user("alice").await;
		let bob = remote.user("bob");
		let room = test.room(&alice, JoinRule::Public).await;
		if let Some(visibility) = visibility {
			test.history_visibility(&alice, &room, visibility).await;
		}
		let before = say(&test, &alice, &room, "before").await;
		let promoted = test
			.outlier(&alice, &room, TestServices::text("promoted"))
			.await;
		join(&test, &remote, &bob, &room).await;
		test.promote(&room, &promoted).await;
		let after = say(&test, &alice, &room, "after").await;

		assert!(fetches(&test, &remote, &before).await);
		assert!(fetches(&test, &remote, &promoted).await);
		let events = backfill(&test, &remote, &room, &after).await;
		assert_eq!(bodies(&["before", "promoted", "after"], &events), [true; 3]);

		// Servers which were in the room keep what came before their last user left.
		test.membership(&alice, &bob, &room, MembershipState::Leave)
			.await;
		let gone = say(&test, &alice, &room, "gone").await;
		test.membership(&alice, &bob, &room, MembershipState::Invite)
			.await;
		for event in [&before, &after] {
			assert!(fetches(&test, &remote, event).await);
		}
		assert!(!fetches(&test, &remote, &gone).await);
	}
}

/// It takes one user of the server, and any of them will do.
#[conduwuit_macros::async_test]
async fn servers_get_what_any_of_their_users_was_joined_for() {
	let test = TestServices::new();
	let remote = test.remote_server("remote.conduwuit.local").await;
	let alice = test.user("alice").await;
	let [bob, carol, dave] = ["bob", "carol", "dave"].map(|user| remote.user(user));
	let room = test.room(&alice, JoinRule::Public).await;
	test.history_visibility(&alice, &room, HistoryVisibility::Joined)
		.await;

	let mut events = Vec::new();
	let mut expect = async |expected, when| {
		events.push((test.message(&alice, &room).await, expected, when));
	};
	expect(false, "before anyone joined").await;
	join(&test, &remote, &bob, &room).await;
	expect(true, "bob is joined").await;
	join(&test, &remote, &carol, &room).await;
	expect(true, "both are joined").await;
	test.receive_from(
		&remote,
		&bob,
		&room,
		PduBuilder::state(bob.to_string(), &RoomMemberEventContent::new(MembershipState::Leave)),
	)
	.await;
	expect(true, "carol is still joined").await;
	test.membership(&alice, &carol, &room, MembershipState::Leave)
		.await;
	expect(false, "carol was kicked").await;
	join(&test, &remote, &bob, &room).await;
	expect(true, "bob is back").await;
	test.membership(&alice, &bob, &room, MembershipState::Ban)
		.await;
	expect(false, "bob was banned").await;
	join(&test, &remote, &dave, &room).await;
	expect(true, "dave is joined").await;

	for (event, expected, when) in &events {
		assert_eq!(fetches(&test, &remote, event).await, *expected, "{when}");
	}

	// Having no users left in the room does not change what they were there for.
	test.history_visibility(&alice, &room, HistoryVisibility::WorldReadable)
		.await;
	test.membership(&alice, &dave, &room, MembershipState::Leave)
		.await;
	for (event, expected, when) in &events {
		assert_eq!(fetches(&test, &remote, event).await, *expected, "{when}, and all left");
	}

	let stranger = test.remote_server("stranger.conduwuit.local").await;
	let public = test.message(&alice, &room).await;
	assert!(fetches(&test, &stranger, &public).await);
	for (event, _, when) in &events {
		assert!(!fetches(&test, &stranger, event).await, "{when}, to a stranger");
	}
}

#[conduwuit_macros::async_test]
async fn past_invites_count_for_invited_history() {
	let test = TestServices::new();
	let remote = test.remote_server("remote.conduwuit.local").await;
	let alice = test.user("alice").await;
	let [bob, carol] = ["bob", "carol"].map(|user| remote.user(user));
	let room = test.room(&alice, JoinRule::Public).await;
	test.history_visibility(&alice, &room, HistoryVisibility::Invited)
		.await;
	let before = test.message(&alice, &room).await;
	test.membership(&alice, &bob, &room, MembershipState::Invite)
		.await;
	let invited = test.message(&alice, &room).await;
	test.membership(&alice, &bob, &room, MembershipState::Leave)
		.await;
	let withdrawn = test.message(&alice, &room).await;
	join(&test, &remote, &carol, &room).await;
	let joined = test.message(&alice, &room).await;

	for (event, expected) in
		[(&before, false), (&invited, true), (&withdrawn, false), (&joined, true)]
	{
		assert_eq!(fetches(&test, &remote, event).await, expected);
	}
}

/// Events which were fetched one by one have the state of that moment.
#[conduwuit_macros::async_test]
async fn unknown_history_takes_a_join() {
	let test = TestServices::new();
	let remote = test.remote_server("remote.conduwuit.local").await;
	let alice = test.user("alice").await;
	let bob = remote.user("bob");
	let room = test.room(&alice, JoinRule::Public).await;
	let early_rules = test
		.outlier(
			&alice,
			&room,
			PduBuilder::state(
				String::new(),
				&slipstream::events::room::join_rules::RoomJoinRulesEventContent::new(
					JoinRule::Public,
				),
			),
		)
		.await;
	let early_topic = test
		.outlier(&alice, &room, TestServices::topic("early"))
		.await;
	test.history_visibility(&alice, &room, HistoryVisibility::Joined)
		.await;
	let before = test
		.outlier(&alice, &room, TestServices::text("before"))
		.await;
	join(&test, &remote, &bob, &room).await;
	test.message(&alice, &room).await;
	let during = test
		.outlier(&alice, &room, TestServices::text("during"))
		.await;
	test.history_visibility(&alice, &room, HistoryVisibility::Shared)
		.await;
	let by_bob = test.draft(&bob, &room, TestServices::text("by bob")).await;
	let (by_bob, json) = test.sign_as(&remote, &room, by_bob).await;
	let rooms = &test.services.rooms;
	let (.., json) = rooms.event_handler.parse_incoming_pdu(&json).await.unwrap();
	rooms
		.timeline
		.add_pdu_outlier(&by_bob, &json, Some(&room))
		.await;
	for event in [&early_rules, &early_topic, &before, &during, &by_bob] {
		test.promote(&room, event).await;
	}

	assert!(!fetches(&test, &remote, &early_topic).await);
	assert!(!fetches(&test, &remote, &before).await);
	// The state which is on record for this one does not prove that bob was joined.
	assert!(!fetches(&test, &remote, &during).await);
	// Servers need these to authorize other events, and get them with those anyway.
	assert!(fetches(&test, &remote, &early_rules).await);
	// They do not have to prove anything about what they sent themselves.
	assert!(fetches(&test, &remote, &by_bob).await);
}

fn replies_to(parent: &EventId, body: &str) -> PduBuilder {
	PduBuilder {
		event_type: TimelineEventType::RoomMessage,
		content: Raw::from_json_string(format!(
			r#"{{"msgtype":"m.text","body":"{body}","m.relationship":{{"rel_type":"m.reference","event_id":"{parent}"}}}}"#
		))
		.unwrap(),
		..Default::default()
	}
}

/// The events related to one, without naming its room.
async fn related(
	test: &TestServices,
	server: &RemoteServer,
	event: &EventId,
	room: Option<&OwnedRoomId>,
) -> conduwuit::Result<Vec<String>> {
	let request = request(server, event_relationships::unstable::Request {
		event_id: event.to_owned(),
		room_id: room.cloned(),
		max_depth: None,
		max_breadth: None,
		limit: None,
		depth_first: None,
		recent_first: None,
		include_parent: Some(true),
		include_children: None,
		batch: None,
		direction: None,
	});
	call!(test, get_event_relationships_route, request).map(|found| {
		found
			.events
			.iter()
			.map(|pdu| pdu.get().to_owned())
			.collect()
	})
}

/// An event can claim to be related to one of a room that the server is not in.
#[conduwuit_macros::async_test]
async fn related_events_are_those_of_the_room() {
	let test = TestServices::new();
	let remote = test.remote_server("remote.conduwuit.local").await;
	let alice = test.user("alice").await;
	let bob = remote.user("bob");
	let private = test.room(&alice, JoinRule::Invite).await;
	let secret = say(&test, &alice, &private, "secret").await;
	let room = test.room(&alice, JoinRule::Public).await;
	join(&test, &remote, &bob, &room).await;
	let parent = say(&test, &alice, &room, "parent").await;
	let child = test
		.append(&alice, &room, replies_to(&parent, "child"))
		.await;
	let found = related(&test, &remote, &child, None).await.unwrap();
	assert_eq!(bodies(&["child", "parent"], &found), [true, true]);

	let prying = test
		.receive_from(&remote, &bob, &room, replies_to(&secret, "prying"))
		.await;
	let found = related(&test, &remote, &prying, None).await.unwrap();
	assert_eq!(bodies(&["prying", "secret"], &found), [true, false]);

	// Nor is there a way to the state of that room.
	let member = test
		.services
		.rooms
		.state_accessor
		.room_state_get_id(&private, &StateEventType::RoomMember, alice.as_str())
		.await
		.unwrap();
	let prying = test
		.receive_from(&remote, &bob, &room, replies_to(&member, "prying"))
		.await;
	let found = related(&test, &remote, &prying, None).await.unwrap();
	assert_eq!(bodies(&["prying"], &found), [true]);
	assert!(
		found.iter().all(|event| {
			let Ok(event) = slipstream::codec::from_str::<slipstream::CanonicalJsonObject>(event)
			else {
				return false;
			};
			event.get("event_id").and_then(|value| value.as_str()) != Some(member.as_str())
				&& event.get("room_id").and_then(|value| value.as_str()) != Some(private.as_str())
		}),
		"a private room's membership event must not be returned through this room: {found:?}"
	);

	// Naming another room, or none, is no way around the rules of this one.
	test.append(
		&alice,
		&room,
		PduBuilder::state(String::new(), &RoomServerAclEventContent {
			allow_ip_literals: true,
			allow: vec!["*".to_owned()],
			deny: vec![remote.name.to_string()],
		}),
	)
	.await;
	let open = test.room(&alice, JoinRule::Public).await;
	join(&test, &remote, &bob, &open).await;
	for named in [None, Some(&room), Some(&open)] {
		related(&test, &remote, &child, named)
			.await
			.expect_err(&format!("{named:?}"));
	}
}
