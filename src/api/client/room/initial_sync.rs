use conduwuit::{
	Err, Event, Result, at, debug_warn,
	utils::{
		BoolExt,
		stream::{TryIgnore, WidebandExt},
	},
};
use futures::{FutureExt, StreamExt, TryStreamExt, future::try_join4};
use service::Services;
use slipstream::{
	RoomId, UserId,
	api::client::room::initial_sync::v3::{PaginationChunk, Request, Response},
};

use crate::{
	Ruma,
	client::{ignored_filter, visibility_filter},
	router::extract::State,
};

const LIMIT_MAX: usize = 100;

pub(crate) async fn room_initial_sync_route(
	State(services): State<crate::State>,
	body: Ruma<Request>,
) -> Result<Response> {
	room_initial_sync(&services, body.sender_user(), &body.room_id).await
}

async fn room_initial_sync(
	services: &Services,
	sender_user: &UserId,
	room_id: &RoomId,
) -> Result<Response> {
	if !services
		.rooms
		.state_accessor
		.user_can_see_state_events(sender_user, room_id)
		.await
	{
		return Err!(Request(Forbidden("No room preview available.")));
	}

	let membership = services
		.rooms
		.state_cache
		.user_membership(sender_user, room_id)
		.map(Ok);

	let visibility = services.rooms.directory.visibility(room_id).map(Ok);

	let state = services
		.rooms
		.state_accessor
		.room_state_full_pdus(room_id)
		.map_ok(Event::into_format)
		.try_collect::<Vec<_>>();

	// Events are returned in body

	let limit = LIMIT_MAX;
	let events = services
		.rooms
		.timeline
		.pdus_rev(room_id, std::ops::Bound::Unbounded)
		.ignore_err()
		.take(limit.saturating_add(1))
		.wide_filter_map(|item| ignored_filter(services, item, sender_user))
		.wide_filter_map(|item| visibility_filter(services, item, sender_user))
		.take(limit)
		.wide_then(async |mut pdu| {
			pdu.1.set_unsigned(Some(sender_user));
			if let Err(e) = services
				.rooms
				.pdu_metadata
				.add_bundled_aggregations_to_pdu(sender_user, &mut pdu.1)
				.await
			{
				debug_warn!("Failed to add bundled aggregations: {e}");
			}
			pdu
		})
		.collect::<Vec<_>>()
		.map(Ok);

	let (membership, visibility, state, events) =
		try_join4(membership, visibility, state, events)
			.boxed()
			.await?;

	let messages = PaginationChunk {
		start: events.last().map(at!(0)).as_ref().map(|c| format!("{c}")),

		end: events
			.first()
			.map(at!(0))
			.as_ref()
			.map(|c| format!("{c}"))
			.unwrap_or_default(),

		chunk: events
			.into_iter()
			.map(at!(1))
			.map(Event::into_format)
			.collect(),
	};

	Ok(Response {
		room_id: room_id.to_owned(),
		account_data: None,
		state: state.into(),
		messages: messages.chunk.is_empty().or_some(messages),
		visibility,
		membership,
	})
}

#[cfg(test)]
mod tests {
	use slipstream::{
		OwnedEventId, RoomId, UserId,
		events::{
			RoomAccountDataEventType,
			room::{
				history_visibility::HistoryVisibility, join_rules::JoinRule,
				member::MembershipState,
			},
		},
	};

	use super::room_initial_sync;
	use crate::client::test_utils::TestServices;

	async fn messages(test: &TestServices, user: &UserId, room: &RoomId) -> Vec<OwnedEventId> {
		room_initial_sync(&test.services, user, room)
			.await
			.expect("the room is accessible")
			.messages
			.map(|messages| messages.chunk)
			.unwrap_or_default()
			.iter()
			.map(|event| event.get_field("event_id").unwrap().unwrap())
			.collect()
	}

	#[conduwuit_macros::async_test]
	async fn only_members_and_world_readable_rooms() {
		let test = TestServices::new();
		let alice = test.user("alice").await;
		let bob = test.user("bob").await;
		let room = test.room(&alice, JoinRule::Public).await;
		test.membership(&bob, &bob, &room, MembershipState::Join)
			.await;
		room_initial_sync(&test.services, &bob, &room)
			.await
			.expect("bob is a member");

		test.membership(&bob, &bob, &room, MembershipState::Leave)
			.await;
		room_initial_sync(&test.services, &bob, &room)
			.await
			.expect_err("bob is no longer a member");

		let hidden = test.message(&alice, &room).await;
		test.history_visibility(&alice, &room, HistoryVisibility::WorldReadable)
			.await;
		let public = test.message(&alice, &room).await;
		let outsider = test.user("outsider").await;
		let messages = messages(&test, &outsider, &room).await;
		assert!(messages.contains(&public));
		assert!(!messages.contains(&hidden), "it was sent before the room was opened");
	}

	#[conduwuit_macros::async_test]
	async fn messages_are_filtered_for_the_user() {
		let test = TestServices::new();
		let alice = test.user("alice").await;
		let bob = test.user("bob").await;
		let mallory = test.user("mallory").await;
		let room = test.room(&alice, JoinRule::Public).await;
		test.history_visibility(&alice, &room, HistoryVisibility::Joined)
			.await;
		test.membership(&mallory, &mallory, &room, MembershipState::Join)
			.await;
		let before = test.message(&alice, &room).await;
		test.membership(&bob, &bob, &room, MembershipState::Join)
			.await;
		let wanted = test.message(&alice, &room).await;
		let ignored = test.message(&mallory, &room).await;

		let seen = messages(&test, &bob, &room).await;
		assert!(seen.contains(&wanted) && seen.contains(&ignored));
		assert!(!seen.contains(&before), "bob had not joined yet");

		test.services
			.account_data
			.update(
				None,
				&bob,
				RoomAccountDataEventType::from("m.ignored_user_list"),
				&slipstream::codec::from_str(&format!(
					r#"{{"type":"m.ignored_user_list","content":{{"ignored_users":{{"{mallory}":{{}}}}}}}}"#
				))
				.unwrap(),
			)
			.await
			.unwrap();
		let seen = messages(&test, &bob, &room).await;
		assert!(seen.contains(&wanted));
		assert!(!seen.contains(&ignored));
	}
}
