use slipstream::{
	events::{AnyStateEventContent, room::member::RoomMemberEventContent},
	sswire::Raw,
};

use super::*;
use crate::client::test_utils::TestServices;

#[test]
fn test_strip_room_member() -> Result<()> {
	//Test setup
	let body = r#"
		{
			"avatar_url": "mxc://example.org/Something",
			"displayname": "Someone",
			"join_authorized_via_users_server": "@someone:domain.tld",
			"membership": "join"
		}"#;
	println!("JSON (original): {body}");
	let json: &mut Raw<AnyStateEventContent> =
		&mut Raw::<AnyStateEventContent>::from_json_string(body.to_owned())?;
	let mut membership_content: RoomMemberEventContent =
		json.deserialize_as::<RoomMemberEventContent>()?;

	//Begin Test
	membership_content.join_authorized_via_users_server = None;
	*json = Raw::<AnyStateEventContent>::from_json_string(slipstream::codec::to_string(
		&membership_content,
	))?;

	//Compare result
	let result = json.get();
	println!("JSON (modified): {result}");
	assert_eq!(
		result,
		r#"{"avatar_url":"mxc://example.org/Something","displayname":"Someone","membership":"join"}"#
	);

	Ok(())
}

#[conduwuit_macros::async_test]
async fn client_cannot_authorise_its_own_restricted_join() {
	let test = TestServices::new();
	let alice = test.user("alice").await;
	let mallory = test.user("mallory").await;
	let room_id = test.restricted_room(&alice).await;

	let send = async |content: String| {
		send_state_event_for_key_helper(
			&test.services,
			&mallory,
			&room_id,
			&StateEventType::RoomMember,
			&Raw::from_json_string(content).unwrap(),
			mallory.as_str(),
			None,
		)
		.await
	};

	send(format!(
		r#"{{"membership":"join","join_authorised_via_users_server":"{alice}"}}"#
	))
	.await
	.expect_err("a client cannot name its own authorising user");
	assert!(!test.is_joined(&mallory, &room_id).await);

	send(r#"{"membership":"join","third_party_invite":{}}"#.to_owned())
		.await
		.expect_err("a client cannot supply a third-party invite");
	assert!(!test.is_joined(&mallory, &room_id).await);
}

#[conduwuit_macros::async_test]
async fn authorising_user_is_dropped_for_members() {
	let test = TestServices::new();
	let alice = test.user("alice").await;
	let room_id = test.restricted_room(&alice).await;

	// Clients resend the content of their join, and the value may be malformed.
	for value in [alice.as_str(), "unused"] {
		let content = format!(
			r#"{{"membership":"join","displayname":"{value}","custom":1,"join_authorised_via_users_server":"{value}"}}"#
		);
		let event_id = send_state_event_for_key_helper(
			&test.services,
			&alice,
			&room_id,
			&StateEventType::RoomMember,
			&Raw::from_json_string(content).unwrap(),
			alice.as_str(),
			None,
		)
		.await
		.expect("a member can update their profile");

		let pdu = test.services.rooms.timeline.get_pdu(&event_id).unwrap();
		let content: slipstream::json::Value =
			slipstream::codec::from_str(pdu.content().get()).unwrap();
		assert!(content.get("join_authorised_via_users_server").is_none());
		assert!(content.get("custom").is_some(), "other keys are kept");
	}
}
