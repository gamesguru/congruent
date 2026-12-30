//! Throwaway services and rooms for client route tests.

use std::{
	path::PathBuf,
	sync::{
		Arc,
		atomic::{AtomicU64, Ordering},
	},
	time::{Duration, SystemTime},
};

use conduwuit::{
	Server,
	config::{Config, RawConfig},
	log::{Log, LogLevelReloadHandles, capture::State as CaptureState},
	matrix::{
		event::gen_event_id,
		pdu::{PduBuilder, PduCount},
	},
};
use conduwuit_service::{Services, server_keys::FetchSource};
use slipstream::{
	CanonicalJsonObject, EventId, MilliSecondsSinceUnixEpoch, OwnedEventId, OwnedRoomId,
	OwnedServerName, OwnedUserId, RoomId, RoomVersionId, UserId,
	api::federation::discovery::{ServerSigningKeys, VerifyKey},
	codec,
	events::{
		TimelineEventType,
		room::{
			create::RoomCreateEventContent,
			history_visibility::{HistoryVisibility, RoomHistoryVisibilityEventContent},
			join_rules::{AllowRule, JoinRule, RestrictedRule, RoomJoinRulesEventContent},
			member::{MembershipState, RoomMemberEventContent},
			power_levels::RoomPowerLevelsEventContent,
		},
	},
	signatures::{Ed25519KeyPair, hash_and_sign_event, sign_json},
	sswire::{Base64, Raw, RawJsonValue},
};

use crate::Ruma;

static COUNTER: AtomicU64 = AtomicU64::new(0);

pub(crate) struct RemoteServer {
	pub(crate) name: OwnedServerName,
	keypair: Ed25519KeyPair,
}

impl RemoteServer {
	pub(crate) fn user(&self, localpart: &str) -> OwnedUserId {
		OwnedUserId::parse(format!("@{localpart}:{}", self.name)).unwrap()
	}
}

pub(crate) struct TestServices {
	pub(crate) services: Arc<Services>,
	path: PathBuf,
}

impl Drop for TestServices {
	fn drop(&mut self) { let _ = std::fs::remove_dir_all(&self.path); }
}

impl TestServices {
	pub(crate) fn new() -> Self { Self::with_config("") }

	pub(crate) fn with_config(extra: &str) -> Self {
		let _ = rustls::crypto::ring::default_provider().install_default();
		let path = std::env::temp_dir().join(format!(
			"conduwuit-client-test-{}-{}",
			std::process::id(),
			COUNTER.fetch_add(1, Ordering::Relaxed)
		));
		let raw = RawConfig::from_toml(&format!(
			"server_name = \"test.conduwuit.local\"\ndatabase_path = \"{}\"\n{extra}",
			path.to_string_lossy().replace('\\', "/")
		))
		.expect("test config parses");
		let config = Config::new(&raw).expect("test config is valid");
		let server = Arc::new(Server::new(config, None::<&()>, Log {
			reload: LogLevelReloadHandles,
			capture: Arc::new(CaptureState::new()),
		}));
		let services = Services::build(server).expect("services build");

		Self { services, path }
	}

	pub(crate) async fn user(&self, localpart: &str) -> OwnedUserId {
		let user = OwnedUserId::parse(format!("@{localpart}:test.conduwuit.local")).unwrap();
		// Accounts without a password are treated as guests, who may not join rooms.
		self.services
			.users
			.create(&user, Some("password"), None)
			.await
			.unwrap();
		user
	}

	/// Creates a room which `creator` has joined.
	pub(crate) async fn room(&self, creator: &UserId, join_rule: JoinRule) -> OwnedRoomId {
		let room_id = OwnedRoomId::new_v1(self.services.globals.server_name());
		self.services
			.rooms
			.short
			.get_or_create_shortroomid(&room_id)
			.await;

		let mut power_levels = RoomPowerLevelsEventContent::new();
		power_levels
			.users
			.insert(creator.to_owned(), slipstream::int!(100));

		for builder in [
			PduBuilder::state(String::new(), &RoomCreateEventContent {
				federate: true,
				predecessor: None,
				room_version: RoomVersionId::V11,
				..RoomCreateEventContent::new_v11()
			}),
			PduBuilder::state(
				creator.to_string(),
				&RoomMemberEventContent::new(MembershipState::Join),
			),
			PduBuilder::state(String::new(), &power_levels),
			PduBuilder::state(String::new(), &RoomJoinRulesEventContent::new(join_rule)),
		] {
			self.append(creator, &room_id, builder).await;
		}

		room_id
	}

	/// Creates a room that only members of another, otherwise empty room may
	/// join.
	pub(crate) async fn restricted_room(&self, creator: &UserId) -> OwnedRoomId {
		let allowed = self.room(creator, JoinRule::Invite).await;
		self.room(
			creator,
			JoinRule::Restricted(RestrictedRule {
				allow: vec![AllowRule::room_membership(allowed)],
			}),
		)
		.await
	}

	pub(crate) async fn message(&self, sender: &UserId, room_id: &RoomId) -> OwnedEventId {
		self.message_with(sender, room_id, r#"{"msgtype":"m.text","body":"hi"}"#)
			.await
	}

	pub(crate) async fn message_with(
		&self,
		sender: &UserId,
		room_id: &RoomId,
		content: &str,
	) -> OwnedEventId {
		self.append(sender, room_id, PduBuilder {
			event_type: TimelineEventType::RoomMessage,
			content: Raw::from_json_string(content.to_owned()).unwrap(),
			..Default::default()
		})
		.await
	}

	/// A message which was received as history, and not as it was sent.
	pub(crate) async fn backfilled_message(
		&self,
		sender: &UserId,
		room_id: &RoomId,
	) -> OwnedEventId {
		let timeline = &self.services.rooms.timeline;
		let (event_id, json) = self.unsent(sender, room_id, Self::text("old")).await;
		let json = self
			.services
			.sending
			.convert_to_outgoing_federation_event(json)
			.await;
		timeline
			.backfill_pdu(self.services.globals.server_name(), json, None)
			.await
			.unwrap();
		assert!(matches!(timeline.get_pdu_count(&event_id).await, Ok(PduCount::Backfilled(_))));
		event_id
	}

	/// An event which follows on the room as it is now, but which the server has
	/// not placed in the timeline. See [`Self::promote`].
	pub(crate) async fn outlier(
		&self,
		sender: &UserId,
		room_id: &RoomId,
		builder: PduBuilder,
	) -> OwnedEventId {
		let (event_id, json) = self.unsent(sender, room_id, builder).await;
		self.services
			.rooms
			.timeline
			.add_pdu_outlier(&event_id, &json, Some(room_id))
			.await;
		event_id
	}

	/// Places an outlier in the timeline, as happens to events which come with
	/// joining a room. This gives them the state that the room has now.
	pub(crate) async fn promote(&self, room_id: &RoomId, event_id: &EventId) {
		let timeline = &self.services.rooms.timeline;
		timeline.promote_outlier(room_id, event_id).await.unwrap();
		assert!(matches!(timeline.get_pdu_count(event_id).await, Ok(PduCount::Backfilled(_))));
	}

	pub(crate) fn text(body: &str) -> PduBuilder {
		PduBuilder {
			event_type: TimelineEventType::RoomMessage,
			content: Raw::from_json_string(format!(r#"{{"msgtype":"m.text","body":"{body}"}}"#))
				.unwrap(),
			..Default::default()
		}
	}

	pub(crate) fn topic(topic: &str) -> PduBuilder {
		PduBuilder {
			event_type: TimelineEventType::RoomTopic,
			content: Raw::from_json_string(format!(r#"{{"topic":"{topic}"}}"#)).unwrap(),
			state_key: Some(String::new().into()),
			..Default::default()
		}
	}

	/// An event which follows on the room as it is now, to be received later. See
	/// [`Self::receive`].
	pub(crate) async fn delayed(
		&self,
		sender: &UserId,
		room_id: &RoomId,
		builder: PduBuilder,
	) -> RawJsonValue {
		let (_, json) = self.unsent(sender, room_id, builder).await;
		self.services
			.sending
			.convert_to_outgoing_federation_event(json)
			.await
	}

	/// Receives an event from another server.
	pub(crate) async fn receive(&self, event: &RawJsonValue) -> OwnedEventId {
		let event_handler = &self.services.rooms.event_handler;
		let (room_id, event_id, json) = event_handler.parse_incoming_pdu(event).await.unwrap();
		let room_version = self
			.services
			.rooms
			.state
			.get_room_version(&room_id)
			.await
			.unwrap();
		event_handler
			.handle_incoming_pdu(
				self.services.globals.server_name(),
				&room_id,
				&event_id,
				json,
				true,
				&room_version,
			)
			.await
			.unwrap()
			.expect("the event is in the timeline");
		event_id
	}

	/// Takes a room to the greatest depth there is, which all later events share.
	pub(crate) async fn reach_greatest_depth(&self, sender: &UserId, room_id: &RoomId) {
		let (_, mut json) = self.unsent(sender, room_id, Self::text("deep")).await;
		for key in ["event_id", "hashes", "signatures", "unsigned"] {
			json.remove(key);
		}
		json.insert("depth".to_owned(), codec::from_str("9007199254740991").unwrap());
		let room_version = self
			.services
			.rooms
			.state
			.get_room_version(room_id)
			.await
			.unwrap();
		self.services
			.server_keys
			.hash_and_sign_event(&mut json, &room_version)
			.unwrap();
		let json = self
			.services
			.sending
			.convert_to_outgoing_federation_event(json)
			.await;
		self.receive(&json).await;
	}

	async fn unsent(
		&self,
		sender: &UserId,
		room_id: &RoomId,
		builder: PduBuilder,
	) -> (OwnedEventId, CanonicalJsonObject) {
		let state_lock = self.services.rooms.state.mutex.lock(room_id).await;
		let (event, json) = self
			.services
			.rooms
			.timeline
			.create_hash_and_sign_event(builder, sender, Some(room_id), &state_lock)
			.await
			.unwrap();
		(event.event_id, json)
	}

	/// Another server, whose signing key is known already.
	pub(crate) async fn remote_server(&self, name: &str) -> RemoteServer {
		let name = OwnedServerName::parse(name).unwrap();
		let keypair =
			Ed25519KeyPair::from_der(&Ed25519KeyPair::generate().unwrap(), "remote".to_owned())
				.unwrap();
		let mut keys = ServerSigningKeys::new(
			name.clone(),
			MilliSecondsSinceUnixEpoch::from_system_time(
				SystemTime::now()
					.checked_add(Duration::from_hours(24))
					.unwrap(),
			)
			.unwrap(),
		);
		keys.verify_keys.insert(
			"ed25519:remote".try_into().unwrap(),
			VerifyKey::new(Base64::new(keypair.public_key().to_vec())),
		);
		let mut keys = codec::from_value(&codec::to_value(&keys)).unwrap();
		sign_json(name.as_str(), &keypair, &mut keys).unwrap();
		self.services
			.server_keys
			.add_signing_keys(&Raw::from_value(&keys), FetchSource::Direct)
			.await
			.unwrap();

		RemoteServer { name, keypair }
	}

	/// Receives an event which a user of another server sends to the room as it is
	/// now.
	pub(crate) async fn receive_from(
		&self,
		server: &RemoteServer,
		sender: &UserId,
		room_id: &RoomId,
		builder: PduBuilder,
	) -> OwnedEventId {
		let json = self.draft(sender, room_id, builder).await;
		let (_, json) = self.sign_as(server, room_id, json).await;
		self.receive(&json).await
	}

	/// An event which follows on the room as it is now, for another server to sign
	/// once it is as they want it to be. See [`Self::sign_as`].
	pub(crate) async fn draft(
		&self,
		sender: &UserId,
		room_id: &RoomId,
		builder: PduBuilder,
	) -> CanonicalJsonObject {
		let rooms = &self.services.rooms;
		let state_lock = rooms.state.mutex.lock(room_id).await;
		let (_, mut json) = rooms
			.timeline
			.create_event(builder, sender, Some(room_id), &state_lock)
			.await
			.unwrap();
		for key in ["event_id", "hashes", "signatures", "unsigned"] {
			json.remove(key);
		}
		json
	}

	pub(crate) async fn sign_as(
		&self,
		server: &RemoteServer,
		room_id: &RoomId,
		mut json: CanonicalJsonObject,
	) -> (OwnedEventId, RawJsonValue) {
		let room_version = self
			.services
			.rooms
			.state
			.get_room_version(room_id)
			.await
			.unwrap();
		hash_and_sign_event(server.name.as_str(), &server.keypair, &mut json, &room_version)
			.unwrap();
		let event_id = gen_event_id(&json, &room_version).unwrap();
		let json = self
			.services
			.sending
			.convert_to_outgoing_federation_event(json)
			.await;
		(event_id, json)
	}

	pub(crate) async fn redact(&self, sender: &UserId, room_id: &RoomId, event_id: &EventId) {
		self.append(sender, room_id, PduBuilder {
			event_type: TimelineEventType::RoomRedaction,
			content: Raw::from_json_string(format!(r#"{{"redacts":"{event_id}"}}"#)).unwrap(),
			redacts: Some(event_id.to_owned()),
			..Default::default()
		})
		.await;
	}

	pub(crate) async fn is_joined(&self, user: &UserId, room_id: &RoomId) -> bool {
		self.services
			.rooms
			.state_cache
			.is_joined(user, room_id)
			.await
	}

	/// Changes the membership of `target`, which `sender` may be themselves.
	pub(crate) async fn membership(
		&self,
		sender: &UserId,
		target: &UserId,
		room_id: &RoomId,
		membership: MembershipState,
	) -> OwnedEventId {
		self.append(
			sender,
			room_id,
			PduBuilder::state(target.to_string(), &RoomMemberEventContent::new(membership)),
		)
		.await
	}

	pub(crate) async fn history_visibility(
		&self,
		sender: &UserId,
		room_id: &RoomId,
		visibility: HistoryVisibility,
	) -> OwnedEventId {
		self.append(
			sender,
			room_id,
			PduBuilder::state(String::new(), &RoomHistoryVisibilityEventContent::new(visibility)),
		)
		.await
	}

	/// An authenticated request to a route.
	pub(crate) fn request<T>(sender: &UserId, body: T) -> Ruma<T> {
		Ruma {
			body,
			origin: None,
			sender_user: Some(sender.to_owned()),
			sender_device: None,
			appservice_info: None,
			json_body: None,
			delay: None,
		}
	}

	pub(crate) async fn append(
		&self,
		sender: &UserId,
		room_id: &RoomId,
		builder: PduBuilder,
	) -> OwnedEventId {
		let state_lock = self.services.rooms.state.mutex.lock(room_id).await;
		self.services
			.rooms
			.timeline
			.build_and_append_pdu(builder, sender, Some(room_id), &state_lock)
			.await
			.expect("event is appended")
	}
}
