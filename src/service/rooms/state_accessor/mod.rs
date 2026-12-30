mod msc4500;
pub use msc4500::{
	ALGORITHM, ALGORITHM_WITH_INPUTS, InputCache, InputNode, PRIMARY_ALGORITHM, PduDigests,
	PointDigests, StateHashEntry, StateHashes,
};
mod room_state;
mod server_can;
mod state;
mod user_can;
use std::sync::Arc;

use async_trait::async_trait;
use conduwuit::{Result, Server, err};
use rezzy::hamt::RootHandle;
use slipstream::{
	EventEncryptionAlgorithm, JsOption, OwnedEventId, OwnedRoomAliasId, OwnedRoomId,
	OwnedServerName, OwnedUserId, RoomId, UserId,
	events::{
		StateEventType,
		room::{
			avatar::RoomAvatarEventContent,
			canonical_alias::RoomCanonicalAliasEventContent,
			create::RoomCreateEventContent,
			encryption::RoomEncryptionEventContent,
			guest_access::{GuestAccess, RoomGuestAccessEventContent},
			history_visibility::{HistoryVisibility, RoomHistoryVisibilityEventContent},
			join_rules::{JoinRule, RoomJoinRulesEventContent},
			member::{MembershipState, RoomMemberEventContent},
			name::RoomNameEventContent,
			topic::RoomTopicEventContent,
		},
	},
	room::RoomType,
};
pub use user_can::Departure;

use crate::{Dep, rooms};

pub struct Service {
	services: Services,
	msc4500_memo: Arc<conduwuit::SyncMutex<msc4500::CausalMemo>>,
	pub encrypted_rooms_cache: conduwuit::SyncRwLock<std::collections::HashSet<OwnedRoomId>>,
	/// What came before a membership event, which takes a while to find out if
	/// the user has come and gone a lot.
	membership_histories: moka::sync::Cache<OwnedEventId, Arc<[user_can::Membership]>>,
	/// The users of other servers in the state of a room.
	server_members:
		moka::sync::Cache<(OwnedRoomId, RootHandle, OwnedServerName), Arc<[OwnedUserId]>>,
	/// Whether any user of another server was joined or invited in a state.
	server_memberships:
		moka::sync::Cache<(OwnedRoomId, RootHandle, OwnedServerName), Option<MembershipState>>,
}

struct Services {
	globals: Dep<crate::globals::Service>,
	short: Dep<rooms::short::Service>,
	state: Dep<rooms::state::Service>,
	state_hamt: Dep<rooms::state_hamt::Service>, // TODO: MSC4511
	state_cache: Dep<rooms::state_cache::Service>,
	timeline: Dep<rooms::timeline::Service>,
	server: Arc<Server>,
}

#[async_trait]
impl crate::Service for Service {
	fn build(args: crate::Args<'_>) -> Result<Arc<Self>> {
		Ok(Arc::new(Self {
			services: Services {
				globals: args.depend::<crate::globals::Service>("globals"),
				state_cache: args.depend::<rooms::state_cache::Service>("rooms::state_cache"),
				timeline: args.depend::<rooms::timeline::Service>("rooms::timeline"),
				short: args.depend::<rooms::short::Service>("rooms::short"),
				state_hamt: args.depend::<rooms::state_hamt::Service>("rooms::state_hamt"),
				state: args.depend::<rooms::state::Service>("rooms::state"),
				server: args.server.clone(),
			},
			msc4500_memo: Arc::new(conduwuit::SyncMutex::default()),
			encrypted_rooms_cache: conduwuit::SyncRwLock::new(std::collections::HashSet::new()),
			membership_histories: moka::sync::Cache::builder().max_capacity(1024).build(),
			server_members: moka::sync::Cache::builder().max_capacity(256).build(),
			server_memberships: moka::sync::Cache::builder().max_capacity(4096).build(),
		}))
	}

	fn name(&self) -> &str { crate::service::make_name(std::module_path!()) }
}

impl Service {
	/// Returns the rezzy [`StateResVersion`] for a room, using the
	/// cached 3-tier lookup (memory → DB → create event fallback).
	pub async fn get_state_res_version(
		&self,
		room_id: &RoomId,
	) -> Result<rezzy::StateResVersion> {
		self.services
			.state
			.get_room_version(room_id)
			.await
			.map(|v| rooms::auth_adapter::to_state_res_version(&v))
	}

	/// Returns the current room name.
	pub async fn get_name(&self, room_id: &RoomId) -> Result<String> {
		self.room_state_get_content(room_id, &StateEventType::RoomName, "")
			.await
			.and_then(|c: RoomNameEventContent| {
				(!c.name.is_empty())
					.then_some(c.name)
					.ok_or_else(|| err!(Request(NotFound("No name found in event content"))))
			})
	}

	/// Returns the current room avatar event content, when present.
	pub async fn get_avatar(&self, room_id: &RoomId) -> JsOption<RoomAvatarEventContent> {
		let content = self
			.room_state_get_content(room_id, &StateEventType::RoomAvatar, "")
			.await
			.ok();

		JsOption::from_option(content)
	}

	/// Returns the current membership state content for a user.
	pub async fn get_member(
		&self,
		room_id: &RoomId,
		user_id: &UserId,
	) -> Result<RoomMemberEventContent> {
		self.room_state_get_content(room_id, &StateEventType::RoomMember, user_id.as_str())
			.await
	}

	/// Checks if guests are able to view room content without joining
	pub async fn is_world_readable(&self, room_id: &RoomId) -> bool {
		self.room_state_get_content(room_id, &StateEventType::RoomHistoryVisibility, "")
			.await
			.is_ok_and(|c: RoomHistoryVisibilityEventContent| {
				c.history_visibility == HistoryVisibility::WorldReadable
			})
	}

	/// Checks if guests are able to join a given room
	pub async fn guest_can_join(&self, room_id: &RoomId) -> bool {
		self.room_state_get_content(room_id, &StateEventType::RoomGuestAccess, "")
			.await
			.is_ok_and(|c: RoomGuestAccessEventContent| c.guest_access == GuestAccess::CanJoin)
	}

	/// Gets the primary alias from canonical alias event
	pub async fn get_canonical_alias(&self, room_id: &RoomId) -> Result<OwnedRoomAliasId> {
		self.room_state_get_content(room_id, &StateEventType::RoomCanonicalAlias, "")
			.await
			.and_then(|c: RoomCanonicalAliasEventContent| {
				c.alias
					.ok_or_else(|| err!(Request(NotFound("No alias found in event content."))))
			})
	}

	/// Gets the room topic
	pub async fn get_room_topic(&self, room_id: &RoomId) -> Result<String> {
		self.room_state_get_content(room_id, &StateEventType::RoomTopic, "")
			.await
			.map(|c: RoomTopicEventContent| c.topic)
	}

	/// Returns the join rules for a given room (`JoinRule` type). Will default
	/// to Invite if doesnt exist or invalid
	pub async fn get_join_rules(&self, room_id: &RoomId) -> JoinRule {
		self.room_state_get_content(room_id, &StateEventType::RoomJoinRules, "")
			.await
			.map_or(JoinRule::Invite, |c: RoomJoinRulesEventContent| c.join_rule)
	}

	/// Returns the room type declared by its create event.
	pub async fn get_room_type(&self, room_id: &RoomId) -> Result<RoomType> {
		self.room_state_get_content(room_id, &StateEventType::RoomCreate, "")
			.await
			.and_then(|content: RoomCreateEventContent| {
				content
					.room_type
					.ok_or_else(|| err!(Request(NotFound("No type found in event content"))))
			})
	}

	/// Gets the room's encryption algorithm if `m.room.encryption` state event
	/// is found
	pub async fn get_room_encryption(
		&self,
		room_id: &RoomId,
	) -> Result<EventEncryptionAlgorithm> {
		self.room_state_get_content(room_id, &StateEventType::RoomEncryption, "")
			.await
			.map(|content: RoomEncryptionEventContent| content.algorithm)
	}

	/// Tests whether the room has encryption state, caching positive results.
	pub async fn is_encrypted_room(&self, room_id: &RoomId) -> bool {
		if self.encrypted_rooms_cache.read().contains(room_id) {
			return true;
		}

		let encrypted = self
			.room_state_get(room_id, &StateEventType::RoomEncryption, "")
			.await
			.is_ok();

		if encrypted {
			self.encrypted_rooms_cache
				.write()
				.insert(room_id.to_owned());
		}

		encrypted
	}
}
