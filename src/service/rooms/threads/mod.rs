use std::{collections::BTreeMap, sync::Arc};

use conduwuit_core::{
	Event, Result, Server, err,
	matrix::pdu::{PduCount, PduEvent, PduId, RawJson, RawPduId},
	utils::{
		IterStream, ReadyExt,
		stream::{TryIgnore, WidebandExt},
	},
	warn,
};
use conduwuit_database::{Deserialized, Interfix, Json, Map};
use futures::{Stream, StreamExt};
use slipstream::{
	CanonicalJsonObject, CanonicalJsonValue, EventId, OwnedEventId, OwnedRoomId, OwnedUserId,
	RoomId, UInt, UserId,
	api::{Direction, client::threads::get_threads::v1::IncludeThreads},
	codec::{DeError, Deserialize as CodecDeserialize, Serialize as CodecSerialize},
	endpoint::body_field,
	events::relation::{BundledThread, RelationType},
	json::Value,
	sswire::Raw,
	uint,
};

use crate::{Dep, globals, rooms, rooms::short::ShortRoomId};

pub struct Service {
	db: Data,
	services: Services,
}

struct Services {
	globals: Dep<globals::Service>,
	pdu_metadata: Dep<rooms::pdu_metadata::Service>,
	short: Dep<rooms::short::Service>,
	state_accessor: Dep<rooms::state_accessor::Service>,
	timeline: Dep<rooms::timeline::Service>,
	server: Arc<Server>,
}

pub(super) struct Data {
	threadid_userids: Arc<Map>,
	userroomthread_subscription: Arc<Map>,
}

/// Maximum relation hops walked when resolving thread membership.
const MAX_THREAD_HOPS: usize = 3;

struct ExtractThreadRelation {
	relates_to: ThreadRelation,
}

struct ThreadRelation {
	rel_type: RelationType,
	event_id: OwnedEventId,
}

impl CodecDeserialize for ExtractThreadRelation {
	fn from_json(value: &Value) -> Result<Self, DeError> {
		Ok(Self {
			relates_to: body_field(Some(value), "m.relates_to")?,
		})
	}
}

impl CodecDeserialize for ThreadRelation {
	fn from_json(value: &Value) -> Result<Self, DeError> {
		Ok(Self {
			rel_type: body_field(Some(value), "rel_type")?,
			event_id: body_field(Some(value), "event_id")?,
		})
	}
}

#[derive(Clone, Debug)]
pub struct ThreadSubscription {
	pub subscribed: bool,
	pub automatic: bool,
	pub bump_stamp: u64,
	pub last_unsubscribed: u64,
}

impl CodecSerialize for ThreadSubscription {
	fn to_json(&self) -> Value {
		let mut object = slipstream::ObjectBuilder::new();
		object.field("subscribed", &self.subscribed);
		object.field("automatic", &self.automatic);
		object.field("bump_stamp", &self.bump_stamp);
		object.field("last_unsubscribed", &self.last_unsubscribed);
		object.finish()
	}
}

impl CodecDeserialize for ThreadSubscription {
	fn from_json(value: &Value) -> Result<Self, DeError> {
		Ok(Self {
			subscribed: body_field(Some(value), "subscribed")?,
			automatic: body_field(Some(value), "automatic")?,
			bump_stamp: body_field(Some(value), "bump_stamp")?,
			last_unsubscribed: body_field(Some(value), "last_unsubscribed")?,
		})
	}
}

conduwuit_database::codec_value_impls!(ThreadSubscription);

impl crate::Service for Service {
	fn build(args: crate::Args<'_>) -> Result<Arc<Self>> {
		Ok(Arc::new(Self {
			db: Data {
				threadid_userids: args.db["threadid_userids"].clone(),
				userroomthread_subscription: args.db["userroomthread_subscription"].clone(),
			},
			services: Services {
				globals: args.depend::<globals::Service>("globals"),
				pdu_metadata: args.depend::<rooms::pdu_metadata::Service>("rooms::pdu_metadata"),
				short: args.depend::<rooms::short::Service>("rooms::short"),
				state_accessor: args
					.depend::<rooms::state_accessor::Service>("rooms::state_accessor"),
				timeline: args.depend::<rooms::timeline::Service>("rooms::timeline"),
				server: args.server.clone(),
			},
		}))
	}

	fn name(&self) -> &str { crate::service::make_name(std::module_path!()) }
}

impl Service {
	pub fn get_thread_id<E>(&self, event: &E) -> Option<OwnedEventId>
	where
		E: Event + Sync,
	{
		let mut relates_to = event
			.get_content::<ExtractThreadRelation>()
			.ok()?
			.relates_to;

		for _ in 0..MAX_THREAD_HOPS {
			if relates_to.rel_type == RelationType::Thread {
				return Some(relates_to.event_id);
			}

			relates_to = self
				.services
				.timeline
				.get_pdu(&relates_to.event_id)
				.ok()?
				.get_content::<ExtractThreadRelation>()
				.ok()?
				.relates_to;
		}

		None
	}

	/// Async equivalent of [`Self::get_thread_id`] for async callers. The
	/// per-hop PDU reads run on the blocking pool so executor workers are not
	/// stalled by synchronous mtxdb lookups.
	pub async fn get_thread_id_async<E>(&self, event: &E) -> Option<OwnedEventId>
	where
		E: Event + Sync,
	{
		let mut relates_to = event
			.get_content::<ExtractThreadRelation>()
			.ok()?
			.relates_to;

		for _ in 0..MAX_THREAD_HOPS {
			if relates_to.rel_type == RelationType::Thread {
				return Some(relates_to.event_id);
			}

			let event_id = relates_to.event_id.clone();
			let timeline = self.services.timeline.clone();
			let runtime = self.services.server.runtime().clone();
			let pdu = runtime
				.spawn_blocking(move || timeline.get_pdu(&event_id))
				.await
				.ok()?
				.ok()?;
			relates_to = pdu.get_content::<ExtractThreadRelation>().ok()?.relates_to;
		}

		None
	}

	pub fn get_thread_id_for_event(&self, event_id: &EventId) -> Option<OwnedEventId> {
		let pdu = self.services.timeline.get_pdu(event_id).ok()?;
		self.get_thread_id(&pdu)
	}

	/// Async equivalent of [`Self::get_thread_id_for_event`], with the PDU
	/// lookup and any thread-hop traversal on the blocking pool.
	pub async fn get_thread_id_for_event_async(
		&self,
		event_id: &EventId,
	) -> Option<OwnedEventId> {
		let event_id = event_id.to_owned();
		let timeline = self.services.timeline.clone();
		let runtime = self.services.server.runtime().clone();
		let pdu = runtime
			.spawn_blocking(move || timeline.get_pdu(&event_id))
			.await
			.ok()?
			.ok()?;
		self.get_thread_id_async(&pdu).await
	}

	pub async fn thread_event_count(&self, event_id: &EventId) -> Result<PduCount> {
		self.services.timeline.get_pdu_count(event_id).await
	}

	pub fn thread_root_exists(&self, room_id: &RoomId, thread_id: &EventId) -> bool {
		self.services
			.timeline
			.get_pdu(thread_id)
			.is_ok_and(|pdu| pdu.room_id.as_deref() == Some(room_id))
	}

	pub async fn get_subscription(
		&self,
		user_id: &UserId,
		room_id: &RoomId,
		thread_id: &EventId,
	) -> Option<ThreadSubscription> {
		let key = (user_id, room_id, thread_id);
		self.db
			.userroomthread_subscription
			.qry(&key)
			.await
			.deserialized()
			.ok()
	}

	pub async fn put_subscription(
		&self,
		user_id: &UserId,
		room_id: &RoomId,
		thread_id: &EventId,
		automatic: bool,
	) -> Result<ThreadSubscription> {
		let previous = self
			.db
			.userroomthread_subscription
			.qry(&(user_id, room_id, thread_id))
			.await
			.deserialized()
			.unwrap_or(ThreadSubscription {
				subscribed: false,
				automatic: false,
				bump_stamp: 0,
				last_unsubscribed: 0,
			});

		let subscription = ThreadSubscription {
			subscribed: true,
			automatic,
			bump_stamp: self.services.globals.next_count()?,
			last_unsubscribed: previous.last_unsubscribed,
		};
		self.db
			.userroomthread_subscription
			.put((user_id, room_id, thread_id), Json(&subscription));

		Ok(subscription)
	}

	pub fn delete_subscription(
		&self,
		user_id: &UserId,
		room_id: &RoomId,
		thread_id: &EventId,
	) -> Result<ThreadSubscription> {
		let count = self.services.globals.next_count()?;
		let subscription = ThreadSubscription {
			subscribed: false,
			automatic: false,
			bump_stamp: count,
			last_unsubscribed: count,
		};
		self.db
			.userroomthread_subscription
			.put((user_id, room_id, thread_id), Json(&subscription));

		Ok(subscription)
	}

	pub async fn subscriptions_since(
		&self,
		user_id: &UserId,
		since: u64,
	) -> BTreeMap<OwnedRoomId, BTreeMap<OwnedEventId, ThreadSubscription>> {
		let prefix = (user_id, Interfix);
		self.db
			.userroomthread_subscription
			.stream_prefix(&prefix)
			.ignore_err()
			.ready_filter_map(
				|(key, subscription): ((OwnedUserId, OwnedRoomId, OwnedEventId), Vec<u8>)| {
					let subscription = slipstream::codec::from_str::<ThreadSubscription>(
						std::str::from_utf8(&subscription).ok()?,
					)
					.ok()?;
					(subscription.subscribed && subscription.bump_stamp > since).then_some((
						key.1,
						key.2,
						subscription,
					))
				},
			)
			.ready_fold(
				BTreeMap::<OwnedRoomId, BTreeMap<OwnedEventId, ThreadSubscription>>::new(),
				|mut subscriptions, (room_id, thread_id, subscription)| {
					subscriptions
						.entry(room_id)
						.or_default()
						.insert(thread_id, subscription);
					subscriptions
				},
			)
			.await
	}

	pub async fn add_to_thread<E>(&self, root_event_id: &EventId, event: &E) -> Result
	where
		E: Event + Send + Sync,
	{
		let root_id = self
			.services
			.timeline
			.get_pdu_id(root_event_id)
			.await
			.map_err(|e| {
				err!(Request(InvalidParam("Invalid event_id in thread message: {e:?}")))
			})?;

		let root_pdu = self
			.services
			.timeline
			.get_pdu_from_id(&root_id)
			.await
			.map_err(|e| err!(Request(InvalidParam("Thread root not found: {e:?}"))))?;

		let mut root_pdu_json = self
			.services
			.timeline
			.get_pdu_json_from_id(&root_id)
			.await
			.map_err(|e| err!(Request(InvalidParam("Thread root pdu not found: {e:?}"))))?;

		if let CanonicalJsonValue::Object(unsigned) = root_pdu_json
			.entry("unsigned".to_owned())
			.or_insert_with(|| CanonicalJsonValue::Object(BTreeMap::default()))
		{
			if let Some(mut relations) = unsigned
				.get("m.relations")
				.and_then(|r| r.as_object())
				.and_then(|r| r.get("m.thread"))
				.and_then(|relations| BundledThread::from_json(relations).ok())
			{
				// Thread already existed
				relations.count = relations.count.saturating_add(uint!(1));
				relations.latest_event = latest_event(event);

				let content = relations.to_json();

				let mut relation = slipstream::ObjectBuilder::new();
				relation.field("m.thread", &content);
				unsigned.insert("m.relations".to_owned(), relation.finish());
			} else {
				// New thread
				let relations = BundledThread {
					latest_event: latest_event(event),
					count: uint!(1),
					current_user_participated: true,
				};

				let content = relations.to_json();

				let mut relation = slipstream::ObjectBuilder::new();
				relation.field("m.thread", &content);
				unsigned.insert("m.relations".to_owned(), relation.finish());
			}

			self.services
				.timeline
				.replace_pdu(&root_id, &root_pdu_json, root_event_id)
				.await?;
		}

		let mut users = Vec::new();
		match self.get_participants(&root_id).await {
			| Ok(userids) => {
				users.extend_from_slice(&userids);
			},
			| _ => {
				users.push(root_pdu.sender().to_owned());
			},
		}
		users.push(event.sender().to_owned());

		self.update_participants(&root_id, &users)
	}

	/// Takes a redacted reply out of the stored summary of its thread.
	pub(super) async fn reply_redacted(&self, root: &EventId, reply: &EventId) -> Result {
		self.rebuild_summary(root, |root| {
			stored_summary(root).and_then(|summary| without_reply(summary, reply))
		})
		.await
	}

	/// Restores the summary of a thread to its root, which lost it by being
	/// redacted. That does not take the replies with it.
	pub(super) async fn root_redacted(&self, root: &EventId, summary: BundledThread) -> Result {
		self.rebuild_summary(root, |_| Some(summary)).await
	}

	/// Corrects the stored summaries of all threads, which may still include replies
	/// that have been redacted. Returns the number of summaries that were wrong.
	pub async fn recount_replies(&self) -> Result<usize> {
		let roots = self
			.db
			.threadid_userids
			.raw_keys()
			.ignore_err()
			.ready_filter_map(|key| thread_root_id(&key))
			.collect::<Vec<_>>()
			.await;

		let mut corrected = 0_usize;
		for root_id in roots {
			let Ok(root) = self.services.timeline.get_pdu_from_id(&root_id).await else {
				continue;
			};
			let Some(stored) = stored_summary(&root) else {
				continue;
			};
			let latest = latest_event_id(&stored)
				.and_then(|latest| self.services.timeline.get_pdu(&latest).ok());

			let summary = match root_id.pdu_count() {
				| PduCount::Normal(_) => {
					let replies = self.replies(&root, None).await?;
					// Every reply is recorded, or else there is no telling how many are not.
					if latest.is_some_and(|latest| {
						is_reply_in(&latest, root.event_id())
							&& !replies
								.iter()
								.any(|reply| reply.event_id == latest.event_id)
					}) {
						continue;
					}
					summarize(&replies)
				},
				| PduCount::Backfilled(_) => match latest {
					| Some(latest) if latest.is_redacted() => stored_summary(&root)
						.and_then(|summary| without_reply(summary, latest.event_id())),
					| _ => continue,
				},
			};
			if summary.as_ref().is_some_and(|summary| {
				summary.count == stored.count
					&& latest_event_id(summary) == latest_event_id(&stored)
			}) {
				continue;
			}

			match self
				.store_summary(&root_id, root.event_id(), summary.as_ref())
				.await
			{
				| Ok(()) => corrected = corrected.saturating_add(1),
				| Err(e) => {
					warn!("Failed to correct the thread of {}: {e}", root.event_id());
					return Err(e);
				},
			}
		}

		Ok(corrected)
	}

	/// Rebuilds the stored summary of a thread from its replies, or from `known`
	/// if there is no record of what they are.
	async fn rebuild_summary<F>(&self, root_event_id: &EventId, known: F) -> Result
	where
		F: FnOnce(&PduEvent) -> Option<BundledThread> + Send,
	{
		let root_id = self.services.timeline.get_pdu_id(root_event_id).await?;
		let root = self.services.timeline.get_pdu_from_id(&root_id).await?;
		let summary = match root_id.pdu_count() {
			| PduCount::Normal(_) => summarize(&self.replies(&root, None).await?),
			| PduCount::Backfilled(_) => known(&root),
		};

		self.store_summary(&root_id, root_event_id, summary.as_ref())
			.await
	}

	async fn store_summary(
		&self,
		root_id: &RawPduId,
		root_event_id: &EventId,
		summary: Option<&BundledThread>,
	) -> Result {
		let mut root_json = self.services.timeline.get_pdu_json_from_id(root_id).await?;
		if let CanonicalJsonValue::Object(unsigned) = root_json
			.entry("unsigned".to_owned())
			.or_insert_with(|| CanonicalJsonValue::Object(BTreeMap::default()))
		{
			set_summary(unsigned, summary);
		}

		self.services
			.timeline
			.replace_pdu(root_id, &root_json, root_event_id)
			.await
	}

	/// Replaces the stored summary of a thread, if `root` has one, with what
	/// `user_id` may see of the thread now.
	///
	/// What is stored is a copy of the latest reply as it was sent, whoever is
	/// asking and whatever has happened to it since.
	pub(super) async fn refresh_summary(&self, user_id: &UserId, root: &mut PduEvent) {
		let mut unsigned = root.get_unsigned_as_value();
		let Some(stored) = unsigned
			.get("m.relations")
			.and_then(|relations| relations.get("m.thread"))
			.cloned()
		else {
			return;
		};

		let latest = stored
			.get("latest_event")
			.and_then(|event| event.get("event_id"))
			.and_then(|event_id| event_id.as_str())
			.and_then(|event_id| EventId::parse(event_id).ok())
			.zip(root.room_id_or_hash())
			.and_then(|(event_id, room_id)| {
				self.services
					.timeline
					.get_pdu_in_room(&room_id, &event_id)
					.ok()
			});
		let summary = match (latest, BundledThread::from_json(&stored)) {
			| (Some(latest), Ok(stored))
				if is_reply_in(&latest, root.event_id())
					&& self.can_see(user_id, &latest).await =>
				Some(BundledThread {
					latest_event: latest_event(&latest),
					..stored
				}),
			| _ => match self.replies(root, Some(user_id)).await {
				| Ok(replies) => summarize(&replies),
				// Keep the existing summary when the reply inventory is incomplete.
				| Err(_) => return,
			},
		};

		if let Value::Object(unsigned) = &mut unsigned {
			set_summary(unsigned, summary.as_ref());
		}
		root.unsigned = Some(RawJson::from_value(&unsigned));
	}

	/// The replies which are still a part of a thread, latest first, or only those
	/// which `visible_to` can see.
	///
	/// This reads the whole thread. It finds nothing if the root was backfilled,
	/// because relations to those are not recorded.
	async fn replies(
		&self,
		root: &PduEvent,
		visible_to: Option<&UserId>,
	) -> Result<Vec<PduEvent>> {
		let Some(room_id) = root.room_id_or_hash() else {
			return Ok(Vec::new());
		};
		let replies = self
			.services
			.pdu_metadata
			.get_relations_checked(
				visible_to.unwrap_or(&root.sender),
				&room_id,
				root.event_id(),
				PduCount::max(),
				usize::MAX,
				0,
				Direction::Backward,
			)
			.await?
			.into_iter()
			.map(|(_, reply)| reply)
			.filter(|reply| is_reply_in(reply, root.event_id()))
			.collect::<Vec<_>>();

		let Some(user_id) = visible_to else {
			return Ok(replies);
		};
		Ok(replies
			.stream()
			.wide_filter_map(|reply| async move {
				self.can_see(user_id, &reply).await.then_some(reply)
			})
			.collect()
			.await)
	}

	async fn can_see(&self, user_id: &UserId, event: &PduEvent) -> bool {
		let Some(room_id) = event.room_id_or_hash() else {
			return false;
		};

		self.services
			.state_accessor
			.user_can_see_event(user_id, &room_id, event.event_id())
			.await
	}

	pub async fn threads_until<'a>(
		&'a self,
		user_id: &'a UserId,
		room_id: &'a RoomId,
		shorteventid: PduCount,
		_inc: &'a IncludeThreads,
	) -> Result<impl Stream<Item = (PduCount, PduEvent)> + Send + 'a> {
		let shortroomid: ShortRoomId = self.services.short.get_shortroomid(room_id).await?;

		let current: RawPduId = PduId {
			shortroomid,
			shorteventid: shorteventid.saturating_sub(1),
		}
		.into();

		let stream = self
			.db
			.threadid_userids
			.rev_raw_keys_from(&current)
			.ignore_err()
			.ready_filter_map(|key| thread_root_id(&key))
			.ready_take_while(move |pdu_id| pdu_id.shortroomid() == shortroomid.to_be_bytes())
			.wide_filter_map(move |pdu_id| async move {
				let mut pdu = self.services.timeline.get_pdu_from_id(&pdu_id).await.ok()?;

				let pdu_id: PduId = pdu_id.into();
				pdu.as_mut_pdu().set_unsigned(Some(user_id));

				Some((pdu_id.shorteventid, pdu))
			});

		let threads = stream.collect::<Vec<_>>().await;
		let mut ordered = Vec::with_capacity(threads.len());
		for (root_count, pdu) in threads {
			let unsigned = pdu.get_unsigned_as_value();
			let latest_event_id = unsigned
				.get("m.relations")
				.and_then(|relations| relations.get("m.thread"))
				.and_then(|thread| thread.get("latest_event"))
				.and_then(|event| event.get("event_id"))
				.and_then(|event_id| event_id.as_str())
				.and_then(|event_id| EventId::parse(event_id).ok());
			let latest_count = match latest_event_id {
				| Some(event_id) => self
					.services
					.timeline
					.get_pdu_count(&event_id)
					.await
					.unwrap_or(root_count),
				| None => root_count,
			};
			ordered.push((latest_count, pdu));
		}
		ordered.sort_by_key(|(count, _)| std::cmp::Reverse(*count));

		Ok(futures::stream::iter(ordered))
	}

	pub(super) fn update_participants(
		&self,
		root_id: &RawPduId,
		participants: &[OwnedUserId],
	) -> Result {
		let users = participants
			.iter()
			.map(OwnedUserId::as_bytes)
			.collect::<Vec<_>>()
			.join(&[0xFF][..]);

		self.db.threadid_userids.insert(root_id, &users);

		Ok(())
	}

	pub(super) async fn get_participants(&self, root_id: &RawPduId) -> Result<Vec<OwnedUserId>> {
		let bytes = self.db.threadid_userids.get(root_id).await?;
		bytes
			.split(|byte| *byte == 0xFF)
			.map(|user| {
				let invalid =
					|| conduwuit::err!(Database("Invalid user ID in thread participants"));
				let user = std::str::from_utf8(user).map_err(|_| invalid())?;
				OwnedUserId::parse(user).map_err(|_| invalid())
			})
			.collect()
	}
}

/// The root of a stored thread, or `None` if the key is malformed.
fn thread_root_id(key: &[u8]) -> Option<RawPduId> {
	if key.len() != RawPduId::LEN {
		warn!("Skipping a thread whose root id has {} bytes", key.len());
		return None;
	}
	Some(RawPduId::from(key))
}

/// The summary of the thread an event is the root of, as it was stored.
pub(super) fn stored_summary(root: &PduEvent) -> Option<BundledThread> {
	let unsigned = root.get_unsigned_as_value();

	BundledThread::from_json(unsigned.get("m.relations")?.get("m.thread")?).ok()
}

/// Summarizes a thread from its replies, latest first. `None` if there are none.
fn summarize(replies: &[PduEvent]) -> Option<BundledThread> {
	Some(BundledThread {
		latest_event: latest_event(replies.first()?),
		count: replies.len().try_into().unwrap_or(UInt::MAX),
		current_user_participated: true,
	})
}

fn latest_event_id(summary: &BundledThread) -> Option<OwnedEventId> {
	summary.latest_event.get_field("event_id").ok()?
}

/// A summary after one of the replies has been redacted, as far as can be told
/// without the others. `None` if it was the latest, as the one before that is
/// not known.
fn without_reply(summary: BundledThread, reply: &EventId) -> Option<BundledThread> {
	(latest_event_id(&summary)? != *reply).then(|| BundledThread {
		count: summary.count.saturating_sub(uint!(1)).max(uint!(1)),
		..summary
	})
}

/// Whether an event is a reply in the thread of `root`. Redacting a reply takes
/// it out of the thread.
fn is_reply_in(event: &PduEvent, root: &EventId) -> bool {
	!event.is_redacted()
		&& event.get_content::<ExtractThreadRelation>().is_ok_and(
			|ExtractThreadRelation { relates_to }| {
				relates_to.rel_type == RelationType::Thread && relates_to.event_id == *root
			},
		)
}

/// An event as the latest of a thread. Its `unsigned` is left out, as that is
/// meant for whoever requests the event itself.
fn latest_event<E: Event>(event: &E) -> Raw<Value> {
	let mut event = event.clone().into_pdu();
	event.unsigned = None;
	event.into_format()
}

fn set_summary(unsigned: &mut CanonicalJsonObject, summary: Option<&BundledThread>) {
	let mut relations = match unsigned.remove("m.relations") {
		| Some(mut value) => match &mut value {
			| CanonicalJsonValue::Object(relations) => std::mem::take(relations),
			| _ => CanonicalJsonObject::default(),
		},
		| None => CanonicalJsonObject::default(),
	};

	match summary {
		| Some(summary) => relations.insert("m.thread".to_owned(), summary.to_json()),
		| None => relations.remove("m.thread"),
	};

	if !relations.is_empty() {
		unsigned.insert("m.relations".to_owned(), CanonicalJsonValue::Object(relations));
	}
}
