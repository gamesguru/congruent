use std::{
	borrow::Borrow,
	collections::{BTreeSet, HashMap},
	sync::Arc,
};

use conduwuit::{Err, Result, debug_error, debug_warn, err, implement, trace, warn};
use slipstream::{
	CanonicalJsonObject, MilliSecondsSinceUnixEpoch, OwnedServerName, RoomVersionId, ServerName,
	ServerSigningKeyId,
	api::federation::discovery::{ServerSigningKeys, VerifyKey},
	sswire::Base64,
};

use super::{PubKeyMap, PubKeys, extract_key};

/// Whether event signature verification enforces a key's `valid_until_ts`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum ValidUntilPolicy {
	/// Ignore `valid_until_ts`, as required by room versions 1 through 4.
	Ignore,
	/// Require the key's validity window to cover the event timestamp.
	Enforce,
}

pub(super) fn validity_policy_for_version(version: &RoomVersionId) -> ValidUntilPolicy {
	if matches!(
		version,
		RoomVersionId::V1 | RoomVersionId::V2 | RoomVersionId::V3 | RoomVersionId::V4
	) {
		ValidUntilPolicy::Ignore
	} else {
		ValidUntilPolicy::Enforce
	}
}

/// Signing-key metadata read once for every signing server in a fetched state
/// batch. Per-event timestamp checks then run against this immutable snapshot.
#[derive(Clone, Default)]
pub(crate) struct EventKeyMetadataCache {
	records: Arc<HashMap<OwnedServerName, Vec<conduwuit_mtxdb::server_keys::ServerKey>>>,
}

pub(super) struct RetainedKeyHistory {
	by_key: HashMap<slipstream::OwnedServerSigningKeyId, Vec<RetainedKeyBody>>,
}

#[derive(Default)]
pub(super) struct KeyHistoryCache {
	generations: HashMap<OwnedServerName, u64>,
	histories: HashMap<OwnedServerName, (u64, Arc<RetainedKeyHistory>)>,
}

struct RetainedKeyBody {
	body: Base64,
	valid_until_ts: Option<u64>,
	expired_ts: Option<u64>,
}

const MAX_CACHED_KEY_HISTORIES: usize = 16;

impl EventKeyMetadataCache {
	fn get(&self, origin: &ServerName) -> Option<&[conduwuit_mtxdb::server_keys::ServerKey]> {
		self.records.get(origin).map(Vec::as_slice)
	}
}

#[implement(super::Service)]
pub(crate) async fn event_key_metadata_for_events(
	&self,
	events: &[(slipstream::OwnedEventId, CanonicalJsonObject)],
	version: &RoomVersionId,
) -> EventKeyMetadataCache {
	use slipstream::signatures::required_keys;

	let origins: BTreeSet<OwnedServerName> = events
		.iter()
		.filter_map(|(_, event)| required_keys(event, version).ok())
		.flat_map(std::collections::BTreeMap::into_keys)
		.collect();
	let adapter = self.db.mtxdb_keys.clone();
	let metadata = self
		.services
		.server
		.runtime()
		.spawn_blocking(move || {
			origins
				.into_iter()
				.filter_map(|origin| match adapter.read_keys(origin.as_bytes()) {
					| Ok(keys) if keys.iter().any(|key| !key.is_evicted()) =>
						Some((origin, keys)),
					| Ok(_) => None,
					| Err(error) => {
						debug_warn!(%origin, "Failed to preload signing-key metadata: {error}");
						None
					},
				})
				.collect()
		})
		.await
		.unwrap_or_default();

	EventKeyMetadataCache { records: Arc::new(metadata) }
}

#[implement(super::Service)]
pub async fn get_event_keys(
	&self,
	object: &CanonicalJsonObject,
	version: &RoomVersionId,
) -> Result<PubKeyMap> {
	use slipstream::signatures::required_keys;

	let required = match required_keys(object, version) {
		| Ok(required) => required,
		| Err(e) => {
			debug_error!("Failed to determine keys required to verify: {e}");
			return Err!(BadServerResponse("Failed to determine keys required to verify: {e}"));
		},
	};
	trace!(?required, "Keys required to verify event");

	// Extract origin_server_ts to enforce expired key rejection per MSC4499.
	// A key remains valid through its inclusive expired_ts boundary.
	// origin_server_ts is required on all Matrix events; reject if absent/malformed
	// to prevent bypassing the expiry check via crafted events.
	let origin_server_ts = object
		.get("origin_server_ts")
		.and_then(slipstream::json::Value::as_i64)
		.and_then(|ts| u64::try_from(ts).ok())
		.map(MilliSecondsSinceUnixEpoch)
		.ok_or_else(|| err!(BadServerResponse("Event missing or malformed origin_server_ts")))?;

	// Room versions 5 and later require the signing key's valid_until_ts to
	// cover the event's origin_server_ts; versions 1-4 ignore valid_until_ts.
	let validity_policy = validity_policy_for_version(version);

	let mut keys = PubKeyMap::new();
	for (server, key_ids) in &required {
		let pubkeys = self
			.get_pubkeys_for_event(
				server,
				key_ids.iter().map(Borrow::borrow),
				origin_server_ts,
				validity_policy,
			)
			.await;
		keys.insert(server.to_owned(), pubkeys);
	}

	Ok(keys)
}

#[implement(super::Service)]
pub(crate) async fn get_event_keys_with_metadata(
	&self,
	object: &CanonicalJsonObject,
	version: &RoomVersionId,
	metadata: &EventKeyMetadataCache,
) -> Result<PubKeyMap> {
	use slipstream::signatures::required_keys;

	let required = required_keys(object, version).map_err(|error| {
		err!(BadServerResponse("Failed to determine keys required to verify: {error}"))
	})?;
	let event_ts = object
		.get("origin_server_ts")
		.and_then(slipstream::json::Value::as_i64)
		.and_then(|ts| u64::try_from(ts).ok())
		.map(MilliSecondsSinceUnixEpoch)
		.ok_or_else(|| err!(BadServerResponse("Event missing or malformed origin_server_ts")))?;
	let validity_policy = validity_policy_for_version(version);
	let mut keys = PubKeyMap::new();
	for (origin, key_ids) in &required {
		let cached = metadata.get(origin).and_then(|server_keys| {
			pubkeys_from_metadata(server_keys, key_ids, event_ts, validity_policy)
		});
		let mut pubkeys = match cached {
			| Some(pubkeys) => pubkeys,
			| None =>
				self.get_pubkeys_for_event(
					origin,
					key_ids.iter().map(Borrow::borrow),
					event_ts,
					validity_policy,
				)
				.await,
		};
		for key_id in key_ids {
			if pubkeys.contains_key(key_id)
				&& self.is_key_expired_for_event(origin, key_id, event_ts)
			{
				pubkeys.remove(key_id);
			}
		}
		keys.insert(origin.to_owned(), pubkeys);
	}

	Ok(keys)
}

fn pubkeys_from_metadata(
	server_keys: &[conduwuit_mtxdb::server_keys::ServerKey],
	key_ids: &[slipstream::OwnedServerSigningKeyId],
	event_ts: MilliSecondsSinceUnixEpoch,
	validity_policy: ValidUntilPolicy,
) -> Option<PubKeys> {
	let mut keys = PubKeys::new();
	for key_id in key_ids {
		let key = server_keys
			.iter()
			.find(|key| !key.is_evicted() && key.key_id == key_id.as_str().as_bytes())?;

		if let Some(expired_ts) = key.retirement_ts() {
			if expired_ts < event_ts.0 {
				return None;
			}
			keys.insert(key_id.clone(), Base64::new(key.key.clone()));
			continue;
		}

		// MSC4499: each key record carries its own validity window. The
		// reconstructed payload's top-level `valid_until_ts` is only the
		// newest of them and must not make an older, expired key look valid.
		if validity_policy == ValidUntilPolicy::Enforce && key.valid_until_ts < event_ts.0 {
			// Preserve the normal path's one-time refresh when a cached key record
			// does not cover this event timestamp.
			return None;
		}
		keys.insert(key_id.clone(), Base64::new(key.key.clone()));
	}

	Some(keys)
}

#[implement(super::Service)]
pub async fn get_pubkeys<'a, S, K>(&self, batch: S) -> PubKeyMap
where
	S: Iterator<Item = (&'a ServerName, K)> + Send,
	K: Iterator<Item = &'a ServerSigningKeyId> + Send,
{
	let mut keys = PubKeyMap::new();
	for (server, key_ids) in batch {
		let pubkeys = self.get_pubkeys_for(server, key_ids).await;
		keys.insert(server.into(), pubkeys);
	}

	keys
}

#[implement(super::Service)]
pub async fn get_pubkeys_for<'a, I>(&self, origin: &ServerName, key_ids: I) -> PubKeys
where
	I: Iterator<Item = &'a ServerSigningKeyId> + Send,
{
	let mut keys = PubKeys::new();
	for key_id in key_ids {
		if let Ok(verify_key) = self.get_verify_key(origin, key_id).await {
			keys.insert(key_id.into(), verify_key.key);
		}
	}

	keys
}

/// Like `get_pubkeys_for`, but filters keys based on the event timestamp.
/// Per MSC4499, keys in `old_verify_keys` are excluded only when
/// `origin_server_ts` is greater than `expired_ts`. `valid_until_ts` is enforced according to
/// `validity_policy`: when enforced, the event timestamp must be covered by
/// the key's validity window.
#[implement(super::Service)]
pub(super) async fn get_pubkeys_for_event<'a, I>(
	&self,
	origin: &ServerName,
	key_ids: I,
	origin_server_ts: MilliSecondsSinceUnixEpoch,
	validity_policy: ValidUntilPolicy,
) -> PubKeys
where
	I: Iterator<Item = &'a ServerSigningKeyId> + Send,
{
	let mut keys = PubKeys::new();

	for key_id in key_ids {
		if let Ok(verify_key) = self.get_verify_key(origin, key_id).await {
			if self.is_key_expired_for_event(origin, key_id, origin_server_ts) {
				debug_warn!(
					%origin, %key_id,
					"Rejecting expired key for event verification \
					 (key expired before event origin_server_ts)"
				);
				continue;
			}
			if validity_policy == ValidUntilPolicy::Enforce
				&& !self
					.is_key_valid_for_event(origin, key_id, origin_server_ts)
					.await
			{
				debug_warn!(
					%origin, %key_id,
					"Rejecting key for event verification (key valid_until_ts is before \
					 event origin_server_ts)"
				);
				continue;
			}
			keys.insert(key_id.into(), verify_key.key);
		}
	}

	keys
}

/// Whether the origin's key record is valid until at least the event's
/// `origin_server_ts` (room version 5 and later). A record that does not cover
/// it may only be stale, so the origin is asked for a fresh one before the key
/// is refused. A retired key is judged by its `expired_ts` instead, and an
/// origin without a stored record has no validity window to enforce. Other
/// cache read errors fail closed and reject the key.
#[implement(super::Service)]
async fn is_key_valid_for_event(
	&self,
	origin: &ServerName,
	key_id: &ServerSigningKeyId,
	event_ts: MilliSecondsSinceUnixEpoch,
) -> bool {
	let stale = match self
		.db
		.mtxdb_keys
		.read_key(origin.as_bytes(), key_id.as_str().as_bytes())
	{
		| Ok(Some(key)) => {
			// A retired key is judged by its `expired_ts` instead.
			key.retirement_ts().is_none() && key.valid_until_ts < event_ts.0
		},
		// An origin without a stored record has no validity window to enforce.
		| Ok(None) => return true,
		| Err(error) => {
			warn!(%origin, "Failed to read cached signing-key validity; refusing key: {error}");
			return false;
		},
	};
	if !stale {
		return true;
	}

	let Ok(raw) = self
		.server_request_coalesced(origin, Some(event_ts), &[key_id])
		.await
	else {
		return false;
	};
	if let Err(e) = self
		.add_signing_keys(&raw, super::FetchSource::Direct)
		.await
	{
		debug_error!("Failed to add refreshed signing keys: {e}");
		return false;
	}

	match self
		.db
		.mtxdb_keys
		.read_key(origin.as_bytes(), key_id.as_str().as_bytes())
	{
		| Ok(Some(key)) => {
			// MSC4499: use this key's own validity timestamp, not the newest
			// timestamp among all of the origin's keys.
			key.retirement_ts().is_some() || key.valid_until_ts >= event_ts.0
		},
		| Ok(None) => true,
		| Err(error) => {
			warn!(%origin, "Failed to read refreshed signing-key validity; refusing key: {error}");
			false
		},
	}
}

/// Checks if a key from old_verify_keys has an expired_ts that is at or before
/// the given event timestamp, meaning it should not be used to verify that
/// event.
#[implement(super::Service)]
fn is_key_expired_for_event(
	&self,
	origin: &ServerName,
	key_id: &ServerSigningKeyId,
	event_ts: MilliSecondsSinceUnixEpoch,
) -> bool {
	let native = match self
		.db
		.mtxdb_keys
		.read_key(origin.as_bytes(), key_id.as_str().as_bytes())
	{
		| Ok(Some(key)) => key,
		| Ok(None) => return false,
		| Err(error) => {
			warn!(%origin, "Failed to read cached signing-key retirement; refusing key: {error}");
			return true;
		},
	};

	let history = match self.retained_key_history(origin) {
		| Ok(history) => history,
		| Err(error) => {
			warn!(%origin, "Failed to read signing-key history; refusing key: {error}");
			return true;
		},
	};
	let history_expired_ts = history.by_key.get(key_id).and_then(|bodies| {
		bodies
			.iter()
			.find(|body| body.body.as_bytes() == native.key)
			.and_then(|body| body.expired_ts)
	});
	let greatest_expired_ts = [native.retirement_ts(), history_expired_ts]
		.into_iter()
		.flatten()
		.max();

	greatest_expired_ts.is_some_and(|expired_ts| event_ts.0 > expired_ts)
}

#[implement(super::Service)]
fn retained_key_history(&self, origin: &ServerName) -> Result<Arc<RetainedKeyHistory>> {
	loop {
		let generation = {
			let cache = self
				.key_history
				.read()
				.unwrap_or_else(std::sync::PoisonError::into_inner);
			let generation = cache.generations.get(origin).copied().unwrap_or_default();
			if let Some((cached_generation, history)) = cache.histories.get(origin)
				&& *cached_generation == generation
			{
				return Ok(history.clone());
			}
			generation
		};

		let mut history = RetainedKeyHistory { by_key: HashMap::new() };
		for raw in self.signed_payloads_for_sync(origin)? {
			let keys: ServerSigningKeys = match raw.deserialize() {
				| Ok(keys) if keys.server_name == *origin => keys,
				| _ => continue,
			};
			for (key_id, key) in keys.verify_keys {
				merge_retained_key_body(
					&mut history.by_key,
					key_id,
					key.key,
					Some(keys.valid_until_ts.0),
					None,
				);
			}
			for (key_id, key) in keys.old_verify_keys {
				// Ignore malformed retirement timestamps everywhere we consume
				// retained history, not only when the native index was first built.
				const FUTURE_EXPIRED_TS_SKEW_MS: u64 = 5 * 60 * 1000;
				if key.expired_ts.0
					> MilliSecondsSinceUnixEpoch::now()
						.0
						.saturating_add(FUTURE_EXPIRED_TS_SKEW_MS)
				{
					continue;
				}
				merge_retained_key_body(
					&mut history.by_key,
					key_id,
					key.key,
					None,
					Some(key.expired_ts.0),
				);
			}
		}
		let history = Arc::new(history);
		let mut cache = self
			.key_history
			.write()
			.unwrap_or_else(std::sync::PoisonError::into_inner);
		if cache.generations.get(origin).copied().unwrap_or_default() != generation {
			continue;
		}
		if !cache.histories.contains_key(origin)
			&& cache.histories.len() >= MAX_CACHED_KEY_HISTORIES
		{
			if let Some(evict) = cache.histories.keys().next().cloned() {
				cache.histories.remove(&evict);
			}
		}
		cache
			.histories
			.insert(origin.to_owned(), (generation, history.clone()));
		return Ok(history);
	}
}

pub(super) fn invalidate_key_history(service: &super::Service, origin: &ServerName) {
	let mut cache = service
		.key_history
		.write()
		.unwrap_or_else(std::sync::PoisonError::into_inner);
	let generation = cache.generations.entry(origin.to_owned()).or_default();
	*generation = generation.saturating_add(1);
	cache.histories.remove(origin);
}

fn merge_retained_key_body(
	by_key: &mut HashMap<slipstream::OwnedServerSigningKeyId, Vec<RetainedKeyBody>>,
	key_id: slipstream::OwnedServerSigningKeyId,
	body: Base64,
	valid_until_ts: Option<u64>,
	expired_ts: Option<u64>,
) {
	let bodies = by_key.entry(key_id).or_default();
	if let Some(existing) = bodies.iter_mut().find(|existing| existing.body == body) {
		existing.valid_until_ts = max_option(existing.valid_until_ts, valid_until_ts);
		existing.expired_ts = max_option(existing.expired_ts, expired_ts);
	} else {
		bodies.push(RetainedKeyBody { body, valid_until_ts, expired_ts });
	}
}

fn max_option(left: Option<u64>, right: Option<u64>) -> Option<u64> {
	match (left, right) {
		| (Some(left), Some(right)) => Some(left.max(right)),
		| (Some(value), None) | (None, Some(value)) => Some(value),
		| (None, None) => None,
	}
}

/// Candidate bodies retained from distinct signed observations. MSC4499
/// collisions bind one key ID to multiple observed bodies; event verification
/// must decide which body is valid by checking the event signature itself.
#[implement(super::Service)]
pub(super) fn retained_event_key_bodies(
	&self,
	origin: &ServerName,
	key_id: &ServerSigningKeyId,
	event_ts: MilliSecondsSinceUnixEpoch,
	validity_policy: ValidUntilPolicy,
) -> Vec<Base64> {
	let Ok(history) = self.retained_key_history(origin) else {
		return Vec::new();
	};
	let Some(observations) = history.by_key.get(key_id) else {
		return Vec::new();
	};
	let mut bodies = Vec::new();
	for observation in observations {
		if observation.valid_until_ts.is_some_and(|valid_until_ts| {
			validity_policy == ValidUntilPolicy::Enforce && valid_until_ts < event_ts.0
		}) || observation
			.expired_ts
			.is_some_and(|expired_ts| event_ts.0 > expired_ts)
		{
			continue;
		}
		retain_body(&mut bodies, observation.body.clone(), observation.expired_ts);
	}
	bodies.into_iter().map(|(body, _)| body).collect()
}

fn retain_body(bodies: &mut Vec<(Base64, Option<u64>)>, body: Base64, expired_ts: Option<u64>) {
	if let Some((_, retained_expired_ts)) =
		bodies.iter_mut().find(|(retained, _)| *retained == body)
	{
		if let Some(expired_ts) = expired_ts {
			*retained_expired_ts = Some(retained_expired_ts.unwrap_or_default().max(expired_ts));
		}
	} else {
		bodies.push((body, expired_ts));
	}
}

#[implement(super::Service)]
pub async fn get_verify_key(
	&self,
	origin: &ServerName,
	key_id: &ServerSigningKeyId,
) -> Result<VerifyKey> {
	let notary_first = self.services.server.config.query_trusted_key_servers_first;
	let notary_only = self.services.server.config.only_query_trusted_key_servers;
	let provisional = self.is_provisional_key(origin, key_id);

	// .remove() takes ownership from the temporary map, avoiding a clone
	if !provisional && let Some(result) = self.verify_keys_for(origin).await.remove(key_id) {
		trace!("Found key in cache");
		return Ok(result);
	}

	// A notary observation is only provisional. Resolve it against the origin
	// before using it to verify event signatures, so a direct observation can
	// promote the binding or expose a collision.
	if provisional && !notary_only {
		if let Ok(result) = self.get_verify_key_from_origin(origin, key_id).await {
			return Ok(result);
		}
	}

	if notary_first {
		if let Ok(result) = self.get_verify_key_from_notaries(origin, key_id).await {
			return Ok(result);
		}
	}

	if !notary_only {
		if let Ok(result) = self.get_verify_key_from_origin(origin, key_id).await {
			return Ok(result);
		}
	}

	if !notary_first {
		if let Ok(result) = self.get_verify_key_from_notaries(origin, key_id).await {
			return Ok(result);
		}
	}

	Err!(BadServerResponse(debug_error!(
		%key_id,
		%origin,
		"Failed to fetch federation signing-key"
	)))
}

#[implement(super::Service)]
async fn get_verify_key_from_notaries(
	&self,
	origin: &ServerName,
	key_id: &ServerSigningKeyId,
) -> Result<VerifyKey> {
	for notary in self.services.globals.trusted_servers() {
		if let Ok(server_keys) = self.notary_request(notary, origin).await {
			for server_key in server_keys {
				let server_key = match self
					.add_signing_keys(&server_key, super::FetchSource::Notary)
					.await
				{
					| Ok(patched) => patched,
					| Err(e) => {
						debug_error!("Failed to add signing keys: {e}");
						continue;
					},
				};

				if let Some(result) = extract_key(server_key, key_id) {
					return Ok(result);
				}
			}
		}
	}

	Err!(Request(NotFound("Failed to fetch signing-key from notaries")))
}

#[implement(super::Service)]
async fn get_verify_key_from_origin(
	&self,
	origin: &ServerName,
	key_id: &ServerSigningKeyId,
) -> Result<VerifyKey> {
	if let Ok(server_key) = self.server_request(origin).await {
		let server_key = match self
			.add_signing_keys(&server_key, super::FetchSource::Direct)
			.await
		{
			| Ok(patched) => patched,
			| Err(e) => {
				debug_error!("Failed to add signing keys: {e}");
				return Err!(BadServerResponse("Failed to add signing keys: {e}"));
			},
		};

		if let Some(result) = extract_key(server_key, key_id) {
			return Ok(result);
		}
	}

	Err!(Request(NotFound("Failed to fetch signing-key from origin")))
}

/// Retrieves currently active (non-retired) verify keys for request authentication.
/// Per MSC4499 / Matrix federation specification, requests must only be authenticated
/// with active keys in `verify_keys`, not retired keys in `old_verify_keys`.
#[implement(super::Service)]
pub async fn get_active_verify_key(
	&self,
	origin: &ServerName,
	key_id: &ServerSigningKeyId,
) -> Result<VerifyKey> {
	if self.services.globals.server_is_ours(origin) {
		return self
			.active_verify_keys_for(origin)
			.await
			.remove(key_id)
			.ok_or_else(|| err!(Request(NotFound("Local active signing-key not found"))));
	}

	let notary_first = self.services.server.config.query_trusted_key_servers_first;
	let notary_only = self.services.server.config.only_query_trusted_key_servers;
	let provisional = self.is_provisional_key(origin, key_id);
	let live_direct = if notary_only {
		None
	} else {
		self.live_direct_signed_payload_for(origin).await?
	};
	let live_direct_keys = live_direct
		.as_ref()
		.map(|raw| {
			raw.deserialize().map_err(|error| {
				err!(BadServerResponse("Invalid direct signing-key payload: {error}"))
			})
		})
		.transpose()?;
	let has_unexpired_direct = live_direct_keys
		.as_ref()
		.is_some_and(|keys| keys.valid_until_ts >= MilliSecondsSinceUnixEpoch::now());

	if notary_only {
		if let Ok(cached) = self.merged_signing_keys_for(origin).await {
			if cached.valid_until_ts >= self.minimum_valid_ts() {
				if let Some(result) = self.active_verify_keys_for(origin).await.remove(key_id) {
					trace!("Found active key in trusted-notary cache");
					return Ok(result);
				}
			}
			if cached.old_verify_keys.contains_key(key_id)
				&& !self
					.active_verify_keys_for(origin)
					.await
					.contains_key(key_id)
			{
				return Err!(Request(Forbidden("Signing key {key_id} of {origin} is retired")));
			}
		} else if let Some(result) = self.active_verify_keys_for(origin).await.remove(key_id) {
			return Ok(result);
		}
	} else if let Some(live) = live_direct_keys {
		if live.server_name == *origin && live.valid_until_ts >= MilliSecondsSinceUnixEpoch::now()
		{
			if let Some(key) = live.verify_keys.get(key_id) {
				return Ok(key.clone());
			}
			if live.old_verify_keys.contains_key(key_id) {
				return Err!(Request(Forbidden("Signing key {key_id} of {origin} is retired")));
			}
		}
	}

	if provisional && !notary_only {
		if let Ok(result) = self
			.get_active_verify_key_from_origin(origin, key_id, false)
			.await
		{
			return Ok(result);
		}
	}

	if notary_first && (notary_only || !has_unexpired_direct) {
		if let Ok(result) = self
			.get_active_verify_key_from_notaries(origin, key_id)
			.await
		{
			return Ok(result);
		}
	}

	if !notary_only {
		if let Ok(result) = self
			.get_active_verify_key_from_origin(origin, key_id, false)
			.await
		{
			return Ok(result);
		}
	}

	if !notary_first && (notary_only || !has_unexpired_direct) {
		if let Ok(result) = self
			.get_active_verify_key_from_notaries(origin, key_id)
			.await
		{
			return Ok(result);
		}
	}

	Err!(BadServerResponse(debug_error!(
		%key_id,
		%origin,
		"Failed to fetch active federation signing-key"
	)))
}

/// Refresh a cached active key after its signature failed verification. This
/// is the recovery path for an origin that reused a key ID with a new body:
/// the initial lookup cannot distinguish a stale binding from an invalid
/// request signature.
#[implement(super::Service)]
pub async fn refresh_active_verify_key(
	&self,
	origin: &ServerName,
	key_id: &ServerSigningKeyId,
) -> Result<VerifyKey> {
	if self.services.server.config.only_query_trusted_key_servers {
		return self
			.get_active_verify_key_from_notaries(origin, key_id)
			.await;
	}
	match self
		.get_active_verify_key_from_origin(origin, key_id, true)
		.await
	{
		| Ok(key) => Ok(key),
		| Err(direct_error) => {
			let live_direct = self.live_direct_signed_payload_for(origin).await?;
			let has_unexpired_direct = live_direct
				.and_then(|raw| raw.deserialize().ok())
				.is_some_and(|keys| keys.valid_until_ts >= MilliSecondsSinceUnixEpoch::now());
			if has_unexpired_direct {
				return Err(direct_error);
			}
			match self
				.get_active_verify_key_from_notaries(origin, key_id)
				.await
			{
				| Ok(key) => Ok(key),
				| Err(notary_error) => {
					debug_error!(
						"Direct key rollover refresh failed ({direct_error}); notary fallback \
						 failed ({notary_error})"
					);
					Err(direct_error)
				},
			}
		},
	}
}

#[implement(super::Service)]
fn is_provisional_key(&self, origin: &ServerName, key_id: &ServerSigningKeyId) -> bool {
	self.db
		.mtxdb_keys
		.read_key(origin.as_bytes(), key_id.as_str().as_bytes())
		.is_ok_and(|key| {
			key.is_some_and(|key| key.tier == conduwuit_mtxdb::server_keys::KeyTier::Provisional)
		})
}

#[implement(super::Service)]
async fn get_active_verify_key_from_notaries(
	&self,
	origin: &ServerName,
	key_id: &ServerSigningKeyId,
) -> Result<VerifyKey> {
	for notary in self.services.globals.trusted_servers() {
		if let Ok(server_keys) = self.notary_request(notary, origin).await {
			for server_key in server_keys {
				let mut server_key = match self
					.add_signing_keys(&server_key, super::FetchSource::Notary)
					.await
				{
					| Ok(patched) => patched,
					| Err(e) => {
						debug_error!("Failed to add signing keys: {e}");
						continue;
					},
				};

				if let Some(result) = server_key.verify_keys.remove(key_id) {
					return Ok(result);
				}
			}
		}
	}

	Err!(Request(NotFound("Failed to fetch active signing-key from notaries")))
}

#[implement(super::Service)]
async fn get_active_verify_key_from_origin(
	&self,
	origin: &ServerName,
	key_id: &ServerSigningKeyId,
	force_refresh: bool,
) -> Result<VerifyKey> {
	let server_key = if force_refresh {
		self.server_request_rollover_coalesced(origin).await
	} else {
		self.server_request(origin).await
	};
	if let Ok(server_key) = server_key {
		let observed: ServerSigningKeys = server_key
			.deserialize()
			.map_err(|error| err!(BadServerResponse("Invalid signing-key response: {error}")))?;
		let mut server_key = match self
			.add_signing_keys(&server_key, super::FetchSource::Direct)
			.await
		{
			| Ok(patched) => patched,
			| Err(e) => {
				debug_error!("Failed to add signing keys: {e}");
				return Err!(BadServerResponse("Failed to add signing keys: {e}"));
			},
		};

		if let Some(result) = observed.verify_keys.get(key_id) {
			return Ok(result.clone());
		}
		if let Some(result) = server_key.verify_keys.remove(key_id) {
			return Ok(result);
		}
	}

	Err!(Request(NotFound("Failed to fetch active signing-key from origin")))
}

#[cfg(test)]
mod tests {
	use slipstream::RoomVersionId;

	use super::{ValidUntilPolicy, validity_policy_for_version};

	#[test]
	fn valid_until_policy_matches_room_version_rules() {
		for version in
			[RoomVersionId::V1, RoomVersionId::V2, RoomVersionId::V3, RoomVersionId::V4]
		{
			assert_eq!(validity_policy_for_version(&version), ValidUntilPolicy::Ignore);
		}
		assert_eq!(validity_policy_for_version(&RoomVersionId::V5), ValidUntilPolicy::Enforce);
	}
}
