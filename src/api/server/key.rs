use std::{
	collections::{BTreeMap, HashSet},
	mem::take,
	time::{Duration, SystemTime},
};

use conduwuit::{Error, Result, err, utils::timepoint_from_now};
use sha2::{Digest, Sha256};
use slipstream::{
	MilliSecondsSinceUnixEpoch, Signatures,
	api::{
		OutgoingResponse,
		client::error::ErrorKind,
		federation::discovery::{
			OldVerifyKey, ServerSigningKeys, get_remote_server_keys,
			get_remote_server_keys_batch, get_server_keys,
		},
	},
	codec,
	sswire::Raw,
};

use crate::{
	Ruma,
	router::{
		ApiError,
		extract::State,
		response::{IntoResponse, Response},
	},
};

/// # `GET /_matrix/key/v2/server`
///
/// Gets the public signing keys of this server.
///
/// - Matrix does not support invalidating public keys, so the key returned by
///   this will be valid forever.
// Response type for this endpoint is Json because we need to calculate a
// signature for the response
pub(crate) async fn get_server_keys_route(
	State(services): State<crate::State>,
) -> std::result::Result<impl IntoResponse, ApiError> {
	let server_key = get_our_signing_keys(&services).await;
	let server_key = Raw::new(&server_key)?;
	let response = get_server_keys::v2::Response::new(server_key)
		.try_into_http_response::<Vec<u8>>()
		.map(|mut response| take(response.body_mut()))?;
	let body = std::str::from_utf8(&response)
		.map_err(|_| err!(Request(BadJson("Invalid UTF-8 in signing-key response."))))?;
	let mut response = codec::from_str(body)?;

	services.server_keys.sign_json(&mut response)?;

	Ok(crate::json_util::json_response(codec::to_value(&response)))
}

fn valid_until_ts() -> MilliSecondsSinceUnixEpoch {
	let dur = Duration::from_hours(168);
	let timepoint = timepoint_from_now(dur).expect("SystemTime should not overflow");
	MilliSecondsSinceUnixEpoch::from_system_time(timepoint).expect("UInt should not overflow")
}

fn expires_ts() -> MilliSecondsSinceUnixEpoch {
	let timepoint = SystemTime::now();
	MilliSecondsSinceUnixEpoch::from_system_time(timepoint).expect("UInt should not overflow")
}

/// # `GET /_matrix/key/v2/server/{keyId}`
///
/// Gets the public signing keys of this server.
///
/// - Matrix does not support invalidating public keys, so the key returned by
///   this will be valid forever.
pub(crate) async fn get_server_keys_deprecated_route(
	State(services): State<crate::State>,
) -> Response {
	match get_server_keys_route(State(services)).await {
		| Ok(response) => response.into_response(),
		| Err(error) => error.into_response(),
	}
}

async fn get_our_signing_keys(services: &crate::State) -> ServerSigningKeys {
	let server_name = services.globals.server_name();
	let active_key_id = services.server_keys.active_key_id();
	let mut all_keys = services.server_keys.verify_keys_for(server_name).await;

	let verify_keys = all_keys
		.remove_entry(active_key_id)
		.expect("active verify_key is missing");

	let old_verify_keys = all_keys
		.into_iter()
		.map(|(id, key)| (id, OldVerifyKey::new(expires_ts(), key.key)))
		.collect();

	ServerSigningKeys {
		verify_keys: [verify_keys].into(),
		old_verify_keys,
		server_name: server_name.to_owned(),
		valid_until_ts: valid_until_ts(),
		signatures: Signatures::new(),
	}
}

async fn sign_signing_keys(
	services: &crate::State,
	server_keys: &Raw<ServerSigningKeys>,
) -> Result<Raw<ServerSigningKeys>> {
	let json = server_keys.json()?;
	let mut keys_obj: slipstream::CanonicalJsonObject = codec::from_value(&json)?;
	services.server_keys.sign_json(&mut keys_obj)?;
	Ok(Raw::from_value(&keys_obj))
}

fn select_server_key_response(
	raw_server_key: Option<Raw<ServerSigningKeys>>,
) -> Result<Raw<ServerSigningKeys>> {
	// A retained origin payload is already signed over its exact key maps and
	// validity window. The notary adds its own signature after selection; never
	// splice native records into this payload and leave the origin signature
	// attached to bytes the origin did not sign.
	if let Some(raw) = raw_server_key {
		return Ok(raw);
	}
	Err(err!(Request(NotFound("Signing keys not found for server"))))
}

fn select_retained_payload(
	payloads: Vec<Raw<ServerSigningKeys>>,
	minimum_valid_until_ts: Option<MilliSecondsSinceUnixEpoch>,
	requested_key_ids: &[&slipstream::ServerSigningKeyId],
	preferred: Option<Raw<ServerSigningKeys>>,
) -> Option<Raw<ServerSigningKeys>> {
	if let Some(raw) = preferred {
		if let Ok(keys) = raw.deserialize()
			&& minimum_valid_until_ts.is_none_or(|minimum| keys.valid_until_ts >= minimum)
			&& requested_key_ids
				.iter()
				.all(|key_id| payload_contains_requested_key(&keys, key_id))
		{
			return Some(raw);
		}
	}

	payloads
		.into_iter()
		.filter_map(|raw| {
			let keys: ServerSigningKeys = raw.deserialize().ok()?;
			if minimum_valid_until_ts.is_some_and(|minimum| keys.valid_until_ts < minimum) {
				return None;
			}
			if requested_key_ids
				.iter()
				.any(|key_id| !payload_contains_requested_key(&keys, key_id))
			{
				return None;
			}
			let digest = signed_payload_digest(&raw)?;
			Some((keys.valid_until_ts, digest, raw))
		})
		.max_by(|(valid_a, digest_a, _), (valid_b, digest_b, _)| {
			valid_a.cmp(valid_b).then_with(|| digest_b.cmp(digest_a))
		})
		.map(|(_, _, raw)| raw)
}

fn payload_contains_requested_key(
	keys: &ServerSigningKeys,
	key_id: &slipstream::ServerSigningKeyId,
) -> bool {
	keys.verify_keys.contains_key(key_id) || keys.old_verify_keys.contains_key(key_id)
}

fn signed_payload_digest(raw: &Raw<ServerSigningKeys>) -> Option<[u8; 32]> {
	let mut value = raw.json().ok()?;
	if let slipstream::json::Value::Object(ref mut object) = value {
		object.remove("signatures");
		object.remove("unsigned");
	}
	let canonical = slipstream::canonical_json::to_canonical_value(&value).ok()?;
	let canonical = codec::to_string(&canonical);
	Some(Sha256::digest(canonical.as_bytes()).into())
}

/// Select the historical payloads for every requested key in one pass over the
/// retained history. The batch notary endpoint can request many keys for the
/// same server; scanning and parsing the history once per key makes it scale as
/// keys x history.
fn select_historical_payloads_by_key(
	payloads: &[Raw<ServerSigningKeys>],
	requested_key_ids: &HashSet<&slipstream::ServerSigningKeyId>,
) -> std::collections::HashMap<slipstream::OwnedServerSigningKeyId, Vec<Raw<ServerSigningKeys>>> {
	type Candidate = (u64, [u8; 32], Raw<ServerSigningKeys>);
	type PerKey = BTreeMap<Vec<u8>, Candidate>;

	let wanted: HashSet<&str> = requested_key_ids
		.iter()
		.map(|key_id| key_id.as_str())
		.collect();
	let mut active: std::collections::HashMap<slipstream::OwnedServerSigningKeyId, PerKey> =
		std::collections::HashMap::new();
	let mut retired: std::collections::HashMap<slipstream::OwnedServerSigningKeyId, PerKey> =
		std::collections::HashMap::new();
	for raw in payloads {
		let keys: ServerSigningKeys = match raw.deserialize() {
			| Ok(keys) => keys,
			| Err(_) => continue,
		};
		let Some(digest) = signed_payload_digest(raw) else {
			continue;
		};
		for (key_id, key) in &keys.verify_keys {
			if !wanted.contains(key_id.as_str()) {
				continue;
			}
			let rank = (keys.valid_until_ts.0, digest, raw.clone());
			let entries = active.entry(key_id.clone()).or_default();
			let replace =
				entries
					.get(key.key.as_bytes())
					.is_none_or(|(valid, best_digest, _)| {
						rank.0 > *valid || (rank.0 == *valid && rank.1 < *best_digest)
					});
			if replace {
				entries.insert(key.key.as_bytes().to_vec(), rank);
			}
		}
		for (key_id, key) in &keys.old_verify_keys {
			if !wanted.contains(key_id.as_str()) {
				continue;
			}
			let rank = (key.expired_ts.0, digest, raw.clone());
			let entries = retired.entry(key_id.clone()).or_default();
			let replace =
				entries
					.get(key.key.as_bytes())
					.is_none_or(|(expired, best_digest, _)| {
						rank.0 > *expired || (rank.0 == *expired && rank.1 < *best_digest)
					});
			if replace {
				entries.insert(key.key.as_bytes().to_vec(), rank);
			}
		}
	}

	let mut selected = std::collections::HashMap::new();
	for (key_id, active) in active {
		let mut ordered: Vec<(Vec<u8>, bool, Raw<ServerSigningKeys>)> = active
			.into_iter()
			.map(|(body, (_, _, raw))| (body, false, raw))
			.collect();
		if let Some(retired) = retired.remove(&key_id) {
			ordered.extend(
				retired
					.into_iter()
					.map(|(body, (_, _, raw))| (body, true, raw)),
			);
		}
		ordered.sort_by(|left, right| left.0.cmp(&right.0).then_with(|| left.1.cmp(&right.1)));
		let mut seen = HashSet::new();
		let ordered = ordered
			.into_iter()
			.filter_map(|(_, _, raw)| {
				let digest = signed_payload_digest(&raw)?;
				seen.insert(digest).then_some(raw)
			})
			.collect();
		selected.insert(key_id, ordered);
	}
	// A key that only appears as retired still needs its historical payloads.
	for (key_id, retired) in retired {
		let mut ordered: Vec<(Vec<u8>, Raw<ServerSigningKeys>)> = retired
			.into_iter()
			.map(|(body, (_, _, raw))| (body, raw))
			.collect();
		ordered.sort_by(|left, right| left.0.cmp(&right.0));
		let mut seen = HashSet::new();
		let ordered = ordered
			.into_iter()
			.filter_map(|(_, raw)| {
				let digest = signed_payload_digest(&raw)?;
				seen.insert(digest).then_some(raw)
			})
			.collect();
		selected.insert(key_id, ordered);
	}
	selected
}

async fn get_signing_keys_for(
	services: &crate::State,
	server_name: &slipstream::ServerName,
	minimum_valid_until_ts: Option<MilliSecondsSinceUnixEpoch>,
	requested_key_ids: &[&slipstream::ServerSigningKeyId],
) -> Result<Raw<ServerSigningKeys>> {
	if services.globals.server_is_ours(server_name) {
		return Raw::new(&get_our_signing_keys(services).await).map_err(Into::into);
	}
	let preferred = services
		.server_keys
		.live_direct_signed_payload_for(server_name)
		.await?;

	let mut raw_server_key = match services.server_keys.signed_payloads_for(server_name).await {
		| Ok(payloads) => {
			let has_retained = !payloads.is_empty();
			let selected = select_retained_payload(
				payloads,
				minimum_valid_until_ts,
				requested_key_ids,
				preferred.clone(),
			);
			if selected.is_none() && !has_retained {
				match services.server_keys.raw_signing_keys_for(server_name).await {
					| Ok(raw) => select_retained_payload(
						vec![raw],
						minimum_valid_until_ts,
						requested_key_ids,
						preferred.clone(),
					),
					| Err(ref error) if error.is_not_found() => None,
					| Err(error) => return Err(error),
				}
			} else {
				selected
			}
		},
		| Err(e) => return Err(e),
	};
	let merged_server_key = match services
		.server_keys
		.merged_signing_keys_for(server_name)
		.await
	{
		| Ok(keys) => Some(keys),
		| Err(ref e) if e.is_not_found() => None,
		| Err(e) => return Err(e),
	};

	let needs_fetch = match &merged_server_key {
		| Some(keys) => {
			// Re-fetch if any requested key ID is missing from the cached payload
			let missing_requested_key = requested_key_ids.iter().any(|kid| {
				!keys.verify_keys.contains_key(*kid) && !keys.old_verify_keys.contains_key(*kid)
			});

			if missing_requested_key {
				true
			} else if let Some(min_valid) = minimum_valid_until_ts {
				keys.valid_until_ts < min_valid
			} else {
				false
			}
		},
		| None => true,
	};

	if needs_fetch {
		match services
			.server_keys
			.server_request_coalesced(server_name, minimum_valid_until_ts, requested_key_ids)
			.await
		{
			| Ok(new_keys) => match services
				.server_keys
				.add_signing_keys(&new_keys, conduwuit_service::server_keys::FetchSource::Direct)
				.await
			{
				| Ok(_patched_keys) => {
					// The fetch may have refreshed the stored payload (for example
					// `valid_until_ts`) without changing the key maps. Re-read it so
					// the selection below compares against what is actually stored.
					let retained =
						match services.server_keys.signed_payloads_for(server_name).await {
							| Ok(payloads) => {
								let preferred = services
									.server_keys
									.live_direct_signed_payload_for(server_name)
									.await?;
								select_retained_payload(
									payloads,
									minimum_valid_until_ts,
									requested_key_ids,
									preferred,
								)
							},
							| Err(_) => None,
						};
					// If retained history declined the response (for example because
					// its quota is full), serve the freshly fetched signed payload
					// rather than the stale selection or a NotFound.
					raw_server_key = retained.or(Some(new_keys));
				},
				| Err(e) => conduwuit::warn!("add_signing_keys failed for {server_name}: {e}"),
			},
			| Err(e) => {
				conduwuit::warn!("server_request_coalesced failed for {server_name}: {e}");
			},
		}
	}

	// The signed payload history preserves origin signatures, but native key
	// metadata remains authoritative for quota eviction. Do not resurrect an
	// explicitly evicted key from an older payload.
	for key_id in requested_key_ids {
		if !services
			.server_keys
			.verify_key_exists(server_name, key_id)
			.await
		{
			return Err(err!(Request(NotFound("Requested signing key was evicted"))));
		}
	}

	select_server_key_response(raw_server_key)
}

/// # `GET /_matrix/key/v2/query/{serverName}`
///
/// Query keys of a remote server via this notary server.
pub(crate) async fn get_remote_server_keys_route(
	State(services): State<crate::State>,
	body: Ruma<get_remote_server_keys::v2::Request>,
) -> Result<get_remote_server_keys::v2::Response> {
	// Spec: if `minimum_valid_until_ts` is not supplied, the notary MUST use the
	// current time.
	let minimum_valid_until_ts = body
		.minimum_valid_until_ts
		.unwrap_or_else(MilliSecondsSinceUnixEpoch::now);
	let server_key =
		get_signing_keys_for(&services, &body.server_name, Some(minimum_valid_until_ts), &[])
			.await?;
	let signed_key = sign_signing_keys(&services, &server_key).await?;

	Ok(get_remote_server_keys::v2::Response { server_keys: vec![signed_key] })
}

/// # `POST /_matrix/key/v2/query`
///
/// Query keys of multiple remote servers via this notary server.
pub(crate) async fn get_remote_server_keys_batch_route(
	State(services): State<crate::State>,
	body: Ruma<get_remote_server_keys_batch::v2::Request>,
) -> Result<get_remote_server_keys_batch::v2::Response> {
	let mut response_keys = Vec::new();

	for (server_name, key_ids) in &body.server_keys {
		let mut requests: Vec<(
			Option<&slipstream::ServerSigningKeyId>,
			Option<MilliSecondsSinceUnixEpoch>,
			bool,
		)> = Vec::new();
		if key_ids.is_empty() {
			requests.push((None, None, false));
		} else {
			for (key_id, criteria) in key_ids {
				let include_historical = parse_include_historical(
					body.json_body.as_ref(),
					server_name.as_str(),
					key_id.as_str(),
				)?;
				requests.push((
					Some(key_id),
					criteria.minimum_valid_until_ts,
					include_historical,
				));
			}
		}
		let historical_keys: HashSet<&slipstream::ServerSigningKeyId> = requests
			.iter()
			.filter(|(_, _, include_historical)| *include_historical)
			.filter_map(|(key_id, ..)| *key_id)
			.collect();
		let historical = if historical_keys.is_empty() {
			std::collections::HashMap::new()
		} else {
			match services.server_keys.signed_payloads_for(server_name).await {
				| Ok(retained) => select_historical_payloads_by_key(&retained, &historical_keys),
				| Err(_) => std::collections::HashMap::new(),
			}
		};

		let mut seen = HashSet::new();
		for (key_id, minimum_valid_until_ts, include_historical) in requests {
			let requested_key_ids = key_id.into_iter().collect::<Vec<_>>();
			let mut payloads = Vec::new();
			if let Ok(server_key) = get_signing_keys_for(
				&services,
				server_name,
				minimum_valid_until_ts,
				&requested_key_ids,
			)
			.await
			{
				payloads.push(server_key);
			}
			if include_historical {
				// Native key retention is authoritative: an evicted requested key
				// must not be resurrected from an older retained payload.
				let mut retained_requested = true;
				for key_id in &requested_key_ids {
					if !services
						.server_keys
						.verify_key_exists(server_name, key_id)
						.await
					{
						retained_requested = false;
						break;
					}
				}
				if retained_requested
					&& let Some(key_id) = key_id
					&& let Some(selected) = historical.get(key_id)
				{
					payloads.extend(selected.iter().cloned());
				}
			}
			for payload in payloads {
				let Some(digest) = signed_payload_digest(&payload) else {
					continue;
				};
				if !seen.insert(digest) {
					continue;
				}
				match sign_signing_keys(&services, &payload).await {
					| Ok(signed_key) => response_keys.push(signed_key),
					| Err(e) => {
						conduwuit::warn!("Failed to sign server keys for {server_name}: {e}");
					},
				}
			}
		}
	}

	Ok(get_remote_server_keys_batch::v2::Response { server_keys: response_keys })
}

fn parse_include_historical(
	json_body: Option<&slipstream::json::Value>,
	server_name: &str,
	key_id: &str,
) -> Result<bool> {
	let criteria = json_body
		.and_then(|json| json.get("server_keys"))
		.and_then(|servers| servers.get(server_name))
		.and_then(|server| server.get(key_id));
	let Some(criteria) = criteria else {
		return Ok(false);
	};
	let read_flag = |name: &str| -> Result<Option<bool>> {
		criteria
			.get(name)
			.map(|value| {
				value.as_bool().ok_or_else(|| {
					Error::BadRequest(
						ErrorKind::InvalidParam,
						"include_historical must be a boolean",
					)
				})
			})
			.transpose()
	};
	let stable = read_flag("include_historical")?;
	let unstable = read_flag("tk.nutra.msc4499.include_historical")?;
	if stable
		.zip(unstable)
		.is_some_and(|(stable, unstable)| stable != unstable)
	{
		return Err(Error::BadRequest(
			ErrorKind::InvalidParam,
			"Conflicting include_historical values",
		));
	}
	Ok(stable.or(unstable).unwrap_or(false))
}

#[cfg(test)]
mod tests {
	use std::{sync::Arc, time::SystemTime};

	use base64::{Engine as _, engine::general_purpose::STANDARD_NO_PAD};
	use bytes::Bytes;
	use conduwuit_core::{
		Server,
		config::{Config, RawConfig},
		log::{Log, LogLevelReloadHandles, capture::State as CaptureState},
	};
	use http::StatusCode;
	use hyper::Request;
	use slipstream::{
		MilliSecondsSinceUnixEpoch, OwnedServerName, OwnedServerSigningKeyId, Signatures,
		api::federation::discovery::{OldVerifyKey, ServerSigningKeys, VerifyKey},
		json::Value,
		sswire::{Base64, Raw},
	};

	use super::select_server_key_response;
	use crate::server::test_server::TestServer;

	fn key_payload(
		verify_key_id: &str,
		verify_key: &str,
		old_key_id: Option<&str>,
		old_key: Option<&str>,
	) -> ServerSigningKeys {
		let mut verify_keys = std::collections::BTreeMap::new();
		verify_keys.insert(
			verify_key_id.try_into().unwrap(),
			VerifyKey::new(Base64::new(verify_key.as_bytes().to_vec())),
		);

		let old_verify_keys = match (old_key_id, old_key) {
			| (Some(id), Some(key)) => {
				let mut keys = std::collections::BTreeMap::new();
				keys.insert(
					id.try_into().unwrap(),
					OldVerifyKey::new(
						MilliSecondsSinceUnixEpoch::now(),
						Base64::new(key.as_bytes().to_vec()),
					),
				);
				keys
			},
			| _ => std::collections::BTreeMap::new(),
		};

		ServerSigningKeys {
			server_name: "example.com".try_into().unwrap(),
			valid_until_ts: MilliSecondsSinceUnixEpoch(1_700_000_000_000),
			verify_keys,
			old_verify_keys,
			signatures: Signatures::new(),
		}
	}

	fn test_log() -> Log {
		Log {
			reload: LogLevelReloadHandles,
			capture: Arc::new(CaptureState::new()),
		}
	}

	#[test]
	fn unchanged_merge_preserves_raw_notary_payload() {
		let raw = Raw::new(&key_payload("ed25519:active", "AAA", None, None)).unwrap();
		let selected = select_server_key_response(Some(raw.clone())).unwrap();

		assert_eq!(selected.get(), raw.get());
	}

	#[test]
	fn response_preserves_origin_signed_validity() {
		let mut raw_payload = key_payload("ed25519:active", "AAA", None, None);
		raw_payload.valid_until_ts = MilliSecondsSinceUnixEpoch(1_600_000_000_000);
		let raw = Raw::new(&raw_payload).unwrap();
		let expected_raw = raw.clone();
		let selected_raw = select_server_key_response(Some(raw)).unwrap();
		let selected: ServerSigningKeys = selected_raw.deserialize().unwrap();

		assert_eq!(selected.valid_until_ts, MilliSecondsSinceUnixEpoch(1_600_000_000_000));
		assert_eq!(selected_raw.get(), expected_raw.get());
	}

	#[test]
	fn cache_hit_preserves_origin_signed_keys() {
		let raw = Raw::new(&key_payload("ed25519:active", "AAA", None, None)).unwrap();

		let selected = select_server_key_response(Some(raw)).unwrap();
		let selected: ServerSigningKeys = selected.deserialize().unwrap();
		let active_key_id: OwnedServerSigningKeyId = "ed25519:active".try_into().unwrap();
		let old_key_id: OwnedServerSigningKeyId = "ed25519:old".try_into().unwrap();

		assert!(selected.verify_keys.contains_key(&active_key_id));
		assert!(!selected.old_verify_keys.contains_key(&old_key_id));
	}

	#[test]
	fn post_fetch_preserves_origin_signed_payload() {
		let fetched = Raw::new(&key_payload("ed25519:active", "AAA", None, None)).unwrap();

		let selected = select_server_key_response(Some(fetched)).unwrap();
		let selected: ServerSigningKeys = selected.deserialize().unwrap();
		let active_key_id: OwnedServerSigningKeyId = "ed25519:active".try_into().unwrap();
		let historical_key_id: OwnedServerSigningKeyId = "ed25519:historical".try_into().unwrap();

		assert!(selected.verify_keys.contains_key(&active_key_id));
		assert!(!selected.old_verify_keys.contains_key(&historical_key_id));
	}

	#[conduwuit_macros::async_test]
	async fn route_includes_historical_keys_in_json_response() {
		let suffix = SystemTime::now()
			.duration_since(SystemTime::UNIX_EPOCH)
			.expect("system clock is after the Unix epoch")
			.as_nanos();
		let temp_root = std::env::temp_dir()
			.join(format!("conduwuit-key-test-{}-{suffix}", std::process::id()));
		let raw_config = RawConfig::from_toml(&format!(
			"server_name = \"notary.example.com\"\nallow_federation = true\ndatabase_path = \
			 \"{}\"",
			temp_root.to_string_lossy().replace('\\', "/")
		))
		.unwrap();
		let config = Config::new(&raw_config).unwrap();
		let server = Arc::new(Server::new(config, None::<&()>, test_log()));
		let services = conduwuit_service::Services::build(server.clone()).unwrap();
		let origin: OwnedServerName = "keys.example.org".try_into().unwrap();
		let (active_key_id, active_key) = services.server_keys.active_verify_key();
		let valid_until = || {
			MilliSecondsSinceUnixEpoch(
				MilliSecondsSinceUnixEpoch::now()
					.0
					.checked_add(86_400_000)
					.expect("test key validity timestamp overflow"),
			)
		};
		let mut raw = ServerSigningKeys::new(origin.clone(), valid_until());
		raw.verify_keys
			.insert(active_key_id.clone(), active_key.clone());
		let mut merged = ServerSigningKeys::new(origin.clone(), valid_until());
		merged
			.verify_keys
			.insert(active_key_id.clone(), active_key.clone());
		let historical_key_id: OwnedServerSigningKeyId = "ed25519:historical".try_into().unwrap();
		merged.old_verify_keys.insert(
			historical_key_id,
			OldVerifyKey::new(MilliSecondsSinceUnixEpoch::now(), Base64::new(vec![0x22; 32])),
		);
		let sign_origin_payload = |keys: &ServerSigningKeys| -> Raw<ServerSigningKeys> {
			let value = slipstream::codec::to_value(keys);
			let mut object: slipstream::CanonicalJsonObject =
				slipstream::codec::from_value(&value).unwrap();
			slipstream::signatures::sign_json(
				origin.as_str(),
				services.server_keys.keypair(),
				&mut object,
			)
			.unwrap();
			Raw::from_value(&object)
		};
		let raw = sign_origin_payload(&raw);
		let merged = sign_origin_payload(&merged);
		services
			.server_keys
			.add_signing_keys(&raw, conduwuit_service::server_keys::FetchSource::Direct)
			.await
			.unwrap();
		services
			.server_keys
			.add_signing_keys(&merged, conduwuit_service::server_keys::FetchSource::Direct)
			.await
			.unwrap();
		let (state, guard) = conduwuit_service::state::create(services.clone());
		let router =
			crate::router::build(crate::hyper_router::MinimalRouter::new(), &services.server);
		let mut test_server = TestServer::spawn(router, state).await;
		let response = test_server
			.send(
				Request::get(format!(
					"/_matrix/key/v2/query/{origin}?minimum_valid_until_ts={}",
					MilliSecondsSinceUnixEpoch::now().get()
				))
				.body(Bytes::new())
				.unwrap(),
			)
			.await
			.unwrap();
		assert_eq!(response.status(), StatusCode::OK);
		let json: Value = slipstream::codec::from_slice(response.body()).unwrap();
		let signatures = json
			.get("server_keys")
			.and_then(|keys| keys.as_array())
			.and_then(|keys| keys.first())
			.and_then(|key| key.get("signatures"))
			.and_then(|signatures| signatures.as_object())
			.expect("notary response should retain its signatures");
		assert!(!signatures.is_empty());
		let old_key = json
			.get("server_keys")
			.and_then(|keys| keys.as_array())
			.and_then(|keys| keys.first())
			.and_then(|key| key.get("old_verify_keys"))
			.and_then(|keys| keys.get("ed25519:historical"))
			.expect("historical key should be present");
		assert_eq!(
			old_key.get("key").and_then(|key| key.as_str()),
			Some(STANDARD_NO_PAD.encode([0x22; 32]).as_str())
		);
		test_server.task.abort();
		drop(guard);
		let _ = std::fs::remove_dir_all(temp_root);
	}
}
