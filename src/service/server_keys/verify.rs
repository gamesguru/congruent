use conduwuit::{
	Err, Result, debug_warn, implement,
	matrix::{event::gen_event_id_canonical_json, pdu::RawJson as RawJsonValue},
	trace,
};
use slipstream::{
	CanonicalJsonObject, CanonicalJsonValue, OwnedEventId, OwnedServerName, RoomVersionId,
	ServerName, ServerSigningKeyId, UserId, signatures::Verified, sswire::Base64,
};

/// Extract the origin server(s) from an event and strip all non-origin
/// signatures. Per the Matrix spec, only the origin server's signature is
/// required for verification. Extra signatures added by relay/policy servers
/// (e.g. `asgard.chat`) can cause spurious verification failures when we don't
/// have their signing keys.
///
/// For room versions V1/V2, the "origin" includes both the sender's server and
/// the event_id's server (since event_ids were server-assigned). For V3+,
/// event_ids are content-hash-derived, so only the sender's server matters.
pub(super) fn isolate_origin_signatures(
	event: &CanonicalJsonObject,
	room_version: &RoomVersionId,
) -> CanonicalJsonObject {
	// Extract the sender's server name
	let sender_server: Option<OwnedServerName> = event
		.get("sender")
		.and_then(|v| match v {
			| CanonicalJsonValue::String(s) => UserId::parse(s.as_str()).ok(),
			| _ => None,
		})
		.map(|user_id| user_id.server_name());

	// For V1/V2, event_id is server-assigned (e.g. "$abc:example.com"),
	// so that server's signature is also authoritative.
	let event_id_server: Option<OwnedServerName> = match room_version {
		| RoomVersionId::V1 | RoomVersionId::V2 => event.get("event_id").and_then(|v| match v {
			| CanonicalJsonValue::String(s) => {
				// V1/V2 event_ids look like "$opaque:server.name"
				s.split_once(':')
					.and_then(|(_, srv)| ServerName::parse(srv).ok())
			},
			| _ => None,
		}),
		| _ => None,
	};

	let Some(ref sender) = sender_server else {
		// Can't determine origin — return as-is, let slipstream handle the failure
		return event.clone();
	};

	// The `origin` field identifies the server that created/signed the event.
	// For restricted joins, this differs from the sender (the resident server
	// signs the join event on behalf of the joining user).
	let origin_field_server: Option<OwnedServerName> =
		event.get("origin").and_then(|v| match v {
			| CanonicalJsonValue::String(s) => ServerName::parse(s.as_str()).ok(),
			| _ => None,
		});

	// Build the set of origin servers to retain
	let mut origin_servers: Vec<&ServerName> = vec![sender];
	if let Some(ref eid_server) = event_id_server {
		if eid_server != sender {
			origin_servers.push(eid_server.as_ref());
		}
	}
	if let Some(ref origin_server) = origin_field_server {
		if !origin_servers.iter().any(|s| *s == origin_server.as_str()) {
			origin_servers.push(origin_server.as_ref());
		}
	}

	// For V8+ restricted joins, slipstream requires a signature from the server of
	// the user in `join_authorised_via_users_server`. We must retain it.
	let authorized_server: Option<OwnedServerName> = match room_version {
		| RoomVersionId::V1
		| RoomVersionId::V2
		| RoomVersionId::V3
		| RoomVersionId::V4
		| RoomVersionId::V5
		| RoomVersionId::V6
		| RoomVersionId::V7 => None,
		| _ => event
			.get("content")
			.and_then(|c| c.as_object())
			.and_then(|c| c.get("join_authorised_via_users_server"))
			.and_then(|v| v.as_str())
			.and_then(|s| UserId::parse(s).ok())
			.map(|u| u.server_name()),
	};
	if let Some(ref auth_server) = authorized_server {
		if !origin_servers.iter().any(|s| *s == auth_server.as_str()) {
			origin_servers.push(auth_server.as_ref());
		}
	}

	let mut filtered = event.clone();
	if let Some(CanonicalJsonValue::Object(sigs)) = filtered.get_mut("signatures") {
		let orig_count = sigs.len();
		sigs.retain(|server_name, _| {
			origin_servers
				.iter()
				.any(|origin| server_name == origin.as_str())
		});
		let removed = orig_count.saturating_sub(sigs.len());
		if removed > 0 {
			trace!(
				sender = sender.as_str(),
				removed, "Stripped non-origin signatures before verification"
			);
		}
	}

	filtered
}

#[implement(super::Service)]
pub async fn validate_and_add_event_id(
	&self,
	pdu: &RawJsonValue,
	room_version: &RoomVersionId,
) -> Result<(OwnedEventId, CanonicalJsonObject)> {
	let (event_id, mut value) = gen_event_id_canonical_json(pdu, room_version)?;

	if self
		.services
		.server
		.config
		.bypassed_signature_events
		.contains(&event_id)
	{
		conduwuit::info!(
			"Bypassing signature verification for configured exception event: {event_id}"
		);
	} else if let Err(e) = self
		.verify_event_at(&value, Some(room_version), "validate_and_add_event_id")
		.await
	{
		return Err!(BadServerResponse(debug_error!(
			"Event {event_id} failed verification: {e:?}"
		)));
	}

	value.insert("event_id".into(), CanonicalJsonValue::String(event_id.as_str().into()));

	Ok((event_id, value))
}

#[implement(super::Service)]
pub async fn validate_and_add_event_id_no_fetch(
	&self,
	pdu: &RawJsonValue,
	room_version: &RoomVersionId,
) -> Result<(OwnedEventId, CanonicalJsonObject)> {
	trace!(?pdu, "Validating PDU without fetching keys");
	let (event_id, mut value) = gen_event_id_canonical_json(pdu, room_version)?;
	trace!(event_id = event_id.as_str(), "Generated event ID, checking required keys");
	if !self.required_keys_exist(&value, room_version).await {
		debug_warn!(
			"Event {event_id} is missing required keys, cannot verify without fetching keys"
		);
		return Err!(BadServerResponse(debug_warn!(
			"Event {event_id} cannot be verified: missing keys."
		)));
	}
	trace!("All required keys exist, verifying event");
	if self
		.services
		.server
		.config
		.bypassed_signature_events
		.contains(&event_id)
	{
		conduwuit::info!(
			"Bypassing signature verification for configured exception event: {event_id}"
		);
	} else if let Err(e) = self
		.verify_event_at(&value, Some(room_version), "validate_and_add_event_id_no_fetch")
		.await
	{
		debug_warn!("Event verification failed");
		return Err!(BadServerResponse(debug_error!(
			"Event {event_id} failed verification: {e:?}"
		)));
	}
	trace!("Event verified successfully");

	value.insert("event_id".into(), CanonicalJsonValue::String(event_id.as_str().into()));

	Ok((event_id, value))
}

#[implement(super::Service)]
pub async fn verify_event(
	&self,
	event: &CanonicalJsonObject,
	room_version: Option<&RoomVersionId>,
) -> Result<Verified> {
	self.verify_event_at(event, room_version, "verify_event")
		.await
}

#[implement(super::Service)]
pub async fn verify_event_at(
	&self,
	event: &CanonicalJsonObject,
	room_version: Option<&RoomVersionId>,
	context: &'static str,
) -> Result<Verified> {
	self.verify_event_at_with_metadata(event, room_version, context, None)
		.await
}

#[implement(super::Service)]
pub(crate) async fn verify_event_at_with_metadata(
	&self,
	event: &CanonicalJsonObject,
	room_version: Option<&RoomVersionId>,
	context: &'static str,
	metadata: Option<&super::EventKeyMetadataCache>,
) -> Result<Verified> {
	let room_version = room_version.unwrap_or(&RoomVersionId::V12);

	// Per spec, only the origin server's signature is required.
	// Relay/policy servers (e.g. asgard.chat) may add extra signatures
	// that we don't have keys for, causing spurious verification failures.
	// Strip non-origin signatures before verification.
	let event = isolate_origin_signatures(event, room_version);

	let keys = match metadata {
		| Some(metadata) =>
			self.get_event_keys_with_metadata(&event, room_version, metadata)
				.await?,
		| None => self.get_event_keys(&event, room_version).await?,
	};
	let retry_room_version = room_version.clone();
	let worker_room_version = room_version.clone();
	let (event, keys, initial_result) = self
		.services
		.server
		.runtime()
		.spawn_blocking(move || {
			let result =
				slipstream::signatures::verify_event(&keys, &event, &worker_room_version);
			(event, keys, result)
		})
		.await?;
	let result = match initial_result {
		| Ok(verified) => Ok(verified),
		| Err(original_error) => self
			.verify_with_retained_key_bodies(&event, &retry_room_version, &keys)
			.await
			.map(|(verified, _)| verified)
			.ok_or(original_error),
	};
	if let Err(ref e) = result {
		let event_id = event
			.get("event_id")
			.and_then(|v| v.as_str())
			.unwrap_or("unknown");
		let signatures = event
			.get("signatures")
			.and_then(|v| v.as_object())
			.map(slipstream::codec::to_string)
			.unwrap_or_default();
		// Canonical JSON actually fed into the signature check (post
		// isolate_origin_signatures, pre our own event_id re-insertion) --
		// needed to diff against what the origin actually signed when
		// tracking down canonicalization-mismatch verification failures.
		// Remove once that's resolved; this is deliberately temporary.
		let canonical_json = slipstream::codec::to_string(&event);
		conduwuit::warn!(
			"Signature verification failed for event {event_id} in {context}. Error: {e:?}. \
			 Available keys: {keys:?}. Event signatures: {signatures}. Canonical JSON verified: \
			 {canonical_json}"
		);
	}

	result.map_err(Into::into)
}

/// Returns the result together with the key map that verified the event.
#[implement(super::Service)]
pub(super) async fn verify_with_retained_key_bodies(
	&self,
	event: &CanonicalJsonObject,
	room_version: &RoomVersionId,
	base_keys: &super::PubKeyMap,
) -> Option<(Verified, super::PubKeyMap)> {
	self.verify_with_retained_key_bodies_and_evidence(event, room_version, base_keys, &[])
		.await
}

#[implement(super::Service)]
pub(super) async fn verify_with_retained_key_bodies_and_evidence(
	&self,
	event: &CanonicalJsonObject,
	room_version: &RoomVersionId,
	base_keys: &super::PubKeyMap,
	evidence: &[super::KeyPinEvidence],
) -> Option<(Verified, super::PubKeyMap)> {
	use slipstream::signatures::required_keys;

	let required = required_keys(event, room_version).ok()?;
	let event_ts = event
		.get("origin_server_ts")
		.and_then(slipstream::json::Value::as_i64)
		.and_then(|ts| u64::try_from(ts).ok())
		.map(slipstream::MilliSecondsSinceUnixEpoch)?;
	let validity_policy = super::get::validity_policy_for_version(room_version);
	let mut candidates = vec![base_keys.clone()];
	for (origin, key_ids) in required {
		for key_id in key_ids {
			// Try the body the key record currently binds first, then the
			// retained history and any pending evidence.
			let mut bodies = Vec::new();
			if let Some(current) = base_keys
				.get(&origin)
				.and_then(|server_keys| server_keys.get(&key_id))
				.cloned()
			{
				bodies.push(current);
			}
			for body in self.retained_event_key_bodies(
				&origin,
				&key_id,
				event_ts,
				validity_policy,
				evidence,
			) {
				if !bodies.contains(&body) {
					bodies.push(body);
				}
			}
			if bodies.is_empty() {
				continue;
			}
			let mut expanded = Vec::new();
			for candidate in &candidates {
				for body in &bodies {
					let mut candidate = candidate.clone();
					candidate
						.entry(origin.clone())
						.or_default()
						.insert(key_id.clone(), body.clone());
					expanded.push(candidate);
					if expanded.len() >= 128 {
						break;
					}
				}
				if expanded.len() >= 128 {
					break;
				}
			}
			if !expanded.is_empty() {
				candidates = expanded;
			}
		}
	}
	let room_version = room_version.clone();
	let event = event.clone();
	self.services
		.server
		.runtime()
		.spawn_blocking(move || {
			candidates.into_iter().find_map(|keys| {
				slipstream::signatures::verify_event(&keys, &event, &room_version)
					.ok()
					.map(|verified| (verified, keys))
			})
		})
		.await
		.ok()
		.flatten()
}

/// The object `event`'s signatures cover: its redacted form, with the
/// signatures restored for `verify_json`, which checks what it is given.
fn redacted_for_signature_check(
	event: &CanonicalJsonObject,
	room_version: &RoomVersionId,
	origin: &ServerName,
	key_id: &ServerSigningKeyId,
) -> Option<CanonicalJsonObject> {
	let mut event = event.clone();
	if !matches!(room_version, RoomVersionId::V1 | RoomVersionId::V2) {
		event.remove("event_id");
	}
	let CanonicalJsonValue::Object(all_signatures) = event.get("signatures")? else {
		return None;
	};
	let CanonicalJsonValue::Object(origin_signatures) = all_signatures.get(origin.as_str())?
	else {
		return None;
	};
	let signature = origin_signatures.get(key_id.as_str())?.clone();
	let redacted = rezzy::try_canonical_redacted_json(
		&slipstream::json::Value::Object(event),
		room_version.as_str(),
	)
	.ok()?;
	let mut redacted: CanonicalJsonObject = slipstream::codec::from_str(&redacted).ok()?;
	// `verify_json` skips signatures it has no key for, but it errors if none
	// match. Keep only the signature this payload-backed candidate proves, so
	// the check stays scoped even if `keys` ever carries more than one signer.
	let mut origin_signatures = CanonicalJsonObject::new();
	origin_signatures.insert(key_id.to_string(), signature);
	let mut signatures = CanonicalJsonObject::new();
	signatures.insert(origin.to_string(), CanonicalJsonValue::Object(origin_signatures));
	redacted.insert("signatures".to_owned(), CanonicalJsonValue::Object(signatures));
	Some(redacted)
}

/// Whether `body` validates the signature from `origin` under `key_id` on
/// `redacted`, as returned by `redacted_for_signature_check`.
fn body_verifies_signature(
	redacted: &CanonicalJsonObject,
	origin: &ServerName,
	key_id: &ServerSigningKeyId,
	body: &Base64,
) -> bool {
	let mut keys = super::PubKeyMap::new();
	let mut set = super::PubKeys::new();
	set.insert(key_id.to_owned(), body.clone());
	keys.insert(origin.to_owned(), set);
	slipstream::signatures::verify_json(&keys, redacted).is_ok()
}

/// Whether `event` has a signature from `origin` under `key_id` that a
/// payload-backed body can prove. Candidate bodies come from retained signed
/// payloads, pending copies, or `evidence`, and must be eligible at the event's
/// timestamp. Unlike a whole-event check, this is scoped to one origin, so the
/// deferred worker can decide whether to query notaries for that origin alone.
#[implement(super::Service)]
pub fn event_signature_is_backed(
	&self,
	event: &CanonicalJsonObject,
	room_version: &RoomVersionId,
	origin: &ServerName,
	key_id: &ServerSigningKeyId,
	evidence: &[super::KeyPinEvidence],
) -> bool {
	let Some(event_ts) = event
		.get("origin_server_ts")
		.and_then(slipstream::json::Value::as_i64)
		.and_then(|ts| u64::try_from(ts).ok())
		.map(slipstream::MilliSecondsSinceUnixEpoch)
	else {
		return false;
	};
	let Some(redacted) = redacted_for_signature_check(event, room_version, origin, key_id) else {
		return false;
	};
	let validity_policy = super::get::validity_policy_for_version(room_version);
	self.retained_event_key_bodies(origin, key_id, event_ts, validity_policy, evidence)
		.iter()
		.any(|body| body_verifies_signature(&redacted, origin, key_id, body))
}

#[implement(super::Service)]
pub async fn verify_json(
	&self,
	event: &CanonicalJsonObject,
	room_version: Option<&RoomVersionId>,
) -> Result {
	let room_version = room_version.unwrap_or(&RoomVersionId::V12);
	let keys = self.get_event_keys(event, room_version).await?;
	slipstream::signatures::verify_json(&keys, event.clone()).map_err(Into::into)
}

use std::sync::Arc;

use futures::{Stream, StreamExt};

#[implement(super::Service)]
pub fn concurrent_validate_and_add_events<'a, I>(
	self: &Arc<Self>,
	events: I,
	room_version: &'a RoomVersionId,
) -> impl Stream<Item = Result<(OwnedEventId, CanonicalJsonObject)>> + Send + 'a
where
	I: IntoIterator<Item = RawJsonValue> + Send + 'a,
	<I as IntoIterator>::IntoIter: Send,
{
	let server_keys_outer = self.clone();
	futures::stream::iter(events)
		.map(move |pdu: RawJsonValue| {
			let server_keys = server_keys_outer.clone();
			let room_version_id = room_version.clone();
			let runtime = server_keys.services.server.runtime().clone();
			runtime.spawn(async move {
				server_keys
					.validate_and_add_event_id(&pdu, &room_version_id)
					.await
			})
		})
		.buffer_unordered(self.services.server.concurrency_scaled(200))
		.map(
			|res: Result<Result<(OwnedEventId, CanonicalJsonObject)>, conduwuit::JoinError>| {
				res.unwrap_or_else(|e| Err(conduwuit::err!(Database("Join task failed: {e}"))))
			},
		)
}

#[cfg(test)]
mod tests {
	use slipstream::{
		CanonicalJsonObject, CanonicalJsonValue, OwnedServerSigningKeyId, RoomVersionId,
		ServerName,
		signatures::{Ed25519KeyPair, hash_and_sign_event},
		sswire::Base64,
	};

	use super::{body_verifies_signature, redacted_for_signature_check};

	fn signed_event(
		room_version: &RoomVersionId,
	) -> (CanonicalJsonObject, Ed25519KeyPair, OwnedServerSigningKeyId) {
		let der = Ed25519KeyPair::generate().unwrap();
		let pair = Ed25519KeyPair::from_der(&der, "test".to_owned()).unwrap();
		let key_id =
			OwnedServerSigningKeyId::parse(format!("ed25519:{}", pair.version())).unwrap();
		// Redaction drops `content.body` and the unknown top-level key, so the
		// signature does not cover the event as written.
		let mut event: CanonicalJsonObject = slipstream::codec::from_str(
			r#"{"type":"m.room.message","room_id":"!r:origin.example",
				"sender":"@a:origin.example","origin_server_ts":1,
				"content":{"msgtype":"m.text","body":"hello"},"extra":true}"#,
		)
		.unwrap();
		if matches!(room_version, RoomVersionId::V1 | RoomVersionId::V2) {
			event.insert(
				"event_id".to_owned(),
				CanonicalJsonValue::String("$event:origin.example".into()),
			);
		}
		hash_and_sign_event("origin.example", &pair, &mut event, room_version).unwrap();
		let other_der = Ed25519KeyPair::generate().unwrap();
		let other = Ed25519KeyPair::from_der(&other_der, "other".to_owned()).unwrap();
		hash_and_sign_event("relay.example", &other, &mut event, room_version).unwrap();
		(event, pair, key_id)
	}

	#[test]
	fn matching_body_verifies_redacted_signature_without_relay_keys() {
		let room_version = RoomVersionId::V12;
		let (event, pair, key_id) = signed_event(&room_version);
		let origin = ServerName::parse("origin.example").unwrap();
		let redacted =
			redacted_for_signature_check(&event, &room_version, &origin, &key_id).unwrap();
		assert!(body_verifies_signature(
			&redacted,
			&origin,
			&key_id,
			&Base64::new(pair.public_key().to_vec()),
		));
	}

	#[test]
	fn another_body_does_not_verify_the_signature() {
		let room_version = RoomVersionId::V12;
		let (event, _pair, key_id) = signed_event(&room_version);
		let origin = ServerName::parse("origin.example").unwrap();
		let redacted =
			redacted_for_signature_check(&event, &room_version, &origin, &key_id).unwrap();
		let der = Ed25519KeyPair::generate().unwrap();
		let other = Ed25519KeyPair::from_der(&der, "test".to_owned()).unwrap();
		assert!(!body_verifies_signature(
			&redacted,
			&origin,
			&key_id,
			&Base64::new(other.public_key().to_vec()),
		));
	}

	#[test]
	fn v1_and_v2_signatures_keep_the_event_id() {
		for room_version in [RoomVersionId::V1, RoomVersionId::V2] {
			let (event, pair, key_id) = signed_event(&room_version);
			let origin = ServerName::parse("origin.example").unwrap();
			let redacted =
				redacted_for_signature_check(&event, &room_version, &origin, &key_id).unwrap();
			assert_eq!(redacted.get("event_id"), event.get("event_id"));
			assert!(body_verifies_signature(
				&redacted,
				&origin,
				&key_id,
				&Base64::new(pair.public_key().to_vec()),
			));
		}
	}
}
