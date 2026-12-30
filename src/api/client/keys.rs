use std::{
	collections::{BTreeMap, HashMap, HashSet},
	time::Duration,
};

use conduwuit::{
	Err, Error, Result, debug, debug_warn, err, info,
	result::NotFound,
	utils::{IterStream, stream::WidebandExt},
	warn,
};
use conduwuit_service::{Services, users::parse_master_key};
use futures::{StreamExt, stream::FuturesUnordered};
use service::uiaa::Identity;
use slipstream::{
	OneTimeKeyAlgorithm, OwnedDeviceId, OwnedRoomId, OwnedUserId, ServerName, UserId,
	api::{
		client::{
			error::ErrorKind,
			keys::{
				claim_keys, get_key_changes, get_keys, upload_keys,
				upload_signatures::{self},
				upload_signing_keys,
			},
		},
		federation,
	},
	codec,
	encryption::CrossSigningKey,
	sswire::Raw,
};

use crate::{Ruma, json_util::single_field, router::extract::State};

/// # `POST /_matrix/client/r0/keys/upload`
///
/// Publish end-to-end encryption keys for the sender device.
///
/// - Adds one time keys
/// - If there are no device keys yet: Adds device keys (TODO: merge with
///   existing keys?)
pub(crate) async fn upload_keys_route(
	State(services): State<crate::State>,
	body: Ruma<upload_keys::v3::Request>,
) -> Result<upload_keys::v3::Response> {
	let (sender_user, sender_device) = body.sender();

	for (key_id, one_time_key) in &body.one_time_keys {
		if one_time_key
			.deserialize()
			.inspect_err(|e| {
				warn!(
					%key_id,
					%sender_user,
					%sender_device,
					?one_time_key,
					"Invalid one time key JSON submitted by client, skipping: {e}"
				);
			})
			.is_err()
		{
			continue;
		}

		services
			.users
			.add_one_time_key(sender_user, sender_device, key_id, one_time_key)
			.await?;
	}

	for (key_id, fallback_key) in &body.fallback_keys {
		if fallback_key
			.deserialize()
			.inspect_err(|e| {
				debug_warn!(
					%key_id,
					?fallback_key,
					"Invalid one time key JSON submitted by client, skipping: {e}"
				);
			})
			.is_err()
		{
			continue;
		}

		services
			.users
			.add_fallback_key(sender_user, sender_device, key_id, fallback_key, false)
			.await?;
	}

	if let Some(device_keys) = &body.device_keys {
		let deser_device_keys = device_keys.deserialize().map_err(|e| {
			warn!(
				%sender_user,
				%sender_device,
				?device_keys,
				"Invalid device keys JSON uploaded by client: {e}"
			);
			err!(Request(BadJson("Invalid device keys JSON uploaded by client")))
		})?;

		if deser_device_keys.user_id != sender_user {
			warn!(
				%sender_user,
				%sender_device,
				uploaded_user_id = %deser_device_keys.user_id,
				"User ID in uploaded device keys does not match sender"
			);
			return Err!(Request(Unknown(
				"User ID in keys uploaded does not match your own user ID"
			)));
		}
		if deser_device_keys.device_id != sender_device {
			warn!(
				%sender_user,
				%sender_device,
				uploaded_device_id = %deser_device_keys.device_id,
				"Device ID in uploaded device keys does not match sender"
			);
			return Err!(Request(Unknown(
				"Device ID in keys uploaded does not match your own device ID"
			)));
		}

		if let Ok(existing_keys) = services
			.users
			.get_device_keys(sender_user, sender_device)
			.await
			.and_then(|keys| keys.deserialize().map_err(Into::into))
		{
			// NOTE: also serves as a workaround for a nheko bug which omits cross-signing
			// NOTE: signatures when re-uploading the same DeviceKeys.
			if existing_keys.keys == deser_device_keys.keys {
				debug!(
					%sender_user,
					%sender_device,
					?device_keys,
					"Merging cross-signing signatures for re-uploaded exact copy of keys"
				);

				let mut new_device_keys_json = codec::to_value(&device_keys);
				let existing_device_keys_json = codec::to_value(&existing_keys);

				conduwuit_service::users::merge_signatures(
					&mut new_device_keys_json,
					&existing_device_keys_json,
				);

				let merged_keys: Raw<slipstream::encryption::DeviceKeys> =
					Raw::from_value(&new_device_keys_json);

				services
					.users
					.add_device_keys(sender_user, sender_device, &merged_keys)
					.await;
			} else {
				services
					.users
					.add_device_keys(sender_user, sender_device, device_keys)
					.await;
			}
		} else {
			services
				.users
				.add_device_keys(sender_user, sender_device, device_keys)
				.await;
		}
	}

	Ok(upload_keys::v3::Response {
		one_time_key_counts: services
			.users
			.count_one_time_keys(sender_user, sender_device)
			.await,
	})
}

/// # `POST /_matrix/client/r0/keys/query`
///
/// Get end-to-end encryption keys for the given users.
///
/// - Always fetches users from other servers over federation
/// - Gets master keys, self-signing keys, user signing keys and device keys.
/// - The master and self-signing keys contain signatures that the user is
///   allowed to see
pub(crate) async fn get_keys_route(
	State(services): State<crate::State>,
	body: Ruma<get_keys::v3::Request>,
) -> Result<get_keys::v3::Response> {
	let sender_user = body.sender_user();

	get_keys_helper(
		&services,
		Some(sender_user),
		&body.device_keys,
		|u| u == sender_user,
		true, // Always allow local users to see device names of other local users
		body.timeout.unwrap_or(Duration::from_secs(10)),
	)
	.await
}

/// # `POST /_matrix/client/r0/keys/claim`
///
/// Claims one-time keys
pub(crate) async fn claim_keys_route(
	State(services): State<crate::State>,
	body: Ruma<claim_keys::v3::Request>,
) -> Result<claim_keys::v3::Response> {
	claim_keys_helper(
		&services,
		&body.one_time_keys,
		body.timeout.unwrap_or(Duration::from_secs(10)),
	)
	.await
}

/// # `POST /_matrix/client/r0/keys/device_signing/upload`
///
/// Uploads end-to-end key information for the sender user.
///
/// - Requires UIAA to verify password
pub(crate) async fn upload_signing_keys_route(
	State(state): State<crate::State>,
	body: Ruma<upload_signing_keys::v3::Request>,
) -> Result<upload_signing_keys::v3::Response> {
	let services = state.services();
	let (sender_user, sender_device) = body.sender();

	info!(
		target: "cross_signing",
		"Processing /keys/device_signing/upload request from {}/{}",
		sender_user, sender_device
	);

	match check_for_new_keys(
		state,
		sender_user,
		body.self_signing_key.as_ref(),
		body.user_signing_key.as_ref(),
		body.master_key.as_ref(),
	)
	.await
	.inspect_err(|e| debug!(?e))
	{
		| Ok(exists) => {
			if let Some(result) = exists {
				// No-op, they tried to reupload the same set of keys
				// (lost connection for example)
				return Ok(result);
			}
			debug!(
				"Skipping UIA in accordance with MSC3967, the user didn't have any existing keys"
			);
			// Some of the keys weren't found, so we let them upload
		},
		| _ => {
			let _ = services
				.uiaa
				.authenticate_password(&body.auth, Some(Identity::from_user_id(sender_user)))
				.await?;
		},
	}

	services
		.users
		.add_cross_signing_keys(
			sender_user,
			&body.master_key,
			&body.self_signing_key,
			&body.user_signing_key,
			true, // notify so that other users see the new keys
		)
		.await?;

	info!(
		target: "cross_signing",
		"Successfully processed /keys/device_signing/upload from {}",
		sender_user
	);

	Ok(upload_signing_keys::v3::Response {})
}

async fn check_for_new_keys(
	services: crate::State,
	user_id: &UserId,
	self_signing_key: Option<&Raw<CrossSigningKey>>,
	user_signing_key: Option<&Raw<CrossSigningKey>>,
	master_signing_key: Option<&Raw<CrossSigningKey>>,
) -> Result<Option<upload_signing_keys::v3::Response>> {
	debug!("checking for existing keys");
	let mut empty = false;
	if let Some(master_signing_key) = master_signing_key {
		let (key, value) = parse_master_key(user_id, master_signing_key)?;
		let result = services
			.users
			.get_master_key(None, user_id, &|_| true)
			.await;
		if result.is_not_found() {
			empty = true;
		} else {
			let existing_master_key = result?;
			let (existing_key, existing_value) = parse_master_key(user_id, &existing_master_key)?;
			if existing_key != key || existing_value != value {
				return Err!(Request(Forbidden(
					"Tried to change an existing master key, UIA required"
				)));
			}
		}
	}
	if let Some(user_signing_key) = user_signing_key {
		let key = services.users.get_user_signing_key(user_id).await;
		if key.is_not_found() && !empty {
			return Err!(Request(Forbidden(
				"Tried to update an existing user signing key, UIA required"
			)));
		}
		if !key.is_not_found() {
			let existing_signing_key = key?.deserialize()?;
			if existing_signing_key != user_signing_key.deserialize()? {
				return Err!(Request(Forbidden(
					"Tried to change an existing user signing key, UIA required"
				)));
			}
		}
	}
	if let Some(self_signing_key) = self_signing_key {
		let key = services
			.users
			.get_self_signing_key(None, user_id, &|_| true)
			.await;
		if key.is_not_found() && !empty {
			debug!(?key);
			return Err!(Request(Forbidden(
				"Tried to add a new signing key independently from the master key"
			)));
		}
		if !key.is_not_found() {
			let existing_signing_key = key?.deserialize()?;
			if existing_signing_key != self_signing_key.deserialize()? {
				return Err!(Request(Forbidden(
					"Tried to update an existing self signing key, UIA required"
				)));
			}
		}
	}
	if empty {
		return Ok(None);
	}

	Ok(Some(upload_signing_keys::v3::Response {}))
}

/// # `POST /_matrix/client/r0/keys/signatures/upload`
///
/// Uploads end-to-end key signatures from the sender user.
///
/// TODO: clean this timo-code up more and integrate failures. tried to improve
/// it a bit to stop exploding the entire request on bad sigs, but needs way
/// more work.
pub(crate) async fn upload_signatures_route(
	State(services): State<crate::State>,
	body: Ruma<upload_signatures::v3::Request>,
) -> Result<upload_signatures::v3::Response> {
	if body.signed_keys.is_empty() {
		debug!("Empty signed_keys sent in key signature upload");
		return Ok(upload_signatures::v3::Response { failures: BTreeMap::new() });
	}

	let sender_user = body.sender_user();

	for (user_id, keys) in &body.signed_keys {
		for (key_id, key) in keys {
			// `codec::to_value` is infallible, so the old serialization-failure
			// branch is unreachable.
			let key = codec::to_value(key);

			let Some(signatures) = key.get("signatures") else {
				continue;
			};

			let Some(sender_user_val) = signatures.get(sender_user.as_str()) else {
				continue;
			};

			let Some(sender_user_object) = sender_user_val.as_object() else {
				continue;
			};

			for (signature, val) in sender_user_object.clone() {
				let Some(val) = val.as_str().map(ToOwned::to_owned) else {
					continue;
				};
				let signature = (signature, val);

				if let Err(_e) = services
					.users
					.sign_key(user_id, key_id, signature, sender_user)
					.await
					.inspect_err(|e| {
						info!(
							target: "cross_signing",
							"Failed to sign key {} of {} by {}: {}",
							key_id, user_id, sender_user, e
						);
					}) {
					continue;
				}
			}
		}
	}

	Ok(upload_signatures::v3::Response { failures: BTreeMap::new() })
}

/// # `POST /_matrix/client/r0/keys/changes`
///
/// Gets a list of users who have updated their device identity keys since the
/// previous sync token.
///
/// - TODO: left users
pub(crate) async fn get_key_changes_route(
	State(services): State<crate::State>,
	body: Ruma<get_key_changes::v3::Request>,
) -> Result<get_key_changes::v3::Response> {
	let sender_user = body.sender_user();

	let mut device_list_updates = HashSet::new();

	let from = body
		.from
		.parse()
		.map_err(|_| Error::BadRequest(ErrorKind::InvalidParam, "Invalid `from`."))?;

	let to = body
		.to
		.parse()
		.map_err(|_| Error::BadRequest(ErrorKind::InvalidParam, "Invalid `to`."))?;

	device_list_updates.extend(
		services
			.users
			.keys_changed(sender_user, Some(from), Some(to))
			.collect::<Vec<_>>()
			.await,
	);

	let mut rooms_joined = services.rooms.state_cache.rooms_joined(sender_user).boxed();

	while let Some(room_id) = rooms_joined.next().await {
		device_list_updates.extend(
			services
				.users
				.room_keys_changed(&room_id, Some(from), Some(to))
				.map(|(user_id, _)| user_id)
				.collect::<Vec<_>>()
				.await,
		);
	}

	// Users we stopped sharing any room with since `from`; one who still shares
	// a room with us is not reported as gone.
	let mut left = Vec::new();
	let left_candidates: HashSet<_> = services
		.users
		.device_list_left(sender_user, Some(from), Some(to))
		.map(|(user_id, _)| user_id)
		.collect()
		.await;
	for user_id in left_candidates {
		if !services
			.rooms
			.state_cache
			.user_sees_user(sender_user, &user_id)
			.await
		{
			left.push(user_id);
		}
	}

	Ok(get_key_changes::v3::Response {
		changed: device_list_updates.into_iter().collect(),
		left,
	})
}

/// Whether we hear about this remote user's device list changes: they must share
/// a room with one of our users (or have been seen joining a partial-state room).
async fn remote_user_tracked(services: &Services, user_id: &UserId) -> bool {
	let mut rooms: Vec<OwnedRoomId> = services.users.tracked_remote_rooms(user_id);
	rooms.extend(
		services
			.rooms
			.state_cache
			.rooms_joined(user_id)
			.collect::<Vec<_>>()
			.await,
	);
	for room_id in rooms {
		if services
			.rooms
			.state_cache
			.local_users_in_room(&room_id)
			.boxed()
			.next()
			.await
			.is_some()
		{
			return true;
		}
	}

	false
}

pub(crate) async fn get_keys_helper<F>(
	services: &Services,
	sender_user: Option<&UserId>,
	device_keys_input: &BTreeMap<OwnedUserId, Vec<OwnedDeviceId>>,
	allowed_signatures: F,
	include_display_names: bool,
	timeout: Duration,
) -> Result<get_keys::v3::Response>
where
	F: Fn(&UserId) -> bool + Send + Sync,
{
	let mut master_keys = BTreeMap::new();
	let mut self_signing_keys = BTreeMap::new();
	let mut user_signing_keys = BTreeMap::new();
	let mut device_keys = BTreeMap::new();

	let mut get_over_federation = HashMap::new();

	for (user_id, device_ids) in device_keys_input {
		let user_id: &UserId = user_id;

		if !services.globals.user_is_local(user_id) {
			// A tracked user whose keys we already fetched, with no change since,
			// is answered locally without asking their server again.
			if device_ids.is_empty() {
				let tracked = remote_user_tracked(services, user_id).await;
				debug!(target: "keys_cache_debug", %user_id, tracked, "remote_keys_cache: lookup");
				if let Some(cached) = tracked
					.then(|| services.users.cached_remote_keys(user_id))
					.flatten()
				{
					device_keys.insert(user_id.to_owned(), cached.device_keys);
					if let Some(master_key) = cached.master_key {
						master_keys.insert(user_id.to_owned(), master_key);
					}
					if let Some(self_signing_key) = cached.self_signing_key {
						self_signing_keys.insert(user_id.to_owned(), self_signing_key);
					}
					continue;
				}
			}

			get_over_federation
				.entry(user_id.server_name())
				.or_insert_with(Vec::new)
				.push((user_id, device_ids));
			continue;
		}

		let mut container = BTreeMap::new();
		if device_ids.is_empty() {
			let mut devices = services.users.all_device_ids(user_id).boxed();

			while let Some(device_id) = devices.next().await {
				if let Ok(mut keys) = services.users.get_device_keys(user_id, &device_id).await {
					let metadata = services
						.users
						.get_device_metadata(user_id, &device_id)
						.await
						.map_err(|_| {
							err!(Database("all_device_keys contained nonexistent device."))
						})?;

					add_unsigned_device_display_name(&mut keys, metadata, include_display_names)
						.map_err(|_| err!(Database("invalid device keys in database")))?;

					container.insert(device_id.clone(), keys);
				}
			}

			device_keys.insert(user_id.to_owned(), container);
		} else {
			for device_id in device_ids {
				if let Ok(mut keys) = services.users.get_device_keys(user_id, device_id).await {
					let metadata = services
						.users
						.get_device_metadata(user_id, device_id)
						.await
						.map_err(|_| {
							err!(Request(InvalidParam(
								"Tried to get keys for nonexistent device."
							)))
						})?;

					add_unsigned_device_display_name(&mut keys, metadata, include_display_names)
						.map_err(|_| err!(Database("invalid device keys in database")))?;

					container.insert(device_id.to_owned(), keys);
				}
			}
			device_keys.insert(user_id.to_owned(), container);
		}

		if let Ok(master_key) = services
			.users
			.get_master_key(sender_user, user_id, &allowed_signatures)
			.await
		{
			master_keys.insert(user_id.to_owned(), master_key);
		}
		if let Ok(self_signing_key) = services
			.users
			.get_self_signing_key(sender_user, user_id, &allowed_signatures)
			.await
		{
			self_signing_keys.insert(user_id.to_owned(), self_signing_key);
		}
		if Some(user_id) == sender_user {
			if let Ok(user_signing_key) = services.users.get_user_signing_key(user_id).await {
				user_signing_keys.insert(user_id.to_owned(), user_signing_key);
			}
		}
	}

	let mut failures = BTreeMap::new();
	let keys_generation = services.users.remote_keys_generation();

	let futures = get_over_federation
		.into_iter()
		.stream()
		.wide_filter_map(|(server, vec)| async move {
			let requested_users = vec
				.iter()
				.map(|(user_id, _)| user_id.as_str().to_owned())
				.collect::<HashSet<_>>();
			let mut device_keys_input_fed = BTreeMap::new();
			for (user_id, keys) in vec {
				device_keys_input_fed.insert(user_id.to_owned(), keys.clone());
			}

			let request =
				federation::keys::get_keys::v1::Request { device_keys: device_keys_input_fed };
			// Cap the per-server federation wait so a single unreachable (e.g.
			// paused/offline) remote server doesn't stall the whole /keys/query
			// response. Reachable servers answer in milliseconds; an unreachable
			// one would otherwise block up to the connect timeout (default 10s),
			// which cascades into client-side send timeouts. The caller is told
			// about the missing server via `failures` and can retry.
			let fed_timeout = timeout.min(Duration::from_secs(3));
			let response = conduwuit::timeout(
				fed_timeout,
				services.sending.send_federation_request(&server, request),
			)
			.await
			// Need to flatten the Result<Result<V, E>, E> into Result<V, E>
			.map_err(|_| err!(Request(Unknown("Timeout when getting keys over federation."))))
			.and_then(|res| res);

			Some((server, requested_users, response))
		})
		.collect::<FuturesUnordered<_>>()
		.await
		.into_iter();

	for (server, requested_users, response) in futures {
		match response {
			| Ok(mut response) => {
				retain_requested_keys(&server, &requested_users, &mut response);
				debug!(
					target: "keys_cache_debug",
					%server,
					?requested_users,
					response_users = response.device_keys.len(),
					master_keys = response.master_keys.len(),
					self_signing_keys = response.self_signing_keys.len(),
					generation_at_request = keys_generation,
					generation_now = services.users.remote_keys_generation(),
					"remote_keys_cache: federation response"
				);
				for (user_id, devices) in &response.device_keys {
					for (device_id, device_keys) in devices {
						services
							.users
							.cache_remote_device_keys(user_id, device_id, device_keys)
							.await;
					}
				}

				for (user, master_key) in response.master_keys {
					let (master_key_id, mut master_key) =
						match parse_master_key(&user, &master_key) {
							| Ok(parsed) => parsed,
							| Err(e) => {
								info!(
									target: "cross_signing",
									"Failed to parse master key for user {} from server {}: {}",
									user, server, e
								);
								continue;
							},
						};

					if let Ok(our_master_key) = services
						.users
						// Use |_| true here: we need ALL stored signatures (including
						// from other local users) so they survive the merge back into
						// the DB. The requesting user's visibility filter is applied
						// separately to the response.
						.get_key(&master_key_id, sender_user, &user, &|_: &UserId| true)
						.await
					{
						if let Ok((_, mut our_master_key)) =
							parse_master_key(&user, &our_master_key)
						{
							master_key.signatures.append(&mut our_master_key.signatures);
						} else {
							info!(
								target: "cross_signing",
								"Failed to parse our own master key for user {} during federation update",
								user
							);
						}
					}
					// The old conversion inferred `Option<Raw<..>>` from this
					// call site's parameter type.
					let raw = Some(Raw::<CrossSigningKey>::from_value(&master_key));

					if let Err(e) = services
						.users
						.add_cross_signing_keys(
							&user, &raw, &None, &None,
							false, /* Dont notify. A notification would trigger another key
							       * request resulting in an endless loop */
						)
						.await
					{
						info!(
							target: "cross_signing",
							"Failed to store updated master key for user {}: {}",
							user, e
						);
						continue;
					}

					if let Some(raw) = raw {
						master_keys.insert(user.clone(), raw);
					}
				}

				self_signing_keys.extend(response.self_signing_keys);

				// Remember complete answers so the next query can skip federation.
				for (user_id, devices) in &response.device_keys {
					// Only a tracked user's answer is kept: an untracked one (a pre-existing
					// member of a partial room) would go stale unnoticed.
					let tracked = remote_user_tracked(services, user_id).await;
					let all_devices =
						tracked && device_keys_input.get(user_id).is_some_and(Vec::is_empty);
					debug!(
						target: "keys_cache_debug",
						%user_id, all_devices, devices = devices.len(),
						"remote_keys_cache: store candidate"
					);
					if all_devices {
						services.users.store_remote_keys(
							user_id,
							conduwuit_service::users::CachedRemoteKeys {
								device_keys: devices.clone(),
								master_key: master_keys.get(user_id).cloned(),
								self_signing_key: self_signing_keys.get(user_id).cloned(),
							},
							keys_generation,
						);
					}
				}
				device_keys.extend(response.device_keys);
			},
			| Err(e) => {
				conduwuit::info!(%server, "keys/query over federation failed: {e}");
				failures.insert(server.to_string(), single_field("error", &e.to_string()));
			},
		}
	}

	Ok(get_keys::v3::Response {
		failures,
		device_keys,
		master_keys,
		self_signing_keys,
		user_signing_keys,
	})
}

/// Drops every key the server was not asked for or whose user it does not host.
/// The rest of the response is stored and served to clients as authoritative.
fn retain_requested_keys(
	server: &ServerName,
	requested_users: &HashSet<String>,
	response: &mut federation::keys::get_keys::v1::Response,
) {
	let is_wanted = |user_id: &UserId| {
		user_id.server_name().as_str() == server.as_str()
			&& requested_users.contains(user_id.as_str())
	};

	response.device_keys.retain(|user_id, _| is_wanted(user_id));
	response.master_keys.retain(|user_id, _| is_wanted(user_id));
	response
		.self_signing_keys
		.retain(|user_id, _| is_wanted(user_id));
}

fn add_unsigned_device_display_name(
	keys: &mut Raw<slipstream::encryption::DeviceKeys>,
	metadata: slipstream::api::client::device::Device,
	include_display_names: bool,
) -> Result<(), codec::DeError> {
	if let Some(display_name) = metadata.display_name {
		let mut object = keys.deserialize_as::<slipstream::json::Object>()?;

		let unsigned = object
			.entry("unsigned".to_owned())
			.or_insert_with(|| slipstream::json::Value::Object(slipstream::json::Object::new()));
		if let slipstream::json::Value::Object(unsigned_object) = unsigned {
			let device_display_name = if include_display_names {
				slipstream::json::Value::String(display_name)
			} else {
				slipstream::json::Value::String(metadata.device_id.as_str().to_owned())
			};

			unsigned_object.insert("device_display_name".to_owned(), device_display_name);
		}

		*keys = Raw::from_value(&object);
	}

	Ok(())
}

pub(crate) async fn claim_keys_helper(
	services: &Services,
	one_time_keys_input: &BTreeMap<OwnedUserId, BTreeMap<OwnedDeviceId, OneTimeKeyAlgorithm>>,
	timeout: Duration,
) -> Result<claim_keys::v3::Response> {
	let mut one_time_keys = BTreeMap::new();

	let mut get_over_federation = BTreeMap::new();

	for (user_id, map) in one_time_keys_input {
		if !services.globals.user_is_local(user_id) {
			get_over_federation
				.entry(user_id.server_name())
				.or_insert_with(Vec::new)
				.push((user_id, map));
		} else {
			let mut container = BTreeMap::new();
			for (device_id, key_algorithm) in map {
				if let Ok(one_time_keys) = services
					.users
					.take_one_time_key(user_id, device_id, key_algorithm)
					.await
				{
					let mut c = BTreeMap::new();
					c.insert(one_time_keys.0, one_time_keys.1);
					container.insert(device_id.clone(), c);
				}
			}
			if !container.is_empty() {
				one_time_keys.insert(user_id.clone(), container);
			}
		}
	}

	let mut failures = BTreeMap::new();

	let futures = get_over_federation
		.into_iter()
		.stream()
		.wide_filter_map(|(server, vec)| async move {
			let mut one_time_keys_input_fed = BTreeMap::new();
			for (user_id, keys) in vec {
				one_time_keys_input_fed.insert(user_id.clone(), keys.clone());
			}
			let response = conduwuit::timeout(
				timeout.min(Duration::from_secs(3)),
				services.sending.send_federation_request(
					&server,
					federation::keys::claim_keys::v1::Request {
						one_time_keys: one_time_keys_input_fed,
					},
				),
			)
			.await
			.map_err(|_| err!(Request(Unknown("Timeout when claiming keys over federation."))))
			.and_then(|res| res);
			Some((server, response))
		})
		.collect::<FuturesUnordered<_>>()
		.await
		.into_iter();

	for (server, response) in futures {
		match response {
			| Ok(keys) =>
				for (user_id, keys) in keys.one_time_keys {
					if !keys.is_empty() {
						one_time_keys.insert(user_id, keys);
					}
				},
			| Err(e) => {
				failures.insert(server.to_string(), single_field("error", &e.to_string()));
			},
		}
	}

	Ok(claim_keys::v3::Response { failures, one_time_keys })
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn unrequested_federation_keys_are_dropped() {
		let requested = "@bob:remote.example";
		// One user of ours, one of a third server, and one the server does host but
		// was not asked about.
		let unrequested = ["@alice:local.example", "@carol:third.example", "@dan:remote.example"];

		let key = || Raw::<CrossSigningKey>::from_json_string("{}".to_owned()).unwrap();
		let users = || {
			unrequested
				.iter()
				.copied()
				.chain([requested])
				.map(|user| OwnedUserId::parse(user).unwrap())
		};
		let mut response = federation::keys::get_keys::v1::Response {
			device_keys: users().map(|user| (user, BTreeMap::new())).collect(),
			master_keys: users().map(|user| (user, key())).collect(),
			self_signing_keys: users().map(|user| (user, key())).collect(),
			failures: BTreeMap::new(),
		};

		// Asking for a user the server does not host must not make it an authority.
		let requested_users = HashSet::from([requested.to_owned(), unrequested[1].to_owned()]);
		let server = OwnedUserId::parse(requested).unwrap().server_name();
		retain_requested_keys(&server, &requested_users, &mut response);

		let expected = [OwnedUserId::parse(requested).unwrap()];
		assert!(response.device_keys.keys().eq(&expected));
		assert!(response.master_keys.keys().eq(&expected));
		assert!(response.self_signing_keys.keys().eq(&expected));
	}
}
