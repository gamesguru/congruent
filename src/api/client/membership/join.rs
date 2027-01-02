use std::{
	borrow::Borrow,
	collections::{BTreeSet, HashMap},
	iter::once,
	time::Duration,
};

use conduwuit::{
	Err, PduCount, Result, debug, debug_info, debug_warn, err, error, info,
	matrix::{
		event::{gen_event_id, gen_event_id_canonical_json},
		pdu::{PduBuilder, PduEvent},
	},
	trace,
	utils::{self, shuffle, stream::ReadyExt, to_canonical_object},
	warn,
};
use futures::{FutureExt, StreamExt};
use service::{
	Services,
	appservice::RegistrationInfo,
	rooms::{state::RoomMutexGuard, timeline::pdu_fits},
};
use slipstream::{
	CanonicalJsonObject, CanonicalJsonValue, OwnedRoomAliasId, OwnedRoomId, OwnedServerName,
	OwnedUserId, RoomId, RoomVersionId, ServerName, UserId,
	api::{
		client::{
			error::ErrorKind,
			membership::{join_room_by_id, join_room_by_id_or_alias},
		},
		federation::{self, event::event_relationships as federation_event_relationships},
	},
	canonical_json::to_canonical_value,
	codec,
	events::{
		StateEventType,
		room::{
			join_rules::JoinRule,
			member::{MembershipState, RoomMemberEventContent},
		},
	},
	sswire::Raw,
};

use super::{banned_room_check, validate_remote_member_event_stub};
use crate::{
	Ruma,
	router::extract::{ClientIp, State},
	server::{select_authorising_user, user_can_perform_restricted_join},
};

/// # `POST /_matrix/client/r0/rooms/{roomId}/join`
///
/// Tries to join the sender user into a room.
///
/// - If the server knowns about this room: creates the join event and does auth
///   rules locally
/// - If the server does not know about the room: asks other servers over
///   federation
pub(crate) async fn join_room_by_id_route(
	State(services): State<crate::State>,
	ClientIp(client): ClientIp,
	body: Ruma<join_room_by_id::v3::Request>,
) -> Result<join_room_by_id::v3::Response> {
	let sender_user = body.sender_user();
	if services.users.is_suspended(sender_user).await? {
		return Err!(Request(UserSuspended("You cannot perform this action while suspended.")));
	}

	banned_room_check(
		&services,
		sender_user,
		Some(&body.room_id),
		body.room_id.server_name().as_ref(),
		client,
	)
	.await?;

	// There is no body.server_name for /roomId/join
	let mut servers: Vec<_> = services
		.rooms
		.state_cache
		.servers_invite_via(&body.room_id)
		.collect()
		.await;
	servers.extend(
		services
			.rooms
			.state_cache
			.invite_state(sender_user, &body.room_id)
			.await
			.unwrap_or_default()
			.iter()
			.filter_map(|event| event.get_field::<String>("sender").ok().flatten())
			.filter_map(|sender| UserId::parse(&sender).ok())
			.map(|user| user.server_name()),
	);

	if let Some(server) = body.room_id.server_name() {
		servers.push(server);
	}

	servers.sort_unstable();
	servers.dedup();
	shuffle(&mut servers);
	let servers = deprioritize(servers, &services.config.deprioritize_joins_through_servers);

	join_room_by_id_helper(
		&services,
		sender_user,
		&body.room_id,
		body.reason.clone(),
		&servers,
		&body.appservice_info,
		body.json_body.as_ref(),
	)
	.boxed()
	.await
}

/// # `POST /_matrix/client/r0/join/{roomIdOrAlias}`
///
/// Tries to join the sender user into a room.
///
/// - If the server knowns about this room: creates the join event and does auth
///   rules locally
/// - If the server does not know about the room: use the server name query
///   param if specified. if not specified, asks other servers over federation
///   via room alias server name and room ID server name
pub(crate) async fn join_room_by_id_or_alias_route(
	State(services): State<crate::State>,
	ClientIp(client): ClientIp,
	body: Ruma<join_room_by_id_or_alias::v3::Request>,
) -> Result<join_room_by_id_or_alias::v3::Response> {
	let sender_user = body.sender_user();
	let appservice_info = &body.appservice_info;
	let json_body = body.json_body.clone();
	let body = &body.body;
	if services.users.is_suspended(sender_user).await? {
		return Err!(Request(UserSuspended("You cannot perform this action while suspended.")));
	}

	let (servers, room_id) = match OwnedRoomId::parse(body.room_id_or_alias.clone()) {
		| Ok(room_id) => {
			banned_room_check(
				&services,
				sender_user,
				Some(&room_id),
				room_id.server_name().as_ref(),
				client,
			)
			.boxed()
			.await?;

			let servers = super::fetch_join_knock_servers(
				&services,
				sender_user,
				&room_id,
				body.via.clone(),
				false,
			)
			.await;

			(servers, room_id)
		},
		| Err(_) => {
			let room_alias = OwnedRoomAliasId::parse(body.room_id_or_alias.clone())
				.map_err(|_| err!(Request(InvalidParam("Invalid room alias."))))?;
			let (room_id, servers) = services.rooms.alias.resolve_alias(&room_alias).await?;
			let alias_server_name = room_alias.server_name();

			banned_room_check(
				&services,
				sender_user,
				Some(&room_id),
				Some(&alias_server_name),
				client,
			)
			.await?;

			let servers =
				super::fetch_join_knock_servers(&services, sender_user, &room_id, servers, true)
					.await;

			(servers, room_id)
		},
	};

	let servers = deprioritize(servers, &services.config.deprioritize_joins_through_servers);
	let join_room_response = join_room_by_id_helper(
		&services,
		sender_user,
		&room_id,
		body.reason.clone(),
		&servers,
		appservice_info,
		json_body.as_ref(),
	)
	.boxed()
	.await?;

	Ok(join_room_by_id_or_alias::v3::Response { room_id: join_room_response.room_id })
}

pub async fn join_room_by_id_helper(
	services: &Services,
	sender_user: &UserId,
	room_id: &RoomId,
	reason: Option<String>,
	servers: &[OwnedServerName],
	appservice_info: &Option<RegistrationInfo>,
	json_body: Option<&CanonicalJsonValue>,
) -> Result<join_room_by_id::v3::Response> {
	let state_lock = services.rooms.state.mutex.lock(room_id).await;

	let user_is_guest = services
		.users
		.is_deactivated(sender_user)
		.await
		.unwrap_or(false)
		&& appservice_info.is_none();

	if user_is_guest && !services.rooms.state_accessor.guest_can_join(room_id).await {
		return Err!(Request(Forbidden("Guests are not allowed to join this room")));
	}

	if services
		.rooms
		.state_cache
		.is_joined(sender_user, room_id)
		.await
	{
		debug_warn!("{sender_user} is already joined in {room_id}");
		return Ok(join_room_by_id::v3::Response { room_id: room_id.into() });
	}

	if let Err(e) = services
		.antispam
		.user_may_join_room(
			sender_user.to_owned(),
			room_id.to_owned(),
			services
				.rooms
				.state_cache
				.is_invited(sender_user, room_id)
				.await,
		)
		.await
	{
		warn!("Antispam prevented user {} from joining room {}: {}", sender_user, room_id, e);
		return Err!(Request(Forbidden("You are not allowed to join this room.")));
	}

	let mut server_in_room = services
		.rooms
		.state_cache
		.server_in_room(services.globals.server_name(), room_id)
		.await;
	// If we think we're in the room but it has no state, the room is in a
	// zombie state from a previous failed join. Force the remote path so
	// state gets bootstrapped properly.
	if server_in_room
		&& services
			.rooms
			.state
			.get_room_state_hamt(room_id)
			.await
			.is_err()
	{
		warn!("Room {room_id} has no state despite server_in_room=true, forcing remote join");
		server_in_room = false;
	}

	// Only check our known membership if we're already in the room.
	// See: https://forgejo.ellis.link/continuwuation/continuwuity/issues/855
	let membership = if server_in_room {
		services
			.rooms
			.state_accessor
			.get_member(room_id, sender_user)
			.await
	} else {
		debug!("Ignoring local state for join {room_id}, we aren't in the room yet.");
		Ok(RoomMemberEventContent::new(MembershipState::Leave))
	};
	if let Ok(m) = membership {
		if m.membership == MembershipState::Ban {
			debug_warn!("{sender_user} is banned from {room_id} but attempted to join");
			// TODO: return reason
			return Err!(Request(Forbidden("You are banned from the room.")));
		}
	}

	if !server_in_room && servers.is_empty() {
		return Err!(Request(NotFound(
			"No servers were provided to assist in joining the room remotely, and we are not \
			 already participating in the room."
		)));
	}

	if services.antispam.check_all_joins() {
		if let Err(e) = services
			.antispam
			.meowlnir_accept_make_join(room_id.to_owned(), sender_user.to_owned())
			.await
		{
			warn!("Antispam prevented user {} from joining room {}: {}", sender_user, room_id, e);
			return Err!(Request(Forbidden("Antispam rejected join request.")));
		}
	}

	if server_in_room {
		join_room_by_id_helper_local(
			services,
			sender_user,
			room_id,
			reason,
			servers,
			state_lock,
			json_body,
		)
		.boxed()
		.await?;
	} else {
		// Ask a remote server if we are not participating in this room
		join_room_by_id_helper_remote(
			services,
			sender_user,
			room_id,
			reason,
			servers,
			state_lock,
			json_body,
		)
		.boxed()
		.await?;
	}
	Ok(join_room_by_id::v3::Response::new(room_id.to_owned()))
}

async fn join_room_by_id_helper_remote(
	services: &Services,
	sender_user: &UserId,
	room_id: &RoomId,
	reason: Option<String>,
	servers: &[OwnedServerName],
	state_lock: RoomMutexGuard,
	json_body: Option<&CanonicalJsonValue>,
) -> Result {
	// The local state was checked before starting federation. Do not hold that
	// lock across `make_join`/`send_join`; the response is revalidated against
	// current local state after the federation lock is reacquired below.
	drop(state_lock);

	info!("Joining {room_id} over federation.");

	let (make_join_response, remote_server) =
		make_join_request(services, sender_user, room_id, servers)
			.boxed()
			.await?;

	info!("make_join finished");

	let room_version_id = make_join_response
		.room_version
		.clone()
		.unwrap_or(RoomVersionId::V1);

	if !services.server.supported_room_version(&room_version_id) {
		// How did we get here?
		return Err!(BadServerResponse(
			"Remote room version {room_version_id} is not supported by conduwuit"
		));
	}

	let mut join_event_stub: CanonicalJsonObject =
		codec::from_str(make_join_response.event.get()).map_err(|e| {
			err!(BadServerResponse(warn!(
				"Invalid make_join event json received from server: {e:?}"
			)))
		})?;

	drop(make_join_response);

	let join_authorized_via_users_server = if !matches!(
		room_version_id,
		RoomVersionId::V1
			| RoomVersionId::V2
			| RoomVersionId::V3
			| RoomVersionId::V4
			| RoomVersionId::V5
			| RoomVersionId::V6
			| RoomVersionId::V7
	) {
		join_event_stub
			.get("content")
			.and_then(|s| s.as_object())
			.and_then(|o| o.get("join_authorised_via_users_server"))
			.and_then(|v| v.as_str())
			.and_then(|s| OwnedUserId::parse(s).ok())
	} else {
		None
	};

	join_event_stub.insert(
		"origin_server_ts".to_owned(),
		CanonicalJsonValue::Number(utils::millis_since_unix_epoch().into()),
	);
	let mut content = to_canonical_value(RoomMemberEventContent {
		displayname: services.users.displayname(sender_user).boxed().await.ok(),
		avatar_url: services.users.avatar_url(sender_user).boxed().await.ok(),
		blurhash: services.users.blurhash(sender_user).boxed().await.ok(),
		reason,
		join_authorized_via_users_server: join_authorized_via_users_server.clone(),
		..RoomMemberEventContent::new(MembershipState::Join)
	})
	.expect("event is valid, we just created it");

	merge_custom_join_content(&mut content, json_body);

	join_event_stub.insert("content".to_owned(), content);

	// We keep the "event_id" in the pdu only in v1 or
	// v2 rooms
	match room_version_id {
		| RoomVersionId::V1 | RoomVersionId::V2 => {},
		| _ => {
			join_event_stub.remove("event_id");
		},
	}

	// In order to create a compatible ref hash (EventID) the `hashes` field needs
	// to be present
	services
		.server_keys
		.hash_and_sign_event(&mut join_event_stub, &room_version_id)?;

	// Generate event id
	let event_id = gen_event_id(&join_event_stub, &room_version_id)?;

	// Add event_id back
	join_event_stub
		.insert("event_id".to_owned(), CanonicalJsonValue::String(event_id.clone().into()));

	// It has enough fields to be called a proper event now
	let mut join_event = join_event_stub;

	// A partial join omits other servers' members, which is only safe for a server
	// with no members of its own in the room: otherwise installing the response's
	// state would erase the local users already joined.
	let already_in_room = services
		.rooms
		.state_cache
		.local_users_in_room(room_id)
		.boxed()
		.next()
		.await
		.is_some();
	info!(
		"Asking {remote_server} for send_join in room {room_id} \
		 (already_in_room={already_in_room})"
	);
	let send_join_request = federation::membership::create_join_event::v2::Request {
		room_id: room_id.to_owned(),
		event_id: event_id.clone(),

		omit_members: services.server.config.fast_joins && !already_in_room,
		pdu: services
			.sending
			.convert_to_outgoing_federation_event(join_event.clone())
			.await,
	};

	let send_join_response = Box::new(
		match services
			.sending
			.send_synapse_request(&remote_server, send_join_request)
			.boxed()
			.await
		{
			| Ok(response) => response,
			| Err(e) => {
				error!("send_join failed: {e:?}");
				return Err(e);
			},
		},
	);

	info!("send_join finished");

	if join_authorized_via_users_server.is_some() {
		if let Some(signed_raw) = &send_join_response.room_state.event {
			debug_info!(
				"There is a signed event with join_authorized_via_users_server. This room is \
				 probably using restricted joins. Adding signature to our event"
			);

			let (signed_event_id, signed_value) =
				gen_event_id_canonical_json(signed_raw, &room_version_id).map_err(|e| {
					err!(Request(BadJson(warn!(
						"Could not convert event to canonical JSON: {e}"
					))))
				})?;

			if signed_event_id != event_id {
				return Err!(Request(BadJson(warn!(
					%signed_event_id, %event_id,
					"Server {remote_server} sent event with wrong event ID"
				))));
			}

			match signed_value["signatures"]
				.as_object()
				.ok_or_else(|| {
					err!(BadServerResponse(warn!(
						"Server {remote_server} sent invalid signatures type"
					)))
				})
				.and_then(|e| {
					e.get(remote_server.as_str()).ok_or_else(|| {
						err!(BadServerResponse(warn!(
							"Server {remote_server} did not send its signature for a restricted \
							 room"
						)))
					})
				}) {
				| Ok(signature) => {
					join_event
						.get_mut("signatures")
						.expect("we created a valid pdu")
						.as_object_mut()
						.expect("we created a valid pdu")
						.insert(remote_server.to_string(), signature.clone());
				},
				| Err(e) => {
					warn!(
						"Server {remote_server} sent invalid signature in send_join signatures \
						 for event {signed_value:?}: {e:?}",
					);
				},
			}
		}
	}

	services
		.rooms
		.short
		.get_or_create_shortroomid(room_id)
		.boxed()
		.await;

	let remote_latest_events: Vec<slipstream::OwnedEventId> = join_event
		.get("prev_events")
		.and_then(|v| v.as_array())
		.map(|arr| {
			arr.iter()
				.filter_map(|v| {
					v.as_str()
						.and_then(|id| <slipstream::EventId>::parse(id).ok())
				})
				.collect()
		})
		.unwrap_or_default();

	Box::pin(join_room_by_id_helper_remote_process(
		services,
		sender_user,
		room_id,
		room_version_id,
		remote_server,
		join_event,
		event_id,
		*send_join_response,
		remote_latest_events,
	))
	.await
}

/// Persist the validated room-create event before any dependent outliers.
///
/// send_join room_state and auth_chain are validated concurrently, so the create
/// event can be yielded after events whose outlier writes require the room
/// version. Adding it first establishes the room version and lets the outlier
/// write guard accept the rest of the response.
async fn persist_send_join_create_event(
	services: &Services,
	room_id: &RoomId,
	expected_version: &RoomVersionId,
	state: &[(slipstream::OwnedEventId, CanonicalJsonObject)],
	auth_chain: &[(slipstream::OwnedEventId, CanonicalJsonObject)],
) -> Result<Option<slipstream::OwnedEventId>> {
	let create_event = state.iter().chain(auth_chain).find(|(event_id, value)| {
		value.get("type").and_then(|value| value.as_str()) == Some("m.room.create")
			&& PduEvent::from_id_val(event_id, value.clone(), Some(room_id)).is_ok()
			&& pdu_fits(&mut value.clone())
	});

	let Some((event_id, value)) = create_event else {
		// Existing rooms may omit the create event from send_join. Confirm that
		// their version is already available before processing dependent outliers.
		if let Err(error) = services.rooms.short.get_room_version(room_id).await {
			return Err!(BadServerResponse(
				"send_join response has no m.room.create event and no existing room version is \
				 available: {error}"
			));
		}
		return Ok(None);
	};

	// The create event fixes the room version for every later outlier, so it
	// must agree with the version `make_join` told us to build the join with.
	let claimed = value
		.get("content")
		.and_then(|content| content.as_object())
		.and_then(|content| content.get("room_version"))
		.and_then(|version| version.as_str())
		.unwrap_or("1");
	if claimed != expected_version.as_str() {
		return Err!(BadServerResponse(
			"send_join create event claims room version {claimed}, but make_join returned \
			 {expected_version}"
		));
	}

	services
		.rooms
		.outlier
		.add_pdu_outlier(event_id, value, Some(room_id))
		.await;

	// `add_pdu_outlier` stages the body and metadata without returning an error.
	// Only skip re-adding the create event later if it was actually persisted;
	// a missing room version or mtxdb write would otherwise leave the new room
	// without its create event.
	if let Err(error) = services.rooms.outlier.get_outlier_pdu_json(event_id) {
		return Err!(BadServerResponse(
			"Failed to persist send_join create event {event_id}: {error}"
		));
	}

	Ok(Some(event_id.clone()))
}

#[allow(clippy::too_many_arguments)]
async fn join_room_by_id_helper_remote_process(
	services: &Services,
	sender_user: &UserId,
	room_id: &RoomId,
	room_version_id: RoomVersionId,
	remote_server: OwnedServerName,
	join_event: CanonicalJsonObject,
	event_id: slipstream::OwnedEventId,
	send_join_response: federation::membership::create_join_event::v2::Response,
	remote_latest_events: Vec<slipstream::OwnedEventId>,
) -> Result {
	info!("Parsing join event");
	let parsed_join_pdu = Box::new(
		PduEvent::from_id_val(&event_id, join_event.clone(), Some(room_id))
			.map_err(|e| err!(BadServerResponse("Invalid join event PDU: {e:?}")))?,
	);

	info!("Acquiring server signing keys for response events");
	services
		.server_keys
		.acquire_events_pubkeys(
			send_join_response
				.room_state
				.auth_chain
				.iter()
				.chain(send_join_response.room_state.state.iter()),
		)
		.boxed()
		.await;

	let validated_state: Vec<(slipstream::OwnedEventId, CanonicalJsonObject)> = services
		.server_keys
		.concurrent_validate_and_add_events(send_join_response.room_state.state, &room_version_id)
		.filter_map(|res| async {
			match res {
				| Ok(val) => Some(val),
				| Err(e) => {
					warn!(%room_id, "Could not validate send_join response room_state event; the joined state will be incomplete: {e:?}");
					None
				},
			}
		})
		.collect()
		.boxed()
		.await;

	let validated_auth: Vec<(slipstream::OwnedEventId, CanonicalJsonObject)> = services
		.server_keys
		.concurrent_validate_and_add_events(
			send_join_response.room_state.auth_chain,
			&room_version_id,
		)
		.filter_map(|res| async {
			match res {
				| Ok(val) => Some(val),
				| Err(e) => {
					info!("Could not validate send_join response auth_chain event: {e:?}");
					None
				},
			}
		})
		.collect()
		.boxed()
		.await;

	// Serialize the local acceptance phase with `/send`, backfill retries, and
	// pin release. Network key acquisition and signature validation above stay
	// outside this lock.
	let federation_guard = services
		.rooms
		.event_handler
		.mutex_federation
		.lock(room_id)
		.await;
	let state_lock = services.rooms.state.mutex.lock(room_id).await;
	// Recheck authoritative room state after waiting for both locks. The
	// participation cache is updated immediately before the state-root pointer;
	// if installing that pointer failed in a previous join, the cache may say
	// joined even though the current state still lacks this membership event.
	match services
		.rooms
		.state_accessor
		.get_member(room_id, sender_user)
		.await
	{
		| Ok(membership) if membership.membership == MembershipState::Join => {
			info!(%sender_user, %room_id, "Join completed while send_join response was being validated");
			return Ok(());
		},
		| Ok(membership) if membership.membership == MembershipState::Ban => {
			return Err!(Request(Forbidden("This user is banned from the room and cannot join")));
		},
		| Ok(_) => (),
		| Err(error) if error.is_not_found() => (),
		| Err(error) => return Err(error),
	}

	let prewritten_create_event = persist_send_join_create_event(
		services,
		room_id,
		&room_version_id,
		&validated_state,
		&validated_auth,
	)
	.await?;
	let prewritten_create_event = prewritten_create_event.as_ref();

	info!("Going through send_join response room_state");
	let cork = services.db.cork_and_flush();
	let mut outlier_event_ids: Vec<slipstream::OwnedEventId> = Vec::new();
	let mut state = HashMap::new();
	let mut state_eids = Vec::new();
	for (event_id, value) in validated_state {
		let pdu = match PduEvent::from_id_val(&event_id, value.clone(), Some(room_id)) {
			| Ok(pdu) => pdu,
			| Err(e) => {
				warn!(%room_id, "Invalid PDU in send_join response, dropped from joined state: {e:?}: {value:#?}");
				continue;
			},
		};
		if !pdu_fits(&mut value.clone()) {
			warn!(
				"dropping incoming PDU {event_id} in room {room_id} from room join because it \
				 exceeds 65535 bytes or is otherwise too large."
			);
			continue;
		}
		if prewritten_create_event != Some(&event_id) {
			services
				.rooms
				.outlier
				.add_pdu_outlier(&event_id, &value, Some(room_id))
				.await;
		}
		if let Err(error) = services.rooms.pdu_metadata.clear_pdu_markers(&event_id) {
			warn!(%error, %event_id, "failed to clear pdu markers");
		}
		state_eids.push(event_id.clone());
		if let Some(state_key) = &pdu.state_key {
			let shortstatekey = services
				.rooms
				.short
				.get_or_create_shortstatekey(&pdu.kind.to_string().into(), state_key)
				.boxed()
				.await;

			state.insert(shortstatekey, pdu.event_id.clone());
		}
	}
	outlier_event_ids.append(&mut state_eids);

	let mut lattice = rezzy::incremental::LtHash::default();
	for (&shortstatekey, event_id) in &state {
		if let Ok((kind, state_key)) = services
			.rooms
			.short
			.get_statekey_from_short(shortstatekey)
			.await
		{
			lattice.insert(kind.as_ref(), state_key.as_str(), event_id.as_str());
		}
	}

	// Capture this before promoting send_join state/auth outliers. Promotion makes
	// a fresh room look non-empty and otherwise misclassifies first joins as
	// rejoins.
	let had_timeline_before_join = services
		.rooms
		.timeline
		.last_timeline_count(room_id)
		.await
		.is_ok_and(|count| count != PduCount::min());
	info!(
		room_id = %room_id,
		had_timeline_before_join,
		remote_latest_count = remote_latest_events.len(),
		"join bootstrap classification before send_join outlier promotion"
	);

	drop(cork);

	info!("Going through send_join response auth_chain");
	let cork = services.db.cork_and_flush();
	let mut auth_eids = Vec::new();
	for (event_id, value) in validated_auth {
		if PduEvent::from_id_val(&event_id, value.clone(), Some(room_id)).is_err() {
			info!("Invalid PDU in send_join auth_chain: {event_id}: {value:#?}");
			continue;
		}
		if !pdu_fits(&mut value.clone()) {
			warn!(
				"dropping incoming PDU {event_id} in room {room_id} from room join auth_chain \
				 because it exceeds 65535 bytes or is otherwise too large."
			);
			continue;
		}
		if prewritten_create_event != Some(&event_id) {
			trace!(%event_id, "Adding PDU as an outlier from send_join auth_chain");
			services
				.rooms
				.outlier
				.add_pdu_outlier(&event_id, &value, Some(room_id))
				.await;
		}
		if let Err(error) = services.rooms.pdu_metadata.clear_pdu_markers(&event_id) {
			warn!(%error, %event_id, "failed to clear pdu markers");
		}
		auth_eids.push(event_id);
	}

	outlier_event_ids.extend(auth_eids);

	drop(cork);

	debug!("Running send_join auth check");
	// Build auth state from the send_join response state for rezzy
	let fetch_state = &state;
	let mut auth_events: HashMap<
		(StateEventType, conduwuit::matrix::state_key::StateKey),
		PduEvent,
	> = HashMap::new();
	for (&shortstatekey, event_id) in fetch_state {
		if let Ok((ty, sk)) = services
			.rooms
			.short
			.get_statekey_from_short(shortstatekey)
			.boxed()
			.await
		{
			if let Ok(pdu) = services.rooms.timeline.get_pdu(event_id) {
				auth_events.insert((ty, sk), pdu);
			}
		}
	}

	// With omitted members (MSC3902) the response `state` lacks member events,
	// but the join event's own auth events (e.g. the authorising user's
	// membership for a restricted join) arrive in the auth chain.
	for auth_event_id in &parsed_join_pdu.auth_events {
		if let Ok(pdu) = services.rooms.timeline.get_pdu(auth_event_id) {
			if let Some(sk) = pdu.state_key.clone() {
				auth_events
					.entry((StateEventType::from(pdu.kind.to_string()), sk))
					.or_insert(pdu);
			}
		}
	}

	let state_provider =
		conduwuit_service::rooms::auth_adapter::PduStateProvider::from_ruma_map(&auth_events);
	let auth_check = conduwuit_service::rooms::auth_adapter::rezzy_auth_check(
		&parsed_join_pdu,
		&state_provider,
		&room_version_id,
	);

	if !auth_check {
		return Err!(Request(Forbidden("Auth check failed")));
	}

	// The validated send_join state and auth chain become local authorization
	// context when the state root is published below. Pin their signing bodies
	// first: later timeline promotion also pins, but it happens after publishing
	// this state and currently logs promotion failures without undoing the join.
	// One call batches the verification and uses a single disk sync.
	//
	// A missing body (deferral) or storage failure aborts the join rather than
	// publishing state whose evidence could be evicted while it is served. The
	// client can retry the join; carrying on and queueing would leave the new
	// room's authorization context unprotected. Pins already written before a
	// storage failure remain, which only retains those keys for longer.
	let mut pin_events = Vec::new();
	let mut pin_event_ids = BTreeSet::new();
	for event_id in &outlier_event_ids {
		if !pin_event_ids.insert(event_id.clone()) {
			continue;
		}
		let value = services
			.rooms
			.outlier
			.get_outlier_pdu_json(event_id)
			.map_err(|error| {
				err!(Database("Cannot read validated send_join event {event_id}: {error}"))
			})?;
		pin_events.push((event_id.clone(), value));
	}
	services
		.server_keys
		.pin_accepted_events(&pin_events, &room_version_id)
		.await
		.map_err(|error| {
			err!(Database("Cannot retain signing keys for send_join state: {error}"))
		})?;

	let mut entries = Vec::with_capacity(state.len());
	for (&shortstatekey, event_id) in &state {
		if let Ok((kind, state_key)) = services
			.rooms
			.short
			.get_statekey_from_short(shortstatekey)
			.await
		{
			entries.push((
				service::rooms::state_hamt::hamt_key(&kind, &state_key),
				services
					.rooms
					.state_hamt
					.leaf_value_in(&room_version_id, event_id.as_str())?,
			));
		}
	}
	drop(state);

	let structural_key = service::rooms::state_hamt::room_structural_key(room_id);
	let (root_handle, root_node) =
		service::rooms::state_hamt::build_root(&structural_key, &lattice, entries)
			.map_err(|e| err!(error!("Failed to build HAMT root for join: {e:?}")))?;
	let pending_nodes = services
		.rooms
		.state_hamt
		.store
		.persist_node_recursive_deferred(room_id.as_bytes(), root_node)?;
	// The cache delta traverses the new root from mtxdb. Publish its nodes
	// first, but keep the room-root pointer unchanged until the cache update
	// succeeds. If the update fails these are harmless unrooted nodes.
	services
		.rooms
		.state_hamt
		.store
		.publish_nodes(room_id.as_bytes(), &pending_nodes)?;

	// Sample the joining user's membership *before* the `/send_join` state root is
	// installed. That state includes the joiner's own membership, so reading the
	// cache after installation always reports them as already joined, which would
	// suppress the device-list notification for a genuine first join.
	let was_joined_before_state_install = services
		.rooms
		.state_cache
		.is_joined(sender_user, room_id)
		.await;
	services
		.rooms
		.state
		.ensure_room_state_rebuilt(room_id)
		.await?;

	debug!("Registering joined members for new room");
	// Register the room's joined members/servers (including remote users such as
	// the room creator) in the participation cache. The legacy `force_state`
	// path did this from the `added`/`removed` state delta; `set_room_state_hamt`
	// only advances the HAMT root without touching derived caches, so without
	// this the remote server would never appear in `roomserverids` and outbound
	// events would not be fanned out to it.
	Box::pin(services.rooms.state.update_caches_for_state_delta_between(
		room_id,
		None,
		&root_handle,
	))
	.await?;

	// Install the root only after the derived caches were updated successfully,
	// so a cache failure never exposes new state with stale caches.
	services
		.rooms
		.state
		.set_room_state_hamt(room_id, &root_handle, &state_lock)
		.await?;

	// Promote auth chain + state outliers to the backfilled timeline.
	// This makes the room's origin events (create, initial joins, power
	// levels) visible when users scroll up. Events are topo-sorted so
	// ancestors appear before descendants.
	if !outlier_event_ids.is_empty() {
		info!(
			"Promoting {} auth chain + state outliers to timeline in {room_id}",
			outlier_event_ids.len()
		);
		match services
			.rooms
			.timeline
			.promote_outliers_sorted(room_id, &outlier_event_ids)
			.await
		{
			| Ok(count) => info!("Promoted {count} outliers to timeline in {room_id}"),
			| Err(e) => warn!("Failed to promote outliers in {room_id}: {e}"),
		}
	}

	info!("Reconciling membership cache for new room");
	services
		.rooms
		.state_cache
		.reconcile_membership(room_id)
		.boxed()
		.await;
	// reconcile_membership already ends with its own update_joined_count call
	// on this exact room, with no state mutation in between -- a second
	// explicit call here would just re-read the same numbers it just wrote.

	let resync_event_id = remote_latest_events.first().cloned();
	let mut missing_latest = Vec::new();
	if !send_join_response.room_state.members_omitted {
		for event_id in remote_latest_events {
			if !services
				.rooms
				.timeline
				.non_outlier_pdu_exists(&event_id)
				.await
			{
				missing_latest.push(event_id);
			}
		}
	}

	// First joins do not eagerly fetch missing extremities here. The client-driven
	// relationship/backfill request must remain the source of that history; eager
	// federation requests race the expected request sequence and duplicate work.
	let previous_root_handle = services.rooms.state.get_room_state_hamt(room_id).await.ok();

	// We append to state before appending the pdu, so we don't have a moment in
	// time with the pdu without its state. Both append_to_state and append_pdu
	// can indeed fail, in which case the local membership cache may be left in an
	// inconsistent state (where the user appears joined in the cache but the join
	// PDU is not persisted).
	// Mark the room partial first so appending our own join does not announce
	// our device list to a server we only partially know the room of.
	if send_join_response.room_state.members_omitted {
		services.rooms.state_partial.register_partial(
			room_id,
			&remote_server,
			resync_event_id.as_ref(),
		);
	}
	let (state_root_handle, _state_node, pending_nodes) = services
		.rooms
		.state
		.append_to_state(&parsed_join_pdu, room_id, &state_lock, None)
		.await?;

	info!("Appending new room join event");
	Box::pin(services.rooms.timeline.append_pdu(
		&parsed_join_pdu,
		join_event,
		once(parsed_join_pdu.event_id.borrow()),
		false,
		service::rooms::timeline::AppendPduContext {
			state_lock: &state_lock,
			room_id,
			state_root_handle: Some(state_root_handle),
			pending_nodes,
			prev_state_root_handle: previous_root_handle,
			advance_current_state: false,
			was_joined_before_state_install: Some((sender_user, was_joined_before_state_install)),
			mtxdb_prewritten: false,
			keys_pinned: false,
		},
	))
	.await?;

	// Match the established bootstrap behavior: only re-joins need extremities
	// fetched here, and fetch them after our join event makes us a participant.
	// First-join history is obtained by the client's normal backfill flow.
	if had_timeline_before_join && !missing_latest.is_empty() {
		drop(state_lock);
		drop(federation_guard);
		handle_missing_join_extremities(
			services,
			room_id,
			&room_version_id,
			&remote_server,
			missing_latest,
		)
		.await?;
	}

	// Deal with partial joins
	if send_join_response.room_state.members_omitted {
		info!("Room {room_id} joined with omitted members (MSC3902). Marking as partial state.");
		if let Some(servers) = &send_join_response.room_state.servers_in_room {
			services.rooms.state_partial.set_extra_servers(
				room_id,
				servers
					.iter()
					.filter_map(|server| ServerName::parse(server).ok())
					.collect(),
			);
		}
		services.rooms.state_partial.signal_resync(room_id);
	}

	Ok(())
}

async fn handle_missing_join_extremities(
	services: &Services,
	room_id: &RoomId,
	room_version_id: &RoomVersionId,
	remote_server: &OwnedServerName,
	remote_latest_events: Vec<slipstream::OwnedEventId>,
) -> Result<()> {
	let mut missing_latest = Vec::new();
	for event_id in &remote_latest_events {
		if !services
			.rooms
			.timeline
			.non_outlier_pdu_exists(event_id)
			.await
		{
			missing_latest.push(event_id.clone());
		}
	}
	if missing_latest.is_empty() {
		return Ok(());
	}

	info!(
		"Forward-filling {} missing extremities from {} after joining room {}",
		missing_latest.len(),
		remote_server,
		room_id
	);

	for event_id in missing_latest {
		if let Err(e) =
			fetch_missing_extremity(services, room_version_id, remote_server, room_id, &event_id)
				.await
		{
			warn!("Failed to fetch missing extremity {event_id}: {e}");
		}
	}

	Ok(())
}

/// Copies extra keys of a `/join` request body into the membership content.
///
/// Fields that event authorization trusts are left out: only the server may
/// state that a join was authorised.
fn merge_custom_join_content(
	content: &mut CanonicalJsonValue,
	json_body: Option<&CanonicalJsonValue>,
) {
	const RESERVED: [&str; 5] = [
		"join_authorised_via_users_server",
		"reason",
		"server_name",
		"third_party_invite",
		"third_party_signed",
	];

	if let Some(CanonicalJsonValue::Object(custom)) = json_body
		&& let CanonicalJsonValue::Object(content) = content
	{
		for (k, v) in custom {
			if !RESERVED.contains(&k.as_str()) {
				content.entry(k.clone()).or_insert_with(|| v.clone());
			}
		}
	}
}

async fn join_room_by_id_helper_local(
	services: &Services,
	sender_user: &UserId,
	room_id: &RoomId,
	reason: Option<String>,
	servers: &[OwnedServerName],
	mut state_lock: RoomMutexGuard,
	json_body: Option<&CanonicalJsonValue>,
) -> Result {
	info!("Joining room locally");

	let (room_version, join_rules, is_invited) = futures::join!(
		services.rooms.state.get_room_version(room_id),
		services.rooms.state_accessor.get_join_rules(room_id),
		services.rooms.state_cache.is_invited(sender_user, room_id)
	);

	let room_version = room_version?;
	let mut auth_user: Option<OwnedUserId> = None;
	let is_restricted =
		matches!(join_rules, JoinRule::Restricted(_) | JoinRule::KnockRestricted(_));

	if !is_invited && is_restricted {
		use RoomVersionId::*;
		if !matches!(room_version, V1 | V2 | V3 | V4 | V5 | V6 | V7) {
			// This is a restricted room, check if we can complete the join requirements
			// locally.
			let mut restricted_result =
				user_can_perform_restricted_join(services, sender_user, room_id, &room_version)
					.await;
			match &restricted_result {
				| Ok(Some(allowed_rooms)) => {
					// User qualifies via allowed room membership. Try to find a
					// local user who can issue the authorising invite.
					auth_user =
						select_authorising_user(services, room_id, sender_user, allowed_rooms)
							.await
							.ok();

					// User qualifies but no local authorizer found.
					// A local user with invite power may exist but their power level
					// hasn't propagated over federation yet (often happens in tests).
					// Drop the state lock while waiting so inbound federation can
					// finish publishing the updated room state we are waiting on.
					if auth_user.is_none() {
						drop(state_lock);
						for _ in 0..5 {
							smol::Timer::after(Duration::from_millis(150)).await;
							auth_user = select_authorising_user(
								services,
								room_id,
								sender_user,
								allowed_rooms,
							)
							.await
							.ok();
							if auth_user.is_some() {
								break;
							}
						}

						state_lock = services.rooms.state.mutex.lock(room_id).await;
						restricted_result = user_can_perform_restricted_join(
							services,
							sender_user,
							room_id,
							&room_version,
						)
						.await;
						match &restricted_result {
							| Ok(Some(refreshed_allowed_rooms)) => {
								auth_user = select_authorising_user(
									services,
									room_id,
									sender_user,
									refreshed_allowed_rooms,
								)
								.await
								.ok();
							},
							| Err(e) if e.status_code() == http::StatusCode::FORBIDDEN => {
								info!("User cannot perform restricted join after retry: {e}");
							},
							| Err(_) => {
								return join_restricted_via_remote(
									services,
									sender_user,
									room_id,
									reason,
									servers,
									state_lock,
									json_body,
								)
								.await;
							},
							| Ok(None) => {},
						}
					}

					// User qualifies but no local authorizer found -- another
					// server might be able to authorize, so go remote.
					if auth_user.is_none() && matches!(&restricted_result, Ok(Some(_))) {
						return join_restricted_via_remote(
							services,
							sender_user,
							room_id,
							reason,
							servers,
							state_lock,
							json_body,
						)
						.await;
					}
				},
				| Err(e) if e.status_code() == http::StatusCode::FORBIDDEN => {
					// User definitively doesn't qualify (not in any allowed
					// room). Let local join attempt properly fail with 403.
					info!("User cannot perform restricted join: {e}");
				},
				| Err(_) => {
					// We couldn't verify all requirements (e.g. we're not in
					// one of the allowed rooms). Try remote and hope it works.
					return join_restricted_via_remote(
						services,
						sender_user,
						room_id,
						reason,
						servers,
						state_lock,
						json_body,
					)
					.await;
				},
				| Ok(None) => {
					// Room is not actually restricted (shouldn't reach here
					// given is_restricted check, but handle gracefully).
				},
			}
		}
	}

	let content = RoomMemberEventContent {
		displayname: services.users.displayname(sender_user).await.ok(),
		avatar_url: services.users.avatar_url(sender_user).await.ok(),
		blurhash: services.users.blurhash(sender_user).await.ok(),
		reason: reason.clone(),
		join_authorized_via_users_server: auth_user,
		..RoomMemberEventContent::new(MembershipState::Join)
	};

	let mut content = codec::to_value(&content);
	merge_custom_join_content(&mut content, json_body);

	let builder = PduBuilder {
		event_type: StateEventType::RoomMember.into(),
		content: Raw::from_value(&content),
		state_key: Some(sender_user.to_string().into()),
		..Default::default()
	};

	// For non-restricted rooms, the local join is authoritative -- no fallback.
	let event_id = services
		.rooms
		.timeline
		.build_and_append_pdu(builder, sender_user, Some(room_id), &state_lock)
		.await?;

	let pdu_id = services.rooms.timeline.get_pdu_id(&event_id).await?;

	drop(state_lock);

	let remote_servers = services
		.rooms
		.state_cache
		.room_servers(room_id)
		.ready_filter(|server| !services.globals.server_is_ours(server))
		.collect::<Vec<_>>()
		.await;

	// Wait briefly for the join PDU to be delivered over federation, but treat
	// an unreachable co-member server as best-effort. The local join is already
	// committed; if a remote server is offline the PDU stays queued and is
	// retried by the sending worker, so we must not hard-fail the join request
	// here -- and we must not stall the whole request on a known-unreachable
	// server (reachable servers accept the transaction in milliseconds, so a
	// short bound only trims the offline-server stall). (Heals
	// TestNewUserCannotGetKeysForOfflineServer which pauses hs2.)
	services
		.sending
		.wait_for_pdu_servers(
			remote_servers,
			&pdu_id,
			Duration::from_secs(5),
			"Timed out waiting for outbound federation to deliver join event.",
		)
		.await
		.inspect_err(|e| {
			warn!(
				"Federation delivery of join event {event_id} to a remote server is pending \
				 (will be retried): {e}"
			);
		})
		.ok();

	info!("Joined room locally");
	Ok(())
}

/// For restricted/knock_restricted rooms where the local server cannot
/// authorize the join (no local user can issue the invite), attempt a
/// remote join via federation. This is the Synapse-style upfront decision
/// rather than a try-local-then-fallback approach.
async fn join_restricted_via_remote(
	services: &Services,
	sender_user: &UserId,
	room_id: &RoomId,
	reason: Option<String>,
	servers: &[OwnedServerName],
	state_lock: RoomMutexGuard,
	json_body: Option<&CanonicalJsonValue>,
) -> Result {
	let has_remote_servers = !(servers.is_empty()
		|| servers.len() == 1 && services.globals.server_is_ours(&servers[0]));

	// If the client didn't provide useful remote servers, try to discover them
	// from room state. This is essential for restricted joins where local auth
	// may fail due to stale state but a remote server can authorize via
	// make_join/send_join.
	let discovered_servers;
	let servers = if has_remote_servers {
		servers
	} else {
		let mut found = services
			.rooms
			.state_cache
			.room_servers(room_id)
			.ready_filter(|server| !services.globals.server_is_ours(server))
			.collect::<Vec<_>>()
			.await;

		// A partial-state room has an incomplete member list; the server we
		// joined through is still a valid remote to ask.
		if let Ok(Some(partial_server)) =
			services.rooms.state_partial.partial_server(room_id).await
		{
			if !found.contains(&partial_server) {
				found.push(partial_server);
			}
		}
		discovered_servers = found;

		if discovered_servers.is_empty() {
			return Err!(Request(Forbidden(
				"Cannot authorize restricted join locally and no remote servers available."
			)));
		}

		discovered_servers.as_slice()
	};

	info!(
		remote_servers = %servers.len(),
		"Cannot authorize restricted join locally, attempting remote join",
	);
	Box::pin(join_room_by_id_helper_remote(
		services,
		sender_user,
		room_id,
		reason,
		servers,
		state_lock,
		json_body,
	))
	.await
}

async fn make_join_request(
	services: &Services,
	sender_user: &UserId,
	room_id: &RoomId,
	servers: &[OwnedServerName],
) -> Result<(federation::membership::prepare_join_event::v1::Response, OwnedServerName)> {
	const MAX_SERVERS_TO_TRY: usize = 5;
	const REQUEST_TIMEOUT: Duration = Duration::from_secs(15);
	// When a server returns M_FORBIDDEN for a restricted join, the user's
	// membership in the allowed room may not have been federated yet (the
	// make_join HTTP request can outpace the queued federation transaction).
	// Retry the same server once after a short delay.
	const RESTRICTED_RETRY_DELAY: Duration = Duration::from_millis(500);

	let mut make_join_counter: usize = 0;
	let mut last_error = None;

	for remote_server in servers.iter().take(MAX_SERVERS_TO_TRY) {
		if services.globals.server_is_ours(remote_server) {
			continue;
		}
		make_join_counter = make_join_counter.saturating_add(1);
		info!(
			"Asking {remote_server} for make_join (attempt \
			 {make_join_counter}/{MAX_SERVERS_TO_TRY})",
		);

		let mut forbidden_retried = false;
		loop {
			let make_join_response = conduwuit::timeout(
				REQUEST_TIMEOUT,
				services.sending.send_federation_request(
					remote_server,
					federation::membership::prepare_join_event::v1::Request {
						room_id: room_id.to_owned(),
						user_id: sender_user.to_owned(),
						ver: services.server.supported_room_versions().collect(),
					},
				),
			)
			.await;

			trace!("make_join response: {:?}", make_join_response);

			match make_join_response {
				| Ok(Ok(response)) => {
					info!("Received make_join response from {remote_server}");
					if let Err(e) = validate_remote_member_event_stub(
						&MembershipState::Join,
						sender_user,
						room_id,
						response.room_version.as_ref().unwrap_or(&RoomVersionId::V1),
						&to_canonical_object(&response.event)?,
					) {
						warn!("make_join response from {remote_server} failed validation: {e}");
						break;
					}
					return Ok((response, remote_server.clone()));
				},
				| Ok(Err(e)) => {
					match e.kind() {
						| ErrorKind::UnableToAuthorizeJoin => {
							info!(
								"{remote_server} was unable to verify the joining user \
								 satisfied restricted join requirements: {e}. Will continue \
								 trying."
							);
						},
						| ErrorKind::UnableToGrantJoin => {
							info!(
								"{remote_server} believes the joining user satisfies restricted \
								 join rules, but is unable to authorise a join for us. Will \
								 continue trying."
							);
						},
						| ErrorKind::IncompatibleRoomVersion { room_version } => {
							warn!(
								"{remote_server} reports the room we are trying to join is \
								 v{room_version}, which we do not support."
							);
							return Err(e);
						},
						| ErrorKind::Forbidden { .. } => {
							if !forbidden_retried {
								info!(
									"{remote_server} returned M_FORBIDDEN, retrying after \
									 {RESTRICTED_RETRY_DELAY:?} to allow federation to propagate"
								);
								forbidden_retried = true;
								smol::Timer::after(RESTRICTED_RETRY_DELAY).await;
								continue;
							}
							warn!("{remote_server} refuses to let us join: {e}.");
						},
						| ErrorKind::NotFound => {
							info!(
								"{remote_server} does not know about {room_id}: {e}. Will \
								 continue trying."
							);
						},
						| _ => {
							info!(
								"{remote_server} failed to make_join: {e}. Will continue trying."
							);
						},
					}
					last_error = Some(e);
				},
				| Err(_elapsed) => {
					info!("{remote_server} timed out for make_join. Will continue trying.");
				},
			}
			break;
		}
	}
	info!("All {make_join_counter} servers tried were unable to assist in joining {room_id} :(");
	if let Some(e) = last_error {
		return Err(e);
	}
	Err!(BadServerResponse("No server available to assist in joining."))
}

/// Moves deprioritized servers (if any) to the back of the list.
///
/// No-op if we aren't given any servers to deprioritize.
fn deprioritize(
	servers: Vec<OwnedServerName>,
	deprioritized: &[OwnedServerName],
) -> Vec<OwnedServerName> {
	if deprioritized.is_empty() {
		return servers;
	}

	let (mut depr, mut servers): (Vec<_>, Vec<_>) =
		servers.into_iter().partition(|s| deprioritized.contains(s));
	servers.append(&mut depr);
	servers
}

async fn fetch_missing_extremity(
	services: &Services,
	room_version_id: &RoomVersionId,
	remote_server: &OwnedServerName,
	room_id: &RoomId,
	event_id: &slipstream::OwnedEventId,
) -> Result<()> {
	info!(
		%room_id,
		%event_id,
		"fetching join extremity"
	);

	let relationship_request = federation_event_relationships::unstable::Request {
		event_id: event_id.clone(),
		room_id: Some(room_id.to_owned()),
		max_depth: None,
		max_breadth: None,
		limit: None,
		depth_first: None,
		recent_first: None,
		include_parent: None,
		include_children: None,
		direction: None,
		batch: None,
	};
	if let Ok(response) = services
		.sending
		.send_federation_request(remote_server, relationship_request)
		.await
	{
		for raw_event in response.events {
			let Ok((parsed_room_id, parsed_event_id, value)) = services
				.rooms
				.event_handler
				.parse_incoming_pdu(&raw_event)
				.await
			else {
				continue;
			};
			if parsed_room_id != room_id || parsed_event_id != *event_id {
				continue;
			}
			services
				.rooms
				.event_handler
				.handle_incoming_pdu(
					remote_server,
					room_id,
					&parsed_event_id,
					value,
					true,
					room_version_id,
				)
				.await?;
			return Ok(());
		}
	}

	let request = federation::event::get_event::v1::Request {
		event_id: event_id.clone(),
		include_unredacted_content: Some(false),
	};
	let response = match services
		.sending
		.send_federation_request(remote_server, request)
		.await
	{
		| Ok(r) => r,
		| Err(e) => {
			return Err(e);
		},
	};
	let Some(raw_pdu) = response.pdus.first() else {
		return Err!(Request(NotFound("Remote server returned no PDU for extremity")));
	};
	let (parsed_room_id, parsed_event_id, value) = services
		.rooms
		.event_handler
		.parse_incoming_pdu(raw_pdu)
		.await
		.map_err(|e| err!("Failed to parse extremity {event_id}: {e}"))?;
	if parsed_room_id != room_id {
		return Err!(Request(NotFound("Fetched extremity belongs to another room")));
	}
	if parsed_event_id != *event_id {
		return Err!(Request(NotFound("Fetched a different event than requested")));
	}

	services
		.rooms
		.event_handler
		.handle_incoming_pdu(
			remote_server,
			room_id,
			&parsed_event_id,
			value,
			true,
			room_version_id,
		)
		.await?;

	Ok(())
}

#[cfg(test)]
mod tests {
	use slipstream::OwnedServerName;

	use super::*;

	#[test]
	fn deprioritizing_servers_works() -> Result<(), Box<dyn std::error::Error>> {
		let servers = vec![
			"example.com".try_into()?,
			"slow.invalid".try_into()?,
			"example.org".try_into()?,
		];
		let depr = vec!["slow.invalid".try_into()?];
		let expected: Vec<OwnedServerName> = vec![
			"example.com".try_into()?,
			"example.org".try_into()?,
			"slow.invalid".try_into()?,
		];

		let servers = deprioritize(servers, &depr);
		assert_eq!(servers, expected);
		Ok(())
	}

	#[test]
	fn empty_deprioritized_is_noop() -> Result<(), Box<dyn std::error::Error>> {
		let servers = vec![
			"example.com".try_into()?,
			"slow.invalid".try_into()?,
			"example.org".try_into()?,
		];

		let depr_servers = deprioritize(servers.clone(), &[]);
		assert_eq!(depr_servers, servers);
		Ok(())
	}
}

#[cfg(test)]
mod custom_content_tests {
	use conduwuit::Event;
	use slipstream::events::room::join_rules::JoinRule;

	use super::*;
	use crate::client::test_utils::TestServices;

	async fn join(
		test: &TestServices,
		user: &UserId,
		room_id: &RoomId,
		body: String,
	) -> Result<join_room_by_id::v3::Response> {
		let body: CanonicalJsonValue = codec::from_str(&body).unwrap();
		join_room_by_id_helper(&test.services, user, room_id, None, &[], &None, Some(&body)).await
	}

	#[conduwuit_macros::async_test]
	async fn join_body_cannot_authorise_a_restricted_join() {
		let test = TestServices::new();
		let alice = test.user("alice").await;
		let mallory = test.user("mallory").await;
		let room_id = test.restricted_room(&alice).await;

		join(
			&test,
			&mallory,
			&room_id,
			format!(r#"{{"join_authorised_via_users_server":"{alice}"}}"#),
		)
		.await
		.expect_err("mallory is not in the allowed room");
		assert!(!test.is_joined(&mallory, &room_id).await);
	}

	#[conduwuit_macros::async_test]
	async fn join_body_keeps_custom_keys() {
		let test = TestServices::new();
		let alice = test.user("alice").await;
		let bob = test.user("bob").await;
		let room_id = test.room(&alice, JoinRule::Public).await;

		join(&test, &bob, &room_id, r#"{"org.example.custom":"kept"}"#.to_owned())
			.await
			.expect("the room is public");

		let member = test
			.services
			.rooms
			.state_accessor
			.room_state_get(&room_id, &StateEventType::RoomMember, bob.as_str())
			.await
			.unwrap();
		assert!(
			member
				.content()
				.get()
				.contains(r#""org.example.custom":"kept""#)
		);
	}
}
