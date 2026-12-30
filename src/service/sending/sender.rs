use std::{
	collections::{BTreeMap, HashMap, HashSet},
	fmt::Debug,
	iter::once,
	sync::{Arc, atomic::Ordering},
	time::{Duration, Instant},
};

use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use bytes::BufMut;
use conduwuit::{debug, info};
use conduwuit_core::{
	Error, Event, Result, debug_info, err,
	matrix::pdu::RawJson as RawJsonValue,
	metrics::{SelectionSource, SendOutcome},
	result::LogErr,
	trace,
	utils::{ReadyExt, calculate_hash, continue_exponential_backoff_secs, stream::BroadbandExt},
	warn,
};
use futures::{
	FutureExt, StreamExt,
	future::{BoxFuture, OptionFuture},
	join, pin_mut,
	stream::FuturesUnordered,
};
use slipstream::{
	CanonicalJsonObject, MilliSecondsSinceUnixEpoch, OwnedDeviceId, OwnedEventId, OwnedRoomId,
	OwnedServerName, OwnedUserId, RoomId, RoomVersionId, ServerName, UInt,
	api::{
		appservice::event::push_events::v1::EphemeralData,
		federation::transactions::{
			edu::{
				DeviceListUpdateContent, Edu, PresenceContent, PresenceUpdate, ReceiptContent,
				ReceiptData, ReceiptMap,
			},
			send_transaction_message,
		},
	},
	device_id,
	events::{
		AnySyncEphemeralRoomEvent, GlobalAccountDataEventType, push_rules::PushRulesEvent,
		receipt::ReceiptType,
	},
	push,
	sswire::Raw,
	uint,
};

use super::{Destination, EduBuf, EduVec, Msg, SendingEvent, Service, data::QueueItem};
use crate::rooms::state_accessor::{
	ALGORITHM, ALGORITHM_WITH_INPUTS, InputCache, StateHashEntry, StateHashes,
};

#[derive(Debug)]
enum TransactionStatus {
	Running,
	Failed(u32, Instant), // number of times failed, time of last failure
	Retrying(u32),        // number of times failed
	Cooldown(Instant),
}

#[derive(Debug)]
struct Msc4500SendTransactionRequest {
	inner: send_transaction_message::v1::Request,
	state_hashes: Option<StateHashes>,
}

impl slipstream::api::OutgoingRequest for Msc4500SendTransactionRequest {
	type EndpointError =
		<send_transaction_message::v1::Request as slipstream::api::OutgoingRequest>::EndpointError;
	type IncomingResponse =
		<send_transaction_message::v1::Request as slipstream::api::OutgoingRequest>::IncomingResponse;

	const METADATA: slipstream::api::Metadata =
		<send_transaction_message::v1::Request as slipstream::api::OutgoingRequest>::METADATA;

	fn try_into_http_request<T: Default + BufMut>(
		self,
		base_url: &str,
		access_token: slipstream::api::SendAccessToken<'_>,
		considering_versions: &'_ [slipstream::api::MatrixVersion],
	) -> core::result::Result<http::Request<T>, slipstream::api::error::IntoHttpError> {
		let req = self.inner.try_into_http_request::<Vec<u8>>(
			base_url,
			access_token,
			considering_versions,
		)?;
		let (mut parts, body) = req.into_parts();

		let body_text = std::str::from_utf8(&body)
			.map_err(|e| slipstream::api::error::IntoHttpError(e.to_string()))?;
		let mut json = slipstream::json::Value::parse(body_text)
			.map_err(|e| slipstream::api::error::IntoHttpError(e.to_string()))?;

		if let Some(obj) = json.as_object_mut() {
			if let Some(state_hashes) = self.state_hashes {
				obj.insert(
					"tk.nutra.msc4500.state_hashes".to_owned(),
					slipstream::codec::Serialize::to_json(&state_hashes),
				);
			}
		}

		let new_body_bytes = slipstream::codec::to_string(&json).into_bytes();

		if let Some(cl) = parts.headers.get_mut(http::header::CONTENT_LENGTH) {
			*cl = http::HeaderValue::from(new_body_bytes.len());
		}

		let mut new_body_t = T::default();
		new_body_t.put_slice(&new_body_bytes);

		Ok(http::Request::from_parts(parts, new_body_t))
	}
}

async fn compute_outbound_state_hashes(
	services: &super::Services,
	experimental: &conduwuit::config::ExperimentalConfig,
	pdus: &[(OwnedEventId, CanonicalJsonObject)],
) -> Option<StateHashes> {
	if pdus.is_empty() || !experimental.msc4500_enabled {
		return None;
	}

	let with_inputs = experimental.msc4500_resolution_inputs;
	let algorithm = if with_inputs { ALGORITHM_WITH_INPUTS } else { ALGORITHM };

	// Transactions always carry an entry for every PDU; a PDU whose DAG point
	// cannot be resolved exactly is an explicit `limited` deferral, never a
	// guessed digest.
	let mut inputs_cache = InputCache::new();
	let mut entries = BTreeMap::new();
	for (event_id, _) in pdus {
		let entry = match services
			.state_accessor
			.arc()
			.msc4500_pdu_digests(event_id)
			.await
		{
			| None => StateHashEntry::limited(with_inputs),
			| Some(digests) => {
				let inputs = if with_inputs {
					let pdu = services.timeline.get_pdu(event_id).ok();
					let digest = match pdu {
						| Some(pdu) =>
							services
								.state_accessor
								.arc()
								.msc4500_resolution_inputs_digest(&pdu, &mut inputs_cache)
								.await,
						| None => None,
					};
					Some(digest)
				} else {
					None
				};
				StateHashEntry::asserting(digests, inputs)
			},
		};
		entries.insert(event_id.clone(), entry);
	}

	Some(StateHashes { algorithm: algorithm.to_owned(), entries })
}

type SendingError = Box<(Destination, Error)>;
type SendingResponse = Result<Destination, SendingError>;
type SendingResult = (Option<u64>, SendingResponse);
type SendingFuture<'a> = BoxFuture<'a, SendingResult>;
type SendingFutures<'a> = FuturesUnordered<SendingFuture<'a>>;
type CurTransactionStatus = HashMap<Destination, TransactionStatus>;

const SELECT_PRESENCE_LIMIT: usize = 256;
const SELECT_RECEIPT_LIMIT: usize = 256;
const SELECT_EDU_LIMIT: usize = EDU_LIMIT - 2;
const DEQUEUE_LIMIT: usize = 48;

pub const PDU_LIMIT: usize = 50;
pub const EDU_LIMIT: usize = 100;

impl Service {
	pub(super) async fn sender(self: Arc<Self>, id: usize) -> Result {
		// In maintenance mode (listening=false), skip all outbound federation.
		// Queued transactions are preserved and will drain on normal boot.
		if self.server.is_maintenance() {
			debug!("sender[{id}]: maintenance mode, skipping outbound federation");
			return Ok(());
		}

		let mut statuses: CurTransactionStatus = CurTransactionStatus::new();
		let mut futures: SendingFutures<'_> = FuturesUnordered::new();

		self.startup_netburst(id, &mut futures, &mut statuses)
			.boxed()
			.await;

		self.work_loop(id, &mut futures, &mut statuses).await;

		if !futures.is_empty() {
			self.finish_responses(&mut futures).boxed().await;
		}

		Ok(())
	}

	async fn work_loop<'a>(
		&'a self,
		id: usize,
		futures: &mut SendingFutures<'a>,
		statuses: &mut CurTransactionStatus,
	) {
		let receiver = self
			.channels
			.get(id)
			.map(|(_, receiver)| receiver.clone())
			.expect("Missing channel for sender worker");

		while !receiver.is_closed() {
			let has_space = futures.len() < 128;

			if futures.is_empty() {
				// `FuturesUnordered::next()` resolves immediately with `None`
				// while the in-flight set is empty; that must not terminate the
				// sender. Wait for the next queued message instead.
				match receiver.recv_async().await {
					| Ok(request) => {
						let started = Instant::now();
						self.handle_request(request, futures, statuses).await;
						debug!(
							target: "sender_debug",
							id, elapsed = ?started.elapsed(),
							ts_ms = MilliSecondsSinceUnixEpoch::now().get(),
							"sender handled request"
						);
					},
					| Err(_) => return,
				}
			} else if has_space {
				let response = futures.next().fuse();
				let request = receiver.recv_async().fuse();
				pin_mut!(response, request);
				// Unbiased (per-poll shuffled) selection, matching the previous
				// `tokio::select!`, so neither completed responses nor queued
				// messages can starve the other.
				futures::select! {
					response = response => if let Some(response) = response {
						let started = Instant::now();
						self.handle_response(response, futures, statuses).await;
						debug!(
							target: "sender_debug",
							id, elapsed = ?started.elapsed(),
							ts_ms = MilliSecondsSinceUnixEpoch::now().get(),
							"sender handled response"
						);
					},
					request = request => match request {
						Ok(request) => {
							let started = Instant::now();
							self.handle_request(request, futures, statuses).await;
							debug!(
								target: "sender_debug",
								id, elapsed = ?started.elapsed(),
								ts_ms = MilliSecondsSinceUnixEpoch::now().get(),
								"sender handled request"
							);
						},
						Err(_) => return,
					},
				}
			} else if let Some(response) = futures.next().await {
				let started = Instant::now();
				self.handle_response(response, futures, statuses).await;
				debug!(
					target: "sender_debug",
					id, elapsed = ?started.elapsed(),
					ts_ms = MilliSecondsSinceUnixEpoch::now().get(),
					"sender handled response"
				);
			}
			smol::future::yield_now().await;
		}
	}

	/// Applies a transaction result to worker status and queues. Ignores stale
	/// federation generations and drops active work for aborted destinations;
	/// current failures update retry state and successes advance queued work.
	async fn handle_response<'a>(
		&'a self,
		response: SendingResult,
		futures: &mut SendingFutures<'a>,
		statuses: &mut CurTransactionStatus,
	) {
		let (epoch, response) = response;
		let dest = match &response {
			| Ok(dest) => dest,
			| Err(err) => &err.0,
		};
		if let (Some(epoch), Destination::Federation(server)) = (epoch, dest)
			&& self.abort_epoch(server) != epoch
		{
			// A result from before abort/resume must not alter the newer
			// transaction's status or active queue rows.
			return;
		}
		if self.is_aborted(dest) {
			statuses.remove(dest);
			self.db.delete_all_active_requests_for(dest).await;
			return;
		}

		match response {
			| Ok(dest) =>
				self.handle_response_ok(&dest, epoch, futures, statuses)
					.await,
			| Err(err) => self.handle_response_err(err.0, statuses, &err.1),
		}
	}

	/// Returns `Some(dest)` if the destination definitively rejected the
	/// transaction and its active requests must be cleaned up by the caller.
	fn handle_response_err(
		&self,
		dest: Destination,
		statuses: &mut CurTransactionStatus,
		e: &Error,
	) {
		if e.status_code() == http::StatusCode::TOO_MANY_REQUESTS {
			conduwuit::info!(dest = ?dest, "{e:?}");
		} else {
			conduwuit::info!(target: "federation_debug", dest = ?dest, "{e:?}");
		}

		let mut tries = 1_u32;
		statuses.entry(dest.clone()).and_modify(|e| {
			*e = match e {
				| TransactionStatus::Running => TransactionStatus::Failed(1, Instant::now()),
				| &mut TransactionStatus::Retrying(ref n) => {
					tries = n.saturating_add(1);
					TransactionStatus::Failed(tries, Instant::now())
				},
				| TransactionStatus::Failed(n, _) => {
					tries = n.saturating_add(1);
					conduwuit::info!(dest = ?dest, tries = tries, "Request failed while already marked as failed");
					TransactionStatus::Failed(tries, Instant::now())
				},
				| TransactionStatus::Cooldown(_) => {
					conduwuit::info!(dest = ?dest, "Request failed while in cooldown");
					TransactionStatus::Failed(1, Instant::now())
				},
			}
		});

		// If max retries exceeded, drop all queued events for this destination
		let max_attempts = self.server.config.sender_retry_max_attempts;
		if max_attempts > 0 && tries >= max_attempts {
			info!(
				dest = ?dest,
				tries = tries,
				"Dropping queued events after {tries} failed attempts"
			);
			if let Destination::Federation(ref server) = dest {
				self.dead_servers.write().unwrap().insert(server.clone());
			}
			let dest_clone = dest.clone();
			let db = self.db.clone();
			drop(self.server.runtime().spawn(async move {
				db.delete_all_requests_for(&dest_clone).await;
			}));
			statuses.remove(&dest);
			return;
		}

		// Schedule a delayed retry after the backoff period
		let base = self.server.config.sender_retry_backoff_base;
		let max = self.server.config.sender_retry_backoff_limit;
		let delay_secs = base
			.saturating_mul(
				1_u64
					.checked_shl(tries.saturating_sub(1))
					.unwrap_or(u64::MAX),
			)
			.min(max);

		self.reschedule_flush(dest, Duration::from_secs(delay_secs));
	}

	/// Re-schedule a Flush for the given destination after a delay.
	/// Called when a Flush arrives but is rejected (e.g. backoff still active
	/// due to timer jitter), so the retry isn't permanently lost.
	/// The delay should match the remaining backoff time to avoid hot-polling.
	fn reschedule_flush(&self, dest: Destination, delay: Duration) {
		let delay = delay.max(Duration::from_millis(100));
		let sender = self
			.channels
			.get(self.shard_id(&dest))
			.expect("channel")
			.0
			.clone();

		drop(self.server.runtime().spawn(async move {
			smol::Timer::after(delay).await;
			sender
				.send(Msg {
					dest,
					event: SendingEvent::Flush,
					queue_id: Vec::new(),
					abort_ack: None,
					enqueued: Instant::now(),
				})
				.ok();
		}));
	}

	/// Removes delivered active rows and their reliable sources, then starts
	/// queued PDUs immediately or schedules an EDU flush as needed.
	#[allow(clippy::needless_pass_by_ref_mut)]
	async fn handle_response_ok<'a>(
		&'a self,
		dest: &Destination,
		epoch: Option<u64>,
		futures: &mut SendingFutures<'a>,
		statuses: &mut CurTransactionStatus,
	) {
		if let Destination::Federation(server) = dest {
			self.dead_servers.write().unwrap().remove(server);
		}
		let _cork = self.db.db.cork();
		// Reliable EDUs keep their source row while active so ordinary retry
		// cleanup cannot lose them. Remove those source rows only after success.
		self.db.delete_reliable_requests_for_active(dest).await;
		self.db.delete_all_active_requests_for(dest).await;

		let mut has_pdu = false;
		let mut new_events = Vec::new();

		let mut stream = self.db.queued_requests(dest).take(DEQUEUE_LIMIT);
		while let Some((k, e)) = stream.next().await {
			if matches!(e, SendingEvent::Pdu(_)) {
				has_pdu = true;
			}
			new_events.push((k, e));
		}

		let remaining_limit = DEQUEUE_LIMIT.saturating_sub(new_events.len());
		if remaining_limit > 0 {
			let mut reliable_stream =
				self.db.queued_reliable_requests(dest).take(remaining_limit);
			while let Some((k, e)) = reliable_stream.next().await {
				new_events.push((k, e));
			}
		}

		if !new_events.is_empty() && has_pdu {
			// Immediately send the critical PDUs without trailing cooldown!
			if !self
				.mark_as_active_if_current(dest, epoch, &new_events)
				.await
			{
				statuses.remove(dest);
				return;
			}
			let new_events_vec = new_events.into_iter().map(|(_, e)| e).collect();
			statuses.insert(dest.clone(), TransactionStatus::Running);
			futures.push(self.send_events(dest.clone(), new_events_vec, None, epoch, None));
			return;
		}

		if new_events.is_empty() {
			if let Destination::Federation(server_name) = dest {
				let since = self.db.get_latest_educount(server_name).await;
				let since_upper = self.services.globals.current_count().unwrap_or(0);
				debug!(
					target: "receipt_debug",
					%server_name, since, since_upper,
					"handle_response_ok: empty transaction, checking for pending edus"
				);
				if since < since_upper {
					debug!(
						target: "receipt_debug",
						%server_name, since, since_upper,
						"handle_response_ok: since behind since_upper, rescheduling immediate flush"
					);
					statuses.remove(dest);
					self.reschedule_flush(dest.clone(), Duration::from_millis(0));
					return;
				}
				debug!(
					target: "receipt_debug",
					%server_name, since, since_upper,
					"handle_response_ok: since caught up, not rescheduling"
				);
			}
			statuses.remove(dest);
			return;
		}

		statuses.insert(dest.clone(), TransactionStatus::Cooldown(Instant::now()));

		let dest_clone = dest.clone();
		self.reschedule_flush(dest_clone, Duration::from_millis(300));
	}

	/// Activates selected queue rows only while their captured federation
	/// generation is still current. The read gate makes the generation check and
	/// activation atomic with abort's flag/epoch update; it is held only for the
	/// synchronous database writes, never while scanning or awaiting the network.
	async fn mark_as_active_if_current(
		&self,
		dest: &Destination,
		epoch: Option<u64>,
		events: &[QueueItem],
	) -> bool {
		if let Destination::Federation(server) = dest {
			let Some(epoch) = epoch else {
				return false;
			};
			let _guard = self.abort_gate.clone().read_owned().await;
			if self.is_aborted(dest) || self.abort_epoch(server) != epoch {
				return false;
			}
			self.db.mark_as_active(events.iter());
			return true;
		}

		self.db.mark_as_active(events.iter());
		true
	}

	/// Handles a queued event, flush, or abort acknowledgment. Discards work
	/// for aborted or newly stale destinations; otherwise starts a transaction
	/// when selection permits. Selection errors leave no new send future.
	#[allow(clippy::needless_pass_by_ref_mut)]
	async fn handle_request<'a>(
		&'a self,
		msg: Msg,
		futures: &mut SendingFutures<'a>,
		statuses: &mut CurTransactionStatus,
	) {
		if let Some(ack) = msg.abort_ack {
			statuses.remove(&msg.dest);
			let _ = ack.send(());
			return;
		}
		if self.is_aborted(&msg.dest) {
			// The request was persisted before it reached us; drop that row too, or
			// a producer racing the abort leaves it behind forever. Only this
			// message's row: a bulk scan here could outlive a resume and delete
			// rows queued afterwards. `abort_destination` clears the rest.
			statuses.remove(&msg.dest);
			self.db.delete_request_keys(once(msg.queue_id.as_slice()));
			return;
		}

		let epoch = match &msg.dest {
			| Destination::Federation(server) => Some(self.abort_epoch(server)),
			| _ => None,
		};
		let _cork = self.db.db.cork();
		let is_flush = matches!(msg.event, SendingEvent::Flush);
		let iv = if !is_flush {
			vec![(msg.queue_id, msg.event)]
		} else {
			let mut reqs = self
				.db
				.queued_requests(&msg.dest)
				.take(DEQUEUE_LIMIT)
				.collect::<Vec<_>>()
				.await;

			let reliable_reqs = self
				.db
				.queued_reliable_requests(&msg.dest)
				.take(DEQUEUE_LIMIT.saturating_sub(reqs.len()))
				.collect::<Vec<_>>()
				.await;

			reqs.extend(reliable_reqs);
			reqs
		};

		if let Ok(Some((events, edu_count))) =
			self.select_events(&msg.dest, iv, statuses, epoch).await
		{
			// An abort may have landed while the events were being selected, even
			// if a resume has since lifted it: the epoch tells those apart from a
			// destination that was never touched.
			let stale = self.is_aborted(&msg.dest)
				|| matches!(
					(&msg.dest, epoch),
					(Destination::Federation(server), Some(epoch)) if self.abort_epoch(server) != epoch
				);
			if stale {
				// Rows `select_events` activated are not removed here: the abort is
				// waiting for this worker's acknowledgement, and clears the whole
				// destination queue once it has it. Deleting by key now could also
				// take a row re-queued under the same key after a resume.
				statuses.remove(&msg.dest);
			} else if !events.is_empty() {
				debug!(
					target: "send_latency",
					dest = ?msg.dest,
					is_flush,
					events = events.len(),
					queue_wait_ms = msg.enqueued.elapsed().as_millis(),
					ts_ms = MilliSecondsSinceUnixEpoch::now().get(),
					"starting queued send"
				);
				futures.push(self.send_events(
					msg.dest,
					events,
					edu_count,
					epoch,
					Some(msg.enqueued),
				));
			} else {
				statuses.remove(&msg.dest);
			}
		} else if is_flush {
			// Flush was rejected, and this must not schedule another: only the
			// active-backoff branch of `select_events` reschedules (for the end of
			// the backoff). A Running/Retrying rejection is followed up by that
			// transaction's completion, and a Cooldown one by the flush
			// `handle_response_ok` already queued. Rescheduling here as well
			// doubled the pending flushes on every rejection.
			debug!(
				target: "presence_debug",
				dest = ?msg.dest, status = ?statuses.get(&msg.dest),
				"flush rejected by sender status"
			);
		}
	}

	/// Drains pending results until the configured shutdown timeout. Cleans up
	/// successful current-generation work; failed and stale results keep their
	/// rows in storage.
	async fn finish_responses<'a>(&'a self, futures: &mut SendingFutures<'a>) {
		let timeout = self.server.config.sender_shutdown_timeout;
		let timeout = Duration::from_secs(timeout);
		let now = Instant::now();
		let deadline = now.checked_add(timeout).unwrap_or(now);
		loop {
			trace!("Waiting for {} requests to complete...", futures.len());
			let timer = FutureExt::fuse(smol::Timer::at(deadline));
			let response = futures.next();
			pin_mut!(timer, response);
			futures::select_biased! {
				_ = timer => return,
				response = response.fuse() => match response {
					Some((epoch, Ok(dest))) => {
						let current = match (&dest, epoch) {
							| (Destination::Federation(server), Some(epoch)) => self.abort_epoch(server) == epoch,
							| (Destination::Federation(_), None) => false,
							| (_, _) => true,
						};
						if current {
							self.db.delete_reliable_requests_for_active(&dest).await;
							self.db.delete_all_active_requests_for(&dest).await;
						}
					},
					Some(_) => continue,
					None => return,
				},
			}
		}
	}

	/// Recovers active requests belonging to sender shard `id`, retaining at
	/// most the configured count per destination. When startup netburst is
	/// enabled, restarts retained work and flushes queued destinations. Does
	/// nothing when federation is disabled.
	#[allow(clippy::needless_pass_by_ref_mut)]
	async fn startup_netburst<'a>(
		&'a self,
		id: usize,
		futures: &mut SendingFutures<'a>,
		statuses: &mut CurTransactionStatus,
	) {
		if !self.server.config.allow_federation {
			debug_info!("startup_netburst[{id}]: federation disabled, skipping");
			return;
		}

		let keep =
			usize::try_from(self.server.config.startup_netburst_keep).unwrap_or(usize::MAX);
		let mut active = self.db.active_requests().boxed();

		let mut current_dest: Option<Destination> = None;
		let mut current_events = Vec::new();

		macro_rules! flush_current {
			() => {
				if let Some(old_dest) = current_dest.take() {
					if self.server.config.startup_netburst && !current_events.is_empty() {
						info!(
							"startup_netburst[{id}]: resuming {} events for {:?}",
							current_events.len(),
							old_dest
						);
						statuses.insert(old_dest.clone(), TransactionStatus::Running);
						futures.push(self.send_events(
							old_dest,
							std::mem::take(&mut current_events),
							None,
							None,
							None,
						));
					}
				}
			};
		}

		while let Some((key, event, dest)) = active.next().await {
			if self.shard_id(&dest) != id {
				continue;
			}

			if current_dest.as_ref() != Some(&dest) {
				flush_current!();
				current_dest = Some(dest.clone());
				current_events.clear();
			}

			if keep == usize::MAX || current_events.len() < keep {
				current_events.push(event);
			} else {
				warn!("Dropping unsent event {dest:?} {:?}", String::from_utf8_lossy(&key));
				self.db.delete_active_request(&key);
			}
		}

		flush_current!();

		// Process orphaned queued requests
		if self.server.config.startup_netburst {
			let mut queued_dests = HashSet::new();
			for mut stream in [
				self.db.queued_request_destinations().boxed(),
				self.db.queued_reliable_request_destinations().boxed(),
			] {
				while let Some(dest) = stream.next().await {
					if self.shard_id(&dest) == id {
						queued_dests.insert(dest);
					}
				}
			}

			if !queued_dests.is_empty() {
				info!(
					"startup_netburst[{id}]: flushing {} orphaned queued destinations",
					queued_dests.len()
				);
				let sender = self.channels.get(id).expect("channel").0.clone();
				for dest in queued_dests {
					sender
						.send(Msg {
							dest,
							event: SendingEvent::Flush,
							queue_id: Vec::new(),
							abort_ack: None,
							enqueued: Instant::now(),
						})
						.ok();
				}
			} else {
				info!("startup_netburst[{id}]: no orphaned queued destinations");
			}
		}
	}

	/// Count `n` explicit accessor calls made while selecting what to send.
	#[inline]
	fn count_selection(&self, source: SelectionSource, n: u64) {
		self.server
			.metrics
			.outbound
			.record_selection_calls(source, n);
	}

	async fn select_events(
		&self,
		dest: &Destination,
		new_events: Vec<QueueItem>, // Events we want to send: event and full key
		statuses: &mut CurTransactionStatus,
		epoch: Option<u64>,
	) -> Result<Option<(Vec<SendingEvent>, Option<u64>)>> {
		self.server.metrics.outbound.record_selection();
		let has_pdu = new_events
			.iter()
			.any(|(_, e)| matches!(e, SendingEvent::Pdu(_)));
		let (allow, retry) = self.select_events_current(dest, statuses, has_pdu)?;

		if (!allow || retry) && self.server.config.allow_outgoing_presence {
			if let Destination::Federation(server_name) = dest {
				self.services.presence.pending_updates.remove(server_name);
			}
		}

		// Nothing can be done for this remote, bail out.
		if !allow {
			return Ok(None);
		}

		let _cork = self.db.db.cork();
		let mut events = Vec::new();

		// Must retry any previous transaction for this remote.
		if retry {
			self.count_selection(SelectionSource::Queue, 1);
			self.db
				.active_requests_for(dest)
				.ready_for_each(|(_, e)| events.push(e))
				.await;

			if !events.is_empty() {
				return Ok(Some((events, None)));
			}
		}

		// Compose the next transaction
		let _cork = self.db.db.cork();
		if !new_events.is_empty() {
			self.count_selection(SelectionSource::Queue, 1);
			if !self
				.mark_as_active_if_current(dest, epoch, &new_events)
				.await
			{
				return Ok(None);
			}
			for (_, e) in new_events {
				events.push(e);
			}
		}

		let mut edu_count = None;
		// Add EDU's into the transaction
		if let Destination::Federation(server_name) = dest {
			if let Ok((select_edus, last_count)) = self.select_edus(server_name).await {
				debug_assert!(select_edus.len() <= EDU_LIMIT, "exceeded edus limit");
				let select_edus = select_edus.into_iter().map(SendingEvent::Edu);

				events.extend(select_edus);
				edu_count = Some(last_count);
			}
		}

		Ok(Some((events, edu_count)))
	}

	fn select_events_current(
		&self,
		dest: &Destination,
		statuses: &mut CurTransactionStatus,
		has_pdu: bool,
	) -> Result<(bool, bool)> {
		let (mut allow, mut retry) = (true, false);
		statuses
			.entry(dest.clone()) // TODO: can we avoid cloning?
			.and_modify(|e| match e {
				| TransactionStatus::Failed(tries, time) => {
					// Fail if a request has failed recently (exponential backoff)
					let min = self.server.config.sender_retry_backoff_base;
					let max = self.server.config.sender_retry_backoff_limit;
					if continue_exponential_backoff_secs(
						min,
						max,
						time.elapsed(),
						tries.saturating_sub(1),
					) && !matches!(dest, Destination::Appservice(_))
					{
						allow = false;

						let min_dur = Duration::from_secs(min).saturating_mul(
							1_u32
								.checked_shl(tries.saturating_sub(1))
								.unwrap_or(u32::MAX),
						);
						let min_dur = std::cmp::min(min_dur, Duration::from_secs(max));
						let remaining = min_dur.saturating_sub(time.elapsed());
						self.reschedule_flush(dest.clone(), remaining);
					} else {
						retry = true;
						*e = TransactionStatus::Retrying(*tries);
					}
				},
				| TransactionStatus::Running | TransactionStatus::Retrying(_) => {
					allow = false; // already running
				},
				| TransactionStatus::Cooldown(time) => {
					if !has_pdu && time.elapsed() < Duration::from_millis(300) {
						allow = false;
					} else {
						*e = TransactionStatus::Running;
					}
				},
			})
			.or_insert(TransactionStatus::Running);

		Ok((allow, retry))
	}

	async fn select_edus(&self, server_name: &ServerName) -> Result<(EduVec, u64)> {
		// selection window
		self.count_selection(SelectionSource::Queue, 1);
		let since = self.db.get_latest_educount(server_name).await;
		// Wait out in-flight writers so every count <= `since_upper` is visible to the
		// scans below (see `Service::edu_barrier`).
		let since_upper = {
			let barrier_started = Instant::now();
			let barrier = self.services.globals.edu_barrier.write().await;
			let barrier_wait = barrier_started.elapsed();
			let held_started = Instant::now();
			let count = self.services.globals.current_count();
			let barrier_held = held_started.elapsed();
			drop(barrier);
			debug!(
				target: "sender_debug",
				%server_name,
				wait = ?barrier_wait,
				held = ?barrier_held,
				ts_ms = MilliSecondsSinceUnixEpoch::now().get(),
				"edu_barrier acquired"
			);
			count?
		};
		let batch = (since, since_upper);
		debug_assert!(batch.0 <= batch.1, "since range must not be negative");
		debug!(
			target: "receipt_debug",
			%server_name, since = batch.0, since_upper = batch.1,
			"select_edus: window"
		);

		let device_changes = self.select_edus_device_changes(server_name, batch);

		let receipts: OptionFuture<_> = self
			.server
			.config
			.allow_outgoing_read_receipts
			.then(|| self.select_edus_receipts(server_name, batch))
			.into();

		let presence: OptionFuture<_> = self
			.server
			.config
			.allow_outgoing_presence
			.then(|| self.select_edus_presence(server_name, batch))
			.into();

		let (device_res, receipts_res, presence_res) = join!(device_changes, receipts, presence);

		let (device_changes, device_max) = device_res;
		let (receipts, receipt_max) = receipts_res.unwrap_or((None, since_upper));
		let (presence, presence_max) = presence_res.unwrap_or((None, since_upper));

		// The safe global cursor is the minimum of all processed bounds
		let last_count = device_max.min(receipt_max).min(presence_max);
		debug!(
			target: "receipt_debug",
			%server_name, device_max, receipt_max, presence_max, last_count,
			receipt_found = receipts.is_some(),
			"select_edus: result bounds"
		);

		// Collect them all
		if !device_changes.is_empty() {
			self.stats.outgoing_device_lists.fetch_add(
				device_changes.len().try_into().unwrap_or(u64::MAX),
				Ordering::Relaxed,
			);
		}

		if receipts.is_some() {
			self.stats.outgoing_receipts.fetch_add(1, Ordering::Relaxed);
		}

		let mut events = device_changes;
		events.extend(presence);
		events.extend(receipts);

		if events.is_empty() {
			return Ok((events, since_upper));
		}

		Ok((events, last_count))
	}

	/// Look for device changes
	async fn select_edus_device_changes(
		&self,
		server_name: &ServerName,
		since: (u64, u64),
	) -> (EduVec, u64) {
		let last_update = self
			.services
			.users
			.last_device_key_update_count
			.load(Ordering::Acquire);

		if since.0 == 0 && since.0 >= last_update {
			// New server with no previous sync token AND no recent device key
			// updates — skip the expensive full-history scan. They will query
			// /keys/query when needed.
			return (EduVec::new(), since.1);
		}

		if since.0 >= last_update {
			// No global device key updates since the last time we checked.
			return (EduVec::new(), since.1);
		}

		// server_rooms + partial_rooms_via
		self.count_selection(SelectionSource::DeviceLists, 2);
		let server_rooms = self.services.state_cache.server_rooms(server_name);

		let mut rooms: Vec<OwnedRoomId> = server_rooms.collect().await;
		for room_id in self
			.services
			.state_partial
			.partial_rooms_via(server_name)
			.await
		{
			if !rooms.contains(&room_id) {
				rooms.push(room_id);
			}
		}
		let mut server_rooms = futures::stream::iter(rooms);
		let mut all_changes = BTreeMap::<u64, HashSet<OwnedUserId>>::new();

		while let Some(room_id) = server_rooms.next().await {
			// room_keys_changed, plus partial_since on a first send
			self.count_selection(SelectionSource::DeviceLists, if since.0 == 0 { 2 } else { 1 });
			// A server never sent anything before doesn't need the history from before
			// we joined the room through it.
			let from = if since.0 == 0 {
				self.services
					.state_partial
					.partial_since(&room_id)
					.unwrap_or(0)
			} else {
				since.0
			};
			let keys_changed = self
				.services
				.users
				.room_keys_changed(&room_id, Some(from), None)
				.ready_filter(|(user_id, _)| self.services.globals.user_is_local(user_id));

			pin_mut!(keys_changed);

			while let Some((user_id, count)) = keys_changed.next().await {
				if count > since.1 {
					break;
				}
				all_changes.entry(count).or_default().insert(user_id);
			}
		}

		let mut user_devices = HashMap::<OwnedUserId, Vec<OwnedDeviceId>>::new();
		for users in all_changes.values() {
			for user_id in users {
				if !user_devices.contains_key(user_id) {
					self.count_selection(SelectionSource::DeviceLists, 1);
					let devices: Vec<OwnedDeviceId> =
						self.services.users.all_device_ids(user_id).collect().await;
					user_devices.insert(user_id.clone(), devices);
				}
			}
		}

		conduwuit::debug!(
			target: "device_list_debug",
			changes_count = all_changes.len(),
			devices_count = user_devices.len(),
			?since,
			"select_edus_device_changes result"
		);

		build_device_list_edus(all_changes, &user_devices, since, SELECT_EDU_LIMIT)
	}

	/// Look for read receipts in this room
	async fn select_edus_receipts(
		&self,
		server_name: &ServerName,
		since: (u64, u64),
	) -> (Option<EduBuf>, u64) {
		let num = Arc::new(std::sync::atomic::AtomicUsize::new(0));
		self.count_selection(SelectionSource::Receipts, 1);
		let receipts: BTreeMap<OwnedRoomId, ReceiptMap> = self
			.services
			.state_cache
			.server_rooms(server_name)
			.broad_filter_map(|room_id| {
				let num = Arc::clone(&num);
				async move {
					let receipt_map = self.select_edus_receipts_room(&room_id, since, &num).await;

					receipt_map
						.read
						.is_empty()
						.eq(&false)
						.then_some((room_id, receipt_map))
				}
			})
			.collect()
			.await;

		if receipts.is_empty() {
			return (None, since.1);
		}

		let receipt_content = Edu::Receipt(ReceiptContent { receipts });

		let mut buf = EduBuf::new();
		buf.extend_from_slice(slipstream::codec::to_string(&receipt_content).as_bytes());

		(Some(buf), since.1)
	}

	/// Look for read receipts in this room
	async fn select_edus_receipts_room(
		&self,
		room_id: &RoomId,
		since: (u64, u64),
		num: &std::sync::atomic::AtomicUsize,
	) -> ReceiptMap {
		debug!(
			target: "receipt_debug",
			%room_id, since_lower = since.0, since_upper = since.1,
			"select_edus_receipts_room: scanning"
		);
		self.count_selection(SelectionSource::Receipts, 1);
		let receipts_stream = self
			.services
			.read_receipt
			.readreceipts_since(room_id, Some(since.0));

		pin_mut!(receipts_stream);
		let mut collected = Vec::new();
		while let Some((user_id, count, read_receipt)) = receipts_stream.next().await {
			trace!(
				target: "receipt_debug",
				%room_id, %user_id, count, since_upper = since.1,
				"select_edus_receipts_room: saw candidate"
			);
			if count > since.1 {
				trace!(
					target: "receipt_debug",
					%room_id, %user_id, count, since_upper = since.1,
					"select_edus_receipts_room: stopping, candidate is past since_upper"
				);
				break;
			}
			if self.services.globals.user_is_local(&user_id) {
				let Ok(event) =
					slipstream::codec::from_str::<AnySyncEphemeralRoomEvent>(read_receipt.get())
				else {
					continue;
				};
				let AnySyncEphemeralRoomEvent::Receipt(receipt) = event else {
					continue;
				};
				let Some((event_id, _)) = receipt.content.0.iter().next() else {
					continue;
				};
				let event_count = match OwnedEventId::parse(event_id.as_str()) {
					| Ok(event_id) => {
						self.count_selection(SelectionSource::Receipts, 1);
						self.services.timeline.get_pdu_count(&event_id).await.ok()
					},
					| Err(_) => None,
				};
				collected.push((user_id, count, read_receipt.get().to_owned(), event_count));
			}
		}

		collected.sort_by_key(|(_, stream_count, _, event_count)| (*event_count, *stream_count));
		debug!(
			target: "receipt_debug",
			%room_id, collected = collected.len(),
			"select_edus_receipts_room: done scanning"
		);

		build_receipt_map(
			collected
				.into_iter()
				.map(|(user_id, count, read_receipt_json, _)| (user_id, count, read_receipt_json))
				.collect(),
			since,
			SELECT_RECEIPT_LIMIT,
			num,
		)
	}

	/// Look for presence
	// TODO: presence updates are batched per server via `pending_updates`,
	// but server_sees_user still hits the DB per user to check shared rooms.
	// Consider caching which servers each user is visible to, to avoid these DB calls.
	async fn select_edus_presence(
		&self,
		server_name: &ServerName,
		since: (u64, u64),
	) -> (Option<EduBuf>, u64) {
		let Some((_, mut users)) = self.services.presence.pending_updates.remove(server_name)
		else {
			return (None, since.1);
		};

		if users.is_empty() {
			return (None, since.1);
		}

		debug!(
			target: "presence_debug",
			%server_name, users = users.len(),
			"select_edus_presence: pending presence for server"
		);

		let mut presence_updates = Vec::with_capacity(users.len().min(SELECT_PRESENCE_LIMIT));
		let mut attempted_users = Vec::with_capacity(SELECT_PRESENCE_LIMIT);
		let mut loop_count = 0_usize;
		for user_id in users.iter().cloned() {
			loop_count = loop_count.saturating_add(1);
			if loop_count > SELECT_PRESENCE_LIMIT * 5 {
				break;
			}

			self.count_selection(SelectionSource::Presence, 1);
			let Ok((_, presence_event)) = self
				.services
				.presence
				.get_presence_with_count(&user_id)
				.await
				.log_err()
			else {
				info!(
					target: "presence_debug",
					%server_name, %user_id,
					"select_edus_presence: skipping user, presence lookup failed"
				);
				attempted_users.push(user_id.clone());
				continue;
			};

			attempted_users.push(user_id.clone());

			// Send-time visibility check. Only send to servers that still see the user.
			self.count_selection(SelectionSource::Presence, 1);
			if !self
				.services
				.state_cache
				.server_sees_user(server_name, &user_id)
				.await
			{
				info!(
					target: "presence_debug",
					%server_name, %user_id,
					"select_edus_presence: dropping user, server no longer sees them"
				);
				continue;
			}

			let update = PresenceUpdate {
				user_id,
				presence: presence_event.content.presence,
				currently_active: presence_event.content.currently_active.unwrap_or(false),
				status_msg: presence_event.content.status_msg,
				last_active_ago: presence_event.content.last_active_ago.unwrap_or(uint!(0)),
			};

			presence_updates.push(update);
			if presence_updates.len() >= SELECT_PRESENCE_LIMIT {
				break;
			}
		}

		// remove only the users we attempted to process from this batch
		if !attempted_users.is_empty() {
			let attempted_users_set: HashSet<_> = attempted_users.iter().collect();
			users.retain(|user_id| !attempted_users_set.contains(user_id));
		}

		// put any remaining users in line for next batch
		if !users.is_empty() {
			self.services
				.presence
				.pending_updates
				.entry(server_name.to_owned())
				.or_default()
				.extend(users);
		}

		debug!(
			target: "presence_debug",
			%server_name, updates = presence_updates.len(),
			"select_edus_presence: built presence EDU"
		);

		if presence_updates.is_empty() {
			return (None, since.1);
		}

		self.stats
			.outgoing_presence
			.fetch_add(presence_updates.len().try_into().unwrap_or(u64::MAX), Ordering::Relaxed);

		let presence_content = Edu::Presence(PresenceContent { push: presence_updates });

		let mut buf = EduBuf::new();
		buf.extend_from_slice(slipstream::codec::to_string(&presence_content).as_bytes());

		(Some(buf), since.1)
	}

	/// Builds a send future whose result includes the destination and, for
	/// federation, its captured abort generation. Aborted or stale federation
	/// work can finish successfully without sending.
	fn send_events(
		&self,
		dest: Destination,
		events: Vec<SendingEvent>,
		edu_count: Option<u64>,
		epoch: Option<u64>,
		enqueued: Option<Instant>,
	) -> SendingFuture<'_> {
		debug_assert!(
			!events.is_empty() || matches!(dest, Destination::Federation(_)),
			"sending empty transaction"
		);
		match dest {
			| Destination::Federation(server) => {
				let count = events.len();
				// Bind the transaction to the abort generation it was built under, so
				// work queued before an abort cannot start after a later resume.
				let epoch = epoch.unwrap_or_else(|| self.abort_epoch(&server));
				async move {
					let dest = Destination::Federation(server.clone());
					{
						// Held only across the check, not the network round trip: an
						// abort must not wait for outstanding requests, and a request
						// already on the wire is handled when its result arrives.
						let _abort_guard = self.abort_gate.clone().read_owned().await;
						if self.is_aborted(&dest) || self.abort_epoch(&server) != epoch {
							return (Some(epoch), Ok(dest));
						}
					}
					let started = Instant::now();
					let log_server = server.clone();
					let pdu_ids: Vec<String> = if log::log_enabled!(target: "sender_debug", log::Level::Debug)
					{
						events
							.iter()
							.filter_map(|event| match event {
								| SendingEvent::Pdu(pdu_id) => Some(format!("{pdu_id:?}")),
								| SendingEvent::Edu(_) | SendingEvent::Flush => None,
							})
							.collect()
					} else {
						Vec::new()
					};
					debug!(
						target: "sender_debug",
						server = %server,
						pdu_ids = ?pdu_ids,
						events = count,
						queue_wait_ms = enqueued.map(|at| at.elapsed().as_millis()),
						ts_ms = MilliSecondsSinceUnixEpoch::now().get(),
						"federation transaction picked up by sender"
					);
					let result = self
						.send_events_dest_federation(server, events, edu_count, epoch, enqueued)
						.await;
					info!(
						target: "sender_debug",
						server = %log_server,
						events = count,
						elapsed = ?started.elapsed(),
						ok = result.is_ok(),
						"federation transaction finished"
					);
					(Some(epoch), result)
				}
				.boxed()
			},
			| Destination::Appservice(id) => self
				.send_events_dest_appservice(id, events)
				.map(|result| (None, result))
				.boxed(),
			| Destination::Push(user_id, pushkey) => self
				.send_events_dest_push(user_id, pushkey, events)
				.map(|result| (None, result))
				.boxed(),
		}
	}

	/// Sends available PDUs and opted-in ephemeral events to an application
	/// service, skipping unreadable PDUs and invalid EDUs. Returns the
	/// destination on success, or pairs it with a missing-registration or
	/// request error.
	async fn send_events_dest_appservice(
		&self,
		id: String,
		events: Vec<SendingEvent>,
	) -> SendingResponse {
		let Some(appservice) = self.services.appservice.get_registration(&id).await else {
			return Err(Box::new((
				Destination::Appservice(id.clone()),
				err!(Database(warn!(?id, "Missing appservice registration"))),
			)));
		};

		let mut pdu_jsons = Vec::with_capacity(
			events
				.iter()
				.filter(|event| matches!(event, SendingEvent::Pdu(_)))
				.count(),
		);
		let mut edu_jsons: Vec<EphemeralData> = Vec::with_capacity(
			events
				.iter()
				.filter(|event| matches!(event, SendingEvent::Edu(_)))
				.count(),
		);
		for event in &events {
			match event {
				| SendingEvent::Pdu(pdu_id) => {
					if let Ok(pdu) = self.services.timeline.get_pdu_from_id(pdu_id).await {
						pdu_jsons.push(pdu.to_format());
					}
				},
				| SendingEvent::Edu(edu) =>
					if appservice.receive_ephemeral {
						if let Ok(edu) = database::from_json_slice(edu) {
							edu_jsons.push(edu);
						}
					},
				| SendingEvent::Flush => {}, // flush only; no new content
			}
		}

		let txn_hash = calculate_hash(events.iter().filter_map(|e| match e {
			| SendingEvent::Edu(b) => Some(&**b),
			| SendingEvent::Pdu(b) => Some(b.as_ref()),
			| SendingEvent::Flush => None,
		}));

		let txn_id = &*URL_SAFE_NO_PAD.encode(txn_hash);

		//debug_assert!(pdu_jsons.len() + edu_jsons.len() > 0, "sending empty
		// transaction");

		match self
			.send_appservice_request(
				appservice,
				slipstream::api::appservice::event::push_events::v1::Request {
					events: pdu_jsons,
					txn_id: slipstream::OwnedTransactionId::parse(txn_id)
						.expect("base64 transaction hash is a valid transaction ID"),
					ephemeral: edu_jsons,
					to_device: Vec::new(), // TODO
				},
			)
			.await
		{
			| Ok(_) => Ok(Destination::Appservice(id)),
			| Err(e) => Err(Box::new((Destination::Appservice(id), e))),
		}
	}

	/// Sends notices for readable, unredacted PDUs using the user's push rules,
	/// or default rules when unavailable. Missing pushers return an error
	/// paired with the destination; individual notice errors are ignored.
	async fn send_events_dest_push(
		&self,
		user_id: OwnedUserId,
		pushkey: String,
		events: Vec<SendingEvent>,
	) -> SendingResponse {
		let Ok(pusher) = self.services.pusher.get_pusher(&user_id, &pushkey).await else {
			return Err(Box::new((
				Destination::Push(user_id.clone(), pushkey.clone()),
				err!(Database(error!(%user_id, ?pushkey, "Missing pusher"))),
			)));
		};

		let mut pdus = Vec::with_capacity(
			events
				.iter()
				.filter(|event| matches!(event, SendingEvent::Pdu(_)))
				.count(),
		);
		for event in &events {
			match event {
				| SendingEvent::Pdu(pdu_id) => {
					if let Ok(pdu) = self.services.timeline.get_pdu_from_id(pdu_id).await {
						pdus.push(pdu);
					}
				},
				| SendingEvent::Edu(_) | SendingEvent::Flush => {
					// Push gateways don't need EDUs (?) and flush only;
					// no new content
				},
			}
		}

		for pdu in pdus {
			// Redacted events are not notification targets (we don't send push for them)
			if pdu.is_redacted() {
				continue;
			}

			let rules_for_user = self
				.services
				.account_data
				.get_global(&user_id, GlobalAccountDataEventType::PushRules)
				.await
				.map_or_else(
					|_| push::Ruleset::server_default(&user_id),
					|ev: PushRulesEvent| ev.content.global,
				);

			let unread: UInt = if let Some(room_id) = pdu.room_id_or_hash() {
				let thread_counts = self
					.services
					.user
					.thread_notification_counts(&user_id, &room_id)
					.await;
				let thread_total_notifications = thread_counts
					.values()
					.map(|(notifications, _)| *notifications)
					.fold(0_u64, u64::saturating_add);
				self.services
					.user
					.notification_count(&user_id, &room_id)
					.await
					.saturating_add(thread_total_notifications)
			} else {
				uint!(0)
			};

			let _response = self
				.services
				.pusher
				.send_push_notice(&user_id, unread, &pusher, rules_for_user, &pdu)
				.await
				.map_err(|e| Box::new((Destination::Push(user_id.clone(), pushkey.clone()), e)));
		}

		Ok(Destination::Push(user_id, pushkey))
	}

	/// Sends a federation transaction under the captured abort `epoch`,
	/// skipping unavailable PDUs and invalid EDUs. Returns the destination on
	/// delivery, empty content, or an abort-generation refusal; request errors
	/// are paired with the destination. Per-event remote errors do not fail the
	/// transaction. `edu_count` is the watermark to publish on delivery or
	/// empty content; an abort-generation refusal does not advance it.
	async fn send_events_dest_federation(
		&self,
		server: OwnedServerName,
		events: Vec<SendingEvent>,
		edu_count: Option<u64>,
		epoch: u64,
		enqueued: Option<Instant>,
	) -> SendingResponse {
		let started = Instant::now();
		let stage_started = Instant::now();
		let mut sender_db_calls = 0_u64;
		let mut source_pdus: Vec<(OwnedEventId, CanonicalJsonObject)> = Vec::new();
		for event in &events {
			let SendingEvent::Pdu(pdu_id) = event else {
				continue;
			};

			sender_db_calls = sender_db_calls.saturating_add(1);
			let Ok(pdu) = self.services.timeline.get_pdu_json_from_id(pdu_id).await else {
				continue;
			};
			let Some(event_id) = pdu
				.get("event_id")
				.and_then(|id| id.as_str())
				.and_then(|id| OwnedEventId::parse(id).ok())
			else {
				continue;
			};

			source_pdus.push((event_id, pdu));
		}

		self.server
			.metrics
			.outbound
			.record_db_calls(sender_db_calls);
		debug!(
			target: "sender_debug",
			server = %server,
			pdus = source_pdus.len(),
			elapsed = ?stage_started.elapsed(),
			"federation transaction loaded event PDUs"
		);

		let stage_started = Instant::now();
		let state_hashes = compute_outbound_state_hashes(
			&self.services,
			&self.server.config.experimental_features,
			&source_pdus,
		)
		.await;
		debug!(
			target: "sender_debug",
			server = %server,
			elapsed = ?stage_started.elapsed(),
			"federation transaction computed state hashes"
		);

		let stage_started = Instant::now();
		let event_ids: Vec<String> = if log::log_enabled!(target: "sender_debug", log::Level::Debug)
		{
			source_pdus.iter().map(|(id, _)| id.to_string()).collect()
		} else {
			Vec::new()
		};
		let mut outbound_pdus: Vec<RawJsonValue> = Vec::with_capacity(source_pdus.len());
		for (_, pdu) in source_pdus {
			outbound_pdus.push(self.convert_to_outgoing_federation_event(pdu).await);
		}
		debug!(
			target: "sender_debug",
			server = %server,
			pdus = outbound_pdus.len(),
			events = ?event_ids,
			elapsed = ?stage_started.elapsed(),
			"federation transaction converted outgoing PDUs"
		);

		let edus: Vec<Raw<Edu>> = events
			.iter()
			.filter_map(|edu| match edu {
				| SendingEvent::Edu(edu) => Some(edu.as_ref()),
				| _ => None,
			})
			.map(|edu_buf| {
				let res = database::from_json_slice(edu_buf);
				if let Err(ref e) = res {
					conduwuit::error!(
						"Failed to deserialize EDU: {} - JSON: {}",
						e,
						String::from_utf8_lossy(edu_buf)
					);
				}
				res
			})
			.filter_map(Result::ok)
			.collect();

		if outbound_pdus.is_empty() && edus.is_empty() {
			if let Some(count) = edu_count {
				info!(
					target: "receipt_debug",
					%server, count,
					"send_events: nothing to send, advancing educount watermark anyway"
				);
				self.db.set_latest_educount(&server, count);
			}
			return Ok(Destination::Federation(server));
		}

		let mut typing = 0_u64;
		let mut to_device = 0_u64;
		let mut unknown = 0_u64;

		for edu in &edus {
			match edu.deserialize() {
				| Ok(Edu::Typing(_)) => typing = typing.saturating_add(1),
				| Ok(Edu::DirectToDevice(_)) => to_device = to_device.saturating_add(1),
				| Ok(Edu::Presence(_) | Edu::Receipt(_) | Edu::DeviceListUpdate(_)) => {},
				| _ => unknown = unknown.saturating_add(1),
			}
		}

		if typing > 0 {
			self.stats
				.outgoing_typing
				.fetch_add(typing, Ordering::Relaxed);
		}
		if to_device > 0 {
			self.stats
				.outgoing_to_device
				.fetch_add(to_device, Ordering::Relaxed);
		}
		if unknown > 0 {
			self.stats
				.outgoing_edus
				.fetch_add(unknown, Ordering::Relaxed);
		}

		// Track federation stats
		self.stats
			.outgoing_pdus
			.fetch_add(outbound_pdus.len().try_into().unwrap_or(u64::MAX), Ordering::Relaxed);
		self.stats.outgoing_txns.fetch_add(1, Ordering::Relaxed);
		self.server.metrics.outbound.record_attempt();

		let now = MilliSecondsSinceUnixEpoch::now();
		let outbound_pdu_count = outbound_pdus.len();
		// Monotonic counter seeded from unix-ms at startup, incremented per
		// transaction -- same scheme Synapse's TransactionManager uses. Content
		// hashing isn't needed for uniqueness: the counter alone guarantees each
		// transaction ID this process emits is distinct, and per-process
		// uniqueness is all the spec requires (`origin` + `txn_id` together
		// identify a transaction).
		let txn_id = format!("0x{:x}", self.next_txn_id.fetch_add(1, Ordering::Relaxed));
		let request = send_transaction_message::v1::Request {
			transaction_id: slipstream::OwnedTransactionId::parse(&txn_id)
				.expect("hexadecimal transaction counter is a valid transaction ID"),
			origin: self.server.name.clone(),
			origin_server_ts: now,
			pdus: outbound_pdus,
			edus,
		};

		conduwuit::debug!(target: "federation_debug", dest = ?server, "Sending federation request to server!");
		let msc4500_req = Msc4500SendTransactionRequest { inner: request, state_hashes };

		let request_started = Instant::now();
		debug!(
			target: "sender_debug",
			server = %server,
			txn_id = %txn_id,
			pdus = outbound_pdu_count,
			events = ?event_ids,
			queue_wait_ms = enqueued.map(|at| at.elapsed().as_millis()),
			prep_ms = started.elapsed().as_millis(),
			ts_ms = MilliSecondsSinceUnixEpoch::now().get(),
			"federation HTTP request starting"
		);
		let result = self
			.send_federation_request_on_if_current(
				&self.services.client.sender,
				&server,
				epoch,
				msc4500_req,
			)
			.await;
		debug!(
			target: "sender_debug",
			server = %server,
			txn_id = %txn_id,
			elapsed = ?request_started.elapsed(),
			ok = result.is_ok(),
			"federation HTTP request completed"
		);
		conduwuit::debug!(target: "federation_debug", dest = ?server, "Finished sending federation request! Result: {:?}", result.is_ok());
		let outcome = match &result {
			| Ok(Some(_)) => SendOutcome::Ok,
			| Ok(None) => SendOutcome::Aborted,
			| Err(error) => classify_send_error(error),
		};
		self.server
			.metrics
			.outbound
			.record_outcome(outcome, started.elapsed());
		let result = match result {
			| Ok(Some(result)) => Ok(result),
			| Ok(None) => return Ok(Destination::Federation(server)),
			| Err(error) => Err(error),
		};

		for (event_id, result) in result.iter().flat_map(|resp| resp.pdus.iter()) {
			if let Err(e) = result {
				let room_id = self
					.services
					.timeline
					.get_pdu(event_id)
					.ok()
					.and_then(|pdu| pdu.room_id_or_hash().map(|r| r.to_string()))
					.unwrap_or_default();
				info!(
					%txn_id,
					%server,
					%event_id,
					%room_id,
					remote_error=?e,
					"remote server encountered an error while processing an event"
				);
			}
		}

		match result {
			| Err(error) => {
				self.stats.outgoing_errors.fetch_add(1, Ordering::Relaxed);
				Err(Box::new((Destination::Federation(server), error)))
			},
			| Ok(_) => {
				if let Some(count) = edu_count {
					debug!(
						target: "receipt_debug",
						%server, count,
						"send_events: transaction delivered, advancing educount watermark"
					);
					self.db.set_latest_educount(&server, count);
				}
				Ok(Destination::Federation(server))
			},
		}
	}

	/// This does not return a full `Pdu` it is only to satisfy slipstream's types.
	pub async fn convert_to_outgoing_federation_event(
		&self,
		mut pdu_json: CanonicalJsonObject,
	) -> Raw<slipstream::json::Value> {
		if let Some(unsigned) = pdu_json
			.get_mut("unsigned")
			.and_then(|val| val.as_object_mut())
		{
			unsigned.remove("transaction_id");
			// These hold a copy of another event, for clients.
			unsigned.remove("m.relations");
		}

		// room v3 and above removed the "event_id" field from remote PDU format
		if let Some(room_id) = pdu_json
			.get("room_id")
			.and_then(|val| RoomId::parse(val.as_str()?).ok())
		{
			match self.services.state.get_room_version(&room_id).await {
				| Ok(room_version_id) => match room_version_id {
					| RoomVersionId::V1 | RoomVersionId::V2 => {},
					| _ => _ = pdu_json.remove("event_id"),
				},
				| Err(_) => _ = pdu_json.remove("event_id"),
			}
		} else {
			pdu_json.remove("event_id");
		}

		// TODO: another option would be to convert it to a canonical string to validate
		// size and return a Result<Raw<...>>
		// `Raw::from_value` accepts the Slipstream JSON value directly.

		Raw::from_value(&pdu_json)
	}
}

pub(crate) fn build_device_list_edus(
	all_changes: BTreeMap<u64, HashSet<OwnedUserId>>,
	user_devices: &HashMap<OwnedUserId, Vec<OwnedDeviceId>>,
	since: (u64, u64),
	limit: usize,
) -> (EduVec, u64) {
	let mut events = EduVec::new();
	let mut device_list_changes = HashSet::<OwnedUserId>::new();
	let mut max_processed_count = since.0;
	let mut limited = false;

	for (count, users) in all_changes {
		let mut consumed_all = true;
		for user_id in users {
			if !device_list_changes.insert(user_id.clone()) {
				continue;
			}

			let devices = user_devices.get(&user_id);
			if let Some(devices) = devices.filter(|d| !d.is_empty()) {
				let mut user_consumed_all = true;
				for device_id in devices {
					if events.len() >= limit {
						limited = true;
						user_consumed_all = false;
						break;
					}

					let edu = Edu::DeviceListUpdate(DeviceListUpdateContent {
						user_id: user_id.clone(),
						device_id: device_id.clone(),
						device_display_name: Some("Placeholder".to_owned()),
						stream_id: UInt::try_from(count).unwrap_or(uint!(1)),
						prev_id: Vec::new(),
						deleted: None,
						keys: None,
					});

					let mut buf = EduBuf::new();
					buf.extend_from_slice(slipstream::codec::to_string(&edu).as_bytes());

					events.push(buf);
				}

				if !user_consumed_all {
					consumed_all = false;
					device_list_changes.remove(&user_id);
					break;
				}
			} else {
				if events.len() >= limit {
					limited = true;
					consumed_all = false;
					device_list_changes.remove(&user_id);
					break;
				}

				// Empty prev id forces synapse to resync; because synapse resyncs,
				// we can just insert placeholder data. The stream_id uses the actual
				// change count to ensure each update produces a unique EDU payload,
				// preventing transaction cache poisoning on the remote server.
				let edu = Edu::DeviceListUpdate(DeviceListUpdateContent {
					user_id,
					device_id: device_id!("placeholder").to_owned(),
					device_display_name: Some("Placeholder".to_owned()),
					stream_id: UInt::try_from(count).unwrap_or(uint!(1)),
					prev_id: Vec::new(),
					deleted: None,
					keys: None,
				});

				let mut buf = EduBuf::new();
				buf.extend_from_slice(slipstream::codec::to_string(&edu).as_bytes());

				events.push(buf);
			}
		}

		if consumed_all {
			max_processed_count = count;
		}

		if limited {
			break;
		}
	}

	if !limited {
		max_processed_count = since.1;
	}

	(events, max_processed_count)
}

pub(crate) fn build_receipt_map(
	receipts: Vec<(OwnedUserId, u64, String)>,
	since: (u64, u64),
	limit: usize,
	num: &std::sync::atomic::AtomicUsize,
) -> ReceiptMap {
	use std::{collections::btree_map::Entry, sync::atomic::Ordering};
	let mut read = BTreeMap::<OwnedUserId, ReceiptData>::new();

	for (user_id, count, read_receipt_json) in receipts {
		if count > since.1 {
			continue;
		}

		let Ok(event) =
			slipstream::codec::from_str::<AnySyncEphemeralRoomEvent>(&read_receipt_json)
		else {
			continue;
		};

		let AnySyncEphemeralRoomEvent::Receipt(r) = event else {
			continue;
		};

		let (event_id, mut receipt) = r
			.content
			.0
			.into_iter()
			.next()
			.expect("we only use one event per read receipt");

		let Some(mut users) = receipt.remove(&ReceiptType::Read) else {
			continue;
		};
		let Some(receipt) = users.remove(&user_id) else {
			continue;
		};

		let is_unthreaded =
			matches!(receipt.thread, slipstream::events::receipt::ReceiptThread::Unthreaded);
		let receipt_data = ReceiptData {
			data: receipt,
			event_ids: vec![event_id.clone()],
		};

		match read.entry(user_id) {
			| Entry::Vacant(e) => {
				let mut current = num.load(Ordering::Relaxed);
				loop {
					if current >= limit {
						break;
					}
					match num.compare_exchange_weak(
						current,
						current.saturating_add(1),
						Ordering::Relaxed,
						Ordering::Relaxed,
					) {
						| Ok(_) => break,
						| Err(observed) => current = observed,
					}
				}
				if current >= limit {
					break;
				}
				e.insert(receipt_data);
			},
			| Entry::Occupied(mut e) =>
				if is_unthreaded {
					e.insert(receipt_data);
				},
		}
	}

	ReceiptMap { read }
}

/// Bucket a send error for outbound metrics.
fn classify_send_error(error: &Error) -> SendOutcome {
	match error {
		| Error::HttpClientTimeout(..) | Error::FederationTimeout(_) => SendOutcome::Timeout,
		| Error::HttpClientConnect(..) | Error::FederationConnection(_) => SendOutcome::Connect,
		| Error::Federation(..) => SendOutcome::Remote,
		| _ => SendOutcome::Other,
	}
}

#[cfg(test)]
mod tests {
	use std::{
		collections::{BTreeMap, HashMap, HashSet},
		sync::atomic::AtomicUsize,
	};

	use slipstream::user_id;

	use super::*;

	#[test]
	fn test_build_device_list_edus_empty() {
		let all_changes = BTreeMap::new();
		let since = (10, 20);
		let (events, max_processed_count) =
			build_device_list_edus(all_changes, &HashMap::new(), since, 100);
		assert!(events.is_empty());
		assert_eq!(max_processed_count, 20);
	}

	#[test]
	fn test_build_device_list_edus_under_limit() {
		let mut all_changes = BTreeMap::new();
		let mut users_15 = HashSet::new();
		users_15.insert(user_id!("@alice:example.com"));
		all_changes.insert(15, users_15);

		let mut users_18 = HashSet::new();
		users_18.insert(user_id!("@bob:example.com"));
		all_changes.insert(18, users_18);

		let since = (10, 20);
		let (events, max_processed_count) =
			build_device_list_edus(all_changes, &HashMap::new(), since, 100);
		assert_eq!(events.len(), 2);
		assert_eq!(max_processed_count, 20);
	}

	#[test]
	fn test_build_device_list_edus_over_limit_exact_count_boundary() {
		let mut all_changes = BTreeMap::new();

		let mut users_15 = HashSet::new();
		users_15.insert(user_id!("@alice:example.com"));
		users_15.insert(user_id!("@bob:example.com"));
		all_changes.insert(15, users_15);

		let mut users_18 = HashSet::new();
		users_18.insert(user_id!("@charlie:example.com"));
		all_changes.insert(18, users_18);

		let since = (10, 20);
		let (events, max_processed_count) =
			build_device_list_edus(all_changes, &HashMap::new(), since, 2);
		assert_eq!(events.len(), 2);
		assert_eq!(max_processed_count, 15);
	}

	#[test]
	fn test_build_device_list_edus_over_limit_mid_count_boundary() {
		let mut all_changes = BTreeMap::new();

		let mut users_15 = HashSet::new();
		users_15.insert(user_id!("@alice:example.com"));
		users_15.insert(user_id!("@bob:example.com"));
		users_15.insert(user_id!("@charlie:example.com"));
		all_changes.insert(15, users_15);

		let since = (10, 20);
		let (events, max_processed_count) =
			build_device_list_edus(all_changes, &HashMap::new(), since, 2);
		assert_eq!(events.len(), 2);
		assert_eq!(max_processed_count, 10);
	}

	#[test]
	fn test_build_device_list_edus_deduplication() {
		let mut all_changes = BTreeMap::new();

		let mut users_15 = HashSet::new();
		users_15.insert(user_id!("@alice:example.com"));
		all_changes.insert(15, users_15);

		let mut users_18 = HashSet::new();
		// Same user!
		users_18.insert(user_id!("@alice:example.com"));
		users_18.insert(user_id!("@bob:example.com"));
		all_changes.insert(18, users_18);

		let since = (10, 20);
		let (events, max_processed_count) =
			build_device_list_edus(all_changes, &HashMap::new(), since, 100);
		// Alice should only produce 1 event, plus bob = 2 events total
		assert_eq!(events.len(), 2);
		assert_eq!(max_processed_count, 20);
	}

	#[test]
	fn test_build_receipt_map_under_limit() {
		let mut receipts = Vec::new();
		let user_id = user_id!("@alice:example.com");
		let json = slipstream::json!({
			"type": "m.receipt",
			"content": {
				"$event1": {
					"m.read": {
						"@alice:example.com": {
							"ts": 12345
						}
					}
				}
			}
		});
		receipts.push((user_id, 15, json.to_string()));

		let since = (10, 20);
		let num = AtomicUsize::new(0);
		let map = build_receipt_map(receipts, since, 100, &num);

		assert_eq!(map.read.len(), 1);
		assert_eq!(num.load(Ordering::Relaxed), 1);
	}

	#[test]
	fn test_build_receipt_map_over_limit() {
		let mut receipts = Vec::new();
		for i in 1..=5 {
			let user_id_str = format!("@user{i}:example.com");
			let user_id = OwnedUserId::parse(user_id_str.as_str()).unwrap();
			let json = slipstream::json!({
				"type": "m.receipt",
				"content": {
					"$event1": {
						"m.read": {
							&user_id_str: {
								"ts": 12345
							}
						}
					}
				}
			});
			receipts.push((
				user_id,
				10 + u64::try_from(i).unwrap(),
				slipstream::codec::to_string(&json),
			));
		}

		let since = (10, 20);
		let num = AtomicUsize::new(0);
		// Limit to 3!
		let map = build_receipt_map(receipts, since, 3, &num);

		assert_eq!(map.read.len(), 3);
		assert_eq!(num.load(Ordering::Relaxed), 3);
	}

	#[test]
	fn test_build_receipt_map_unthreaded_precedence() {
		let mut receipts = Vec::new();
		let user_id = user_id!("@alice:example.com");

		// 1. Threaded receipt
		let json_threaded = slipstream::json!({
			"type": "m.receipt",
			"content": {
				"$event1": {
					"m.read": {
						"@alice:example.com": {
							"thread_id": "$thread1",
							"ts": 10000
						}
					}
				}
			}
		});
		receipts.push((user_id.clone(), 11, json_threaded.to_string()));

		// 2. Unthreaded receipt
		let json_unthreaded = slipstream::json!({
			"type": "m.receipt",
			"content": {
				"$event1": {
					"m.read": {
						"@alice:example.com": {
							"ts": 12345
						}
					}
				}
			}
		});
		receipts.push((user_id.clone(), 12, json_unthreaded.to_string()));

		let since = (10, 20);
		let num = AtomicUsize::new(0);
		let map = build_receipt_map(receipts, since, 100, &num);

		assert_eq!(map.read.len(), 1);
		assert_eq!(num.load(Ordering::Relaxed), 1);

		let data = &map.read[&user_id];
		assert!(matches!(
			data.data.thread,
			slipstream::events::receipt::ReceiptThread::Unthreaded
		));
		assert_eq!(data.data.ts, Some(12345_u64));
	}

	#[test]
	fn test_build_receipt_map_threaded_does_not_overwrite() {
		let mut receipts = Vec::new();
		let user_id = user_id!("@alice:example.com");

		// 1. Unthreaded receipt
		let json_unthreaded = slipstream::json!({
			"type": "m.receipt",
			"content": {
				"$event1": {
					"m.read": {
						"@alice:example.com": {
							"ts": 12345
						}
					}
				}
			}
		});
		receipts.push((user_id.clone(), 11, json_unthreaded.to_string()));

		// 2. Threaded receipt
		let json_threaded = slipstream::json!({
			"type": "m.receipt",
			"content": {
				"$event1": {
					"m.read": {
						"@alice:example.com": {
							"thread_id": "$thread1",
							"ts": 10000
						}
					}
				}
			}
		});
		receipts.push((user_id.clone(), 12, json_threaded.to_string()));

		let since = (10, 20);
		let num = AtomicUsize::new(0);
		let map = build_receipt_map(receipts, since, 100, &num);

		assert_eq!(map.read.len(), 1);
		assert_eq!(num.load(Ordering::Relaxed), 1);

		let data = &map.read[&user_id];
		assert!(matches!(
			data.data.thread,
			slipstream::events::receipt::ReceiptThread::Unthreaded
		));
		assert_eq!(data.data.ts, Some(12345_u64));
	}

	#[test]
	fn test_build_receipt_map_out_of_order_count_does_not_skip_in_range_receipt() {
		let mut receipts = Vec::new();
		let user_id = user_id!("@alice:example.com");

		// An out-of-order receipt with a higher stream count comes first.
		let json_late = slipstream::json!({
			"type": "m.receipt",
			"content": {
				"$event1": {
					"m.read": {
						"@alice:example.com": {
							"ts": 10000
						}
					}
				}
			}
		});
		receipts.push((user_id.clone(), 30, json_late.to_string()));

		// The in-range receipt should still be considered even though it appears later.
		let json_in_range = slipstream::json!({
			"type": "m.receipt",
			"content": {
				"$event2": {
					"m.read": {
						"@alice:example.com": {
							"ts": 12345
						}
					}
				}
			}
		});
		receipts.push((user_id.clone(), 12, json_in_range.to_string()));

		let since = (10, 20);
		let num = AtomicUsize::new(0);
		let map = build_receipt_map(receipts, since, 100, &num);

		assert_eq!(map.read.len(), 1);
		assert_eq!(num.load(Ordering::Relaxed), 1);
		assert_eq!(map.read[&user_id].event_ids, vec![
			slipstream::events::receipt::ReceiptEventId::from_opaque("$event2")
		]);
	}
}
