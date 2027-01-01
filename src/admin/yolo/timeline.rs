use std::fmt::Write as _;

use conduwuit::{Result, err, matrix::Event};
use futures::StreamExt;
use service::rooms::timeline::StateRebuildStatus;
use slipstream::{OwnedEventId, OwnedRoomId, RoomId};

use super::ReorderTimelineOptions;
use crate::admin_command;

#[admin_command]
pub(super) async fn reorder_timeline(
	&self,
	room_id: Option<OwnedRoomId>,
	options: ReorderTimelineOptions,
) -> Result {
	self.bail_restricted()?;

	if options.all {
		let mut room_ids: Vec<OwnedRoomId> = Vec::new();
		let mut rooms = self.services.rooms.metadata.iter_ids();
		while let Some(room_id) = rooms.next().await {
			room_ids.push(room_id.clone());
		}
		drop(rooms);

		self.write_str(&format!("Reordering timeline for {} rooms...", room_ids.len()))
			.await?;

		let mut count = 0_usize;
		let mut failures: Vec<(OwnedRoomId, String)> = Vec::new();
		for room_id in room_ids {
			match Box::pin(self.services.rooms.timeline.reorder_timeline(
				&room_id,
				options.no_compute_state,
				options.force_reindex,
				options.allow_incomplete,
			))
			.await
			{
				| Ok(_) => count = count.saturating_add(1),
				| Err(error) => failures.push((room_id, error.to_string())),
			}
		}

		if failures.is_empty() {
			return self
				.write_str(&format!(
					"Reordered timeline for {count} rooms. Clients should re-sync."
				))
				.await;
		}

		let mut output =
			format!("Reordered timeline for {count} rooms. {} rooms failed:\n", failures.len());
		for (room_id, error) in &failures {
			let _ = writeln!(output, "- {room_id}: {error}");
		}

		return self.write_str(&output).await;
	}

	let room_id = room_id.ok_or_else(|| err!("room_id is required unless --all is specified"))?;

	self.write_str(&format!("Reordering timeline for {room_id} by topological DAG order..."))
		.await?;

	let count = Box::pin(self.services.rooms.timeline.reorder_timeline(
		&room_id,
		options.no_compute_state,
		options.force_reindex,
		options.allow_incomplete,
	))
	.await?;

	self.write_str(&format!(
		"Reordered {count} PDUs in room {room_id}. Clients should re-sync this room."
	))
	.await
}

pub(super) fn describe_rebuild(room_id: &RoomId, status: StateRebuildStatus) -> String {
	match status {
		| StateRebuildStatus::Completed =>
			format!("Successfully rebuilt state and membership for {room_id}."),
		| StateRebuildStatus::ProvisionallyRecovered => format!(
			"Did not rebuild the current state of {room_id}: its latest events depend on \
			 missing history. The earlier current state was kept and marked as provisional."
		),
		| StateRebuildStatus::Incomplete => format!(
			"Could not rebuild {room_id}: its latest events depend on missing history and there \
			 is no usable earlier state. The room stays blocked."
		),
	}
}

#[admin_command]
pub(super) async fn rebuild_state(&self, room_id: OwnedRoomId) -> Result {
	self.bail_restricted()?;

	self.write_str(&format!("Incrementally rebuilding state for {room_id} from the timeline..."))
		.await?;

	let report = Box::pin(self.services.rooms.timeline.rebuild_state_report(&room_id)).await?;

	// v23 skips the legacy membership maps, so retrying a room that failed
	// there must also rebuild the state-derived membership cache.
	let _state_lock = self.services.rooms.state.mutex.lock(&room_id).await;
	self.services
		.rooms
		.state_cache
		.reconcile_membership(&room_id)
		.await;

	self.write_str(&format!(
		"{} {} of {} events have a verified history, {} do not, and {} are unreadable. Timeline \
		 PduCounts were unchanged.",
		describe_rebuild(&room_id, report.status),
		report.verified,
		report.total,
		report.unverified,
		report.unreadable,
	))
	.await
}

#[admin_command]
pub(super) async fn audit_state(&self, room_id: OwnedRoomId, verbose: bool) -> Result {
	self.bail_restricted()?;

	self.write_str(&format!("Auditing historical state associations for {room_id}..."))
		.await?;
	let report = Box::pin(
		self.services
			.rooms
			.timeline
			.audit_state_associations(&room_id),
	)
	.await?;

	let mut output = format!(
		"State audit for {}: {} events checked — {} verified, {} unverified, {} provisionally \
		 anchored, {} mismatched, {} missing roots, {} unauthorized, {} unverifiable. No room \
		 data was changed.\n",
		report.room_id,
		report.total,
		report.verified,
		report.unverified,
		report.provisionally_anchored,
		report.mismatched,
		report.missing_roots,
		report.unauthorized,
		report.unverifiable,
	);
	if report.index_errors > 0 || report.malformed_entries > 0 {
		let _ = writeln!(
			output,
			"Timeline inventory incomplete: {} index errors, {} malformed rows.",
			report.index_errors, report.malformed_entries,
		);
	}
	if let Some(error) = &report.replay_error {
		let _ = writeln!(output, "Replay error: {error}");
	}
	if verbose {
		for (label, events) in [
			("mismatched", &report.mismatched_samples),
			("missing root", &report.missing_root_samples),
			("unauthorized", &report.unauthorized_samples),
			("unverifiable", &report.unverifiable_samples),
		] {
			if !events.is_empty() {
				let _ = writeln!(output, "{label} (sample):");
				for event_id in events {
					let _ = writeln!(output, "  {event_id}");
				}
			}
		}
		if !report.reader_samples.is_empty() {
			let _ = writeln!(output, "timeline reader (sample):");
			for sample in &report.reader_samples {
				let _ = writeln!(output, "  {sample}");
			}
		}
	}
	self.write_str(&output).await
}

#[admin_command]
pub(super) async fn repair_state(&self, room_id: OwnedRoomId, verbose: bool) -> Result {
	self.bail_restricted()?;

	self.write_str(&format!("Repairing historical state associations for {room_id}..."))
		.await?;
	let report = Box::pin(
		self.services
			.rooms
			.timeline
			.repair_state_associations(&room_id),
	)
	.await?;
	let audit = &report.audit;
	let mut output = format!(
		"State repair for {}: audited {} events — {} verified, {} unverified, {} provisionally \
		 anchored, {} mismatched, {} missing roots, {} unauthorized, {} unverifiable. Repaired \
		 {} root(s), quarantined {} event(s).\n",
		report.room_id,
		audit.total,
		audit.verified,
		audit.unverified,
		audit.provisionally_anchored,
		audit.mismatched,
		audit.missing_roots,
		audit.unauthorized,
		audit.unverifiable,
		report.repaired,
		report.quarantined,
	);
	if let Some(reason) = &report.fail_closed {
		let _ = writeln!(
			output,
			"Room failed closed: {reason}. No roots were replaced; all observed events were \
			 quarantined."
		);
	}
	if !report.repaired_samples.is_empty() {
		let _ = writeln!(output, "repaired associations:");
		for change in &report.repaired_samples {
			let _ = writeln!(
				output,
				"  {} before_root={} before_digest={} after_root={} after_digest={}",
				change.event_id,
				hex(&change.before_root),
				hex(&change.before_digest),
				hex(&change.after_root),
				hex(&change.after_digest),
			);
		}
	}
	if verbose {
		if !report.quarantined_samples.is_empty() {
			let _ = writeln!(output, "quarantined (sample):");
			for (event_id, reason) in &report.quarantined_samples {
				let _ = writeln!(output, "  {event_id} ({reason})");
			}
		}
		for (label, events) in [
			("mismatched", &audit.mismatched_samples),
			("missing root", &audit.missing_root_samples),
			("unauthorized", &audit.unauthorized_samples),
			("unverifiable", &audit.unverifiable_samples),
		] {
			if !events.is_empty() {
				let _ = writeln!(output, "{label} (sample):");
				for event_id in events {
					let _ = writeln!(output, "  {event_id}");
				}
			}
		}
		if !audit.reader_samples.is_empty() {
			let _ = writeln!(output, "timeline reader (sample):");
			for sample in &audit.reader_samples {
				let _ = writeln!(output, "  {sample}");
			}
		}
	}
	self.write_str(&output).await
}

fn hex(bytes: &[u8]) -> String {
	let mut out = String::with_capacity(bytes.len().saturating_mul(2));
	for byte in bytes {
		use std::fmt::Write as _;
		let _ = write!(out, "{byte:02x}");
	}
	out
}

#[admin_command]
pub(super) async fn purge_timeline_pdu(&self, event_id: OwnedEventId) -> Result {
	self.bail_restricted()?;

	let in_timeline = self
		.services
		.rooms
		.timeline
		.non_outlier_pdu_exists(&event_id)
		.await;

	let mut room_id_opt = None;
	if in_timeline {
		if let Ok(pdu) = self.services.rooms.timeline.get_pdu(&event_id) {
			room_id_opt = pdu.room_id().map(ToOwned::to_owned);
		}
	}

	// Remove from timeline tables (room_pducount_eventid + eventid_pduid)
	self.services
		.rooms
		.timeline
		.remove_from_timeline(&event_id)
		.await;

	// Also remove from outlier tables
	self.services.rooms.timeline.remove_outlier(&event_id).await;

	if in_timeline {
		if let Some(room_id) = room_id_opt {
			let (_, num_true) = self
				.services
				.rooms
				.timeline
				.recalculate_extremities(&room_id, true)
				.await?;
			self.write_str(&format!(
				"Purged {event_id} from timeline and outlier tables. DAG Extremities \
				 automatically recalculated (now {num_true} tips)."
			))
			.await
		} else {
			self.write_str(&format!(
				"Purged {event_id} from timeline and outlier tables. DAG Extremities \
				 automatically recalculated."
			))
			.await
		}
	} else {
		self.write_str(&format!(
			"Event {event_id} was not in the timeline (purged outlier only)."
		))
		.await
	}
}

#[admin_command]
pub(super) async fn repair_unsigned(&self, room_id: OwnedRoomId) -> Result {
	self.bail_restricted()?;

	let repaired = self
		.services
		.rooms
		.timeline
		.repair_room_unsigned(&room_id)
		.await?;

	self.write_str(&format!(
		"Repair complete for room {room_id}: {repaired} state events repaired"
	))
	.await
}
