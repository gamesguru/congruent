use conduwuit_core::{Err, Error, Result, err, implement, matrix::event::Event, warn};
use slipstream::{EventId, events::room::encrypted::Relation};

use super::ExtractRelatesTo;
use crate::rooms::threads;

/// Replace a PDU with the redacted form.
#[implement(super::Service)]
pub async fn redact_pdu<Pdu: Event + Send + Sync>(
	&self,
	event_id: &EventId,
	reason: &Pdu,
) -> Result {
	// TODO: Don't reserialize, keep original json
	let Ok(pdu_id) = self.get_pdu_id(event_id).await else {
		// If event does not exist, just noop
		return Ok(());
	};

	let mut pdu = self
		.get_pdu_from_id(&pdu_id)
		.await
		.map(Event::into_pdu)
		.map_err(|e| {
			err!(Database(error!(?pdu_id, %event_id, ?e, "PDU ID points to invalid PDU.")))
		})?;

	let room_id = pdu
		.room_id_or_hash()
		.ok_or_else(|| err!(Request(Forbidden("Event has no room_id"))))?;

	if reason.room_id_or_hash().as_ref() != Some(&room_id) {
		return Err!(Request(Forbidden(
			"Cannot redact an event that belongs to a different room."
		)));
	}

	let room_version = self.services.state.get_room_version(&room_id).await?;

	let own_thread = threads::stored_summary(&pdu);
	let thread_root = match pdu.get_content::<ExtractRelatesTo>() {
		| Ok(ExtractRelatesTo { relates_to: Relation::Thread(thread) }) => Some(thread.event_id),
		| _ => None,
	};

	let reason_event_id = reason.event_id();
	let reason = slipstream::codec::to_value(reason.as_pdu());
	pdu.redact(&room_version, &reason)?;

	let obj = pdu.to_canonical_object();

	self.replace_pdu(&pdu_id, &obj, event_id).await?;
	self.db
		.persist_redaction(&room_id, event_id, reason_event_id)?;

	// The root of a thread holds a copy of the latest reply.
	let rebuild_root = async {
		if let Some(root) = &thread_root {
			self.services.threads.reply_redacted(root, event_id).await?;
		}
		if let Some(summary) = own_thread {
			self.services
				.threads
				.root_redacted(event_id, summary)
				.await?;
		}
		Ok::<_, Error>(())
	};
	if let Err(e) = rebuild_root.await {
		warn!("Failed to rebuild the thread of {event_id} after redacting it: {e}");
	}

	Ok(())
}
