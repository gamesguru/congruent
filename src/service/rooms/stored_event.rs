//! The server's view of an event body read from mtxdb.

use conduwuit::{Result, err};
use slipstream::{codec, json::Value};

/// Return the stored body of `event_id` with its `event_id` field present.
///
/// Server writes store `event_id` in the body. Imported bodies are in the event
/// exchange format, which omits it from room version 3 onwards, so it is added
/// from the ID the body was looked up by. A body carrying a different ID is an
/// error. The stored bytes are otherwise left exactly as they were: a missing
/// field is spliced in rather than re-serializing the event.
pub(crate) fn with_event_id(event_id: &[u8], body: Vec<u8>) -> Result<Vec<u8>> {
	let event_id = std::str::from_utf8(event_id)
		.map_err(|error| err!(Database("Stored event ID is not UTF-8: {error}")))?;
	let quoted = codec::to_string(&Value::String(event_id.to_owned()));
	let field = format!(r#""event_id":{quoted}"#);

	// Always parse before trusting an embedded `event_id`. A nested field (for
	// example `content.m.relates_to.event_id`) can quote the same ID while the
	// top-level field is missing or names a different event.
	let mut parsed = Value::parse_bytes(&body)
		.map_err(|error| err!(Database("Stored event {event_id} is not valid JSON: {error}")))?;
	let Value::Object(object) = &mut parsed else {
		return Err(err!(Database("Stored event {event_id} is not a JSON object")));
	};
	let object = std::mem::take(object);

	if let Some(stored) = object.get("event_id") {
		return if stored.as_str() == Some(event_id) {
			Ok(body)
		} else {
			Err(err!(Database("Stored event {event_id} carries a different event_id")))
		};
	}

	// The body parsed as an object, so its first `{` opens it.
	let open = body
		.iter()
		.position(|byte| *byte == b'{')
		.ok_or_else(|| err!(Database("Stored event {event_id} has no opening brace")))?;
	let (head, tail) = body.split_at(open.saturating_add(1));
	let separator: &[u8] = if object.is_empty() { b"" } else { b"," };
	Ok([head, field.as_bytes(), separator, tail].concat())
}

#[cfg(test)]
mod tests {
	use slipstream::json::Value;

	use super::with_event_id;

	#[test]
	fn a_missing_event_id_is_added_without_touching_nested_ones() {
		let body = br#"{"content":{"m.relates_to":{"event_id":"$other"}},"depth":1}"#.to_vec();
		let completed = with_event_id(b"$mine", body).unwrap();
		let mut parsed = Value::parse_bytes(&completed).unwrap();
		let Value::Object(object) = &mut parsed else {
			panic!("completed body is not an object");
		};
		assert_eq!(object.get("event_id").and_then(Value::as_str), Some("$mine"));
		assert_eq!(
			completed,
			br#"{"event_id":"$mine","content":{"m.relates_to":{"event_id":"$other"}},"depth":1}"#
		);
		assert_eq!(with_event_id(b"$mine", b"{}".to_vec()).unwrap(), br#"{"event_id":"$mine"}"#);
	}

	#[test]
	fn a_compact_matching_body_is_returned_unchanged() {
		let body = br#"{"depth":1,"event_id":"$mine"}"#.to_vec();
		assert_eq!(with_event_id(b"$mine", body.clone()).unwrap(), body);
	}

	#[test]
	fn a_spaced_matching_body_is_returned_unchanged() {
		let body = br#"{ "event_id": "$mine", "depth": 1 }"#.to_vec();
		assert_eq!(with_event_id(b"$mine", body.clone()).unwrap(), body);
	}

	#[test]
	fn a_different_id_or_a_non_object_is_refused() {
		with_event_id(b"$mine", br#"{"event_id":"$other"}"#.to_vec()).unwrap_err();
		with_event_id(b"$mine", br#"{"event_id":7}"#.to_vec()).unwrap_err();
		with_event_id(b"$mine", b"[]".to_vec()).unwrap_err();
		with_event_id(b"$mine", b"not json".to_vec()).unwrap_err();
	}

	#[test]
	fn a_nested_matching_id_does_not_hide_a_different_top_level_id() {
		let body = br#"{"event_id":"$other","content":{"m.relates_to":{"event_id":"$mine"}}}"#;
		with_event_id(b"$mine", body.to_vec()).unwrap_err();
	}
}
