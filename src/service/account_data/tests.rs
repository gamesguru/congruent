//! Tombstone detection for stored account data. The decode/re-encode golden
//! fixtures for the typed events live in slipstream
//! (`tests/account_data_golden.rs`), next to the codec they pin.

use futures::StreamExt;
use slipstream::{json::Value, user_id};

use super::is_account_data_tombstone;

#[test]
fn tombstones_are_empty_content_only() {
	assert!(is_account_data_tombstone(br#"{"content":{},"type":"m.direct"}"#));
	assert!(!is_account_data_tombstone(br#"{"content":{"a":1},"type":"m.direct"}"#));
	// Not an object / unparsable data is never treated as a tombstone.
	assert!(!is_account_data_tombstone(br#"{"content":[],"type":"m.direct"}"#));
	assert!(!is_account_data_tombstone(b"not json"));
}

/// This is what `/sync` reads.
#[conduwuit_macros::async_test]
async fn changes_come_with_their_content() {
	let (_guard, _server, services) =
		crate::rooms::state::tests::setup_test_services_with("").await;
	let user_id = user_id!("@alice:test.conduwuit.local");
	let data = Value::parse(r#"{"content":{"a":1},"type":"org.example.test"}"#).unwrap();
	services
		.account_data
		.update(None, &user_id, "org.example.test".into(), &data)
		.await
		.unwrap();

	for since in [None, Some(0)] {
		let changes: Vec<_> = services
			.account_data
			.changes_since(None, &user_id, since, None)
			.collect()
			.await;
		assert_eq!(changes.len(), 1, "since {since:?}");
	}
}
