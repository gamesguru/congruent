# MSC4284 policy server TODO

Status: open, implementation drift from the current proposal.

The policy-server code in this tree is still on an older iteration of
[MSC4284](https://github.com/matrix-org/matrix-spec-proposals/pull/4284) /
`m.room.policy`. It currently behaves differently from Synapse, Continuwuity,
and Tuwunel in ways that matter for spam enforcement and key rotation.

Primary file: `src/service/rooms/event_handler/policy_server.rs`.
Related call sites:

- `src/service/rooms/event_handler/upgrade_outlier_pdu.rs`
- `src/service/rooms/timeline/create.rs`

## What the code does now

- `ask_policy_server()` loads the policy server from current room state and
  checks `via` is joined. That part is consistent with the proposal.
- For incoming events with a `public_key`, it only checks that
  `signatures[via]["ed25519:policy_server"]` is present. It does **not**
  cryptographically verify it:

  ```rust
  // TODO: verify signature
  ```

  See `policy_server.rs:121-132`.
- It then falls through to the legacy `/check` API even when a valid
  `m.room.policy` key is configured (`policy_server.rs:133-190`).
- The inbound path skips state events:

  ```rust
  if incoming_pdu.state_key.is_none() {
      // ask policy server
  }
  ```

  See `upgrade_outlier_pdu.rs:552-576`.
- Transient failures and policy-server errors fail open on ingress.

## What MSC4284 expects

- Verification uses the key in the **current** `m.room.policy` state event, not
  the key at the event's DAG position. After a key rotation, old signatures may
  become invalid; the receiver may request a fresh `/sign` signature.
  (`4284` lines 198-209, 502-506.)
- Inbound: verify the policy signature. If it is invalid/wrong-key, soft-fail.
  If it is plainly missing, call `/sign` and use the result. (`4284` lines
  198-204.)
- Outbound: with a valid policy server configured, call `/sign` and append the
  returned signature before sending. (`4284` lines 126-131.)
- The policy signature is not an auth rule yet. It is extra event metadata;
  enforcement is local soft-fail, not state resolution. (`4284` lines 244-246.)
- The policy key must come only from `m.room.policy`, not
  `/_matrix/key/v2/server`. Policy servers SHOULD NOT publish the policy key as
  a normal federation signing key. (`4284` lines 94-97, 250-254, 493-496.)
- Policy servers are consulted for all event types except the empty-state-key
  `m.room.policy` event itself. (`4284` lines 231-233.)
- Legacy `/check` fallback is only for when `/sign` is unavailable or
  `public_keys` is absent. (`4284` lines 590-592.)

## TODO

- [ ] Verify the inbound `ed25519:policy_server` signature against
  `m.room.policy.content.public_keys.ed25519`, after redaction for the room
  version and with fields that are not part of the signed form removed.
- [ ] Treat missing and invalid signatures separately for logging. A missing
  signature always calls `/sign`; an invalid signature soft-fails, with a fresh
  `/sign` retry only when the signature matches a previously known policy key
  (suspected rotation), not for every malformed or wrong-key signature.
- [ ] On a missing or rotation-suspected inbound signature, call `/sign`, verify
  the returned signature, fold it into `pdu_json`, and ensure the changed
  signature is stored with the event so it can federate onward.
- [ ] Soft-fail on invalid signatures and explicit refusals. Decide and
  document the behaviour for transient/no-verdict cases instead of always
  failing open.
- [ ] Stop using the legacy `/check` path when a stable `m.room.policy` key is
  present. Keep `/check` only as the documented unstable fallback.
- [ ] Apply the inbound policy check to state events too, except
  `m.room.policy` with an empty state key.
- [ ] Support both stable `m.room.policy` + `public_keys` and unstable
  `org.matrix.msc4284.policy` + `public_key`.
- [ ] Consider caching refusals and/or applying backoff, but do not make a
  cached refusal permanent.
- [ ] Decide what to do when `via` is this server itself. Continuwuity has a
  federation-loopback path, Tuwunel allows self, and Synapse currently treats
  itself as "no policy server". Pick one deliberately.
- [ ] Add tests for: valid signature, invalid signature, key rotation between
  event and current state, missing signature triggering `/sign`, refusal,
  transient failure, inbound state events, no policy server, policy server not
  joined, self policy server, and both stable/unstable event shapes.

## Notes for reviewers

- The current-key-only lookup is deliberate spec behaviour, not a bug. Do not
  change it to an epoch/state-at-event lookup without a spec change. Such a
  change would make Congruent disagree with other servers after rotation.
- HAMT/CHAMP does not help this specific lookup as written, because the policy
  key comes from current state and current state is already a point query.
  HAMT would matter if we ever implemented a state-at-event/epoch lookup, which
  would require an MSC change.
- Useful reference implementations:
  - Synapse: `synapse/handlers/room_policy.py`
  - Tuwunel: `src/service/rooms/event_handler/policy_server.rs`
  - Continuwuity: `src/service/rooms/event_handler/policy_server.rs`
