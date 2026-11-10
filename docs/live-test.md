# Live test (WiiM)

**Needs the owner's go-ahead.** Nothing here runs in the normal test suite or the coverage
gate: `tests/live.rs` is `#[ignore]`d and every other test uses the loopback simulator. Do not
run this against a receiver without explicit approval for that session.

A simulator pass proves consistency with the protocol document only; this is the check against
real hardware. It follows the manual sequence of protocol §16.5 ("Live test").

## Inputs

All three are read from the environment and never printed:

| Variable | Value |
| --- | --- |
| `TIDALCON_LIVE_ADDR` | receiver `ip:port` (from discovery) |
| `TIDALCON_LIVE_PIN` | the enrolled pin, 64 hex digits (`tidalcon::enroll`) |
| `TIDALCON_LIVE_USER_ID` | the TIDAL user id the official client uses |

Keep them out of shell history, logs, issues and commits. Do not enable TRACE or DEBUG logging
for `tungstenite`/`tokio_tungstenite`: those levels log complete frame payloads, including the
user id (see README, "Logging and privacy").

## Automated part: attach, report, detach

```
TIDALCON_LIVE_ADDR=… TIDALCON_LIVE_PIN=… TIDALCON_LIVE_USER_ID=… \
  /home/andyo/.local/bin/run-limited env CARGO_BUILD_JOBS=4 \
  cargo test -j 4 --test live -- --ignored --nocapture --test-threads=1
```

It attaches, prints `joined` and whether each state part (player, media, queue, device) is
known — never their values — and detaches with a Close frame. It sends no commands and never
sends `endSession`.

## Manual sequence (protocol §16.5)

1. Start playback from an official TIDAL client at low volume.
2. Attach (run the test above, or `peri connect status`). Require `joined: true` and that the
   queue and media are known (the existing `queueId`/`itemId`).
3. Pause from this controller (`peri connect pause`) and confirm the pause in the official app.
4. Resume from the official app; require a fresh PLAYING notification in this controller
   (`peri connect watch`).
5. Repeat steps 2–4 from a fresh process.
6. Leave by detaching only. Never send `endSession`.

Space actions at least 1.5 s apart. Never repeat a failing command blindly: an `unconfirmed`
outcome may still have reached the receiver. Record the outcomes without identifiers.
