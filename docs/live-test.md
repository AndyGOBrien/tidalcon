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
  cargo test -j 4 --test live -- --ignored --nocapture --test-threads=1 --exact live_attach_and_detach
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

## Starting a track

`live_play_track` (also `#[ignore]`d) contacts TIDAL's queue service as well as the receiver. It
needs three more variables, never printed: `TIDALCON_LIVE_TOKEN` (a TIDAL access token),
`TIDALCON_LIVE_COUNTRY` (the account's country code), `TIDALCON_LIVE_TRACK_ID`; optionally
`TIDALCON_LIVE_TITLE`. The token is handed to the receiver; no refresh token is sent.

```
TIDALCON_LIVE_ADDR=… TIDALCON_LIVE_PIN=… TIDALCON_LIVE_USER_ID=… TIDALCON_LIVE_TOKEN=… \
  TIDALCON_LIVE_COUNTRY=… TIDALCON_LIVE_TRACK_ID=… \
  /home/andyo/.local/bin/run-limited env CARGO_BUILD_JOBS=4 \
  cargo test -j 4 --test live -- --ignored --nocapture --test-threads=1 --exact live_play_track
```

**Precondition: device volume 0.** Set it to 0 beforehand: `scripts/wiim <ip> vol0` (or the
official app), and check it with `scripts/wiim <ip> status`. The
test refuses to continue, and detaches, unless the mirrored volume is known and exactly 0; it never
changes the volume itself.

It calls `play_track` once (never retried), prints only the outcome variant and whether the
player position advanced across ~5 s, detaches, and then fails unless the outcome is `Confirmed`
and the position advanced. Two independent signals are required
(spec addendum, "Live verification"):

1. this controller: outcome `Confirmed` **and** `position advanced: true`;
2. the receiver's own vendor HTTP status: run `scripts/wiim <ip> status` a few times (it wraps
   `getPlayerStatus`; `vol0` and `vol <n>` set the volume and print the status). Require
   `state=play` with an advancing position, still at `vol=0`.

Record the result without identifiers. The first pass (2026-11-11, via `peri connect start`)
met both signals; see docs/spec.md, "Live result 2026-11-11". An `Acknowledged` or `Unconfirmed` outcome may still have
started playback: check signal 2 before trying anything again.
