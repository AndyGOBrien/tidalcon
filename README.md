# tidalcon

A Rust library that acts as a TIDAL Connect controller for the measured protocol subset:
discover receivers over DNS-SD, enroll a certificate pin, attach to the receiver's session,
mirror its state, send transport and volume commands, and detach. No dependency on any
application; the protocol facts come from [docs/tidal-connect-protocol.md](docs/tidal-connect-protocol.md),
the design from [docs/spec.md](docs/spec.md).

License: MIT OR Apache-2.0.

## Example

```rust
use std::time::Duration;
use tidalcon::{Outcome, Session, discover, enroll};

async fn example(user_id: &str) -> Result<(), tidalcon::Error> {
    let receiver = discover(Duration::from_secs(3)).await?.into_iter().next().ok_or(tidalcon::Error::Discovery)?;
    // Enroll once and store the pin; later sessions reuse it.
    let pin = enroll(receiver.addr).await?;
    let session = Session::attach(receiver.addr, pin, user_id).await?;
    println!("joined: {}", session.joined());
    let mut state = session.state();               // tokio watch of the mirrored State
    state.changed().await.ok();
    match session.pause().await? {
        Outcome::Confirmed => {}                   // result 0 and a fresh PAUSED
        Outcome::Acknowledged => {}                // result 0, no matching state by the deadline
        Outcome::Unconfirmed => {}                 // no result; may still have happened, never retried
        Outcome::Rejected(_code) => {}
    }
    session.set_volume(0.2).await?;
    session.detach().await;                        // Close frame; never endSession
    Ok(())
}
```

Public surface: `discover`, `select`, `enroll`, `Pin` (hex `Display`/`FromStr`), `Session`
(`attach`, `attach_with(Options)`, `joined`, `session_id`, `state`, `play`, `pause`, `seek`,
`next`, `previous`, `set_volume`, `set_mute`, `play_track`, `detach`), `Options` (timeouts,
`queue_url`), `Account`, `Track`, `State`, `Outcome`, `Error`, `CloseReason`. With feature `sim`: `tidalcon::sim::SimReceiver`, a loopback TLS WebSocket
receiver for tests (here and in consumers).

## Features

- `ring` (default): rustls's ring crypto provider.
- `aws-lc-rs`: rustls's aws-lc-rs provider instead. A consumer that already uses aws-lc-rs
  avoids a second crypto library with
  `tidalcon = { version = "...", default-features = false, features = ["aws-lc-rs"] }`.
  Building it needs `cmake` and a C compiler.
- `sim`: the loopback simulator (`tidalcon::sim`), needed by the tests.

One provider is always passed explicitly to rustls; the process default is never installed.
With both `ring` and `aws-lc-rs` enabled (as `--all-features` does), ring is used; with neither,
the crate does not compile.

## Scope and non-goals

In scope: pinned TLS (verified during the handshake, before any credential is sent),
`startSession` admission with a 15 s deadline, state built from notifications in any order,
commands settled as `Confirmed`/`Acknowledged`/`Unconfirmed`/`Rejected` by a 15 s deadline
(settlement itself can be delayed by a stalled socket write, up to that write's bound), ping every
5 s with a 15 s pong timeout, close on `notifySessionEnded` or socket loss.

Starting a single track (`play_track`) exists but is **unproven live**; see below.

Not in scope (v1): starting anything but a single track (playlists, albums, multi-item queues),
auto-reconnect, `endSession`, `resumeSession`, queue edits, shuffle/repeat, device-specific
behavior, named controller presence.

## Starting a track

`Session::play_track(&Account, &Track)` (docs/spec.md, addendum 2026-11-11) creates a one-track
cloud queue at `Options::queue_url` (default `https://connectqueue.tidal.com/v1/queues`; reqwest on
the crate's rustls provider, 15 s timeout, no redirects) and then sends `loadCloudQueue`.

- **The access token is handed to the receiver** inside `loadCloudQueue`, as the official clients
  do. No refresh token is ever sent (`"NO TOKEN"`).
- `Confirmed` = result 0 and, after the send, media with the requested track id **and** PLAYING
  in the mirror, in any order, within the command timeout; result 0 without both is
  `Acknowledged`, no result `Unconfirmed`, nonzero `Rejected(code)`.
- A queue-service failure is `Error::Cloud { status }` (HTTP status only, never a body, URL or
  token) and nothing is sent to the receiver. An empty track id or token is `InvalidArgument`, a
  closed session `Closed`; neither makes a request. Nothing is retried.
- `Account`'s `Debug` redacts the token; so does the command's.

**Measured live once (2026-11-11, WiiM at volume 0):** the TIDAL queue service accepted a
third-party access token and the single-track body, the receiver accepted `loadCloudQueue`, and
playback was confirmed both by the `Confirmed` outcome with an advancing position and by the
receiver's own vendor status. Still unproven: token expiry and renewal during long playback,
multi-track queues, and other receivers (the Denon). See docs/spec.md ("Live result
2026-11-11") and [docs/live-test.md](docs/live-test.md), "Starting a track".

## Known limits

- **No auto-reconnect.** A lost connection ends the session with a `CloseReason`; the caller
  re-attaches.
- **Single-track start only, one live pass on the WiiM.** `play_track` starts one track;
  anything else must be started by an official client.
- **IPv6 link-local scope is dropped** in discovery, so an IPv6-only receiver on a link-local
  address is unreachable (IPv4 is preferred whenever present).
- **The user id length is unbounded.** It must be ASCII digits; its length is not checked.
- **The simulator proves consistency with the protocol document only**, not with real
  receivers. See [docs/live-test.md](docs/live-test.md) for the manual check, which needs the
  owner's go-ahead.
- Nothing is ever retried or replayed.

## Logging and privacy

`Debug`/`Display` of this crate's errors and public types never include the user id, session
ids or raw payloads. The `tungstenite` dependency, however, logs complete frame payloads
(including `startSession`, which carries the user id) at TRACE, and close frames at DEBUG,
through the `log` crate. **Applications must not enable TRACE or DEBUG for the `tungstenite`
and `tokio_tungstenite` targets in builds that handle real sessions.**

## Tests and coverage

Every cargo invocation on the development machine goes through `run-limited` (at most four
CPUs). Never run `cargo fmt`; clippy is the linter.

```
R="/home/andyo/.local/bin/run-limited env CARGO_BUILD_JOBS=4"
$R cargo clippy -j 4 --all-targets --all-features -- -D warnings
$R cargo test -j 4 --all-features -- --test-threads=4
scripts/coverage
```

All tests run against the simulator over loopback TLS; none contacts a receiver or TIDAL.
One test runs `discover` for real inside an empty network namespace, so the suite needs
`unshare -rn` (util-linux with unprivileged user namespaces). `tests/live.rs` is `#[ignore]`d
and is run only per [docs/live-test.md](docs/live-test.md).

`scripts/coverage` runs `cargo llvm-cov` and fails unless `cloud.rs`, `protocol.rs`, `state.rs`,
`session.rs` and `transport.rs` have 100% line coverage, the crate has at least 90%, and
`discovery.rs` misses no line outside `discover`. It needs `cargo-llvm-cov` and
`llvm-tools-preview`:

```
$R cargo install cargo-llvm-cov -j 4
rustup component add llvm-tools-preview
```

## Dependencies

Exact versions from `Cargo.lock` (rustc 1.96.0, edition 2024):

| Crate | Version | Notes |
| --- | --- | --- |
| futures-util | 0.3.34 | `sink` |
| mdns-sd | 0.21.7 | `async` |
| rustls | 0.23.46 | `std`, `tls12`; plus `ring` and/or `aws_lc_rs` |
| serde | 1.0.229 | |
| serde_json | 1.0.154 | |
| sha2 | 0.11.1 | |
| thiserror | 2.0.21 | |
| tokio | 1.54.1 | `macros`, `net`, `rt`, `sync`, `time` |
| tokio-rustls | 0.26.6 | `tls12`; plus `ring` and/or `aws_lc_rs` |
| tokio-tungstenite | 0.30.0 | `handshake` (pulls tungstenite 0.30.0) |
| rcgen | 0.14.10 | optional, feature `sim`; `crypto` plus `ring` and/or `aws_lc_rs` |
| ring | 0.17.14 | via rustls/rcgen, feature `ring` |
| aws-lc-rs | 1.19.0 | via rustls/rcgen, feature `aws-lc-rs` (pulls aws-lc-sys 0.47.0) |
