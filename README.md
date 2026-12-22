# tidalcon

A Rust library for controlling TIDAL Connect receivers: find a streamer, speaker or AV receiver
on the local network, attach to its playback session, watch what it is playing, and control it.

It does what the TIDAL app does when you pick a device from its "TIDAL Connect" list, as an
async library with no user interface and no dependency on any application.

```rust,no_run
use std::time::Duration;
use tidalcon::{Outcome, Session, discover, enroll};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), tidalcon::Error> {
    // Find receivers on the local network and take the first.
    let receivers = discover(Duration::from_secs(3)).await?;
    let Some(receiver) = receivers.first() else { return Ok(()) };

    // Remember the receiver's certificate (once), then attach as a TIDAL user.
    let pin = enroll(receiver.addr).await?;
    let session = Session::attach(receiver.addr, pin, "123456789").await?;

    // Control it. Every command reports how far the receiver confirmed it.
    if session.pause().await? == Outcome::Confirmed {
        println!("{:?} is paused", receiver.name); // names are untrusted text: print them escaped
    }
    session.detach().await; // leaves; playback is not affected
    Ok(())
}
```

> **Status: proof of concept.** Built from measurements of real devices, not from an official
> specification, and verified live on two receiver models, most of it on one. Not published to
> crates.io. See [Status and limits](#status-and-limits).

## What it does

- **Discover** receivers over mDNS (`discover`), or bring your own mDNS records (`select`).
- **Pin** each receiver's TLS certificate (`enroll`): later connections are refused unless the
  receiver presents the same certificate and proves it holds its private key.
- **Attach** to the receiver's session without disturbing it or the other controllers
  (`Session::attach`).
- **Mirror** the receiver's state: player, current track, queue, volume
  (`Session::state`, a Tokio watch channel).
- **Control** playback: `play`, `pause`, `seek`, `next`, `previous`, `set_volume`, `set_mute`.
- **Start a track** by TIDAL track id (`play_track`), or **a list of tracks** the receiver then
  plays through by itself (`play_tracks`), and learn which one it is on.
- **Act only if the receiver is still where you saw it**: create a queue ahead of time
  (`prepare_tracks`), and load, pause or seek only while the receiver still reports your queue
  (`load_prepared`, `send_if`).
- **Wait for a receiver in standby**: a start may take up to 30 seconds while the receiver reports
  that it is loading the track (`Options::start_timeout`).
- **Test without hardware**: a simulated receiver for your own test suite (feature `sim`).

## Documentation

| Read this | For |
| --- | --- |
| [docs/guide.md](docs/guide.md) | The user guide: concepts, every task with a worked example, the error reference, testing recipes, troubleshooting. **Start here.** |
| `cargo doc --all-features --open` | The API reference: every type, function and field, with examples. |
| [docs/tidal-connect-protocol.md](docs/tidal-connect-protocol.md) | How TIDAL Connect works on the wire, and the evidence for each claim. |
| [docs/live-test.md](docs/live-test.md) | How to run the checks against a real receiver. |
| [docs/spec.md](docs/spec.md), [docs/plan.md](docs/plan.md) | The design and build records of this crate (for maintainers). |

## Installing

The crate is not on crates.io. Depend on a release tag of the git repository, and add Tokio:

```toml
[dependencies]
tidalcon = { git = "https://github.com/AndyGOBrien/tidalcon", tag = "v0.4.0" }
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
```

You also need the TIDAL account's numeric user id, which is the only credential sent to join a
session. Starting a track additionally needs a TIDAL access token, which is handed to the
receiver. This library does not log in to TIDAL.

## Crate features

| Feature | Default | What it does |
| --- | --- | --- |
| `ring` | yes | Uses rustls with the ring crypto provider. |
| `aws-lc-rs` | no | Uses the aws-lc-rs provider instead. Needs `cmake` and a C compiler to build. |
| `sim` | no | Adds `tidalcon::sim`, the simulated receiver for tests. |

One of `ring` and `aws-lc-rs` is required; without either the crate does not compile. With
both (as `--all-features` gives), ring is used. If your application already uses aws-lc-rs,
avoid building a second crypto library:

```toml
tidalcon = { path = "…", default-features = false, features = ["aws-lc-rs"] }
```

The provider is always passed to rustls explicitly. The crate never installs a process-wide
default provider.

## Status and limits

Verified live against one WiiM streamer, alongside the official Android and Windows apps:
discovery, enrollment, attach and detach, state mirroring, pause, and starting a single track.
On 2026-11-28 an instrumented build also measured queues of three and five tracks on that
receiver, with `next`, `previous`, `seek` and a volume of 0 (protocol reference, section 24).
`play_tracks` sends the requests that were measured, but the released function itself, `play`
and `set_mute` are tested against the simulator only.

Known limits:

- **No automatic reconnect.** A lost connection ends the session with a reason; attach again.
- **`play_tracks` starts a list of at most 100 tracks.** Lists of three and five were measured,
  on one receiver, with an instrumented build; the released function has run against the
  simulator only. This crate offers no way to edit a queue once loaded, and what an unplayable
  track does to a list is unknown. No shuffle or repeat, and no choice of audio quality (it
  always asks for the highest). Whether playback continues after the access token expires is
  unknown.
- **Other receiver models are untested**, except a Denon AVR-X1800H: attaching, guarded loads and
  `pause`, from standby and awake (2026-12-22; protocol reference, section 26).
- **Nothing is ever retried.** A command that gets no answer is reported as `Unconfirmed`; it
  may still have taken effect. A slow start is waited for, not repeated: a second load was measured
  to start no sooner. (An error from `load_prepared` or `send_if` is different: that
  command was not sent.)
- **IPv6-only receivers on link-local addresses cannot be reached.**
- The user id's length is not checked (it must be ASCII digits).

The guide's [section 15](docs/guide.md#15-what-is-verified-and-what-is-not) has the full list.

## Privacy and logging

`Debug` and `Display` output of this crate's errors and types never includes user ids, session
ids, access tokens or raw payloads.

The `tungstenite` dependency does log complete frames at `TRACE` (and close frames at `DEBUG`)
through the `log` crate. Those frames carry the user id and, for every load (`play_track`,
`play_tracks`, `load_prepared`), the access token. **Do not enable `TRACE` or `DEBUG` for the `tungstenite` and `tokio_tungstenite` targets
in builds that handle real sessions.**

`play_track` hands the access token to the receiver, as the official apps do. No refresh token
is ever sent anywhere.

## Developing

```sh
cargo clippy --all-targets --all-features -- -D warnings   # the linter; missing docs are errors
cargo test --all-features                                  # unit, end-to-end and documentation tests
RUSTDOCFLAGS="-D warnings" cargo doc --all-features --no-deps
scripts/coverage                                           # coverage gate
```

- Do not run `cargo fmt`: the code uses a hand-tuned compact style.
- On the original development machine every cargo command goes through a CPU-limiting wrapper;
  see [AGENTS.md](AGENTS.md).
- All tests run against the simulator over loopback TLS; none contacts a receiver or TIDAL. One
  test runs `discover` for real inside an empty network namespace, so the suite needs
  `unshare -rn` (util-linux with unprivileged user namespaces).
- The examples in this README and in the guide are compiled, and the simulator ones run, as
  documentation tests (with the `sim` feature).
- `tests/live.rs` is `#[ignore]`d and contacts real hardware. Run it only as described in
  [docs/live-test.md](docs/live-test.md).
- `scripts/coverage` runs `cargo llvm-cov` and fails unless `cloud.rs`, `protocol.rs`,
  `state.rs`, `session.rs` and `transport.rs` have 100% line coverage, the crate has at least
  90%, and `discovery.rs` misses no line outside `discover`. It needs `cargo-llvm-cov` and the
  `llvm-tools-preview` rustup component.

## Dependencies

Exact versions from `Cargo.lock` (rustc 1.96.0, edition 2024):

| Crate | Version | Notes |
| --- | --- | --- |
| futures-util | 0.3.34 | `sink` |
| mdns-sd | 0.21.7 | `async` |
| reqwest | 0.13.5 | `json`, `rustls-no-provider` |
| rustls | 0.23.46 | `std`, `tls12`; plus `ring` and/or `aws_lc_rs` |
| rustls-platform-verifier | 0.7.1 | |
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

## Releasing

1. Bump `version` under `[workspace.package]` in `Cargo.toml`, run `cargo check` so `Cargo.lock`
   follows, and commit.
2. Tag that commit `v<version>` and push the tag.

The `release` workflow runs the same checks as CI, confirms the tag matches the crate version,
and publishes a GitHub release holding the packaged `.crate` file and its checksum. Consumers
depend on the tag, as shown under [Installing](#installing).

## License

MIT ([LICENSE-MIT](LICENSE-MIT)) or Apache-2.0 ([LICENSE-APACHE](LICENSE-APACHE)), at your option.
