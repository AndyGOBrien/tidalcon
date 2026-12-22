# `tidalcon` crate and Perigee `peri connect` spike — design

2026-11-10. Approved by the user ("approved, go go"). Milestone 3, amended scope
(see MILESTONES.md 2026-11-10 outcome). Protocol facts come from
[the protocol reference](tidal-connect-protocol.md) and
ADR 0001 of the research project (not in this repository); this document only decides
what to build.

## Goal

1. A self-contained Rust library, `tidalcon`, that any project can depend on to
   act as a TIDAL Connect controller for the measured subset: discover receivers,
   enroll a certificate pin, attach to a session, mirror state, send transport and
   volume commands, detach.
2. A proof of concept that consumes it: `peri connect` commands in Perigee.

Everything is test-driven, with unit tests and end-to-end tests against a
simulated receiver.

## Non-goals (v1)

- Starting playback (cloud queue, `loadCloudQueue`, credential delegation/renewal): unproven.
- Auto-reconnect. A lost connection ends the session with a reason; the caller re-attaches.
- `endSession`, `resumeSession`, queue edits, shuffle/repeat, Denon-specific behavior.
- Named controller presence (UNMET in research).
- Perigee GUI integration and any `perigee-domain` change.

## Repository 1: `/home/andyo/projects/tidalcon`

New git repository, Cargo workspace with one member `crates/tidalcon` (edition 2024,
MIT OR Apache-2.0). No Perigee dependency. Copied in from `tidalcon-poc`:
`docs/tidal-connect-protocol.md` and `evidence/sanitized/fixtures/` (as
`fixtures/`). Never `cargo fmt`; clippy `-D warnings` is the linter.

Dependencies: `tokio`, `tokio-tungstenite` (rustls), `rustls`, `serde`,
`serde_json`, `thiserror`, `sha2`, `mdns-sd`, `futures-util`. `sim` feature adds
`rcgen`. Versions are chosen at implementation time and recorded in the README.

### Public API

```rust
pub struct Receiver { pub id: String, pub name: String, pub addr: SocketAddr, pub txt: BTreeMap<String,String> }
pub struct Pin(pub [u8; 32]);            // SHA-256 of the leaf certificate DER; hex Display/FromStr

pub async fn discover(timeout: Duration) -> Result<Vec<Receiver>, Error>;
pub async fn enroll(addr: SocketAddr) -> Result<Pin, Error>;   // TLS handshake only; nothing sent

pub struct Session;                      // cheap to share by reference; owns one connection
impl Session {
    pub async fn attach(addr: SocketAddr, pin: Pin, user_id: &str) -> Result<Session, Error>;
    pub fn joined(&self) -> bool;
    pub fn session_id(&self) -> &str;
    pub fn state(&self) -> tokio::sync::watch::Receiver<State>;
    pub async fn play(&self) -> Result<Outcome, Error>;
    pub async fn pause(&self) -> Result<Outcome, Error>;
    pub async fn seek(&self, position: Duration) -> Result<Outcome, Error>;
    pub async fn next(&self) -> Result<Outcome, Error>;
    pub async fn previous(&self) -> Result<Outcome, Error>;
    pub async fn set_volume(&self, level: f32) -> Result<Outcome, Error>;   // 0.0..=1.0
    pub async fn set_mute(&self, mute: bool) -> Result<Outcome, Error>;
    pub async fn detach(self);           // close handshake, bounded; never sends endSession
    pub async fn close(&self);           // detach through &self, while commands still borrow it (v0.3.1)
}

pub struct State {                       // every part is None until the receiver reports it
    pub player: Option<PlayerStatus>,    // state enum (+Unknown(String)), progress, duration
    pub media: Option<Media>,            // item id, title, artists, album, duration as reported
    pub queue: Option<QueueRef>,         // opaque queue id / item id
    pub device: Option<DeviceStatus>,    // volume level, mute
    pub connection: Connection,          // Attached | Closed(CloseReason)
}
pub enum Outcome { Confirmed, Acknowledged, Unconfirmed, Rejected(i64) }
#[non_exhaustive] pub enum Error { Discovery, Ambiguous, Tls, PinMismatch, WebSocket, AdmissionTimeout, SessionEnded, SessionError, Closed, InvalidArgument }
```

Rules the implementation must keep (from the conformance checklist, protocol §16.6):

- The pin is verified during the TLS handshake by a custom rustls
  `ServerCertVerifier` that compares SHA-256 of the end-entity certificate and
  delegates signature verification to the crypto provider. A mismatch aborts
  before any WebSocket upgrade or credential send. No hostname check, no SNI for
  IP literals, no ALPN.
- WebSocket upgrade on `/`, no subprotocol, no compression, text frames only.
  Ping every 5 s; 15 s without a pong closes the session (`CloseReason::PingTimeout`).
- `startSession` carries exactly `appId`, `appName`, `command`, `sessionCredential`.
  15 s admission timeout.
- State is built from notifications in any order; IDs are opaque strings; unknown
  fields and commands are ignored.
- `requestId`s are process-unique. A pending entry is registered before the write.
- `Confirmed` = result code 0 and a fresh state notification matching the intent
  (for play/pause: the player state; for volume/mute: the device status), in either
  order, within 15 s. Result 0 with no matching state by the deadline =
  `Acknowledged`. Exception: volume/mute settle at their own result — `Confirmed` only if a
  matching device status was read after registration and before that result, else
  `Acknowledged` at once. In trials on one WiiM (2026-11-28: 8 commands, paused and playing) no
  device report arrived within 15 s, so `Acknowledged` is expected there; on that outcome
  the value sent is written into `state.device` (if a device status was ever reported) before
  the call returns; a later report replaces it. No result by the deadline = `Unconfirmed`. Nonzero =
  `Rejected(code)`. seek/next/previous have no single target state:
  result 0 = `Acknowledged`. Nothing is ever retried or replayed.
- `notifySessionEnded` or socket loss sets `connection = Closed(reason)`; pending
  commands settle `Unconfirmed`; later calls return `Error::Closed`.
- `Debug`/`Display` of errors and public types never include the user ID, session
  IDs, or raw payloads. The user ID field is redacted in `Debug`.

Exact command and notification shapes are taken from protocol §§8–10 and the
observed fixtures. Where the protocol document marks a shape unknown, the
implementer stops and reports rather than guessing.

### Modules

| Module | Does | Depends on |
| --- | --- | --- |
| `protocol` | serde types for outgoing commands and incoming notifications; `parse(&str) -> Incoming` with an `Unknown` arm | serde |
| `state` | `State` and `apply(&mut State, &Incoming)` — pure | protocol |
| `discovery` | pure `select(records) -> Vec<Receiver>` (TXT parse, dedupe, ambiguity) plus a thin `mdns-sd` browse feeding it | mdns-sd |
| `transport` | pin verifier, `connect(addr, pin) -> WebSocketStream`, `enroll` | rustls, tokio-tungstenite |
| `session` | `Session`: one task owning the socket (reader, serialized writes, keepalive, request tracker, state `watch`) | all above |
| `sim` (feature `sim`) | `SimReceiver`: loopback TLS WebSocket server for tests, in this crate and in consumers | rcgen, tokio-tungstenite |

### Simulated receiver

`SimReceiver::start(SimConfig) -> SimReceiver` binds `127.0.0.1:0` with a
self-signed certificate that has no SAN. It exposes `addr()`, `pin()`, and a
handle to script behavior:

- admission: `joined` true/false, snapshot contents and order (the four orders in protocol §8.3);
- commands: default behavior per protocol §16.5 (pause → two PAUSED then result; play → PLAYING, device status, result), broadcast notifications to all connections, results only to the requester;
- faults: no result, late result, nonzero code, drop connection, stop answering pings, malformed JSON, unknown command, `notifySessionEnded`;
- inspection: every message received, in order, for assertions.

A simulator pass proves consistency with the protocol document only.

### Tests and coverage

- Unit tests live beside each module. Fixture-driven tests parse every observed fixture message.
- End-to-end tests in `crates/tidalcon/tests/` drive the public API against `SimReceiver` over real loopback TLS: every public method, every `Outcome`, every `Error` and `CloseReason`, snapshot orders, pin mismatch (asserting the sim received no bytes after the handshake), two controllers on one sim.
- TDD: each task records the failing run before the implementation.
- Coverage by `cargo llvm-cov`: 100% lines in `protocol`, `state`, `session`, `transport`, and `discovery::select`; ≥90% for the crate. Only the `mdns-sd` browse loop may be uncovered.
- One `#[ignore]` live test and `docs/live-test.md` for the WiiM. Not run without the user's go-ahead.

## Repository 2: Perigee spike

Worktree `/home/andyo/projects/worktrees/perigee/tidal-connect`, branch
`spike/tidal-connect` off `origin/develop`. `perigee-cli` gains a path dependency
on `tidalcon` (dev-dependency with feature `sim` for tests). The branch is a
spike: not mergeable until `tidalcon` has a remote.

```
peri connect list                      # discovered receivers: id, name, address, enrolled?
peri connect enroll <id>               # fetch and store the pin; prints the fingerprint
peri connect status <id>               # attach, print joined + state once, detach
peri connect watch <id>                # attach, print state changes until Ctrl-C
peri connect play|pause|next|previous <id>
peri connect seek <id> <seconds>
peri connect volume <id> <0-100>
peri connect mute <id> on|off
```

- User ID: from Perigee's existing session (`SessionInfo.user_id`, after the one `access_token().await` hydration). Not logged in → the existing "not signed in" error.
- Pins: `~/.config/perigee/connect-pins.toml` (id → hex pin), 0600, separate from the session store. Unenrolled receiver → error telling the user to run `enroll`.
- Hidden `--addr <ip:port>` test seam on each subcommand bypasses mDNS so end-to-end tests can target the simulator.
- Command logic lives in `commands/connect.rs`, output in `render.rs`, following the existing commands. No `perigee-domain` change, no ADR.
- Tests: unit tests in the existing CLI style; end-to-end tests running each subcommand against `tidalcon::sim`.
- Gates: `cargo clippy --workspace --all-targets -- -D warnings`, `cargo test --workspace`, `cargo run -p xtask -- secret-scan`. No `cargo fmt`. User-facing copy is minimal and spike-only; no PM copy review until this heads for merge.

## Workflow

Fable orchestrates. Each bite-sized task: a fresh Opus agent implements
test-first and commits; a fresh Astra agent (`codex exec`, read-only sandbox,
xhigh, with `~/.local/share/tidalcon-poc` and `~/.config/perigee` hidden by
bwrap) reviews the task's commit range; findings are fixed by a fresh Opus agent;
the orchestrator runs the gates before the next task. All builds use
`/home/andyo/.local/bin/run-limited` on CPUs 12–15 with 4 jobs. Commits are local
only: no pushes or PRs. `tidalcon-poc` stays uncommitted.

## Addendum 2026-11-11: starting a track (`Session::play_track`)

Required by the user for the proof-of-concept MVP. Reverses the "starting playback" non-goal
for the single-track case only. Shapes below are **observed** from the official Android and
Windows clients (private captures, values masked); whether a third-party access token is
accepted by the queue service and by the receiver's token exchange was unknown until the live
test; both are now **measured** (see "Live result 2026-11-11" below).

### Flow

1. `POST {queue_url}?countryCode=<cc>&locale=en_US&deviceType=DESKTOP`, headers
   `Authorization: Bearer <access token>`, `Accept: application/json`,
   `Content-Type: application/json`, body
   `{"items":[{"media_id":"<track id>","type":"track","properties":{"active":"false","original_order":"0","source_id":"<track id>","source_type":"tidalConnect"}}],"properties":{"position":0},"repeat_mode":"off","shuffled":false}`.
   200 → JSON object with string `id` (the queue id). `source_type: "tidalConnect"` for a lone track
   was accepted by the queue service in the live test (the official clients were only seen
   sending `PLAYLIST`); the body stays in one function.
2. `GET {queue_url}/<queue id>/items?countryCode=<cc>&locale=en_US&deviceType=DESKTOP&offset=0&limit=100`
   → `{"items":[{"id":"<item id>","media_id":"…","type":"track","properties":{…}}],"offset":0,"limit":100,"total":1}`.
   The first item's `id` is the item id.
3. Send to the receiver (Android shape, the smaller of the two observed):

```json
{"autoplay":true,"command":"loadCloudQueue",
 "contentServerInfo":{"authInfo":{"headerAuth":"Bearer <token>","oauthServerInfo":{"authInfo":{"oauthParameters":{"accessToken":"<token>","refreshToken":"NO TOKEN"}},"formParameters":{"grant_type":"switch_client","scope":"r_usr"},"serverUrl":"https://auth.tidal.com/v1/oauth2/token/"}},"queryParameters":{"audioquality":"HI_RES_LOSSLESS"},"serverUrl":"https://api.tidal.com/v1"},
 "currentMediaInfo":{"itemId":"<item id>","mediaId":"<track id>","mediaType":0,"metadata":{"albumTitle":"…","artists":["…"],"duration":<ms>,"title":"…"}},
 "position":0,
 "queueInfo":{"maxAfterSize":10,"maxBeforeSize":10,"queueId":"<queue id>","repeatMode":"off","shuffled":false},
 "queueServerInfo":{"authInfo":{"headerAuth":"Bearer <token>"},"serverUrl":"<queue_url>"},
 "requestId":<n>}
```

   No refresh token is ever sent (the official clients send `"NO TOKEN"` or `""`). Images and
   `customData` are omitted. `ponytail:` fixed quality string and single-track queue; add a
   parameter / more items when a consumer needs them.

### API

```rust
pub struct Account { pub access_token: String, pub country_code: String }   // Debug redacts the token
pub struct Track { pub id: String, pub title: String, pub artists: Vec<String>, pub album: String, pub duration: Duration }
impl Session { pub async fn play_track(&self, account: &Account, track: &Track) -> Result<Outcome, Error>; }
// Options gains queue_url (default https://connectqueue.tidal.com/v1/queues); Error gains Cloud { status: Option<u16> }
```

- `Confirmed` = result code 0 and, after the send, the receiver reports the new queue entry
  as current in the new queue **and, after that,** player state PLAYING, within the command
  timeout (the rule `play_tracks` uses). A PLAYING report read before the matching entry does
  not count: a report-order guarantee, as PLAYING carries no item id. Result 0 without both = `Acknowledged`; no result = `Unconfirmed`; nonzero = `Rejected(code)`.
- A queue-service failure returns `Error::Cloud` before anything is sent to the receiver.
  The error carries only the HTTP status: never a body, URL, or token. Nothing is retried.
- The access token never appears in `Debug`/`Display` output, errors, or logs.
- The simulated receiver answers `loadCloudQueue` by default with `notifyQueueChanged`,
  `notifyMediaChanged` (from `currentMediaInfo`), BUFFERING then PLAYING, then result 0, and
  records the message for assertions. The queue service is faked in tests with `wiremock`.
- HTTP client: `reqwest` (already used by Perigee at 0.13), rustls, following the crate's
  `ring` / `aws-lc-rs` feature split so a consumer still compiles exactly one provider.

### Live verification (WiiM, volume 0)

Two independent signals, both required: (1) the `Confirmed` outcome plus the player position
advancing in the mirror; (2) the WiiM's own vendor HTTP status (`getPlayerStatus`) reporting
play state with an advancing position at volume 0. `scripts/wiim` wraps the vendor calls.

### Live result 2026-11-11 (measured)

One pass, one track, WiiM at volume 0, through `peri connect start`:

- The TIDAL queue service accepted the third-party access token and the single-track body with
  `source_type: "tidalConnect"`.
- The receiver accepted `loadCloudQueue`. Playback was confirmed both ways: the `Confirmed`
  outcome with the mirrored position advancing, and the vendor status reporting `play` at
  volume 0 with the position advancing across three samples and the expected title.
- A fresh process then attached with `joined: yes` and paused it (`confirmed`; vendor status
  `pause`).
- The receiver had been found and enrolled beforehand with this crate's `discover` and `enroll`
  (through `peri connect list` and `peri connect enroll`).

Still unproven: token expiry and renewal during long playback, and the Denon receiver.
Multi-track queues were measured on 2026-11-28; see the addendum at the end.

### Official clients alongside (measured 2026-11-11, WiiM at volume 0)

- `source_type` matters to other controllers. With `"TRACK"` the queue service, the WiiM and the
  Windows app were all satisfied, but the Android app (2.212.0) logged `Unsupported source mime
  type = TRACK`, kept stale metadata and showed a connection error. Its accepted values are
  case-sensitive (`playlist`, `album`, `mix`, `artist`, `search`, `items`, `tidalConnect`, …; read
  from the app's code). With `"tidalConnect"` the Android app joined a track started by this crate
  without taking over and showed the right title, artist, format and "Playing from TIDAL connect".
- The Windows app takes over when the WiiM is selected in it: it loads its own queue, replacing
  the one this crate started (twice out of two). Once connected, it follows tracks started by this
  crate and shows them in its queue.
- With both official apps and this crate attached: a start from this crate appeared in both apps;
  pause from Android and play from Windows reached the receiver and this crate's mirror.
- Once, with all three attached and `"TRACK"` still in use, the receiver dropped every controller
  connection at the moment a pause from this crate took effect (outcome `Unconfirmed`, mirror
  closed with a transport reason, Windows fell back to local output). Not reproduced in two later
  pauses; cause unknown.

## Addendum 2026-11-28: starting a list (`Session::play_tracks`), v0.2.0

Measured first (protocol reference, section 24), then built to the measurements.

```rust
pub const MAX_TRACKS: usize = 100;
pub struct Start { pub index: usize, pub position: Duration }      // Default: 0, zero
pub struct LoadReceipt { pub queue_id: String, pub entry_ids: Vec<String>, pub outcome: Outcome }
impl LoadReceipt { pub fn index_of(&self, entry_id: &str) -> Option<usize>; }
impl Session { pub async fn play_tracks(&self, account: &Account, tracks: &[Track], start: Start) -> Result<LoadReceipt, Error>; }
```

- Steps 1 to 3 of the 2026-11-11 addendum, with one item per track (`original_order` counting
  up from `"0"`), `currentMediaInfo` naming the start entry and `position` the start position.
  `repeat_mode` off and `shuffled` false, as before.
- Validation before any request: an empty list, more than `MAX_TRACKS`, an empty track id, an
  empty token, a start index outside the list, a position that does not fit: `InvalidArgument`.
- The listing must be exactly the tracks sent, in order, each under its own entry id, with
  `total` present and equal and `offset`, if present, 0; otherwise `Cloud { status: None }` and
  nothing is loaded. This applies to `play_track` too, whose listing check used to read only
  the first item's id. Entries map to tracks by listing order.
  The list is never truncated. `MAX_TRACKS` is one listing page, the request already in use;
  nothing longer than five tracks has been measured.
- Outcome: `Confirmed` = result 0, the start entry reported current in the queue loaded (a
  report of another queue cancels it), then a playing report.
  The receipt is returned for every outcome once the queue exists. `Err(Closed)` after the
  queue was created means it was never loaded.
- `play_track` is unchanged in what it sends and, when `play_tracks` was introduced, in its
  outcome rule (it has since taken the ordered rule above).
- `pause` **changed**: it no longer latches. `Confirmed` = result 0 and, when the result arrives
  or later within the timeout, the latest player report read since the command is paused. A
  paused state already mirrored never confirms, and neither does a paused report that a later
  report contradicts before the result (it used to). Frames arrive in the receiver's order, so
  this says the latest player report the receiver had sent, when the result arrives or
  afterwards, was "paused". Tests: `a_stale_cached_paused_does_not_confirm_a_pause`,
  `a_pause_contradicted_before_its_result_is_not_confirmed`.
- `pause` goes out behind a **pong barrier**, so a paused report the receiver sent just before
  the call cannot confirm it either. The session task writes a Ping carrying 8 fresh random
  bytes, and registers and writes the pause only when it reads a Pong carrying those bytes, or
  those of a pause held after it (a receiver may answer only its latest ping, RFC 6455 §5.5.3).
  A Pong carrying a held payload is taken to be an echo. Rules:
  - one deadline, `command_timeout` from the moment the task picks the pause up, covers the
    wait for the Pong, the write and the result;
  - no matching Pong by the deadline, the connection still open: `Unconfirmed`, and the pause
    was never written; the write of a pause is never begun at or after its deadline (one
    already begun may finish late, as for any command: `Unconfirmed`, effect unknown);
  - the connection closes while the pause waits: `Err(Closed)`, never written (`Unconfirmed`
    if its deadline had already passed);
  - a keepalive ping sent while a pause waits carries the latest held payload, so it cannot displace
    the barrier's Pong; the barrier ping does not start the keepalive clock;
  - other commands are not held behind a waiting pause and may overtake it;
  - any other Pong, unsolicited or the echo of an expired pause's ping, releases nothing.
  Measured on the WiiM, 2026-11-28 (protocol reference §25): the payload came back exact in 10
  of 10 pings. Tests: `a_pause_is_not_written_until_its_ping_is_answered`,
  `a_paused_report_sent_before_the_barrier_pong_does_not_confirm`,
  `a_pong_for_the_latest_ping_releases_every_earlier_pause`,
  `a_pong_that_echoes_no_waiting_pause_releases_nothing`,
  `a_pause_held_at_the_barrier_when_the_connection_closes_is_an_error`,
  `a_command_issued_during_the_barrier_overtakes_the_pause`. Not tested: the recheck that
  keeps a pause from being written late after an earlier write in the same batch stalled.
- Simulator: `SimReceiver::before_pong` sends one staged report just ahead of the Pong to the
  next Ping it reads; `hold_pings`, `held_pings` and `release_ping` choose which Ping is
  answered and when; `pong` sends an unsolicited Pong.
- Not offered, because unmeasured: queue edits (only method and status of the official edits
  were captured), and any behaviour for a track that cannot be played.
- Simulator: `loadCloudQueue` starts at the load's `position`. Entry changes are driven by the
  test with `SimReceiver::broadcast`; the queue service is a mock HTTP server, as before.


## Addendum 2026-11-30: prepared queues and guarded commands, v0.3.0

Built for Perigee's queue-edit design (its `docs/design/connect-queue-edits.md`, revision 6,
§1.6 and §1.7). Nothing new was measured: no wire message is added, and no guarded command has
been sent to a real receiver.

```rust
pub struct PreparedQueue { /* private */ }                 // queue_id(), entry_ids()
pub struct Guard { pub queue_id: String, pub item_id: Option<String> }
pub enum Guarded { Pause, Seek(Duration) }
pub struct Cancel(/* Arc<AtomicBool> */);                  // Clone, Default, From<Arc<AtomicBool>>; cancel(), is_cancelled()
impl Session {
    pub async fn prepare_tracks(&self, account: &Account, tracks: &[Track]) -> Result<PreparedQueue, Error>;
    pub async fn load_prepared(&self, account: &Account, prepared: &PreparedQueue, start: Start,
                               guard: Option<&Guard>, cancel: &Cancel) -> Result<LoadReceipt, Error>;
    pub async fn send_if(&self, guard: &Guard, command: Guarded, cancel: &Cancel) -> Result<Outcome, Error>;
}
// Error: GuardFailed, NoBarrier, Cancelled; PartialEq + Eq.
// Options: load_spacing: Duration, default zero.
```

- **Contract of `load_prepared` and `send_if`.** `Err`: the command was not handed to a write
  (a barrier ping may have been written). `Ok`: a write was begun; a failed or interrupted
  write is `Unconfirmed`.
- **`prepare_tracks`** is steps 1 and 2 of the 2026-11-11 addendum with the 2026-11-28 listing
  check, and sends nothing to the receiver. The `PreparedQueue` is immutable and remembers the
  queue service it was created at. It is not consumed by a load, and the load carries the token
  given to the load.
- **`play_tracks`** checks its start (index and position) first, then is `prepare_tracks`
  followed by an unguarded load. **`play_track`** is `play_tracks` of one track. Neither
  changed in what it sends, validates or returns. They remain released commands: no flag, and
  dropping their future takes nothing back.
- **The path to the write**, in the socket task. Every command is a job with one deadline:
  `command_timeout` from when the task picks it up, or for a load from the end of its first
  spacing wait.
  1. *Spacing* (loads only): a load waits until `load_spacing` after the latest load write was
     begun, whatever that load's answer.
  2. *Barrier* (guarded commands and `pause`): a Ping with 8 fresh random bytes; the job is
     held until a Pong carrying them, or those of a job held after it, is read. Jobs already
     overdue when a Pong is read are expired before it is matched.
  3. *Release*, in this order: the deadline; the spacing again (a load goes back to 1, keeping
     its deadline; a guarded one then gets a new ping); the guard against the mirror; the
     cancel flag, or for the two new calls a dropped future. Then the job is registered and
     written.
- **The guard** holds when the mirror's queue id equals `queue_id` and, if `item_id` is given,
  the mirror's current entry equals it. No queue in the mirror fails it. It is a check of
  ordered observations, not an atomic compare: the race at the receiver remains, unmeasured.
- **A job that is never written:**

  | Why | `send_if`, `load_prepared` | A released command (`pause`, `play_track`, `play_tracks`) |
  |---|---|---|
  | No matching Pong by the deadline | `Err(NoBarrier)` | `Ok(Unconfirmed)`, as released |
  | Out of time otherwise: in a spacing wait, or its turn came after its deadline | `Err(Cancelled)` | `Ok(Unconfirmed)` |
  | Guard does not hold | `Err(GuardFailed)` | not applicable |
  | Flag set, or the call's future dropped, at the release | `Err(Cancelled)` | not applicable |
  | Connection closed first | `Err(Closed)`, overdue or not | `Ok(Unconfirmed)` if overdue, else `Err(Closed)`, as released |

- **The cancel flag** is read once, at the release. Setting it does not end a wait early, and
  an earlier refusal (guard, missing echo, close) is the answer if it comes first. A session
  that gives a command up at its deadline also answers `Cancelled`, without setting the flag.
- **Deadlines are not ordered.** A load sent back to its spacing wait keeps its deadline and can
  end up held behind a newer job. The task wakes at the earliest of every pending, held and
  deferred deadline and every spacing end, and expiry examines every job.
- While a load waits, the task keeps reading, writing other commands, expiring deadlines and
  sending keepalives. A keepalive ping sent while a job is held carries the latest held payload,
  as before.
- **Source-breaking:** `Options` gained a public field.
- Tests: `tests/guarded.rs` and the gate tests in `session.rs` (`the_release_refuses_…`,
  `admission_holds_…`, `a_job_out_of_time_…`, `the_close_answers_…`,
  `a_load_inside_the_spacing_waits_…`, `a_respaced_load_expires_at_its_own_deadline_…`,
  `a_respaced_load_reads_its_guard_after_the_wait`, `a_load_out_of_time_in_its_spacing_wait_lapses`).
  Simulator: unchanged.
- Not tested end to end, only as rules on the gate methods: a write that stalls past a later
  job's deadline inside one pong's batch or one timer pass; a pong and a deadline becoming
  ready in the same instant; a failed write, to check that the jobs behind it are still
  owned by the close (`held` or `deferred`) and answer `Closed`. The pause-during-spacing test
  relies on a pause settling within a one second spacing. Not guaranteed: strict first-come order between a load waiting
  for spacing and one picked up as the slot opens.

## Addendum 2026-12-22: a start on a receiver in standby, v0.4.0

Measured first (protocol reference, section 26): a Denon in standby is admitted in 0.15 s, reports
the loaded entry as BUFFERING within 0.4 s and PLAYING 12.4 to 13.0 s after the load.

```rust
// Options: start_timeout: Duration, default 30 s.
// sim::Fault: SlowStart(Duration).
```

- **One rule.** A load (`play_track`, `play_tracks`, `load_prepared`) settles at its deadline
  (`command_timeout`) as before, unless the receiver's latest report is BUFFERING on the entry
  loaded, in the queue loaded. Then it settles at its limit: `start_timeout` from the same moment,
  or the deadline if that is later.
  - BUFFERING counts only if read after the entry was reported current, as PLAYING does.
  - Leaving BUFFERING before the deadline: settled at the deadline. After it: at that report.
  - PLAYING after the deadline with no result code yet: the result is waited for, to the limit.
  - A nonzero result settles the call at once, as before.
- **What it does not extend:** the wait for a pong, for spacing or for a write. Those stay inside
  `command_timeout`.
- **No retry.** No second attach and no second load: attaching did not fail, and a repeated load
  made a second queue without starting sooner.
- `start_timeout` must be nonzero and, with `load_spacing`, fit the clock: `InvalidArgument`.
- **Simulator.** `Fault::SlowStart(delay)` answers a load with the queue, the entry, BUFFERING and
  result 0, then PLAYING after `delay`, unless the queue, entry or player state was reported anew.
- **Source-breaking:** `Options` gained a public field, and `sim::Fault` a variant. Hence 0.4.0.
  Code that writes `..Options::default()` compiles unchanged, and its loads can now take up to 30 s
  to settle.
- Tests: `a_start_that_is_buffering_…` and `a_start_that_is_not_buffering_…` in `session.rs`;
  `a_start_slower_than_…`, `a_start_that_never_plays_…`, `a_receiver_that_reports_nothing_…` and
  `a_slow_start_gives_way_to_a_pause` in `tests/play_track.rs`; `a_guarded_load_waits_for_a_slow_start`
  in `tests/guarded.rs`. The released rule has not run against a receiver.
