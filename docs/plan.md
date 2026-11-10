# `tidalcon` crate + Perigee `peri connect` spike — implementation plan

> **For agentic workers:** you implement exactly ONE task from this plan, test-first.
> Read the spec (`docs/spec.md` in the `tidalcon` repo) and the protocol sections your
> task names (`docs/tidal-connect-protocol.md`) before writing anything.

**Goal:** a reusable Rust TIDAL Connect controller library (`tidalcon`) and a Perigee
CLI spike that consumes it.

**Architecture:** one tokio library crate: pure `protocol`/`state`/`discovery::select`
modules, a pinned-TLS WebSocket `transport`, a `Session` owning one connection task,
and a feature-gated simulated receiver (`sim`) used by end-to-end tests here and in
Perigee.

**Tech stack:** Rust 2024, tokio, tokio-tungstenite + rustls, serde/serde_json,
thiserror, sha2, mdns-sd, rcgen (sim only), cargo-llvm-cov.

## Global constraints

- **Never run `cargo fmt`.** Compact hand style; `cargo clippy --all-targets --all-features -- -D warnings` must be clean.
- **Every cargo command** is run as `/home/andyo/.local/bin/run-limited env CARGO_BUILD_JOBS=4 cargo <cmd> -j 4 ...` (tests: add `-- --test-threads=4`). No exceptions, including `cargo add`/`cargo install`.
- **TDD with RED evidence:** write the test, run it, paste the failing output into your report, then implement. A test that never failed does not count.
- **No network or lab contact.** Tests use loopback only. Never contact a real receiver, TIDAL service, or anything under `~/.local/share/tidalcon-poc` or `~/.config/perigee`.
- **No secrets or private identifiers** in code, tests, docs or commit messages. Test user IDs are obviously fake (`"12345"`).
- **Protocol facts are measured.** Wire shapes come from the protocol document and `fixtures/`. If a shape you need is marked unknown, stop and report; do not guess.
- **Errors/Debug never include** the user ID, session IDs, or raw payloads.
- **Nothing is retried or replayed**, ever. `endSession` is never sent.
- Commit at the end of your task with a conventional message ending in the line
  `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`. Do not push.
- Do only your task. If something outside it is wrong, report it; do not fix it.

## File map (`/home/andyo/projects/tidalcon`)

```
Cargo.toml                         workspace
crates/tidalcon/Cargo.toml         features: sim = ["dep:rcgen"]
crates/tidalcon/src/lib.rs         re-exports; Error; Pin
crates/tidalcon/src/protocol.rs    Command, Incoming, parse()
crates/tidalcon/src/state.rs       State + apply()
crates/tidalcon/src/discovery.rs   Record, Receiver, select(), discover()
crates/tidalcon/src/transport.rs   pin verifier, connect(), enroll()
crates/tidalcon/src/session.rs     Session, Options, Outcome
crates/tidalcon/src/sim.rs         SimReceiver (feature "sim")
crates/tidalcon/tests/*.rs         end-to-end tests (required-features = ["sim"])
fixtures/                          sanitized observed messages (copied, read-only)
docs/spec.md, docs/plan.md, docs/tidal-connect-protocol.md, docs/live-test.md
scripts/coverage                   llvm-cov gate
```

---

### Task 1: `protocol` — wire messages

**Read:** protocol §7, §8.1–8.2, §9.1–9.3, §10.

**Files:** create `src/protocol.rs`; modify `src/lib.rs`, `Cargo.toml` (serde, serde_json).

**Produces:**

```rust
#[derive(Debug, Clone, PartialEq)]
pub enum Command {
    StartSession { user_id: String },          // {"appId":"tidal","appName":"TIDAL","command":"startSession","sessionCredential":"<id>"} — exactly four fields
    Play { request_id: u64 }, Pause { request_id: u64 },
    Next { request_id: u64 }, Previous { request_id: u64 },
    Seek { position_ms: u64, request_id: u64 },   // field "position"
    SetVolume { level: f64, request_id: u64 },    // field "level"
    SetMute { mute: bool, request_id: u64 },      // field "mute"
}
impl Command { pub fn to_json(&self) -> String; }
// Debug for StartSession prints user_id as "<redacted>" (hand-written Debug).

#[derive(Debug, Clone, PartialEq)]
pub enum PlayerState { Idle, Buffering, Playing, Paused, Unknown(String) }
#[derive(Debug, Clone, PartialEq)]
pub struct PlayerStatus { pub state: PlayerState, pub progress_ms: u64, pub duration_ms: u64 }
#[derive(Debug, Clone, PartialEq)]
pub struct Media { pub item_id: String, pub media_id: String, pub title: Option<String>, pub artists: Vec<String>, pub album: Option<String>, pub duration_ms: Option<u64>, pub image_url: Option<String> }  // image_url = images.high.url, else medium, else low
#[derive(Debug, Clone, PartialEq)]
pub struct QueueRef { pub queue_id: String, pub repeat_mode: String, pub shuffled: bool }
#[derive(Debug, Clone, PartialEq)]
pub struct DeviceStatus { pub level: f64, pub mute: bool }

#[derive(Clone, PartialEq)]
pub enum Incoming {
    SessionStarted { joined: bool, session_id: String },
    SessionEnded,
    SessionError { code: Option<i64> },
    RequestResult { request_id: u64, result_code: i64 },
    PlayerStatus(PlayerStatus), Media(Media), Queue(QueueRef), Device(DeviceStatus),
    Unknown,                                  // unknown command, missing required field, or not a JSON object
}
// Debug for Incoming is hand-written: SessionStarted prints session_id as "<redacted>"; other variants as derived.
pub fn parse(text: &str) -> Incoming;         // never panics, never errors
```

**Tests (unit, in `protocol.rs`):**
- each `Command` serializes to the exact JSON object in the protocol doc (compare as `serde_json::Value`); `StartSession` has exactly four keys; `Seek` uses `position`, `SetVolume` uses `level`.
- `format!("{:?}", Command::StartSession{..})` does not contain the user id.
- each notification example in §8.2 and §10.1–10.6 parses to the expected variant and fields.
- `notifyMediaChanged` without `customData`/`properties`/image sizes still parses; image fallback order.
- unknown `playerState` → `PlayerState::Unknown("X")`; unknown command, `notifyQueueItemsChanged`, garbage, JSON array, empty string → `Incoming::Unknown`.
- fixture test: every message object in `fixtures/observed/*.json` that has a `command` string is passed to `parse` without panic; those whose command is one of the eight handled notification names do not return `Unknown` unless a required field was removed by sanitization (inspect the fixture and assert an explicit expected count).

### Task 2: `state` — the mirror

**Read:** protocol §8.3, §10.3 (whole replacement), §11.1–11.2.

**Files:** create `src/state.rs`; modify `src/lib.rs`.

**Consumes:** Task 1 types. **Produces:**

```rust
#[derive(Debug, Clone, PartialEq)]
pub enum CloseReason { Detached, SessionEnded, PingTimeout, Transport }
#[derive(Debug, Clone, PartialEq)]
pub enum Connection { Attached, Closed(CloseReason) }
#[derive(Debug, Clone, PartialEq)]
pub struct State { pub player: Option<PlayerStatus>, pub media: Option<Media>, pub queue: Option<QueueRef>, pub device: Option<DeviceStatus>, pub connection: Connection }
impl State { pub fn new() -> State; }             // all None, Attached
pub fn apply(state: &mut State, msg: &Incoming) -> bool;   // true if state changed
```

`apply` replaces the matching part wholesale for PlayerStatus/Media/Queue/Device;
`SessionEnded` sets `Closed(SessionEnded)`; everything else returns false. A player
status of IDLE does **not** clear media or queue (no observation says it does).
A `Queue` whose `queue_id` differs from the stored one (stored `Some`) clears `media`
to `None` until the next media message (§11.2); a first queue or the same id does not.
`Closed(_)` is final: `apply` never overwrites an existing `Closed(reason)` (e.g.
`SessionEnded` after `Closed(Detached)` returns false and leaves it).

**Tests:** the four snapshot orders of §8.3 produce identical final state where the
same messages are involved; partial snapshot leaves other parts `None`; duplicate
message returns false; media replacement drops absent optional fields; SessionEnded;
queue id change clears media (first/same id does not); Closed is final.

### Task 3: `discovery`

**Read:** protocol §4.

**Files:** create `src/discovery.rs`; modify `src/lib.rs`, `Cargo.toml` (mdns-sd, tokio, thiserror).

**Produces:**

```rust
pub struct Record { pub txt: BTreeMap<String, String>, pub target: String, pub port: u16, pub addrs: Vec<IpAddr> }
#[derive(Debug, Clone, PartialEq)]
pub struct Receiver { pub id: String, pub name: String, pub model: String, pub addr: SocketAddr, pub txt: BTreeMap<String, String> }
pub fn select(records: Vec<Record>) -> Result<Vec<Receiver>, Error>;
pub async fn discover(timeout: Duration) -> Result<Vec<Receiver>, Error>;   // browse "_tidalconnect._tcp.local." then select()
// in lib.rs:
#[derive(Debug, thiserror::Error)] #[non_exhaustive]
pub enum Error {
    #[error("receiver discovery failed")] Discovery,
    #[error("receiver identity is ambiguous")] Ambiguous,
    #[error("TLS connection failed")] Tls,
    #[error("receiver certificate does not match the enrolled pin")] PinMismatch,
    #[error("WebSocket connection failed")] WebSocket,
    #[error("receiver did not answer the admission in time")] AdmissionTimeout,
    #[error("the session was ended by the receiver")] SessionEnded,
    #[error("the receiver reported a session error")] SessionError,   // notifySessionError during admission; no code or payload
    #[error("the connection is closed")] Closed,
    #[error("invalid argument")] InvalidArgument,
}
```

`select`: drop records without TXT `id`; group by `id`; a group whose records
disagree on `target` or `port` → `Err(Error::Ambiguous)`; one `Receiver` per id,
`addr` = first IPv4 address, else first IPv6; a group with no address is dropped;
`name` = TXT `fn` (default ""), `model` = TXT `mn` (default ""); output sorted by id.

**Tests (unit):** WiiM-order and Denon-order TXT; missing id dropped; IPv4 preferred
over IPv6 across two records of one id; same id different port → Ambiguous; same id
different target → Ambiguous; no addresses dropped; sorted output; empty input.
`discover` itself is the one function allowed to be uncovered: keep it a thin loop
(map each resolved mdns-sd service to `Record`, stop at `timeout`, call `select`),
with the mdns-sd→`Record` mapping as a separate tested function if it has any branch.

### Task 4: `transport` + simulator skeleton

**Read:** protocol §5, §6, §16.4 (Rust row), spec "Simulated receiver".

**Files:** create `src/transport.rs`, `src/sim.rs`, `tests/transport.rs`; modify `lib.rs`, `Cargo.toml` (rustls, tokio-tungstenite, sha2, futures-util; rcgen optional; `[[test]] required-features = ["sim"]`).

**Produces:**

```rust
// lib.rs
#[derive(Clone, Copy, PartialEq, Eq)] pub struct Pin(pub [u8; 32]);   // Display = 64 lowercase hex; FromStr accepts 64 hex (either case), else Error::InvalidArgument; Debug = Display
// transport.rs
pub(crate) type Ws = tokio_tungstenite::WebSocketStream<tokio_rustls::client::TlsStream<tokio::net::TcpStream>>;
pub(crate) async fn connect(addr: SocketAddr, pin: Pin) -> Result<Ws, Error>;
pub async fn enroll(addr: SocketAddr) -> Result<Pin, Error>;          // TLS handshake, hash leaf, close; no WebSocket upgrade
// sim.rs (feature "sim")
#[derive(Clone)]
pub struct SimConfig { pub joined: bool, pub session_id: String, pub snapshot: Vec<serde_json::Value> }   // hand-written Debug: only joined and snapshot length
impl Default for SimConfig;   // joined: true, session_id: "1", snapshot: queue, device(0.14,false), media, player PAUSED 1000/200000
pub struct SimReceiver;
impl SimReceiver {
    pub async fn start(config: SimConfig) -> SimReceiver;   // binds 127.0.0.1:0, self-signed cert WITHOUT SAN
    pub fn addr(&self) -> SocketAddr;
    pub fn pin(&self) -> Pin;
    pub fn received(&self) -> Vec<serde_json::Value>;        // every text message from any controller, arrival order
    pub fn upgrades(&self) -> usize;                         // completed WebSocket upgrades (counted after the server-side accept returns Ok)
    pub fn app_bytes(&self) -> usize;                        // decrypted application bytes read from controllers
    pub fn finished(&self) -> usize;                         // connections whose server-side handling has ended, failed handshakes included
}
```

Verifier: custom `rustls::client::danger::ServerCertVerifier`; `verify_server_cert`
compares `Sha256(end_entity)` to the pin (mismatch → error mapped to
`Error::PinMismatch`); `verify_tls12_signature`/`verify_tls13_signature` delegate to
`rustls::crypto::verify_tls12_signature`/`verify_tls13_signature` with the provider's
algorithms; `supported_verify_schemes` from the provider. Pass an explicit crypto
provider (ring) to the config builder; never rely on a process default. TLS ≥ 1.2, no
ALPN; connecting by IP sends no SNI. WebSocket upgrade to `wss://<addr>/`, no
subprotocol. TCP+TLS+upgrade bounded by 10 s → `Error::Tls`/`Error::WebSocket`.
`enroll` uses a verifier that accepts any leaf but still verifies signatures, and
records the leaf hash.

In this task the sim only accepts TLS, upgrades WebSocket, records text messages.

**Tests (`tests/transport.rs`):** `enroll(sim.addr()) == sim.pin()` and `sim.upgrades() == 0`;
`connect` with the right pin succeeds and `upgrades() == 1`; wrong pin →
`Error::PinMismatch` and `upgrades() == 0`; connecting to a closed port → `Error::Tls`;
connecting to a plain TCP listener that sends garbage → `Error::Tls`; `Pin` Display/FromStr
round trip, bad length and non-hex rejected (unit).

### Task 5: `Session` attach, mirror, detach

**Read:** protocol §8.1–8.3, §6.3–6.4, §16.2; spec rules list.

**Files:** create `src/session.rs`, `tests/attach.rs`; extend `src/sim.rs`.

**Consumes:** Tasks 1, 2, 4. **Produces:**

```rust
#[derive(Debug, Clone)]
pub struct Options { pub admission_timeout: Duration, pub command_timeout: Duration, pub ping_interval: Duration, pub ping_timeout: Duration }
impl Default for Options;      // 15 s, 15 s, 5 s, 15 s (measured values; tests shorten them)
pub struct Session;
impl Session {
    pub async fn attach(addr: SocketAddr, pin: Pin, user_id: &str) -> Result<Session, Error>;
    pub async fn attach_with(addr: SocketAddr, pin: Pin, user_id: &str, options: Options) -> Result<Session, Error>;
    pub fn joined(&self) -> bool;
    pub fn session_id(&self) -> &str;
    pub fn state(&self) -> tokio::sync::watch::Receiver<State>;
    pub async fn detach(self);     // sends a Close frame, waits up to 3 s for the task, then aborts it; state is Closed(..) on return
}
// sim additions
impl SimReceiver {
    pub fn broadcast(&self, message: serde_json::Value);   // send to every connected controller
    pub fn answer_admission(&self, answer: bool);          // false: stay silent on startSession
    pub fn closes(&self) -> usize;                         // Close frames received from controllers
    pub fn stop_reading(&self);                            // stop reading every controller socket (after the upgrade), for good
    pub fn send_close(&self);                              // Close frame to every controller; TCP stays open until the sim drops
}
```

One spawned task owns the socket: `select!` over incoming frames, an mpsc of outgoing
requests, and the ping timer. Incoming text → `protocol::parse` → `state::apply` →
`watch::Sender::send_modify`/`send_if_modified`. `user_id` must be non-empty ASCII
digits, and every `Options` duration nonzero with `Instant::now().checked_add(d)` defined,
else `Error::InvalidArgument` before any connection. `attach` returns once
`notifySessionStarted` arrives (snapshot keeps arriving into the watch). One admission
deadline (`admission_timeout`) is set before the `startSession` write and covers the write
and the wait; it is checked explicitly before each frame is processed, so ready frames
cannot carry admission past it. Expiry → `Error::AdmissionTimeout` (after a bounded close,
or dropping the socket if the write itself did not finish). During admission
`notifySessionError` → bounded close, `Error::SessionError`; a peer Close frame →
`Error::Closed` at once (its reply flushed, bounded), even if TCP stays open. After
admission `notifySessionError` changes nothing (§10.7).

Every socket write in the session task is bounded (a command's by its deadline, a ping's by
`ping_timeout`); one that does not finish closes as `Closed(Transport)`. A peer Close frame →
`Closed(Transport)` with tungstenite's queued reply flushed (bounded by 3 s). A drop guard
owned by the task publishes the terminal `Closed(..)` state and settles pending commands on
every exit path, including `detach`'s abort (`Closed(Detached)`); the watch sender lives
exactly as long as the task. `Session` has a hand-written
`Debug` that prints only `joined`. The sim answers `startSession` with
`notifySessionStarted` then its current snapshot (at first the configured one, in order;
every state notification sent to all controllers, by a command or `broadcast`, replaces
the earlier ones of its kind), and re-sends that snapshot to existing connections when
another controller joins (§16.5).

**Tests (`tests/attach.rs`):** attach to default sim: `joined()`, `session_id()`, and the
watch reaches a state with all four parts set; the sim received exactly one message
equal to the four-field `startSession`; `joined: false` config; each of the four §8.3
snapshot orders (active, alternate, IDLE-only, device-only) yields the expected
`State` with absent parts `None`; `broadcast` of a new player status updates the
watch; admission silence → `AdmissionTimeout` (options 200 ms); invalid user ids
(`""`, `"12a"`) → `InvalidArgument` and `sim.upgrades() == 0`; wrong pin →
`PinMismatch` and `sim.received()` is empty; `detach` → `sim.closes() == 1` and the
received log contains no `endSession`; two sessions on one sim both see a broadcast;
`format!("{session:?}")` contains neither user id nor session id. Review fixes: with a
jammed socket (`stop_reading` plus a 1 µs ping interval), dropping the `Session`, `detach`,
and a cancelled `detach` each end with `Closed(_)` and the task gone within a bound; a
`startSession` larger than the socket buffers → `AdmissionTimeout`; zero and `Duration::MAX`
for each `Options` field → `InvalidArgument` with nothing connected; `notifySessionError`
during admission → `SessionError` (not followed by a successful attach), after admission a
no-op; frames that arrive while the runtime is blocked past the deadline → `AdmissionTimeout`;
Close frame during admission → `Closed` promptly; after admission → `Closed(Transport)` and
`sim.closes() == 1`.

### Task 6: commands and outcomes

**Read:** protocol §7.2, §9.1–9.3 (completion algorithm), §10.6, §16.5.

**Files:** modify `src/session.rs`, `src/sim.rs`; create `tests/commands.rs`.

**Produces:**

```rust
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome { Confirmed, Acknowledged, Unconfirmed, Rejected(i64) }
impl Session {
    pub async fn play(&self) -> Result<Outcome, Error>;
    pub async fn pause(&self) -> Result<Outcome, Error>;
    pub async fn next(&self) -> Result<Outcome, Error>;
    pub async fn previous(&self) -> Result<Outcome, Error>;
    pub async fn seek(&self, position: Duration) -> Result<Outcome, Error>;
    pub async fn set_volume(&self, level: f32) -> Result<Outcome, Error>;   // outside 0.0..=1.0 or NaN → InvalidArgument, nothing sent
    pub async fn set_mute(&self, mute: bool) -> Result<Outcome, Error>;
}
// sim additions
#[derive(Debug, Clone)]
pub enum Fault { NoResult, LateResult(Duration), ResultCode(i64), NoState, ResultBeforeState, MalformedJson, UnknownCommand }
impl SimReceiver { pub fn fault(&self, fault: Fault); }    // applies to the next command only
```

Request ids come from one process-wide `static AtomicU64` starting at 1. The session
task keeps `pending: HashMap<u64, Pending>`; an entry is inserted before the frame is
written. Each pending entry has an optional target predicate over fresh
notifications received after registration:

| Command | Target (latched once seen) |
| --- | --- |
| play | player state == Playing |
| pause | player state == Paused |
| set_volume(l) | device level within 0.005 of l |
| set_mute(m) | device mute == m |
| seek / next / previous | none |

Settle rules: result code ≠ 0 → `Rejected(code)` immediately. Result 0 and target
seen (either order) → `Confirmed`. Result 0, no target defined → `Acknowledged`.
At `command_timeout`: result 0 but target not seen → `Acknowledged`; no result →
`Unconfirmed`. A result for an unknown id is ignored. Connection already closed →
`Err(Error::Closed)`. Connection closes while pending → `Ok(Unconfirmed)`.

Sim default command behavior (broadcast state to all, result only to requester):
pause → PAUSED, PAUSED, result; play → PLAYING, result, device status, PLAYING;
setVolume/setMute → device status with the new value, result; seek → player status
with `progress` = position, result; next/previous → media changed (new item id),
player status progress 0, result. Faults: `NoResult` sends state only;
`LateResult(d)` delays the result; `ResultCode(c)` sends only a result with code c;
`NoState` sends only result 0; `ResultBeforeState` swaps the order; `MalformedJson`
sends `{not json` before the normal reply; `UnknownCommand` sends
`{"command":"notifySomethingNew"}` before the normal reply.

**Tests (`tests/commands.rs`, command_timeout 300 ms):** each of the seven commands
against the default sim returns the outcome in the table (`Confirmed` or
`Acknowledged`) and the sim received the exact wire JSON (ids are > 0 and distinct);
`ResultBeforeState` still `Confirmed`; `ResultCode(1002)` → `Rejected(1002)`;
`NoState` on pause → `Acknowledged`; `NoResult` → `Unconfirmed` and the sim received
the command exactly once (no retry); `LateResult(600 ms)` → `Unconfirmed`, and the
late result does not affect the next command's outcome; `MalformedJson` and
`UnknownCommand` do not disturb `Confirmed`; a pause confirmed by state from another
controller's action before the result still `Confirmed` (latch); `set_volume(1.5)`
and `set_volume(f32::NAN)` → `InvalidArgument` with nothing received; two concurrent
commands on one session settle independently; the watch reflects the new state.

### Task 7: closure paths, coverage gate, docs

**Read:** protocol §6.3, §10.7, §14.2; spec coverage section.

**Files:** modify `src/session.rs`, `src/sim.rs`; create `tests/closure.rs`, `tests/live.rs`, `scripts/coverage`, `docs/live-test.md`, `README.md`.

**Produces:**

```rust
impl SimReceiver {
    pub fn ignore_pings(&self, ignore: bool);     // stop answering Ping frames
    pub fn drop_connections(&self);               // abort all sockets without a Close frame
    pub fn end_session(&self);                    // broadcast {"command":"notifySessionEnded"}
}
```

Behavior: ping every `ping_interval`; no pong for `ping_timeout` →
`Closed(PingTimeout)`. Socket error/EOF → `Closed(Transport)`. `notifySessionEnded` →
`Closed(SessionEnded)` and the socket is closed. In every closed case pending commands
settle `Unconfirmed`, later commands return `Err(Error::Closed)`, and the session
never reconnects (assert `sim.upgrades()` stays 1).

**Tests (`tests/closure.rs`, ping 50 ms / timeout 200 ms):** the three close reasons
via the watch; a command pending during each close → `Unconfirmed`; a command after
close → `Error::Closed`; no reconnect; `detach` after a remote close returns promptly.

`tests/live.rs`: one `#[ignore]` test reading `TIDALCON_LIVE_ADDR`, `TIDALCON_LIVE_PIN`,
`TIDALCON_LIVE_USER_ID`; attaches, prints `joined` and whether each state part is
known (never values), detaches. No commands. `docs/live-test.md` documents the
manual sequence from protocol §16.5 and states it needs the owner's go-ahead.

`scripts/coverage`: runs `cargo llvm-cov --all-features --json --summary-only` (via
run-limited) and a small Python check: 100% line coverage for `protocol.rs`,
`state.rs`, `session.rs`, `transport.rs`; ≥90% total; `discovery.rs` may miss only
lines inside `discover`. Exit nonzero otherwise. If `cargo llvm-cov` is missing,
install it with `run-limited env CARGO_BUILD_JOBS=4 cargo install cargo-llvm-cov -j 4`
(and `rustup component add llvm-tools-preview`). Add tests until the gate passes;
do not weaken the gate, and do not add `#[coverage(off)]`. Report any line that
cannot be covered and why.

`README.md`: what the crate is, the API example from the spec, scope and non-goals,
how to run tests and the coverage gate, exact dependency versions from `Cargo.lock`.

---

## Perigee spike (`/home/andyo/projects/worktrees/perigee/tidal-connect`, branch `spike/tidal-connect`)

Perigee's own `AGENTS.md` rules apply (no `cargo fmt`, secret-scan, error messages
without bodies/tokens). Gates for both tasks:

```
run-limited env CARGO_BUILD_JOBS=4 cargo clippy --workspace --all-targets -j 4 -- -D warnings
run-limited env CARGO_BUILD_JOBS=4 cargo test -p perigee-cli -j 4 -- --test-threads=4
run-limited env CARGO_BUILD_JOBS=4 cargo run -p xtask -j 4 -- secret-scan
```

(The orchestrator runs the full `cargo test --workspace` once at the end.)

### Task 8: `peri connect list` and `enroll`, pin store

**Files:** create `crates/perigee-cli/src/commands/connect.rs`, `crates/perigee-cli/src/commands/connect/pins.rs` (or `connect_pins.rs`, following the crate's existing layout); modify `crates/perigee-cli/src/lib.rs`, `commands/mod.rs`, `render.rs`, `crates/perigee-cli/Cargo.toml`, root `Cargo.toml` (`tidalcon = { path = "/home/andyo/projects/tidalcon/crates/tidalcon" }` in `[workspace.dependencies]`; dev-dependency with `features = ["sim"]`).

**Produces:**
- `PinStore`: `load(path) -> Result<PinStore, CliError>`, `get(&self, id) -> Option<Pin>`, `set(&mut self, id, pin)`, `save(&self, path)`; TOML map `id = "hex"`, file mode 0600, written atomically (temp file + rename), path `<config_dir>/connect-pins.toml`. A missing file loads as empty.
- `Cmd::Connect { action: ConnectAction }` with `List { #[arg(long, hide = true)] addr: Option<SocketAddr> }` and `Enroll { id: String, #[arg(long, hide = true)] addr: Option<SocketAddr> }`. With `--addr`, discovery is skipped and the receiver is `{id, addr}`.
- Follow the existing commands for how config dir, errors (`CliError`) and rendering are obtained; read two existing commands (`status.rs`, `settings.rs`) and their tests first and match them.

**Tests:** pin store round trip, 0600 mode, missing file, malformed file → error without echoing contents; `enroll --addr <sim>` stores `sim.pin()` and prints its fingerprint; `list` rendering of receivers with enrolled/not-enrolled marker (render function unit-tested with constructed `Receiver`s); clap parses each form.

### Task 9: `status`, `watch`, and control commands

**Files:** modify `commands/connect.rs`, `render.rs`, `lib.rs`; tests beside them or in `crates/perigee-cli/tests/` following the crate's convention.

**Produces:** `ConnectAction::{Status, Watch, Play, Pause, Next, Previous, Seek { seconds: u32 }, Volume { percent: u8 }, Mute { on: bool via value enum on|off }}`, each with `id` and hidden `--addr`.

- User id: the same way existing commands obtain the session (`require_session`-style hydration, then `SessionInfo.user_id`). Factor the Connect logic as `async fn run(action, user_id: &str, pins: &PinStore, out: &mut impl Write)` so tests pass a fake user id and never touch a real session.
- Unenrolled id → error: `receiver <id> is not enrolled; run "peri connect enroll <id>"`.
- `status`: attach, wait until a player status is known or 2 s, print `joined`, player state, position/duration, title/artists/album, volume/mute — each "unknown" when `None` — detach.
- `watch`: print a line on every state change until Ctrl-C or the connection closes; then print the close reason.
- controls: attach, send, print the outcome (`confirmed`, `acknowledged (no state confirmation)`, `unconfirmed (not retried)`, `rejected (code N)`), detach. `volume` range-checks 0–100 and sends `percent / 100`. Nonzero exit for `Unconfirmed`/`Rejected`.

**Tests (end-to-end against `tidalcon::sim::SimReceiver`):** every subcommand through
`run` with `--addr`: `status` output for the default sim and for a device-only
snapshot (unknowns); each control prints `confirmed`/`acknowledged` and the sim
received the expected command; `Fault::ResultCode(1002)` → `rejected (code 1002)` and
error exit; `Fault::NoResult` → `unconfirmed`; unenrolled id error with nothing
received by the sim; `volume 101` rejected by clap/validation; `watch` prints a line
after `sim.broadcast(...)` and exits with the reason after `sim.end_session()`; the
sim's received log never contains `endSession`.
