# `tidalcon` v0.3.0 — prepared queues and guarded commands: implementation plan

> **For agentic workers:** REQUIRED SUB-SKILL: use superpowers:subagent-driven-development
> (recommended) or superpowers:executing-plans to implement this plan task by task. Steps use
> checkbox (`- [ ]`) syntax for tracking. You implement exactly ONE task at a time, test-first.

**Goal:** let a consumer create a TIDAL queue without loading it, load it later, and send a
load, pause or seek only if the receiver is still where the consumer last saw it, with an error
that always means "the command was not sent to the receiver".

**Architecture:** the session's socket task stops registering a command the moment it arrives.
Every command becomes a `Job` that passes up to three gates before its write: a spacing wait
(loads only), a pong barrier (guarded commands and `pause`), and a final check of guard and
cancel flag against the mirror. The gates are pure methods on the task's state, given the time
they run at, so they are unit-tested without a socket. `play_track` and `play_tracks` are
rebuilt on the two new calls and keep their behaviour.

**Tech stack:** Rust 2024 (toolchain 1.96.0, pinned), tokio, tokio-tungstenite, wiremock (tests),
the crate's own `sim` receiver, cargo-llvm-cov.

**Source of the requirements:** Perigee's design `docs/design/connect-queue-edits.md`,
revision 6, §1.6, §1.7 and the `tidalcon` line of §8
(`/home/andyo/projects/worktrees/perigee/connect-gui`, branch `feat/connect-gui`). That design
is the consumer; this plan is only the library half. Nothing here has been built.

## Global constraints

- **Never run `cargo fmt`.** Compact hand style; match the file you are in.
  `cargo clippy --all-targets --all-features -- -D warnings` must be clean.
- **Every cargo command** runs as
  `/home/andyo/.local/bin/run-limited env CARGO_BUILD_JOBS=4 cargo <cmd> -j 4 ...`
  (tests: add `-- --test-threads=4`). No exceptions.
- **TDD with recorded failing runs.** Write the tests, run them, see them fail (a compile error
  for a missing item counts), commit them as `test: … (failing)`. Then implement and commit
  separately. A test that never failed does not count.
- **Loopback only.** No receiver, TIDAL service or lab contact. Never read
  `~/.local/share/tidalcon-poc` or `~/.config/perigee`.
- **No secrets or private identifiers** in code, tests, docs or commit messages. Test tokens are
  built at runtime (`format!("fake-token-{}", 4711)`); test user ids are `"12345"`.
- **`Debug` of the new types, and all error text, never show** a queue id, entry id, user id, session id, token or URL.
- **Nothing is retried or replayed.** `endSession` is never sent.
- **`scripts/coverage` must pass**: 100% of lines in `session.rs`, `cloud.rs`, `protocol.rs`,
  `state.rs`, `transport.rs`. The gate counts lines, not paths: a covered line does not show
  that each of its branches is tested. The tests named in each task are the requirement.
- **Protocol facts are measured.** This plan adds no wire message. A guarded load behind a pong
  has never been sent to a real receiver; the docs must say "simulator only".
- Commit after each step that says so, with a conventional message ending in the
  `Co-Authored-By` line of the agent doing the work. Do not push, tag or release: those need the
  owner's go-ahead.
- Do only your task. If something outside it is wrong, report it; do not fix it.

## What changes for a consumer

```rust
pub struct PreparedQueue { /* private */ }                 // queue_id(), entry_ids()
#[derive(Clone, PartialEq, Eq)] pub struct Guard { pub queue_id: String, pub item_id: Option<String> }
#[derive(Debug, Clone, Copy, PartialEq, Eq)] pub enum Guarded { Pause, Seek(Duration) }
#[derive(Debug, Clone, Default)] pub struct Cancel(/* Arc<AtomicBool> */);  // cancel(), is_cancelled(), From<Arc<AtomicBool>>

impl Session {
    pub async fn prepare_tracks(&self, account: &Account, tracks: &[Track]) -> Result<PreparedQueue, Error>;
    pub async fn load_prepared(&self, account: &Account, prepared: &PreparedQueue, start: Start,
                               guard: Option<&Guard>, cancel: &Cancel) -> Result<LoadReceipt, Error>;
    pub async fn send_if(&self, guard: &Guard, command: Guarded, cancel: &Cancel) -> Result<Outcome, Error>;
}
// Error gains GuardFailed, NoBarrier, Cancelled, and derives PartialEq + Eq.
// Options gains load_spacing: Duration (default zero).
```

**The contract of `load_prepared` and `send_if`:**

- `Err` means the command was definitely not handed to a write. (A barrier ping may have been
  written. It changes nothing on the receiver.)
- `Ok` means a write was begun and the command may have been sent. A failed or interrupted
  write is `Outcome::Unconfirmed`.
- Dropping the call's future before the write takes the command back, as the flag does. Nothing
  is learned that way, so a caller that wants to know cancels and awaits.

**Unchanged:** every released method keeps its signature and, with `load_spacing` zero, its
behaviour, including what dropping its future does (nothing). A released command that runs out
of time unwritten keeps the released answer, `Ok(Outcome::Unconfirmed)`: the plain `pause` on a
receiver that never echoes, and (new, only with `load_spacing` set) a `play_track` or
`play_tracks` whose load never got its turn.

**Source-breaking:** `Options` gains a public field, so a struct literal without
`..Options::default()` stops compiling. Perigee's two uses already spread the default.

## Decisions this plan makes beyond the design

The design gives "the smallest shape". These points it leaves open or this plan changes. A
reviewer should challenge them; the owner decides D1.

| # | Decision | Why |
|---|---|---|
| D1 | A command of the two new calls that runs out of time unwritten, for a reason other than a missing pong, returns `Error::Cancelled`: the session cancelled it. No fourth error. | The design names no result for a load that expires in a second spacing wait, or whose turn comes after its deadline because an earlier write stalled. It takes only two loads and a spacing longer than the timeout. `NoBarrier` would make Perigee latch "this receiver never echoes" wrongly; `GuardFailed` would spend its one guard retry; `Ok(Unconfirmed)` breaks the contract. With `Cancelled`, Perigee's §2.4 already does the right thing: the continuation is ignored and the stage fails at its own deadline. The caller's flag is not touched, so a flag still clear rules out the caller's own cancellation. (The first draft added an `Expired` error; the review of 2026-11-30 showed revision 6 has no transition for it.) |
| D2 | The reply channel carries `Result<Outcome, Error>`. No internal `NotWritten` type. | `Error` already has the three names; a second enum would only be mapped onto it. |
| D3 | `Error` derives `PartialEq` and `Eq`. | Every variant is a unit or holds an `Option<u16>`. Tests compare `Result<Outcome, Error>` directly. |
| D4 | `PreparedQueue` remembers the queue service URL it was created at; `load_prepared` sends that URL. | A queue prepared on one session and loaded on another must still name its own service. |
| D5 | `play_track` and `play_tracks` are rebuilt on the new path, but as released commands: no flag, no drop-cancellation, and `Ok(Unconfirmed)` if they run out of time unwritten. | One load path, and no released behaviour changes. Their two requests and wire message are identical; their tests pin them. |
| D6 | The cancel flag is read once, at the final check before the write. It does not end a wait early, and a failed guard, a missing echo or a close can decide the answer before it is read. | The design's "cancellation's last point". Nothing in the design needs the flag to wake the task: Perigee's `Closing` awaits its calls. |
| D7 | A command's deadline is fixed when the task picks it up: the end of its first spacing wait (or now) plus `command_timeout`. | The design's "runs from the first time its spacing wait ends", computed once. |
| D8 | `load_spacing` applies to every `loadCloudQueue`, whichever method sent it, and counts from the latest load write **begun**, whatever its answer. | The design spaces "load write attempts". |
| D9 | A guarded load sent back to wait for spacing gets a **new** ping when the wait ends, and its guard is read behind that pong. Its deadline is unchanged. | The design's "the guard checked again after the delay"; an old pong says nothing about reports sent during the wait. |
| D10 | At the release the checks run in the design's order: spacing, guard, cancel. A command that fails both guard and flag reports `GuardFailed`. | Design §1.7, step 4, and its worked case. |
| D11 | A call of the two new methods whose future was dropped is treated as cancelled at the release. | Design §1.7: "Dropping the future cancels too". Read from the reply channel being closed; the caller's flag, which other calls may share, is not set. |
| D12 | When the connection closes, a job of the two new calls that was never written returns `Closed`, overdue or not. | A pong read in time, then a stalled write that fails, would otherwise report `NoBarrier` for the jobs behind it, and Perigee acts on `NoBarrier`. |
| D13 | `Cancel` implements `From<Arc<AtomicBool>>`. | Perigee's port has its own std-only `RemoteCancel`. Its adapter must hand `tidalcon` the same flag, not a copy of its value at dispatch. |
| D15 | A job carries its command already serialised (`frame: String`), built in the caller's task. | Nothing then stands between the last check (deadline, spacing, guard, flag) and the write: a large load cannot cross its deadline, or eat into the next load's spacing, while the socket task builds JSON. |
| D14 | When a pong is read, and when a keepalive ping is about to be built, held jobs already overdue are expired first, at that one reading of the clock. | So the released rule "the echo of an expired job's ping releases nothing" does not depend on whether the timer or the socket was polled first, and a keepalive never carries an expired job's payload. |

Not done, deliberately: a load picked up while an older load waits for spacing may be written
first if the slot opens at that instant; the session does not queue loads strictly in order.
A caller that drops or cancels in the instant between the last check and the write is too
late; every command is serialised by its caller beforehand (D15), so that instant holds no work.

## File map (`/home/andyo/projects/worktrees/tidalcon/v0.3.0`, branch `feat/v0.3.0`)

```
Cargo.toml                          workspace version 0.2.1 -> 0.3.0 (Task 5)
crates/tidalcon/Cargo.toml          new [[test]] "guarded" (Task 2)
crates/tidalcon/src/lib.rs          Error variants + derive; re-exports; front-page docs
crates/tidalcon/src/session.rs      the new types, Job, the gates, the three methods
crates/tidalcon/tests/guarded.rs    new: end-to-end tests of the three methods and spacing
docs/spec.md                        addendum "prepared queues and guarded commands, v0.3.0"
docs/guide.md, README.md            user docs; README pin line
```

`session.rs` grows from 1141 lines to roughly 1500. It stays one file: the gates share the
task's state with everything else in it, and a split is not part of this change.

## Background an implementer needs

Read `crates/tidalcon/src/session.rs` whole first. The parts this plan changes:

- **`Request::Command { id, command, targets, barrier, reply }`** is what a method hands the
  task. `barrier: true` (only `pause` today) means: write a Ping carrying 8 random bytes, put
  the command in `held`, and register and write it only when a Pong with those bytes arrives.
- **`Held`** and **`expire`**: `expire` settles a *prefix* of `held`, because deadlines rise in
  queue order today. Task 4 breaks that ordering; Task 2 already removes the assumption.
- **`Tracker`/`Pending`**: commands that were written and await a result. Untouched except for
  the type of `reply`.
- **`Ending`**: owns the watch sender, the tracker and `held`; its `end` settles everything
  when the task stops, including from `Drop`.
- **The simulator** (`src/sim.rs`) already has every hook needed: `ignore_pings`, `hold_pings`,
  `held_pings`, `release_ping(index)`, `before_pong(report)`, `broadcast`, `drop_connections`,
  `received`. Its default snapshot is queue `sim-queue-1`, item `sim-item-1`, paused. A
  `loadCloudQueue` makes it report the new queue, the entry, `BUFFERING`, `PLAYING`, then the
  result. **No simulator change is planned.**

---

### Task 1: the public types

**Files:**
- Modify: `crates/tidalcon/src/session.rs` (types after `LoadReceipt`, `Options`, tests module)
- Modify: `crates/tidalcon/src/lib.rs` (`Error`, re-exports)

**Interfaces:**
- Consumes: nothing.
- Produces: `Cancel` (`cancel()`, `is_cancelled()`, `From<Arc<AtomicBool>>`),
  `Guard { queue_id, item_id }` with the crate-private `Guard::holds(&self, &State) -> bool`,
  `Guarded`, `PreparedQueue { queue_url, queue_id, entry_ids, tracks }` (private fields;
  `queue_id()`, `entry_ids()`), `Error::{GuardFailed, NoBarrier, Cancelled}`,
  `Error: PartialEq + Eq`.

- [ ] **Step 1: Write the failing test**

Append inside `mod tests` in `crates/tidalcon/src/session.rs`:

```rust
    fn media(item: &str) -> Incoming { Incoming::Media(crate::Media { item_id: item.into(), media_id: "42".into(), title: None, artists: vec![], album: None, duration_ms: None, image_url: None }) }
    fn queue(id: &str) -> Incoming { Incoming::Queue(crate::QueueRef { queue_id: id.into(), repeat_mode: "OFF".into(), shuffled: false }) }

    #[test]
    fn the_new_types_hide_ids_and_clones_share_the_cancel_flag() {
        let cancel = Cancel::default();
        let shared = cancel.clone();
        assert!(!shared.is_cancelled());
        cancel.cancel();
        assert!(shared.is_cancelled(), "clones share one flag");
        // A flag the caller already owns: the same one, not a copy of its value.
        let theirs = Arc::new(AtomicBool::new(false));
        let wrapped = Cancel::from(theirs.clone());
        theirs.store(true, Ordering::SeqCst);
        assert!(wrapped.is_cancelled());
        let guard = Guard { queue_id: "q-secret".into(), item_id: Some("e-secret".into()) };
        let prepared = PreparedQueue { queue_url: "http://127.0.0.1:1/v1/queues".into(), queue_id: "q-secret".into(), entry_ids: vec!["e-secret".into()], tracks: vec![] };
        assert_eq!((prepared.queue_id(), prepared.entry_ids()), ("q-secret", &["e-secret".to_owned()][..]));
        for shown in [format!("{guard:?}"), format!("{prepared:?}")] { assert!(!shown.contains("secret") && !shown.contains("127.0.0.1"), "{shown}"); }
        for e in [Error::GuardFailed, Error::NoBarrier, Error::Cancelled] { assert!(!e.to_string().is_empty() && e != Error::Closed); }
        assert_eq!(Err::<Outcome, _>(Error::Cancelled), Err(Error::Cancelled), "errors compare");
    }

    /// The guard compares with the mirror: the queue always, the entry when it names one.
    #[test]
    fn a_guard_holds_only_for_the_queue_and_entry_the_mirror_shows() {
        let guard = |queue: &str, item: Option<&str>| Guard { queue_id: queue.into(), item_id: item.map(Into::into) };
        let mut state = State::new();
        assert!(!guard("q", None).holds(&state), "no queue reported: nothing to compare with");
        apply(&mut state, &queue("q"));
        assert!(guard("q", None).holds(&state));
        assert!(!guard("other", None).holds(&state));
        assert!(!guard("q", Some("e-1")).holds(&state), "no entry reported");
        apply(&mut state, &media("e-1"));
        assert!(guard("q", Some("e-1")).holds(&state));
        assert!(!guard("q", Some("e-2")).holds(&state));
        assert!(!guard("other", Some("e-1")).holds(&state));
    }
```

The existing test `a_start_needs_the_entry_then_playing_in_the_same_queue` defines closures
named `media` and `queue` with the same bodies. Leave them: a local closure shadows the module
function, and removing them is not this task.

- [ ] **Step 2: Run it and see it fail**

Run: `/home/andyo/.local/bin/run-limited env CARGO_BUILD_JOBS=4 cargo test -j 4 --all-features --lib session -- --test-threads=4`
Expected: does not compile; `cannot find type Cancel`, `Guard`, `PreparedQueue` and
`no variant named GuardFailed`.

- [ ] **Step 3: Commit the failing test**

```bash
git add crates/tidalcon/src/session.rs
git commit -m "test: the v0.3.0 public types (failing)"
```

- [ ] **Step 4: Add the errors**

In `crates/tidalcon/src/lib.rs`, change the derive line of `Error` and add three variants after
`Cloud`:

```rust
#[derive(Debug, PartialEq, Eq, thiserror::Error)] #[non_exhaustive]
```

```rust
    /// The receiver was not where a guarded command expected: its queue, or its current entry,
    /// was not the one named in the [`Guard`], or it had reported no queue at all. Nothing was
    /// sent.
    #[error("the receiver was not where the command expected")] GuardFailed,
    /// The receiver did not echo the ping a guarded command waits behind, within
    /// [`Options::command_timeout`]. The command was not sent. A receiver that never echoes can never
    /// take a guarded command.
    #[error("the receiver did not answer the ordering check")] NoBarrier,
    /// The command was taken back before it was written: its [`Cancel`] flag was set when its
    /// turn came, or the session gave it up because its time ran out first (waiting for
    /// [`Options::load_spacing`], or behind a stalled write). A flag still clear rules out the
    /// first. The command was not sent.
    #[error("the command was cancelled")] Cancelled,
```

Add three rows to the table in `Error`'s doc comment, after the `Cloud` row:

```rust
/// | `GuardFailed` | [`Session::load_prepared`], [`Session::send_if`] | the receiver's latest report did not satisfy the guard; the command was not sent |
/// | `NoBarrier` | [`Session::load_prepared`], [`Session::send_if`] | the receiver did not echo the ping; the command was not sent |
/// | `Cancelled` | [`Session::load_prepared`], [`Session::send_if`] | the [`Cancel`] flag was set, or time ran out before the write; the command was not sent |
```

Change the re-export line:

```rust
pub use session::{Cancel, Guard, Guarded, LoadReceipt, Options, Outcome, PreparedQueue, Session, Start};
```

The doc links to `Session::send_if` (Task 2), `Session::load_prepared` (Task 3) and
`Options::load_spacing` (Task 4) do not resolve until those tasks. `cargo doc` with warnings denied is run only in Task 5; do not run it now.

- [ ] **Step 5: Add the types**

In `crates/tidalcon/src/session.rs`, add to the imports `use std::sync::Arc;` and
`AtomicBool` (`use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};`). Insert after the
`impl fmt::Debug for LoadReceipt` block:

```rust
/// A queue created at TIDAL's queue service and checked, but not loaded: what
/// [`Session::prepare_tracks`] returns and [`Session::load_prepared`] takes.
///
/// It cannot be changed, so its entries can never be separated from the tracks they were
/// created for. It may be loaded more than once and on another session. The ids are private to
/// the account: `Debug` output shows only how many entries there are.
pub struct PreparedQueue { queue_url: String, queue_id: String, entry_ids: Vec<String>, tracks: Vec<Track> }

impl PreparedQueue {
    /// The queue at the queue service. The receiver reports it in
    /// [`QueueRef::queue_id`](crate::QueueRef::queue_id) while it plays this queue.
    pub fn queue_id(&self) -> &str { &self.queue_id }
    /// One entry id per track given to [`Session::prepare_tracks`], in the same order.
    pub fn entry_ids(&self) -> &[String] { &self.entry_ids }
}

impl fmt::Debug for PreparedQueue {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result { f.debug_struct("PreparedQueue").field("entries", &self.entry_ids.len()).finish_non_exhaustive() }
}

/// Where the receiver must still be for a guarded command to be sent.
///
/// The session compares it with its mirror of the receiver's reports immediately before the
/// write, after everything the receiver had sent up to a fresh pong has been read. The queue
/// must be the one named. If `item_id` is set, the current entry must be that one too.
///
/// This is a check of what the receiver has **reported**, in order. It is not atomic: the
/// receiver has no compare-and-load, so it can still move between the check and the moment it
/// acts on the command. How wide that gap is has not been measured.
///
/// `Debug` output shows only whether an entry is named.
///
/// # Examples
///
/// ```
/// let guard = tidalcon::Guard { queue_id: "the queue I loaded".into(), item_id: None };
/// assert!(!format!("{guard:?}").contains("the queue"));
/// ```
#[derive(Clone, PartialEq, Eq)]
pub struct Guard {
    /// The queue the receiver must be reporting, as in [`QueueRef::queue_id`](crate::QueueRef::queue_id).
    pub queue_id: String,
    /// The entry that must be current, as in [`Media::item_id`](crate::Media::item_id). `None`:
    /// any entry of that queue.
    pub item_id: Option<String>,
}

impl Guard {
    /// Whether `state` shows this guard's queue and, if it names one, its entry.
    fn holds(&self, state: &State) -> bool {
        state.queue.as_ref().is_some_and(|q| q.queue_id == self.queue_id) && self.item_id.as_ref().is_none_or(|item| state.media.as_ref().is_some_and(|m| m.item_id == *item))
    }
}

impl fmt::Debug for Guard {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result { f.debug_struct("Guard").field("entry", &self.item_id.is_some()).finish_non_exhaustive() }
}

/// The commands [`Session::send_if`] can send.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Guarded {
    /// As [`Session::pause`].
    Pause,
    /// As [`Session::seek`], to this position in the current track.
    Seek(Duration),
}

/// A flag that takes a command back while it has not been written.
///
/// Clones share one flag. The session reads it once, at the last moment before the write: a
/// command cancelled before then returns [`Error::Cancelled`] and nothing is sent. Setting it
/// later does nothing, and setting it does not end a wait early: the call returns when its
/// turn to be written comes, or at its deadline. If something else stops the command first (a
/// failed guard, a missing echo, a closed connection), that is the answer.
///
/// An application that already has a flag of its own can share it: `Cancel::from(flag)`.
///
/// # Examples
///
/// ```
/// let cancel = tidalcon::Cancel::default();
/// let held_elsewhere = cancel.clone();
/// cancel.cancel();
/// assert!(held_elsewhere.is_cancelled());
/// ```
#[derive(Debug, Clone, Default)]
pub struct Cancel(Arc<AtomicBool>);

impl Cancel {
    /// Sets the flag, for every clone. It cannot be cleared.
    pub fn cancel(&self) { self.0.store(true, Ordering::SeqCst); }
    /// Whether the flag has been set.
    pub fn is_cancelled(&self) -> bool { self.0.load(Ordering::SeqCst) }
}

impl From<Arc<AtomicBool>> for Cancel {
    /// Shares `flag`: storing `true` in it cancels, exactly as [`Cancel::cancel`] does.
    fn from(flag: Arc<AtomicBool>) -> Cancel { Cancel(flag) }
}
```

Two items are unused until later tasks. Put `#[cfg_attr(not(test), expect(dead_code))]` on
`fn holds` (the tests call it; Task 2 removes the attribute) and a plain `#[expect(dead_code)]`
on the `PreparedQueue` struct (nothing reads `queue_url` or `tracks` yet, tests included; Task 3
removes it). An `expect` that no longer fires is itself an error under `-D warnings`, so neither
can be forgotten.

- [ ] **Step 6: Run the tests**

Run: `/home/andyo/.local/bin/run-limited env CARGO_BUILD_JOBS=4 cargo test -j 4 --all-features -- --test-threads=4`
Expected: PASS, every existing test included.

Run: `/home/andyo/.local/bin/run-limited env CARGO_BUILD_JOBS=4 cargo clippy -j 4 --all-targets --all-features -- -D warnings`
Expected: clean.

- [ ] **Step 7: Commit**

```bash
git add crates/tidalcon/src
git commit -m "feat: Guard, Guarded, Cancel, PreparedQueue and three errors"
```

---

### Task 2: the gate before the write, and `send_if`

The socket task learns to refuse a command at the last moment and to say why.

**Files:**
- Modify: `crates/tidalcon/src/session.rs`
- Create: `crates/tidalcon/tests/guarded.rs`
- Modify: `crates/tidalcon/Cargo.toml` (one `[[test]]` entry)

**Interfaces:**
- Consumes: Task 1's `Guard`, `Guard::holds`, `Guarded`, `Cancel`, the three errors.
- Produces:
  - `type Reply = oneshot::Sender<Result<Outcome, Error>>`
  - `struct Job { id: u64, frame: String, targets: Vec<Target>, barrier: bool, guard: Option<Guard>, cancel: Option<Cancel>, deadline: Instant, reply: Reply }` with `Job::lapse(self, why: Error)`
  - `enum Request { Detach, Command(Box<Job>) }`
  - `struct Ending { state, pending: Tracker, held: Vec<([u8; 8], Job)> }` with
    `admit(&mut self, job: Job, now: Instant) -> Option<(Message, Instant)>`,
    `release(&mut self, job: Job, now: Instant) -> Option<(Message, Instant)>`,
    `next_wake(&self) -> Option<Instant>`, `expire(&mut self, now: Instant)`
  - `Session::command(&self, make, targets, barrier: bool, guard: Option<Guard>, cancel: Option<Cancel>) -> Result<Outcome, Error>`
  - `pub async fn Session::send_if(&self, guard: &Guard, command: Guarded, cancel: &Cancel) -> Result<Outcome, Error>`

**The rule for a job that is never written**, used everywhere below:

| The job | never written because | Its caller gets |
|---|---|---|
| has `cancel: Some(_)` (it came from `send_if` or `load_prepared`) | no matching pong by its deadline | `Err(NoBarrier)` |
| | its time ran out otherwise | `Err(Cancelled)` |
| | its guard failed | `Err(GuardFailed)` |
| | its flag was set, or its caller dropped the call | `Err(Cancelled)` |
| | the connection closed | `Err(Closed)` |
| has `cancel: None` (a released command) | its time ran out, pong or not | `Ok(Outcome::Unconfirmed)`, as released |
| | the connection closed, and it was overdue | `Ok(Outcome::Unconfirmed)`, as released |
| | the connection closed, and it was not | `Err(Closed)`, as released |

- [ ] **Step 1: Write the failing unit tests**

Append inside `mod tests` in `crates/tidalcon/src/session.rs`:

```rust
    fn ending() -> Ending { Ending { state: watch::channel(State::new()).0, pending: Tracker::default(), held: vec![] } }

    /// A job with no targets, and its reply.
    fn job(id: u64, command: Command, barrier: bool, guard: Option<Guard>, cancel: Option<Cancel>, deadline: Instant) -> (Job, oneshot::Receiver<Result<Outcome, Error>>) {
        let (reply, rx) = oneshot::channel();
        (Job { id, frame: command.to_json(), targets: vec![], barrier, guard, cancel, deadline, reply }, rx)
    }

    fn pause(id: u64) -> Command { Command::Pause { request_id: id } }
    /// Unanswered and still owned by the task: neither settled nor dropped.
    fn waiting(rx: &mut oneshot::Receiver<Result<Outcome, Error>>) -> bool { matches!(rx.try_recv(), Err(oneshot::error::TryRecvError::Empty)) }

    /// The last check before the write: guard, then cancel flag. A refusal registers nothing.
    #[test]
    fn the_release_refuses_a_failed_guard_or_a_set_flag_and_registers_nothing() {
        let t0 = Instant::now();
        let mut e = ending();
        let guard = |queue: &str| Some(Guard { queue_id: queue.into(), item_id: None });
        let (j, mut rx) = job(1, pause(1), true, guard("q"), Some(Cancel::default()), t0 + D);
        assert!(e.release(j, t0).is_none());
        assert_eq!(rx.try_recv(), Ok(Err(Error::GuardFailed)), "no queue in the mirror");
        e.state.send_modify(|s| { apply(s, &queue("q")); });
        let (j, mut rx) = job(2, pause(2), true, guard("other"), Some(Cancel::default()), t0 + D);
        assert!(e.release(j, t0).is_none());
        assert_eq!(rx.try_recv(), Ok(Err(Error::GuardFailed)));
        let set = Cancel::default();
        set.cancel();
        let (j, mut rx) = job(3, pause(3), true, guard("q"), Some(set.clone()), t0 + D);
        assert!(e.release(j, t0).is_none());
        assert_eq!(rx.try_recv(), Ok(Err(Error::Cancelled)));
        let (j, mut rx) = job(4, pause(4), true, guard("other"), Some(set), t0 + D);
        assert!(e.release(j, t0).is_none());
        assert_eq!(rx.try_recv(), Ok(Err(Error::GuardFailed)), "the guard is read first");
        // The flag set after the job's pong was matched and before the write: read at the release.
        let late = Cancel::default();
        let (j, mut rx) = job(5, pause(5), true, guard("q"), Some(late.clone()), t0 + D);
        assert!(matches!(e.admit(j, t0), Some((Message::Ping(_), _))));
        assert!(waiting(&mut rx));
        let (_, j) = e.held.remove(0); // its pong has been matched
        late.cancel();
        assert!(e.release(j, t0).is_none());
        assert_eq!(rx.try_recv(), Ok(Err(Error::Cancelled)));
        // A new call whose caller has gone is not written either.
        let (j, rx) = job(6, pause(6), true, guard("q"), Some(Cancel::default()), t0 + D);
        drop(rx);
        assert!(e.release(j, t0).is_none());
        assert_eq!(e.pending.next_deadline(), None, "nothing was registered by any of these");
        // The guard holds and the flag is clear: registered, and the frame to write comes back.
        let (j, mut rx) = job(7, pause(7), true, guard("q"), Some(Cancel::default()), t0 + D);
        assert!(matches!(e.release(j, t0), Some((Message::Text(_), deadline)) if deadline == t0 + D));
        assert_eq!(e.pending.next_deadline(), Some(t0 + D));
        assert!(waiting(&mut rx), "written, not settled");
        // A released command is not taken back by a dropped future.
        let (j, rx) = job(8, pause(8), true, None, None, t0 + D);
        drop(rx);
        assert!(e.release(j, t0).is_some());
    }

    /// A barrier job is held behind a ping; any other is released at once.
    #[test]
    fn admission_holds_a_barrier_job_behind_a_ping() {
        let t0 = Instant::now();
        let mut e = ending();
        let (j, _rx) = job(1, pause(1), true, None, None, t0 + D);
        let Some((Message::Ping(payload), deadline)) = e.admit(j, t0) else { panic!("a ping") };
        assert_eq!((e.held.len(), &e.held[0].0[..], deadline), (1, &payload[..], t0 + D));
        assert_eq!(e.pending.next_deadline(), None, "not registered while held");
        let (j, _rx) = job(2, Command::Play { request_id: 2 }, false, None, None, t0 + D);
        assert!(matches!(e.admit(j, t0), Some((Message::Text(_), _))));
        assert_eq!((e.held.len(), e.pending.next_deadline()), (1, Some(t0 + D)));
    }

    /// Out of time before the write: an error for a call that promises one, `Unconfirmed` for a
    /// released command. No ping is begun for a job already out of time. Held jobs expire in
    /// any order, not as a prefix.
    #[test]
    fn a_job_out_of_time_before_its_write_lapses() {
        let (t0, s) = (Instant::now(), Duration::from_secs);
        let mut e = ending();
        let (j, mut rx) = job(1, pause(1), true, None, Some(Cancel::default()), t0 + D);
        assert!(e.release(j, t0 + D).is_none());
        assert_eq!(rx.try_recv(), Ok(Err(Error::Cancelled)), "released at its deadline: never written late");
        let (j, mut rx) = job(2, pause(2), true, None, None, t0 + D);
        assert!(e.release(j, t0 + D).is_none());
        assert_eq!(rx.try_recv(), Ok(Ok(Outcome::Unconfirmed)), "the plain pause keeps its released answer");
        let (j, mut rx) = job(3, pause(3), true, None, Some(Cancel::default()), t0 + D);
        assert!(e.admit(j, t0 + D).is_none(), "no ping for a job already out of time");
        assert_eq!((rx.try_recv(), e.held.len()), (Ok(Err(Error::Cancelled)), 0));
        // Held: a later deadline in front of an earlier one.
        let (later, mut later_rx) = job(4, pause(4), true, None, None, t0 + s(28));
        let (earlier, mut earlier_rx) = job(5, pause(5), true, None, Some(Cancel::default()), t0 + s(25));
        let (plain, mut plain_rx) = job(6, pause(6), true, None, None, t0 + s(25));
        for j in [later, earlier, plain] { assert!(e.admit(j, t0).is_some()); }
        assert_eq!(e.next_wake(), Some(t0 + s(25)), "the earliest deadline, wherever it is held");
        e.expire(t0 + s(25));
        assert_eq!(earlier_rx.try_recv(), Ok(Err(Error::NoBarrier)));
        assert_eq!(plain_rx.try_recv(), Ok(Ok(Outcome::Unconfirmed)));
        assert!(waiting(&mut later_rx), "three seconds left");
        assert_eq!(e.held.iter().map(|(_, j)| j.id).collect::<Vec<_>>(), [4]);
    }

    /// At the close, a job that was never written: `Closed` for a new call, overdue or not (its
    /// pong may have been read); for a released command `Unconfirmed` if overdue, else `Closed`.
    #[test]
    fn the_close_answers_the_jobs_never_written() {
        let t0 = Instant::now();
        let mut e = ending();
        let (overdue_new, mut a) = job(1, pause(1), true, None, Some(Cancel::default()), t0);
        let (overdue_plain, mut b) = job(2, pause(2), true, None, None, t0);
        let (live, mut c) = job(3, pause(3), true, None, Some(Cancel::default()), t0 + D);
        for j in [overdue_new, overdue_plain, live] { e.held.push((fresh(), j)); }
        e.end(CloseReason::Transport);
        assert_eq!(a.try_recv(), Ok(Err(Error::Closed)));
        assert_eq!(b.try_recv(), Ok(Ok(Outcome::Unconfirmed)));
        assert!(matches!(c.try_recv(), Err(oneshot::error::TryRecvError::Closed)), "dropped: its caller returns Closed");
        assert!(e.held.is_empty());
    }
```

- [ ] **Step 2: Write the failing end-to-end tests**

Add to `crates/tidalcon/Cargo.toml`, after the `play_tracks` entry:

```toml
[[test]]
name = "guarded"
path = "tests/guarded.rs"
required-features = ["sim"]
```

Create `crates/tidalcon/tests/guarded.rs`:

```rust
//! `prepare_tracks`, and the two calls whose error means the command was not sent to the
//! receiver (`send_if`, `load_prepared`), against the simulator on loopback (every wait bounded by 5 s).

use serde_json::{Value, json};
use std::future::Future;
use std::time::{Duration, Instant};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use tidalcon::sim::{Fault, SimConfig, SimReceiver};
use tidalcon::{Cancel, Error, Guard, Guarded, Options, Outcome, Session, State};

const USER: &str = "12345";
const WAIT: Duration = Duration::from_secs(5);
const TIMEOUT: Duration = Duration::from_millis(300);

async fn bounded<T>(f: impl Future<Output = T>) -> T { tokio::time::timeout(WAIT, f).await.expect("settled within 5 s") }
async fn until(done: impl Fn() -> bool) { bounded(async { while !done() { tokio::time::sleep(Duration::from_millis(2)).await } }).await }

async fn wait_for(session: &Session, done: impl Fn(&State) -> bool) -> State {
    let mut rx = session.state();
    let reached = tokio::time::timeout(WAIT, rx.wait_for(|s| done(s))).await.ok().and_then(|r| r.ok()).map(|s| s.clone());
    reached.unwrap_or_else(|| panic!("state not reached within 5 s; last: {:?}", *rx.borrow()))
}

/// Attaches and waits for the whole default snapshot, so the mirror is the guard's `here`.
async fn attach(sim: &SimReceiver, options: Options) -> Session {
    let session = Session::attach_with(sim.addr(), sim.pin(), USER, options).await.unwrap();
    wait_for(&session, |s| s.player.is_some() && s.media.is_some() && s.queue.is_some() && s.device.is_some()).await;
    session
}

fn quick() -> Options { Options { command_timeout: TIMEOUT, ..Options::default() } }

async fn setup() -> (SimReceiver, Session) {
    let sim = SimReceiver::start(SimConfig::default()).await;
    let session = attach(&sim, quick()).await;
    (sim, session)
}

/// Everything the sim received except `startSession`, and just the command names.
fn commands(sim: &SimReceiver) -> Vec<Value> { sim.received().into_iter().filter(|m| m["command"] != "startSession").collect() }
fn names(sim: &SimReceiver) -> Vec<String> { commands(sim).iter().map(|m| m["command"].as_str().unwrap().to_owned()).collect() }

/// Where the simulator's default snapshot is.
fn here() -> Guard { Guard { queue_id: "sim-queue-1".into(), item_id: Some("sim-item-1".into()) } }
fn queue(id: &str) -> Value { json!({"command": "notifyQueueChanged", "queueInfo": {"maxAfterSize": 10, "maxBeforeSize": 10, "queueId": id, "repeatMode": "OFF", "shuffled": false}}) }

#[tokio::test]
async fn a_guarded_pause_and_seek_are_sent_while_the_guard_holds() {
    let (sim, s) = setup().await;
    let cancel = Cancel::default();
    assert_eq!(bounded(s.send_if(&here(), Guarded::Seek(Duration::from_secs(5)), &cancel)).await, Ok(Outcome::Acknowledged));
    assert_eq!(bounded(s.send_if(&here(), Guarded::Pause, &cancel)).await, Ok(Outcome::Confirmed));
    assert_eq!(bounded(s.send_if(&Guard { item_id: None, ..here() }, Guarded::Pause, &cancel)).await, Ok(Outcome::Confirmed), "the queue alone");
    assert_eq!(names(&sim), ["seek", "pause", "pause"]);
    assert_eq!(commands(&sim)[0]["position"], 5000);
    assert!(matches!(bounded(s.send_if(&here(), Guarded::Seek(Duration::MAX), &cancel)).await, Err(Error::InvalidArgument)));
    assert_eq!(commands(&sim).len(), 3);
}

#[tokio::test]
async fn a_guard_that_does_not_hold_submits_nothing() {
    let (sim, s) = setup().await;
    let cancel = Cancel::default();
    for guard in [Guard { queue_id: "another".into(), item_id: None }, Guard { item_id: Some("another".into()), ..here() }] {
        assert_eq!(bounded(s.send_if(&guard, Guarded::Pause, &cancel)).await, Err(Error::GuardFailed));
        assert_eq!(bounded(s.send_if(&guard, Guarded::Seek(Duration::ZERO), &cancel)).await, Err(Error::GuardFailed));
    }
    // A receiver that has reported no queue: there is nothing to compare with.
    let silent = SimReceiver::start(SimConfig { snapshot: vec![], ..SimConfig::default() }).await;
    let other = Session::attach_with(silent.addr(), silent.pin(), USER, quick()).await.unwrap();
    assert_eq!(bounded(other.send_if(&here(), Guarded::Pause, &cancel)).await, Err(Error::GuardFailed));
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(commands(&sim).is_empty() && commands(&silent).is_empty(), "nothing was written");
}

/// The guard is read behind the pong: a takeover the receiver reported before it read the ping
/// is in the mirror by then, though it was not when the call was made.
#[tokio::test]
async fn a_takeover_reported_before_the_pong_fails_the_guard() {
    let (sim, s) = setup().await;
    sim.before_pong(queue("theirs"));
    assert_eq!(bounded(s.send_if(&here(), Guarded::Pause, &Cancel::default())).await, Err(Error::GuardFailed));
    assert_eq!(s.state().borrow().queue.as_ref().unwrap().queue_id, "theirs");
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(commands(&sim).is_empty());
}

#[tokio::test]
async fn no_echo_is_no_barrier_and_submits_nothing() {
    let (sim, s) = setup().await;
    sim.ignore_pings(true);
    let started = Instant::now();
    assert_eq!(bounded(s.send_if(&here(), Guarded::Pause, &Cancel::default())).await, Err(Error::NoBarrier));
    assert!(started.elapsed() >= TIMEOUT, "it waited out the command timeout");
    assert_eq!(bounded(s.pause()).await, Ok(Outcome::Unconfirmed), "the plain pause keeps its released answer");
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(commands(&sim).is_empty());
}

#[tokio::test]
async fn a_cancelled_command_submits_nothing_and_a_written_one_is_not_taken_back() {
    let (sim, s) = setup().await;
    let (guard, set) = (here(), Cancel::default());
    set.cancel();
    assert_eq!(bounded(s.send_if(&guard, Guarded::Pause, &set)).await, Err(Error::Cancelled));
    // Cancelled while it waits for its pong, through a flag the caller owns: decided when the pong arrives.
    sim.hold_pings(true);
    let flag = Arc::new(AtomicBool::new(false));
    let cancel = Cancel::from(flag.clone());
    let late = async { until(|| sim.held_pings() == 1).await; flag.store(true, Ordering::SeqCst); sim.release_ping(0); };
    let (outcome, ()) = bounded(async { tokio::join!(s.send_if(&guard, Guarded::Seek(Duration::ZERO), &cancel), late) }).await;
    assert_eq!(outcome, Err(Error::Cancelled));
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(commands(&sim).is_empty());
    // Cancelled after the write: too late. The answer is the outcome.
    sim.hold_pings(false);
    sim.fault(Fault::HeldResult);
    let cancel = Cancel::default();
    let after = async { until(|| commands(&sim).len() == 1).await; cancel.cancel(); sim.release(); };
    let (outcome, ()) = bounded(async { tokio::join!(s.send_if(&guard, Guarded::Seek(Duration::ZERO), &cancel), after) }).await;
    assert_eq!(outcome, Ok(Outcome::Acknowledged));
}

/// Dropping the future of a `send_if` before its write takes the command back. Dropping a
/// released command's future does not.
#[tokio::test]
async fn a_dropped_call_is_not_written_and_a_dropped_pause_still_is() {
    let (sim, s) = setup().await;
    let (guard, cancel) = (here(), Cancel::default());
    sim.hold_pings(true);
    tokio::select! { r = s.send_if(&guard, Guarded::Pause, &cancel) => panic!("settled while held: {r:?}"), () = until(|| sim.held_pings() == 1) => {} }
    sim.release_ping(0);
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(commands(&sim).is_empty(), "the dropped call was not written");
    assert!(!cancel.is_cancelled(), "the caller's flag, which other calls may share, is untouched");
    tokio::select! { r = s.pause() => panic!("settled while held: {r:?}"), () = until(|| sim.held_pings() == 1) => {} }
    sim.release_ping(0);
    until(|| commands(&sim).len() == 1).await;
    assert_eq!(names(&sim), ["pause"]);
}

/// Still waiting for its pong when the connection closes, or called on a closed session: `Closed`.
#[tokio::test]
async fn a_closed_connection_is_closed_and_submits_nothing() {
    let (sim, s) = setup().await;
    let (guard, cancel) = (here(), Cancel::default());
    sim.hold_pings(true);
    let closer = async { until(|| sim.held_pings() == 1).await; sim.drop_connections(); };
    let (outcome, ()) = bounded(async { tokio::join!(s.send_if(&guard, Guarded::Pause, &cancel), closer) }).await;
    assert_eq!(outcome, Err(Error::Closed));
    assert_eq!(bounded(s.send_if(&guard, Guarded::Pause, &cancel)).await, Err(Error::Closed));
    assert!(commands(&sim).is_empty());
}
```

Arguments borrowed by a future inside `tokio::join!` or `tokio::select!` are bound to a
variable first, as above: a temporary such as `&here()` would be dropped before the future is
polled.

- [ ] **Step 3: Run them and see them fail**

Two separate runs, so one compile failure cannot hide the other:

Run: `/home/andyo/.local/bin/run-limited env CARGO_BUILD_JOBS=4 cargo test -j 4 --all-features --lib -- --test-threads=4`
Expected: does not compile; `cannot find struct Job`, `Ending` has no field `held` of that
type, no method `admit`.

Run: `/home/andyo/.local/bin/run-limited env CARGO_BUILD_JOBS=4 cargo test -j 4 --all-features --test guarded -- --test-threads=4`
Expected: does not compile; `no method named send_if`.

- [ ] **Step 4: Commit the failing tests**

```bash
git add crates/tidalcon/Cargo.toml crates/tidalcon/tests/guarded.rs crates/tidalcon/src/session.rs
git commit -m "test: the gate before the write and send_if (failing)"
```

- [ ] **Step 5: Replace `Request`, `Held` and `expire`**

In `crates/tidalcon/src/session.rs`, delete the `Request` enum with its comment, the `Held`
struct with its comment, and the `expire` function with its comment. Keep `fresh`. Put this
where `Request` was:

```rust
/// The reply to a command's caller: its outcome once it was written, or why it never was.
/// Dropped unanswered when the connection closes first: the caller returns `Err(Closed)`.
type Reply = oneshot::Sender<Result<Outcome, Error>>;

/// A command on its way to the socket.
///
/// * `frame`: the command as JSON, serialised by its caller, so the task does no work between
///   the last check and the write.
/// * `targets`: none means a result 0 is `Acknowledged` at once.
/// * `barrier`: written only behind a pong. The task writes a Ping carrying 8 bytes, random per
///   ping, and holds the job until it reads a Pong carrying them, or those of a job held after
///   it: everything the receiver sent before that Pong has then been read, so none of it can
///   count for the command, and the mirror the guard is compared with includes it. Each payload
///   is fresh, so a Pong for an earlier ping cannot match; a chance match is about 1 in 2^64.
/// * `guard`: what the mirror must show at the write.
/// * `cancel`: `Some` for the calls whose error promises that the command was not sent (`send_if`,
///   `load_prepared`); `None` for the released commands.
/// * `deadline`: the command's one deadline. The caller's value is a placeholder: the task sets
///   it when it picks the job up.
struct Job { id: u64, frame: String, targets: Vec<Target>, barrier: bool, guard: Option<Guard>, cancel: Option<Cancel>, deadline: Instant, reply: Reply }

impl Job {
    /// Settles a job that was never written and never will be: `why` for a call that promises
    /// an error, `Unconfirmed` (unwritten, as released) for a released command.
    fn lapse(self, why: Error) { let _ = self.reply.send(if self.cancel.is_some() { Err(why) } else { Ok(Outcome::Unconfirmed) }); }
}

/// What the owner asks the session task to do.
enum Request { Detach, Command(Box<Job>) }
```

- [ ] **Step 6: Give the tracker the new reply type**

In `Pending`, `reply: oneshot::Sender<Outcome>` becomes `reply: Reply`. In `Tracker::insert`,
the parameter `reply: oneshot::Sender<Outcome>` becomes `reply: Reply`. In `Tracker::settle`
and `Tracker::close`, `p.reply.send(outcome)` becomes `p.reply.send(Ok(outcome))` and
`p.reply.send(Outcome::Unconfirmed)` becomes `p.reply.send(Ok(Outcome::Unconfirmed))`.

The existing unit tests build their channel in `one()` and compare `rx.try_recv()` with
`Ok(Outcome::…)`. Change the return type of `one()`:

```rust
    fn one(target: Option<Target>, t0: Instant) -> (Tracker, oneshot::Receiver<Result<Outcome, Error>>) {
```

and rewrite the comparisons in place. The pattern is anchored on `try_recv(), ` so that the
tests added in Step 1, which already have the new form, are not touched:

```bash
sed -i -E 's/(try_recv\(\), )Ok\((Outcome::[A-Za-z]+(\([0-9]+\))?)\)/\1Ok(Ok(\2))/' crates/tidalcon/src/session.rs
git diff crates/tidalcon/src/session.rs | grep -c '^+.*Ok(Ok(Outcome'
git diff crates/tidalcon/src/session.rs | grep -c 'Ok(Ok(Ok('
```

Expected: the first count is 17, the second is 0. Read the diff: only assertions inside
`mod tests` that existed before this task may have changed.

- [ ] **Step 7: Move the gates into `Ending`**

Replace the `Ending` struct, its comment and its `impl` block with:

```rust
/// The task's state that outlives a single pass of its loop: the mirror, the commands written
/// and awaiting a result (`pending`), and the jobs held behind a ping, in the order their pings
/// were written (`held`). Its gate methods are pure: each is given the time it runs at.
///
/// It also carries the task's terminal duties, run exactly once: from `end` on a normal exit,
/// or from `Drop` when the task is aborted (by `detach`) or otherwise dropped. It lives as long
/// as the task, so the watch sender drops when the task ends.
struct Ending { state: watch::Sender<State>, pending: Tracker, held: Vec<([u8; 8], Job)> }

impl Ending {
    /// A job the task has picked up: out of time already, it lapses; a barrier job gets a ping
    /// and is held; any other goes straight to `release`. Returns the frame to write now, if
    /// any, and the deadline of that write.
    fn admit(&mut self, job: Job, now: Instant) -> Option<(Message, Instant)> {
        if now >= job.deadline { job.lapse(Error::Cancelled); return None }
        if !job.barrier { return self.release(job, now) }
        let (payload, deadline) = (fresh(), job.deadline);
        self.held.push((payload, job));
        Some((Message::Ping(Bytes::copy_from_slice(&payload)), deadline))
    }

    /// The last stop before the write, in this order: the deadline (a write is never begun
    /// late), the guard against the mirror as it is now, the cancel flag (a new call whose
    /// caller dropped it counts as cancelled). A job that passes is registered and its frame
    /// returned; one that does not is answered, and nothing of it is written.
    fn release(&mut self, job: Job, now: Instant) -> Option<(Message, Instant)> {
        if now >= job.deadline { job.lapse(Error::Cancelled); return None }
        let refused = if job.guard.as_ref().is_some_and(|g| !g.holds(&self.state.borrow())) { Some(Error::GuardFailed) } else if job.cancel.as_ref().is_some_and(|c| c.is_cancelled() || job.reply.is_closed()) { Some(Error::Cancelled) } else { None };
        if let Some(why) = refused { let _ = job.reply.send(Err(why)); return None }
        self.pending.insert(job.id, job.targets, job.deadline, job.reply);
        Some((Message::text(job.frame), job.deadline))
    }

    /// When the task must next look at the clock: the earliest deadline of anything pending or
    /// held. Held deadlines are in no particular order.
    fn next_wake(&self) -> Option<Instant> { self.pending.next_deadline().into_iter().chain(self.held.iter().map(|(_, j)| j.deadline)).min() }

    /// Settles, unwritten, every held job overdue at `now`, wherever it is in the list: its
    /// ping was not echoed in time.
    fn expire(&mut self, now: Instant) {
        for (_, job) in self.held.extract_if(.., |(_, j)| now >= j.deadline) { job.lapse(Error::NoBarrier) }
    }

    /// Publishes `Closed(reason)` unless already closed, settles overdue commands by the rules
    /// and every other pending command `Unconfirmed` (it may have reached the receiver). A job
    /// still held was never written: a new call's returns `Closed` (overdue or not: its pong
    /// may have been read while an earlier write stalled); a released command's is
    /// `Unconfirmed` if overdue, else its reply is dropped and the caller returns `Closed`.
    fn end(&mut self, reason: CloseReason) {
        // One reading of the clock, taken before anything is settled, decides what was overdue.
        let now = Instant::now();
        self.state.send_if_modified(|s| !matches!(s.connection, Connection::Closed(_)) && { s.connection = Connection::Closed(reason); true });
        self.pending.close(now);
        for (_, job) in self.held.drain(..) { if now >= job.deadline { job.lapse(Error::Closed) } }
    }
}
```

Remove the `#[cfg_attr(not(test), expect(dead_code))]` from `Guard::holds`. Remove `VecDeque`
from the `std::collections` import. In `attach_with`, the construction becomes
`Ending { state: tx, pending: Tracker::default(), held: Vec::new() }`.

- [ ] **Step 8: Rewrite the task's loop around the gates**

In `run`, replace everything from `let (pending, held) = …` through the end of the `'run: loop`
(the line `};` before `end.end(reason);`) with:

```rust
    let (reason, finish) = 'run: loop {
        let wake = end.next_wake();
        let keepalive = unanswered.map(|t| t + options.ping_timeout);
        tokio::select! {
            frame = ws.next() => match frame {
                Some(Ok(Message::Text(text))) => {
                    let msg = parse(&text);
                    let now = Instant::now();
                    end.state.send_if_modified(|s| apply(s, &msg));
                    // Before the command settles, so its caller already sees the value in the mirror.
                    let (level, mute) = end.pending.taken(&msg, now);
                    end.state.send_if_modified(|s| s.device.as_mut().is_some_and(|d| { let old = d.clone(); d.level = level.unwrap_or(d.level); d.mute = mute.unwrap_or(d.mute); *d != old }));
                    end.pending.incoming(&msg, now);
                    if matches!(msg, Incoming::SessionEnded) { break (CloseReason::SessionEnded, Finish::Handshake) }
                }
                // tungstenite queued the Close reply; it still has to be flushed.
                Some(Ok(Message::Close(_))) => break (CloseReason::Transport, Finish::FlushReply),
                Some(Err(_)) | None => break (CloseReason::Transport, Finish::Drop),
                Some(Ok(Message::Pong(payload))) => {
                    unanswered = None;
                    // Overdue jobs go first, at this reading of the clock: the echo of an expired
                    // job's ping releases nothing, whichever of timer and socket was polled first.
                    end.expire(Instant::now());
                    // A pong carrying a held job's payload answers that job's ping, so also every
                    // earlier one (a receiver may answer only its latest ping, RFC 6455 §5.5.3). Any
                    // other pong releases nothing.
                    let answered = end.held.iter().position(|(p, _)| p[..] == payload[..]).map_or(0, |i| i + 1);
                    // One at a time, each at its own reading of the clock: a job not yet reached stays
                    // held, so a close during an earlier write settles it as held, and a write that
                    // outlasted a later job's deadline is seen by that job's release.
                    for _ in 0..answered {
                        let (_, job) = end.held.remove(0);
                        if let Some((message, deadline)) = end.release(job, Instant::now()) && let Some(reason) = write(&mut ws, message, deadline, None).await { break 'run (reason, Finish::Drop) }
                    }
                }
                Some(Ok(_)) => {}
            },
            // A dropped `Session` detaches too.
            request = requests.recv() => match request {
                Some(Request::Command(job)) => {
                    let (mut job, now) = (*job, Instant::now());
                    job.deadline = now + options.command_timeout;
                    // Registered before the write; a failed write leaves it to settle Unconfirmed below.
                    if let Some((message, deadline)) = end.admit(job, now) && let Some(reason) = write(&mut ws, message, deadline, keepalive).await { break (reason, Finish::Drop) }
                }
                Some(Request::Detach) | None => break (CloseReason::Detached, Finish::Handshake),
            },
            _ = tokio::time::sleep_until(wake.unwrap_or_else(Instant::now)), if wake.is_some() => { let now = Instant::now(); end.pending.settle(now); end.expire(now); }
            _ = tokio::time::sleep_until(keepalive.unwrap_or_else(Instant::now)), if keepalive.is_some() => break (CloseReason::PingTimeout, Finish::Drop),
            _ = ping.tick() => {
                // No later than `ping_timeout` from now: the keepalive deadline is the ping's own.
                let keepalive = *unanswered.get_or_insert_with(Instant::now) + options.ping_timeout;
                // While a job waits at the barrier the keepalive carries the latest barrier payload: a
                // receiver that answers only its latest ping still releases the job. Overdue jobs go
                // first: an expired job's payload would release nothing.
                end.expire(Instant::now());
                let payload = end.held.last().map_or(Bytes::from_static(&[0; 4]), |(p, _)| Bytes::copy_from_slice(p));
                if let Some(reason) = write(&mut ws, Message::Ping(payload), keepalive, Some(keepalive)).await { break (reason, Finish::Drop) }
            }
        }
    };
```

Update `run`'s doc comment: "A pause goes out behind a ping of its own (`Held`)" becomes "A
barrier job goes out behind a ping of its own (`Job`)". Delete the comment line
"`held`: the pauses waiting for their pong, oldest first." above the old destructuring.

- [ ] **Step 9: Update `Session::command`, its callers, and add `send_if`**

Replace `Session::command`:

```rust
    /// Hands the command to the session task and waits for it to settle (bounded by `command_timeout`
    /// there). `Err(Closed)` if the connection closed before the command could be written; any
    /// other error is the task's reason for not writing it.
    async fn command(&self, make: impl FnOnce(u64) -> Command, targets: Vec<Target>, barrier: bool, guard: Option<Guard>, cancel: Option<Cancel>) -> Result<Outcome, Error> {
        if self.closed() { return Err(Error::Closed); }
        let id = NEXT_ID.fetch_add(1, Ordering::Relaxed);
        let (reply, outcome) = oneshot::channel();
        let job = Job { id, frame: make(id).to_json(), targets, barrier, guard, cancel, deadline: Instant::now(), reply };
        self.requests.send(Request::Command(Box::new(job))).await.map_err(|_| Error::Closed)?;
        outcome.await.unwrap_or(Err(Error::Closed))
    }
```

Every existing call of `self.command(…)` gains `, None, None` as its last two arguments:
`play`, `pause`, `next`, `previous`, `seek`, `set_volume`, `set_mute`, `play_track`,
`play_tracks` (nine calls).

Add `send_if` after `set_mute`:

```rust
    /// Sends a pause or a seek only if the receiver is still where `guard` says.
    ///
    /// The command waits behind a pong, as [`pause`](Session::pause) does: a Ping with fresh
    /// random bytes is written, and when the Pong carrying them is read, everything the
    /// receiver had sent before it is in the [`State`]. Then, in this order:
    ///
    /// 1. `guard` is compared with that state. A different queue, a different entry when the
    ///    guard names one, or no queue reported at all: [`Error::GuardFailed`].
    /// 2. `cancel` is read. Set: [`Error::Cancelled`]. Dropping this call's future before
    ///    this point takes the command back too; nobody is left to be told.
    /// 3. The command is written. From here on the answer is an [`Outcome`], with the rules of
    ///    [`pause`](Session::pause) or [`seek`](Session::seek).
    ///
    /// **An error means the command was not sent.** (The ping may have been; it changes
    /// nothing on the receiver.) An `Ok`, whatever the outcome, means a write was begun and
    /// the command may have reached the receiver.
    ///
    /// The check is of reports, in order; it is not atomic. See [`Guard`].
    ///
    /// Run against the simulator only: no guarded command has been sent to a real receiver.
    ///
    /// # Errors
    ///
    /// * [`Error::InvalidArgument`] if a seek position is more than `u64::MAX` milliseconds.
    /// * [`Error::GuardFailed`] and [`Error::Cancelled`], as above. `Cancelled` also if the
    ///   command's turn came only after its deadline, because an earlier write stalled.
    /// * [`Error::NoBarrier`] if no matching Pong arrived within [`Options::command_timeout`].
    ///   Unlike [`pause`](Session::pause), which reports that as [`Outcome::Unconfirmed`].
    /// * [`Error::Closed`] if the session has ended, or ends while the command waits.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// use tidalcon::{Cancel, Error, Guard, Guarded};
    ///
    /// # async fn run(session: tidalcon::Session, my_queue: String) -> Result<(), Error> {
    /// let guard = Guard { queue_id: my_queue, item_id: None };
    /// match session.send_if(&guard, Guarded::Pause, &Cancel::default()).await {
    ///     Ok(outcome) => println!("sent: {outcome:?}"),
    ///     Err(Error::GuardFailed) => println!("the receiver is not reporting my queue; not sent"),
    ///     Err(e) => return Err(e),
    /// }
    /// # Ok(()) }
    /// ```
    pub async fn send_if(&self, guard: &Guard, command: Guarded, cancel: &Cancel) -> Result<Outcome, Error> {
        let (guard, cancel) = (Some(guard.clone()), Some(cancel.clone()));
        match command {
            Guarded::Pause => self.command(|request_id| Command::Pause { request_id }, vec![Target::Paused { held: false }], true, guard, cancel).await,
            Guarded::Seek(position) => {
                let position_ms = u64::try_from(position.as_millis()).map_err(|_| Error::InvalidArgument)?;
                self.command(|request_id| Command::Seek { position_ms, request_id }, vec![], true, guard, cancel).await
            }
        }
    }
```

- [ ] **Step 10: Run the tests**

Run: `/home/andyo/.local/bin/run-limited env CARGO_BUILD_JOBS=4 cargo test -j 4 --all-features -- --test-threads=4`
Expected: PASS: the new unit tests, `tests/guarded.rs` (7 tests), and every existing test
unchanged, in particular the six barrier tests at the end of `tests/commands.rs`.

Run: `/home/andyo/.local/bin/run-limited env CARGO_BUILD_JOBS=4 cargo clippy -j 4 --all-targets --all-features -- -D warnings`
Expected: clean.

- [ ] **Step 11: Commit**

```bash
git add crates/tidalcon
git commit -m "feat: send_if — a pause or seek written only if the guard holds and the flag is clear"
```

---

### Task 3: `prepare_tracks` and `load_prepared`

Creating a queue and loading it become two calls. `play_tracks` and `play_track` are rebuilt on
them.

**Files:**
- Modify: `crates/tidalcon/src/session.rs`
- Modify: `crates/tidalcon/tests/guarded.rs`

**Interfaces:**
- Consumes: Task 1's `PreparedQueue`; Task 2's `Session::command(make, targets, barrier, guard, cancel)`.
- Produces:
  - `pub async fn Session::prepare_tracks(&self, account: &Account, tracks: &[Track]) -> Result<PreparedQueue, Error>`
  - `pub async fn Session::load_prepared(&self, account: &Account, prepared: &PreparedQueue, start: Start, guard: Option<&Guard>, cancel: &Cancel) -> Result<LoadReceipt, Error>`
  - the private `Session::load(&self, account, prepared, start, guard: Option<&Guard>, cancel: Option<&Cancel>) -> Result<LoadReceipt, Error>`
  - test helpers in `guarded.rs`: `account()`, `tracks()`, `queue_service()`,
    `with_queue(options: Options) -> (MockServer, SimReceiver, Session)`.

- [ ] **Step 1: Write the failing tests**

In `crates/tidalcon/tests/guarded.rs`, extend the imports:

```rust
use tidalcon::{Account, Cancel, Error, Guard, Guarded, MAX_TRACKS, Options, Outcome, Session, Start, State, Track};
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};
```

Append:

```rust
/// An obvious fake, built at runtime.
fn account() -> Account { Account { access_token: format!("fake-token-{}", 4711), country_code: "NL".into() } }
fn track(id: &str) -> Track { Track { id: id.into(), title: format!("Title {id}"), artists: vec!["Fake Artist".into()], album: "Fake Album".into(), duration: Duration::from_secs(40) } }
/// Three tracks, the first one again at the end.
fn tracks() -> Vec<Track> { vec![track("111"), track("222"), track("111")] }

/// A queue service that creates `q-1` holding `e-1`, `e-2`, `e-3` for [`tracks`].
async fn queue_service() -> MockServer {
    let s = MockServer::start().await;
    Mock::given(method("POST")).and(path("/v1/queues")).respond_with(ResponseTemplate::new(200).set_body_json(json!({"id": "q-1"}))).mount(&s).await;
    let items: Vec<Value> = [("e-1", "111"), ("e-2", "222"), ("e-3", "111")].iter().map(|(id, media)| json!({"id": id, "media_id": media, "type": "track", "properties": {}})).collect();
    Mock::given(method("GET")).and(path("/v1/queues/q-1/items")).respond_with(ResponseTemplate::new(200).set_body_json(json!({"items": items, "offset": 0, "limit": 100, "total": 3}))).mount(&s).await;
    s
}

/// A session with `options`, its queue service pointed at a fresh mock.
async fn with_queue(options: Options) -> (MockServer, SimReceiver, Session) {
    let q = queue_service().await;
    let sim = SimReceiver::start(SimConfig::default()).await;
    let s = attach(&sim, Options { queue_url: format!("{}/v1/queues", q.uri()), ..options }).await;
    (q, sim, s)
}

#[tokio::test]
async fn prepare_creates_the_queue_and_sends_nothing_to_the_receiver() {
    let (q, sim, s) = with_queue(quick()).await;
    let prepared = bounded(s.prepare_tracks(&account(), &tracks())).await.unwrap();
    assert_eq!((prepared.queue_id(), prepared.entry_ids()), ("q-1", &["e-1".to_owned(), "e-2".to_owned(), "e-3".to_owned()][..]));
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(commands(&sim).is_empty(), "the receiver was told nothing");
    assert_eq!(q.received_requests().await.unwrap().len(), 2, "created and listed");
    // Loaded later, at the second track, 7 s in, on another session whose own queue service is a
    // different one, with a newer token: no further request, the service the queue was prepared
    // at, and the token given to the load.
    let elsewhere = MockServer::start().await;
    let other = attach(&sim, Options { queue_url: format!("{}/v1/queues", elsewhere.uri()), ..quick() }).await;
    let newer = Account { access_token: format!("fake-token-{}", 4712), ..account() };
    let start = Start { index: 1, position: Duration::from_secs(7) };
    let receipt = bounded(other.load_prepared(&newer, &prepared, start, None, &Cancel::default())).await.unwrap();
    assert_eq!((receipt.queue_id.as_str(), receipt.entry_ids.as_slice(), receipt.outcome), ("q-1", prepared.entry_ids(), Outcome::Confirmed));
    let sent = commands(&sim);
    assert_eq!(sent.len(), 1);
    assert_eq!((sent[0]["command"].as_str(), sent[0]["currentMediaInfo"]["itemId"].as_str(), sent[0]["currentMediaInfo"]["mediaId"].as_str(), sent[0]["position"].as_u64(), sent[0]["queueInfo"]["queueId"].as_str()),
        (Some("loadCloudQueue"), Some("e-2"), Some("222"), Some(7000), Some("q-1")));
    assert_eq!(sent[0]["queueServerInfo"]["serverUrl"], format!("{}/v1/queues", q.uri()), "the service it was prepared at");
    assert_eq!(sent[0]["queueServerInfo"]["authInfo"]["headerAuth"], format!("Bearer {}", newer.access_token), "the load's own token");
    assert!(elsewhere.received_requests().await.unwrap().is_empty(), "a load makes no request of its own");
    assert_eq!(q.received_requests().await.unwrap().len(), 2);
}

#[tokio::test]
async fn prepare_and_load_refuse_bad_arguments_before_anything_is_sent() {
    let (q, sim, s) = with_queue(quick()).await;
    let no_token = Account { access_token: String::new(), ..account() };
    let mut no_id = tracks();
    no_id[1].id.clear();
    let too_many = vec![track("111"); MAX_TRACKS + 1];
    for (a, t) in [(&account(), &Vec::new()), (&account(), &too_many), (&account(), &no_id), (&no_token, &tracks())] {
        assert!(matches!(bounded(s.prepare_tracks(a, t)).await, Err(Error::InvalidArgument)));
    }
    assert!(q.received_requests().await.unwrap().is_empty());
    let prepared = bounded(s.prepare_tracks(&account(), &tracks())).await.unwrap();
    let cancel = Cancel::default();
    for (a, start) in [(&account(), Start { index: 3, position: Duration::ZERO }), (&account(), Start { index: 0, position: Duration::MAX }), (&no_token, Start::default())] {
        assert!(matches!(bounded(s.load_prepared(a, &prepared, start, None, &cancel)).await, Err(Error::InvalidArgument)));
    }
    assert!(commands(&sim).is_empty());
    // A closed session: no request to the queue service, and no load.
    sim.end_session();
    wait_for(&s, |st| st.connection != tidalcon::Connection::Attached).await;
    assert!(matches!(bounded(s.prepare_tracks(&account(), &tracks())).await, Err(Error::Closed)));
    assert!(matches!(bounded(s.load_prepared(&account(), &prepared, Start::default(), None, &cancel)).await, Err(Error::Closed)));
    assert_eq!(q.received_requests().await.unwrap().len(), 2);
}

/// A failed guard writes nothing and uses nothing up: the same preparation loads on the next try.
#[tokio::test]
async fn a_guarded_load_is_written_only_while_the_guard_holds() {
    let (q, sim, s) = with_queue(quick()).await;
    let prepared = bounded(s.prepare_tracks(&account(), &tracks())).await.unwrap();
    let cancel = Cancel::default();
    let elsewhere = Guard { queue_id: "another".into(), item_id: None };
    assert_eq!(bounded(s.load_prepared(&account(), &prepared, Start::default(), Some(&elsewhere), &cancel)).await.unwrap_err(), Error::GuardFailed);
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(commands(&sim).is_empty());
    let receipt = bounded(s.load_prepared(&account(), &prepared, Start::default(), Some(&here()), &cancel)).await.unwrap();
    assert_eq!(receipt.outcome, Outcome::Confirmed);
    assert_eq!(names(&sim), ["loadCloudQueue"]);
    let state = s.state().borrow().clone();
    assert_eq!((state.queue.unwrap().queue_id.as_str(), state.media.unwrap().item_id.as_str()), ("q-1", "e-1"));
    assert_eq!(q.received_requests().await.unwrap().len(), 2, "one preparation, loaded once");
}

/// No echo and a set flag each write nothing. An unguarded load needs no pong, but still obeys its flag.
#[tokio::test]
async fn a_load_with_no_echo_or_a_set_flag_submits_nothing() {
    let (_q, sim, s) = with_queue(quick()).await;
    let prepared = bounded(s.prepare_tracks(&account(), &tracks())).await.unwrap();
    let set = Cancel::default();
    set.cancel();
    assert_eq!(bounded(s.load_prepared(&account(), &prepared, Start::default(), Some(&here()), &set)).await.unwrap_err(), Error::Cancelled);
    assert_eq!(bounded(s.load_prepared(&account(), &prepared, Start::default(), None, &set)).await.unwrap_err(), Error::Cancelled, "unguarded, and still cancellable");
    sim.ignore_pings(true);
    assert_eq!(bounded(s.load_prepared(&account(), &prepared, Start::default(), Some(&here()), &Cancel::default())).await.unwrap_err(), Error::NoBarrier);
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(commands(&sim).is_empty());
    // What a consumer does once it knows the receiver never echoes: the same preparation, unguarded.
    let receipt = bounded(s.load_prepared(&account(), &prepared, Start::default(), None, &Cancel::default())).await.unwrap();
    assert_eq!((receipt.outcome, names(&sim)), (Outcome::Confirmed, vec!["loadCloudQueue".to_owned()]));
}
```

- [ ] **Step 2: Run them and see them fail**

Run: `/home/andyo/.local/bin/run-limited env CARGO_BUILD_JOBS=4 cargo test -j 4 --all-features --test guarded -- --test-threads=4`
Expected: does not compile; `no method named prepare_tracks` and `load_prepared`.

- [ ] **Step 3: Commit the failing tests**

```bash
git add crates/tidalcon/tests/guarded.rs
git commit -m "test: prepare_tracks and load_prepared (failing)"
```

- [ ] **Step 4: Add the two methods**

In `crates/tidalcon/src/session.rs`, remove the `#[expect(dead_code)]` from `PreparedQueue`.
Add after `play_tracks`:

```rust
    /// Creates a queue of `tracks` at TIDAL's queue service and checks it, without loading it.
    ///
    /// This is the first half of [`play_tracks`](Session::play_tracks): the same two requests
    /// to the queue service, the same checks of its reply, and nothing sent to the receiver.
    /// Load the result with [`load_prepared`](Session::load_prepared), now or later.
    ///
    /// This crate cannot delete a queue it created and never loaded. How long the queue
    /// service keeps one is unknown.
    ///
    /// # Errors
    ///
    /// * [`Error::InvalidArgument`] if `tracks` is empty or longer than
    ///   [`MAX_TRACKS`](crate::MAX_TRACKS), or if any track id or the access token is empty.
    ///   No request is made.
    /// * [`Error::Closed`] if the session has already ended. No request is made.
    /// * [`Error::Cloud`] as for [`play_tracks`](Session::play_tracks). The queue may then
    ///   exist.
    pub async fn prepare_tracks(&self, account: &Account, tracks: &[Track]) -> Result<PreparedQueue, Error> {
        if tracks.is_empty() || tracks.len() > cloud::MAX_TRACKS || tracks.iter().any(|t| t.id.is_empty()) || account.access_token.is_empty() { return Err(Error::InvalidArgument); }
        if self.closed() { return Err(Error::Closed); }
        let (queue_id, entry_ids) = cloud::create_queue(&self.queue_url, account, tracks).await?;
        Ok(PreparedQueue { queue_url: self.queue_url.clone(), queue_id, entry_ids, tracks: tracks.to_vec() })
    }

    /// Tells the receiver to load a queue made by [`prepare_tracks`](Session::prepare_tracks),
    /// optionally only if the receiver is still where `guard` says.
    ///
    /// `start` chooses the track and position, as for [`play_tracks`](Session::play_tracks).
    /// `account` supplies the access token handed to the receiver; it may be newer than the
    /// one the queue was prepared with. No request is made to the queue service.
    ///
    /// Before the write, in this order:
    ///
    /// 1. **Spacing.** With [`Options::load_spacing`] set, the load waits until that long
    ///    after the latest load was written.
    /// 2. **The pong, if `guard` is given.** As in [`send_if`](Session::send_if). Without a
    ///    guard there is no ping and no wait: use that for a receiver known not to echo.
    /// 3. **The guard**, against the [`State`] as it is then: [`Error::GuardFailed`].
    /// 4. **The cancel flag**: [`Error::Cancelled`]. It is read for an unguarded load too, and
    ///    dropping this call's future before this point takes the load back as well.
    ///
    /// **An error means the load was not sent**, and the `PreparedQueue` is as good as before:
    /// load it again if you still want it. `Ok` means a write was begun; the receipt carries
    /// the [`Outcome`], with the rules of [`play_tracks`](Session::play_tracks).
    ///
    /// Run against the simulator only: no guarded load has been sent to a real receiver.
    ///
    /// # Errors
    ///
    /// * [`Error::InvalidArgument`] if `start.index` is not an index into the prepared tracks,
    ///   if `start.position` does not fit in 64 bits of milliseconds, or if the access token
    ///   is empty.
    /// * [`Error::GuardFailed`] and [`Error::Cancelled`], as above. `Cancelled` also if the
    ///   load ran out of time before its write: waiting for spacing again, or behind a stalled
    ///   write.
    /// * [`Error::NoBarrier`] if `guard` is given and no matching Pong arrived within
    ///   [`Options::command_timeout`].
    /// * [`Error::Closed`] if the session has ended, or ends while the load waits.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// use tidalcon::{Account, Cancel, Error, Guard, Start, Track};
    ///
    /// # async fn run(session: tidalcon::Session, account: Account, next_up: Vec<Track>, playing_now: String) -> Result<(), Error> {
    /// // Ahead of time: create the queue. The receiver is not told.
    /// let prepared = session.prepare_tracks(&account, &next_up).await?;
    /// // Later: load it, unless another controller has replaced the queue meanwhile.
    /// let guard = Guard { queue_id: playing_now, item_id: None };
    /// match session.load_prepared(&account, &prepared, Start::default(), Some(&guard), &Cancel::default()).await {
    ///     Ok(receipt) => println!("{:?}", receipt.outcome),
    ///     Err(Error::GuardFailed) => println!("the receiver is not reporting that queue; not sent"),
    ///     Err(e) => return Err(e),
    /// }
    /// # Ok(()) }
    /// ```
    pub async fn load_prepared(&self, account: &Account, prepared: &PreparedQueue, start: Start, guard: Option<&Guard>, cancel: &Cancel) -> Result<LoadReceipt, Error> { self.load(account, prepared, start, guard, Some(cancel)).await }

    /// The load itself. With `cancel` it is one of the new calls: an error means it was not
    /// written. Without, it is a released command (`play_track`, `play_tracks`), with the
    /// released answers and no cancellation.
    async fn load(&self, account: &Account, prepared: &PreparedQueue, start: Start, guard: Option<&Guard>, cancel: Option<&Cancel>) -> Result<LoadReceipt, Error> {
        let position_ms = u64::try_from(start.position.as_millis()).map_err(|_| Error::InvalidArgument)?;
        let (track, entry) = prepared.tracks.get(start.index).zip(prepared.entry_ids.get(start.index)).ok_or(Error::InvalidArgument)?;
        if account.access_token.is_empty() { return Err(Error::InvalidArgument); }
        let (access_token, queue_url, queue_id, item_id, track_box) = (account.access_token.clone(), prepared.queue_url.clone(), prepared.queue_id.clone(), entry.clone(), Box::new(track.clone()));
        let started = Target::Started { queue: prepared.queue_id.clone(), entry: entry.clone(), foreign: false, current: false };
        let outcome = self.command(|request_id| Command::LoadCloudQueue { access_token, queue_url, queue_id, item_id, track: track_box, position_ms, request_id },
            vec![started], guard.is_some(), guard.cloned(), cancel.cloned()).await?;
        Ok(LoadReceipt { queue_id: prepared.queue_id.clone(), entry_ids: prepared.entry_ids.clone(), outcome })
    }
```

- [ ] **Step 5: Rebuild `play_tracks` and `play_track` on them**

Replace the body of `play_tracks` (keep its doc comment):

```rust
    pub async fn play_tracks(&self, account: &Account, tracks: &[Track], start: Start) -> Result<LoadReceipt, Error> {
        // The start is checked before anything is created.
        if u64::try_from(start.position.as_millis()).is_err() || start.index >= tracks.len() { return Err(Error::InvalidArgument); }
        let prepared = self.prepare_tracks(account, tracks).await?;
        self.load(account, &prepared, start, None, None).await
    }
```

Replace the body of `play_track` (keep its doc comment):

```rust
    pub async fn play_track(&self, account: &Account, track: &Track) -> Result<Outcome, Error> {
        Ok(self.play_tracks(account, std::slice::from_ref(track), Start::default()).await?.outcome)
    }
```

- [ ] **Step 6: Run the tests**

Run: `/home/andyo/.local/bin/run-limited env CARGO_BUILD_JOBS=4 cargo test -j 4 --all-features -- --test-threads=4`
Expected: PASS. `tests/play_track.rs` and `tests/play_tracks.rs` pass **unedited**: they pin
that the rebuilt methods make the same two requests, send the same message, validate before
creating anything (`invalid_arguments_touch_nothing`), and return the same outcomes and errors.
If one of them fails, the rebuild is wrong; do not edit the test.

Run: `/home/andyo/.local/bin/run-limited env CARGO_BUILD_JOBS=4 cargo clippy -j 4 --all-targets --all-features -- -D warnings`
Expected: clean.

- [ ] **Step 7: Commit**

```bash
git add crates/tidalcon
git commit -m "feat: prepare_tracks and load_prepared; play_track and play_tracks built on them"
```

---

### Task 4: load spacing

Loads are written at least `Options::load_spacing` apart, and a waiting load holds nothing else
up.

**Files:**
- Modify: `crates/tidalcon/src/session.rs`
- Modify: `crates/tidalcon/tests/guarded.rs`

**Interfaces:**
- Consumes: Task 2's `Job`, `Ending::{admit, release, next_wake, expire, end}`; Task 3's
  `with_queue(options)`, `load_prepared`.
- Produces: `Options::load_spacing: Duration`; `Ending` gains `deferred: Vec<(Instant, Job)>`,
  `last_load: Option<Instant>`, `spacing: Duration`,
  `spaced(&self, job: &Job, now: Instant) -> Option<Instant>`,
  `due(&mut self, now: Instant) -> Option<Job>`,
  `deadline(&self, job: &Job, now: Instant, timeout: Duration) -> Instant`; `Job` gains `load: bool`.

**The path of a load**, design §1.7 "Inside the socket task":

1. Picked up: if another load's write began less than `spacing` ago, it goes on `deferred`
   until `last_load + spacing`. Its deadline is that moment (or now) plus `command_timeout`.
2. When its time comes: guarded, a ping is written and it is held; unguarded, straight to 4.
3. The pong that echoes its ping releases it.
4. At release: deadline, then **spacing again** (another load may have been written
   meanwhile: back to 1, deadline unchanged), then guard, then cancel flag, then
   `last_load = now`, register, write.

A guarded load sent back to 1 gets a new ping at step 2. Two loads released by one pong
therefore cannot be written back to back, and the second's guard is read after its wait.

- [ ] **Step 1: Write the failing unit tests**

In `mod tests` of `crates/tidalcon/src/session.rs`, change the `ending` helper to take the
spacing, and update its four callers from Task 2 to `ending(Duration::ZERO)`:

```rust
    fn ending(spacing: Duration) -> Ending { Ending { state: watch::channel(State::new()).0, pending: Tracker::default(), held: vec![], deferred: vec![], last_load: None, spacing } }
```

Append:

```rust
    fn load(id: u64) -> Command {
        let track = Track { id: "42".into(), title: "T".into(), artists: vec![], album: "A".into(), duration: Duration::ZERO };
        Command::LoadCloudQueue { access_token: format!("fake-token-{}", 4711), queue_url: "http://127.0.0.1:1/v1/queues".into(), queue_id: "q".into(), item_id: "e-1".into(), track: Box::new(track), position_ms: 0, request_id: id }
    }

    #[test]
    fn load_spacing_defaults_to_zero_and_must_fit_the_clock() {
        assert!(Options::default().load_spacing.is_zero() && Options::default().valid());
        assert!(!Options { load_spacing: Duration::MAX, ..Options::default() }.valid());
    }

    /// Only loads are spaced, and only from the latest load written.
    #[test]
    fn a_load_inside_the_spacing_waits_and_nothing_else_does() {
        let (t0, s) = (Instant::now(), Duration::from_secs);
        let mut e = ending(s(10));
        let flag = || Some(Cancel::default());
        let (first, _r1) = job(1, load(1), false, None, flag(), t0 + D);
        assert!(matches!(e.admit(first, t0), Some((Message::Text(_), _))), "the first load is not spaced");
        let (second, mut r2) = job(2, load(2), false, None, flag(), t0 + s(25));
        assert_eq!(e.spaced(&second, t0 + s(1)), Some(t0 + s(10)));
        assert_eq!(e.deadline(&second, t0 + s(1), D), t0 + s(25), "the whole timeout, from the end of the wait");
        assert!(e.admit(second, t0 + s(1)).is_none());
        let (play, _r3) = job(3, Command::Play { request_id: 3 }, false, None, None, t0 + s(16));
        assert_eq!(e.spaced(&play, t0 + s(1)), None);
        assert!(e.admit(play, t0 + s(1)).is_some(), "a command that is not a load is written at once");
        assert_eq!(e.next_wake(), Some(t0 + s(10)), "the end of the wait, before any deadline");
        assert!(e.due(t0 + s(10) - Duration::from_millis(1)).is_none());
        let due = e.due(t0 + s(10)).expect("its wait is over");
        assert!(due.id == 2 && e.due(t0 + s(10)).is_none() && waiting(&mut r2));
        assert!(matches!(e.admit(due, t0 + s(10)), Some((Message::Text(_), _))));
        assert_eq!(e.last_load, Some(t0 + s(10)), "the write just begun is what the next load is spaced from");
    }

    /// Design §1.7, "Deadline order": a load sent back to its spacing wait ends up held behind
    /// a newer pause, with the earlier deadline. It expires at its own, and the pause does not.
    #[test]
    fn a_respaced_load_expires_at_its_own_deadline_behind_a_newer_pause() {
        let (t0, s) = (Instant::now(), Duration::from_secs);
        let mut e = ending(s(10));
        e.state.send_modify(|st| { apply(st, &queue("q")); });
        let flag = || Some(Cancel::default());
        // L1, unguarded, is written at t0.
        let (l1, _r1) = job(1, load(1), false, None, flag(), t0 + D);
        assert!(e.admit(l1, t0).is_some());
        // L2, guarded, arrives at 1 s: it waits until 10 s, so its deadline is 10 s + 15 s.
        let (l2, mut r2) = job(2, load(2), true, Some(Guard { queue_id: "q".into(), item_id: None }), flag(), t0 + s(25));
        assert!(e.admit(l2, t0 + s(1)).is_none());
        let l2 = e.due(t0 + s(10)).expect("L2's wait is over");
        assert!(matches!(e.admit(l2, t0 + s(10)), Some((Message::Ping(_), _))), "now its ping");
        // L3, unguarded, is written at 11 s: outside L1's spacing.
        let (l3, _r3) = job(3, load(3), false, None, flag(), t0 + s(26));
        assert!(matches!(e.admit(l3, t0 + s(11)), Some((Message::Text(_), _))));
        // L2's pong at 12 s is inside L3's spacing: back to wait, unwritten, its guard not yet read.
        let (_, l2) = e.held.remove(0);
        assert!(e.release(l2, t0 + s(12)).is_none());
        assert!(waiting(&mut r2));
        // A pause arrives at 13 s and is held: deadline 28 s.
        let (p, mut rp) = job(4, pause(4), true, None, None, t0 + s(28));
        assert!(e.admit(p, t0 + s(13)).is_some());
        // L2's second wait ends at 21 s: a new ping, held behind the pause, its deadline unchanged.
        let l2 = e.due(t0 + s(21)).expect("L2's second wait is over");
        assert!(matches!(e.admit(l2, t0 + s(21)), Some((Message::Ping(_), deadline)) if deadline == t0 + s(25)));
        assert_eq!(e.held.iter().map(|(_, j)| j.id).collect::<Vec<_>>(), [4, 2]);
        e.pending.settle(t0 + s(21));
        assert_eq!(e.next_wake(), Some(t0 + s(25)), "L2's deadline, though it is held second");
        e.expire(t0 + s(25));
        assert_eq!(r2.try_recv(), Ok(Err(Error::NoBarrier)));
        assert!(waiting(&mut rp), "the pause has three seconds left");
        assert_eq!(e.held.iter().map(|(_, j)| j.id).collect::<Vec<_>>(), [4]);
    }

    /// A load whose guard stops holding during its spacing wait is refused behind its new ping,
    /// and an unwritten load does not move the spacing.
    #[test]
    fn a_respaced_load_reads_its_guard_after_the_wait() {
        let (t0, s) = (Instant::now(), Duration::from_secs);
        let mut e = ending(s(10));
        e.state.send_modify(|st| { apply(st, &queue("q")); });
        let (l1, _r1) = job(1, load(1), false, None, Some(Cancel::default()), t0 + D);
        assert!(e.admit(l1, t0).is_some());
        let (l2, mut r2) = job(2, load(2), true, Some(Guard { queue_id: "q".into(), item_id: None }), Some(Cancel::default()), t0 + s(25));
        assert!(e.admit(l2, t0 + s(1)).is_none());
        e.state.send_modify(|st| { apply(st, &queue("theirs")); });
        let l2 = e.due(t0 + s(10)).expect("its wait is over");
        assert!(matches!(e.admit(l2, t0 + s(10)), Some((Message::Ping(_), _))));
        let (_, l2) = e.held.remove(0);
        assert!(e.release(l2, t0 + s(11)).is_none());
        assert_eq!(r2.try_recv(), Ok(Err(Error::GuardFailed)));
        assert_eq!(e.last_load, Some(t0));
    }

    /// A load whose deadline passes during a second spacing wait was never written: `Cancelled`
    /// for a new call, `Unconfirmed` for a released one. At the close both follow the close rule.
    #[test]
    fn a_load_out_of_time_in_its_spacing_wait_lapses() {
        let (t0, s) = (Instant::now(), Duration::from_secs);
        let mut e = ending(s(10));
        let (l1, _r1) = job(1, load(1), false, None, Some(Cancel::default()), t0 + D);
        assert!(e.admit(l1, t0).is_some());
        let (l2, mut r2) = job(2, load(2), false, None, Some(Cancel::default()), t0 + s(5));
        let (l3, mut r3) = job(3, load(3), false, None, None, t0 + s(5));
        assert!(e.release(l2, t0 + s(1)).is_none() && e.release(l3, t0 + s(1)).is_none(), "inside the spacing: deferred");
        assert_eq!(e.next_wake(), Some(t0 + s(5)), "their deadline comes before the end of their wait");
        e.expire(t0 + s(5));
        assert_eq!((r2.try_recv(), r3.try_recv()), (Ok(Err(Error::Cancelled)), Ok(Ok(Outcome::Unconfirmed))));
        assert!(e.deferred.is_empty());
        // Deferred at the close: an overdue new call is `Closed`; a live one is dropped.
        let (l4, mut r4) = job(4, load(4), false, None, Some(Cancel::default()), t0);
        let (l5, mut r5) = job(5, load(5), false, None, Some(Cancel::default()), t0 + D);
        e.deferred.extend([(t0 + s(10), l4), (t0 + s(10), l5)]);
        e.end(CloseReason::Transport);
        assert_eq!(r4.try_recv(), Ok(Err(Error::Closed)));
        assert!(matches!(r5.try_recv(), Err(oneshot::error::TryRecvError::Closed)));
        assert!(e.deferred.is_empty());
    }
```

- [ ] **Step 2: Write the failing end-to-end tests**

Append to `crates/tidalcon/tests/guarded.rs`. The exact interval is asserted by the unit tests
above, with instants they choose. These tests assert order, and one-sided bounds that a slow
machine cannot break: each compares against an instant taken **before** the first write.

```rust
const SPACING: Duration = Duration::from_secs(1);
/// No keepalive ping inside a test: `held_pings` then counts barrier pings only.
fn spaced() -> Options { Options { load_spacing: SPACING, command_timeout: Duration::from_secs(3), ping_interval: Duration::from_secs(60), ..Options::default() } }

/// When the simulator has received `n` commands (observed, so never earlier than the write).
async fn seen(sim: &SimReceiver, n: usize) -> Instant { until(|| commands(sim).len() >= n).await; Instant::now() }
fn second() -> Start { Start { index: 1, position: Duration::ZERO } }

/// Two loads issued together: the second is written `load_spacing` after the first.
#[tokio::test]
async fn two_loads_are_written_load_spacing_apart() {
    let (_q, sim, s) = with_queue(spaced()).await;
    let prepared = bounded(s.prepare_tracks(&account(), &tracks())).await.unwrap();
    let (account, cancel) = (account(), Cancel::default());
    let before = Instant::now();
    let (a, b, both) = bounded(async { tokio::join!(
        s.load_prepared(&account, &prepared, Start::default(), None, &cancel),
        s.load_prepared(&account, &prepared, second(), None, &cancel),
        seen(&sim, 2)) }).await;
    assert_eq!((a.unwrap().outcome, b.unwrap().outcome), (Outcome::Confirmed, Outcome::Confirmed));
    assert!(both.duration_since(before) >= SPACING, "{:?}", both.duration_since(before));
    assert_eq!(commands(&sim).iter().map(|m| m["currentMediaInfo"]["itemId"].as_str().unwrap().to_owned()).collect::<Vec<_>>(), ["e-1", "e-2"], "in the order issued");
}

/// Two guarded loads released by one pong: the first is written, the second waits out the
/// spacing and is then checked behind a pong of its own. Its guard names the queue the first
/// load brings in, so it fails if read at the shared pong and holds only if read after the wait.
#[tokio::test]
async fn two_loads_released_by_one_pong_are_spaced_and_the_second_guard_is_read_after_the_wait() {
    // `takeover`: another controller's queue is reported just ahead of the second load's own pong.
    for takeover in [false, true] {
        let (_q, sim, s) = with_queue(spaced()).await;
        let prepared = bounded(s.prepare_tracks(&account(), &tracks())).await.unwrap();
        let (account, cancel) = (account(), Cancel::default());
        let (old, new) = (Guard { queue_id: "sim-queue-1".into(), item_id: None }, Guard { queue_id: "q-1".into(), item_id: None });
        sim.hold_pings(true);
        let drive = async {
            until(|| sim.held_pings() == 2).await;
            assert!(commands(&sim).is_empty(), "both wait for a pong");
            let released = Instant::now();
            sim.release_ping(1); // the pong for the second ping releases both
            seen(&sim, 1).await;
            // The first load's ping was never answered and is still held; the second load pings again.
            until(|| sim.held_pings() == 2).await;
            let pinged_again = Instant::now();
            assert_eq!(commands(&sim).len(), 1, "the second load is not written before its own pong");
            if takeover { sim.before_pong(queue("theirs")); }
            sim.release_ping(1);
            pinged_again.duration_since(released)
        };
        let (a, b, waited) = bounded(async { tokio::join!(
            s.load_prepared(&account, &prepared, Start::default(), Some(&old), &cancel),
            s.load_prepared(&account, &prepared, second(), Some(&new), &cancel),
            drive) }).await;
        assert_eq!(a.unwrap().outcome, Outcome::Confirmed);
        assert!(waited >= SPACING, "{waited:?}");
        if takeover { assert_eq!(b.unwrap_err(), Error::GuardFailed); } else { assert_eq!(b.unwrap().outcome, Outcome::Confirmed); }
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(commands(&sim).len(), if takeover { 1 } else { 2 });
    }
}

/// A waiting load holds nothing up: a pause issued meanwhile is written and settles first.
#[tokio::test]
async fn a_pause_is_serviced_while_a_load_waits_for_its_spacing() {
    let (_q, sim, s) = with_queue(spaced()).await;
    let prepared = bounded(s.prepare_tracks(&account(), &tracks())).await.unwrap();
    let (account, cancel) = (account(), Cancel::default());
    let pause = async { seen(&sim, 1).await; (s.pause().await, names(&sim)) };
    let (a, b, (paused, at_the_pause)) = bounded(async { tokio::join!(
        s.load_prepared(&account, &prepared, Start::default(), None, &cancel),
        s.load_prepared(&account, &prepared, second(), None, &cancel),
        pause) }).await;
    assert_eq!((paused, at_the_pause), (Ok(Outcome::Confirmed), vec!["loadCloudQueue".to_owned(), "pause".to_owned()]), "settled while the second load still waited");
    assert!(a.is_ok() && b.is_ok());
    assert_eq!(names(&sim), ["loadCloudQueue", "pause", "loadCloudQueue"]);
}

/// A load still waiting for its spacing when the connection closes was never written: `Closed`.
/// The one that was written keeps its receipt.
#[tokio::test]
async fn a_load_waiting_for_its_spacing_when_the_connection_closes_is_an_error() {
    // A spacing the test never reaches: the second load cannot have been written at the close.
    let (_q, sim, s) = with_queue(Options { load_spacing: Duration::from_secs(60), ..spaced() }).await;
    let prepared = bounded(s.prepare_tracks(&account(), &tracks())).await.unwrap();
    let (account, cancel) = (account(), Cancel::default());
    let closer = async { seen(&sim, 1).await; sim.drop_connections(); };
    let (a, b, ()) = bounded(async { tokio::join!(
        s.load_prepared(&account, &prepared, Start::default(), None, &cancel),
        s.load_prepared(&account, &prepared, second(), None, &cancel),
        closer) }).await;
    assert_eq!(a.unwrap().entry_ids.len(), 3, "written: a receipt, whatever its outcome");
    assert_eq!(b.unwrap_err(), Error::Closed);
    assert_eq!(commands(&sim).len(), 1);
}

/// The timeout starts when the spacing wait ends: a wait longer than the timeout does not use
/// it up. The released methods are spaced too.
#[tokio::test]
async fn a_load_keeps_its_whole_timeout_after_its_spacing_wait() {
    let (_q, sim, s) = with_queue(Options { load_spacing: Duration::from_millis(600), command_timeout: TIMEOUT, ..Options::default() }).await;
    let (account, tracks) = (account(), tracks());
    let before = Instant::now();
    let (a, b) = bounded(async { tokio::join!(s.play_tracks(&account, &tracks, Start::default()), s.play_tracks(&account, &tracks, second())) }).await;
    assert_eq!((a.unwrap().outcome, b.unwrap().outcome), (Outcome::Confirmed, Outcome::Confirmed));
    assert!(before.elapsed() >= Duration::from_millis(600));
    assert_eq!(commands(&sim).len(), 2);
}
```

`tokio::join!` polls its futures in the order written on the first pass, so the first load
reaches the task's queue before the second. In the last test each `play_tracks` first makes
two HTTP requests, so which load is written first is not fixed; the test does not depend on it.

- [ ] **Step 3: Run them and see them fail**

Run: `/home/andyo/.local/bin/run-limited env CARGO_BUILD_JOBS=4 cargo test -j 4 --all-features --lib -- --test-threads=4`
Expected: does not compile; `Ending` has no field `deferred`, no method `spaced` or `due`,
`Options` has no field `load_spacing`.

Run: `/home/andyo/.local/bin/run-limited env CARGO_BUILD_JOBS=4 cargo test -j 4 --all-features --test guarded -- --test-threads=4`
Expected: does not compile; `Options` has no field `load_spacing`. (An integration test builds
the library without its unit tests, so this failure is its own.)

- [ ] **Step 4: Commit the failing tests**

```bash
git add crates/tidalcon
git commit -m "test: load spacing and the deadline order (failing)"
```

- [ ] **Step 5: Add `load_spacing` to `Options`**

In `crates/tidalcon/src/session.rs`, add the field after `queue_url` and set it in `default`:

```rust
    /// The least time between two loads written to the receiver, whichever method sent them
    /// ([`Session::play_track`], [`Session::play_tracks`], [`Session::load_prepared`]). A load
    /// that arrives sooner waits inside the session, without holding up other commands, and
    /// its [`command_timeout`](Options::command_timeout) starts when that wait first ends.
    /// Default: zero, no spacing. No least gap has been measured: the probes that measured
    /// loads kept every command at least 1.5 s from the one before, a pacing chosen by
    /// Perigee's probe rules, not a limit of the receiver.
    pub load_spacing: Duration,
```

```rust
        Options { admission_timeout: s(15), command_timeout: s(15), ping_interval: s(5), ping_timeout: s(15), queue_url: "https://connectqueue.tidal.com/v1/queues".into(), load_spacing: Duration::ZERO }
```

In `Options::valid`, replace the doc comment and add the spacing to the offset check (it may be
zero, the others may not):

```rust
    /// Every timeout nonzero; every duration, and `load_spacing` plus `command_timeout`, usable
    /// as an offset from now; `queue_url` an http(s) URL.
    fn valid(&self) -> bool {
        let now = Instant::now();
        [self.admission_timeout, self.command_timeout, self.ping_interval, self.ping_timeout].into_iter().all(|d| !d.is_zero() && now.checked_add(d).is_some())
            && self.load_spacing.checked_add(self.command_timeout).is_some_and(|d| now.checked_add(d).is_some())
            && reqwest::Url::parse(&self.queue_url).is_ok_and(|u| matches!(u.scheme(), "http" | "https"))
    }
```

Doc comments that this makes incomplete:

- `Default for Options`: the last clause becomes "…the queue service the official clients use,
  and no load spacing."
- `Options::command_timeout`: after "…is not counted," add "nor is a load's wait for
  [`load_spacing`](Options::load_spacing),".
- `attach_with`, the `InvalidArgument` bullet: "…if any timeout in `options` is zero, if any
  duration (or `load_spacing` plus `command_timeout`) is too large to add to the current
  time,…".
- `play_track` and `play_tracks`, at the end of the paragraph on time bounds: "With
  [`Options::load_spacing`] set, the load may first wait its turn. If its time runs out while
  it waits, the outcome is [`Outcome::Unconfirmed`] and the load was not sent."

- [ ] **Step 6: Implement the spacing**

`Job` gains a field saying whether it is a load (the task no longer has the command to look
at). In the struct, after `frame: String,` add `load: bool,` with the doc line "* `load`: a
`loadCloudQueue`, subject to `load_spacing`." In `Session::command`:

```rust
        let command = make(id);
        let job = Job { id, load: matches!(command, Command::LoadCloudQueue { .. }), frame: command.to_json(), targets, barrier, guard, cancel, deadline: Instant::now(), reply };
```

and in the tests' `job` helper:

```rust
        (Job { id, load: matches!(command, Command::LoadCloudQueue { .. }), frame: command.to_json(), targets: vec![], barrier, guard, cancel, deadline, reply }, rx)
```

Change the `Ending` struct and the first paragraph of its comment:

```rust
/// The task's state that outlives a single pass of its loop: the mirror; the commands written
/// and awaiting a result (`pending`); the jobs held behind a ping, in the order their pings
/// were written (`held`); the loads waiting for `spacing` to pass since the latest load write
/// was begun (`deferred`, each with the time its wait ends; `last_load`). Its gate methods are
/// pure: each is given the time it runs at.
```

```rust
struct Ending { state: watch::Sender<State>, pending: Tracker, held: Vec<([u8; 8], Job)>, deferred: Vec<(Instant, Job)>, last_load: Option<Instant>, spacing: Duration }
```

Replace `admit`, `release`, `next_wake` and `expire`, and add `spaced` and `due`:

```rust
    /// When `job` may be written, if not yet at `now`: only a load waits, until `spacing` after
    /// the latest load write was begun.
    fn spaced(&self, job: &Job, now: Instant) -> Option<Instant> { self.last_load.filter(|_| job.load).map(|t| t + self.spacing).filter(|at| *at > now) }

    /// A job the task has picked up, or a load whose spacing wait is over: out of time already,
    /// it lapses; a load inside the spacing waits (again); a barrier job gets a ping and is
    /// held; any other goes straight to `release`. Returns the frame to write now, if any, and
    /// the deadline of that write.
    fn admit(&mut self, job: Job, now: Instant) -> Option<(Message, Instant)> {
        if now >= job.deadline { job.lapse(Error::Cancelled); return None }
        if let Some(at) = self.spaced(&job, now) { self.deferred.push((at, job)); return None }
        if !job.barrier { return self.release(job, now) }
        let (payload, deadline) = (fresh(), job.deadline);
        self.held.push((payload, job));
        Some((Message::Ping(Bytes::copy_from_slice(&payload)), deadline))
    }

    /// The last stop before the write, in this order: the deadline (a write is never begun
    /// late); the spacing again (another load may have been written since this one was
    /// admitted: it goes back to wait, keeping its deadline, and a guarded one will get a new
    /// ping); the guard against the mirror as it is now; the cancel flag (a new call whose
    /// caller dropped it counts as cancelled). A job that passes is registered and its frame
    /// returned; one that does not is answered or deferred, and nothing of it is written.
    fn release(&mut self, job: Job, now: Instant) -> Option<(Message, Instant)> {
        if now >= job.deadline { job.lapse(Error::Cancelled); return None }
        if let Some(at) = self.spaced(&job, now) { self.deferred.push((at, job)); return None }
        let refused = if job.guard.as_ref().is_some_and(|g| !g.holds(&self.state.borrow())) { Some(Error::GuardFailed) } else if job.cancel.as_ref().is_some_and(|c| c.is_cancelled() || job.reply.is_closed()) { Some(Error::Cancelled) } else { None };
        if let Some(why) = refused { let _ = job.reply.send(Err(why)); return None }
        if job.load { self.last_load = Some(now); }
        self.pending.insert(job.id, job.targets, job.deadline, job.reply);
        Some((Message::text(job.frame), job.deadline))
    }

    /// When the task must next look at the clock: the earliest deadline of anything pending,
    /// held or deferred, or the end of a spacing wait. Neither list is ordered by deadline: a
    /// load sent back to wait keeps the deadline it had.
    fn next_wake(&self) -> Option<Instant> {
        self.pending.next_deadline().into_iter().chain(self.held.iter().map(|(_, j)| j.deadline)).chain(self.deferred.iter().flat_map(|(at, j)| [*at, j.deadline])).min()
    }

    /// Settles, unwritten, every job overdue at `now`, wherever it is: a held one's ping was
    /// not echoed in time; a deferred one ran out of time waiting for its turn.
    fn expire(&mut self, now: Instant) {
        for (_, job) in self.held.extract_if(.., |(_, j)| now >= j.deadline) { job.lapse(Error::NoBarrier) }
        for (_, job) in self.deferred.extract_if(.., |(_, j)| now >= j.deadline) { job.lapse(Error::Cancelled) }
    }

    /// A picked-up job's one deadline: `timeout` from now, or for a load that must wait, from
    /// the end of that wait.
    fn deadline(&self, job: &Job, now: Instant, timeout: Duration) -> Instant { self.spaced(job, now).unwrap_or(now) + timeout }

    /// Takes out the oldest load whose spacing wait has ended at `now`. One at a time: the
    /// others stay in `deferred`, where a close finds them.
    fn due(&mut self, now: Instant) -> Option<Job> { let i = self.deferred.iter().position(|(at, _)| now >= *at)?; Some(self.deferred.remove(i).1) }
```

In `Ending::end`, the last line becomes (and "A job still held" in its comment becomes "A job
still held or deferred"):

```rust
        for job in self.held.drain(..).map(|(_, j)| j).chain(self.deferred.drain(..).map(|(_, j)| j)) { if now >= job.deadline { job.lapse(Error::Closed) } }
```

In `attach_with`, the construction becomes:

```rust
        let end = Ending { state: tx, pending: Tracker::default(), held: Vec::new(), deferred: Vec::new(), last_load: None, spacing: options.load_spacing };
```

In `run`, the deadline of a picked-up job starts at the end of its spacing wait. Replace the
line `job.deadline = now + options.command_timeout;` with:

```rust
                    // From the end of its spacing wait, if it has one.
                    job.deadline = end.deadline(&job, now, options.command_timeout);
```

and replace the timer arm (the line starting `_ = tokio::time::sleep_until(wake…`) with:

```rust
            _ = tokio::time::sleep_until(wake.unwrap_or_else(Instant::now)), if wake.is_some() => {
                let now = Instant::now();
                end.pending.settle(now);
                end.expire(now);
                // One load whose wait is over per pass, so reads and keepalives get their turn: another
                // still due leaves `next_wake` in the past, and the loop comes straight back.
                if let Some(job) = end.due(now) && let Some((message, deadline)) = end.admit(job, now) && let Some(reason) = write(&mut ws, message, deadline, keepalive).await { break (reason, Finish::Drop) }
            }
```

Add one sentence to `run`'s doc comment: "A load is written no sooner than `load_spacing`
after the one before it; while it waits, the loop keeps reading, writing other commands,
expiring deadlines and sending keepalives."

- [ ] **Step 7: Run the tests**

Run: `/home/andyo/.local/bin/run-limited env CARGO_BUILD_JOBS=4 cargo test -j 4 --all-features -- --test-threads=4`
Expected: PASS, everything.

Run the end-to-end file ten times, stopping at the first failure:

```bash
for i in $(seq 10); do /home/andyo/.local/bin/run-limited env CARGO_BUILD_JOBS=4 cargo test -j 4 --all-features --test guarded -- --test-threads=4 || exit 1; done
```

Expected: ten passes. Ten passes show the tests are not flaky here; they prove no timing bound.
If one fails, report its output; do not change a constant to make it pass.

Run: `/home/andyo/.local/bin/run-limited env CARGO_BUILD_JOBS=4 cargo clippy -j 4 --all-targets --all-features -- -D warnings`
Expected: clean.

- [ ] **Step 8: Commit**

```bash
git add crates/tidalcon
git commit -m "feat: loads are written load_spacing apart; deadlines no longer assumed ordered"
```

---

### Task 5: documentation, version, gates

No behaviour changes here. If the coverage gate finds an untested line, the test goes in with
this task and is reported as a gap in the task that should have had it.

**Files:**
- Modify: `Cargo.toml`, `Cargo.lock`, `README.md`, `docs/spec.md`, `docs/guide.md`,
  `crates/tidalcon/src/lib.rs`, `crates/tidalcon/src/session.rs` (doc comments only)

**Interfaces:**
- Consumes: everything above.
- Produces: version `0.3.0`.

**Wording rules for everything written in this task:**

- "Not sent" means the **command** was not sent to the receiver. A barrier ping may have been,
  and `prepare_tracks` may have created a queue.
- `GuardFailed` means the receiver was not **reporting** the guard's queue or entry. Do not
  write "someone else took over": a receiver that has reported nothing fails the guard too.
- `NoBarrier` describes one attempt. Do not write "this receiver does not echo".
- The guard "checks the latest queue and entry reports the receiver sent before the pong; the
  receiver can move afterwards". Do not write that it closes "most of" the gap: no part of the
  race was measured.
- Nothing in v0.3.0 has met a real receiver. Say "simulator only" wherever a reader could
  assume otherwise.

- [ ] **Step 1: Run the coverage gate first**

Run: `scripts/coverage`
Expected: `coverage gate: PASS`, with `session.rs` at 0 missed lines.

If `session.rs` misses a line, add the smallest test that reaches it to the file that tests
its neighbours, see it pass, and commit it as `test: cover <what>`. Do not restructure code to
hide a line from the gate. If a line cannot be reached at all, it is dead: report it.

- [ ] **Step 2: Bump the version**

`Cargo.toml`: `version = "0.2.1"` becomes `version = "0.3.0"`. `README.md` line 66:
`tag = "v0.2.1"` becomes `tag = "v0.3.0"` (the tag is created at release, by the owner). Add
above that line in the README: "`v0.3.0` is the upcoming release; until it is tagged, pin
`v0.2.1`." The owner removes the sentence when tagging. Then refresh the lock file:

Run: `/home/andyo/.local/bin/run-limited env CARGO_BUILD_JOBS=4 cargo check -j 4 --all-features`
Expected: `Cargo.lock` shows `tidalcon` at `0.3.0` and no other change (`git diff Cargo.lock`).

- [ ] **Step 3: Released doc comments the change makes wrong (`session.rs`)**

| Where | Now says | Change to |
|---|---|---|
| `Outcome`, the table of target states | no rows for the new calls | add rows: "[`send_if`](Session::send_if) with `Pause` / `Seek` — as `pause` / as `seek`" and "[`load_prepared`](Session::load_prepared) — the start entry is current and **then** the player is playing" |
| `Session`, "Dropping the future of a command does not take the command back." | true of every command | add: "The exceptions are [`send_if`](Session::send_if) and [`load_prepared`](Session::load_prepared): dropping one of those before its write takes it back." |
| `pause`, barrier step 2 | "(or a later pause's)" | "(or those of a later command waiting the same way)" |
| `pause`, "While a pause waits for its Pong, other commands are not held back" | unchanged in substance | leave; check it still reads true |
| `play_track`, "This is the only command that involves TIDAL's servers." | no longer the only one | "This command, [`play_tracks`](Session::play_tracks) and [`prepare_tracks`](Session::prepare_tracks) are the ones that contact TIDAL's servers." |
| `detach`, "commands not yet sent return [`Error::Closed`]" | not true of an overdue released command | "commands not yet sent return [`Error::Closed`] (a `pause`, or with `load_spacing` a `play_track` or `play_tracks`, that was already out of time settles [`Outcome::Unconfirmed`])" |
| `play_tracks`, "**An error, and no ids**, if the write of the load was never begun" | with `load_spacing` set, an unwritten load can also be a receipt with `Unconfirmed` | add: "With [`Options::load_spacing`] set there is one more case: a load that ran out of time waiting its turn returns a receipt with [`Outcome::Unconfirmed`], and was not written." |

- [ ] **Step 4: The crate's front page (`crates/tidalcon/src/lib.rs`)**

- In "# Overview", after the commands bullet ("…each returning an [`Outcome`];") add:

```rust
//!   * [`prepare_tracks`](Session::prepare_tracks), [`load_prepared`](Session::load_prepared)
//!     and [`send_if`](Session::send_if), for a controller that shares the receiver with
//!     others: create a queue ahead of time, and load, pause or seek only if the receiver is
//!     still reporting the queue you last saw;
```

- After the "# Starting a track" section, add:

```rust
//! # Sharing a receiver: guarded commands
//!
//! Another controller can replace the receiver's queue at any moment. A command you decided on
//! a moment ago may then land on their music. [`Session::send_if`] and
//! [`Session::load_prepared`] take a [`Guard`]: the queue, and optionally the entry, the
//! receiver must still be reporting. The session first reads everything the receiver has sent
//! up to a fresh pong, then compares, then writes. A [`Cancel`] flag, or dropping the call,
//! takes the command back until that moment.
//!
//! For these two calls an error always means the command was not sent, and `Ok` that a write
//! was begun. The check is of the receiver's reports, in order. It is not atomic: the receiver
//! has no compare-and-load, so it can still move after the check. How often it does has not
//! been measured, and none of this has run against a real receiver.
```

- "# Command outcomes", the last sentences: after "Dropping a command's future does not take
  the command back; it may still be sent and take effect." add "(Two calls differ:
  [`Session::send_if`] and [`Session::load_prepared`].)"
- "# Errors": after "…commands not yet sent, and all later ones, return [`Error::Closed`]."
  no change. In the `Error` table, the `Cloud` row's "Returned by" becomes
  "[`Session::play_track`], [`Session::play_tracks`], [`Session::prepare_tracks`]"; the
  `Cloud` variant's doc comment "failed during [`Session::play_track`]" becomes "failed while
  a queue was being created".
- "# Limits", first bullet: add "`prepare_tracks`, `load_prepared`, `send_if` and
  `Options::load_spacing` are tested against the simulator only; no guarded command has been
  sent to a real receiver."
- "# Privacy and logging": "for `play_track` and `play_tracks`, the access token" becomes "for
  every load (`play_track`, `play_tracks`, `load_prepared`), the access token".

- [ ] **Step 5: The spec addendum (`docs/spec.md`)**

Append at the end of the file:

````markdown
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
````

- [ ] **Step 6: The guide (`docs/guide.md`) and README**

- Section 8's command table: add two rows after `play_tracks`:

```markdown
| `prepare_tracks(account, tracks)` then `load_prepared(account, &prepared, start, guard, &cancel)` | the two halves of `play_tracks`: create now, load later, optionally only while the receiver still reports a given queue ([section 11](#11-sharing-a-receiver-with-the-official-apps)) | `Confirmed` |
| `send_if(&guard, Guarded::Pause or Guarded::Seek(position), &cancel)` | a pause or seek sent only while the receiver still reports a given queue or entry | as `pause` or `seek` |
```

- Section 11, "Sharing a receiver with the official apps": append this subsection.

````markdown
### Acting only if the receiver is still where you saw it

Another controller can replace the queue between the moment you decide on a command and the
moment the receiver reads it. A guarded command checks first:

```rust,no_run
use tidalcon::{Account, Cancel, Error, Guard, Guarded, Session, Start, Track};

async fn swap_queue(session: &Session, account: &Account, next_up: &[Track], mine: &str) -> Result<(), Error> {
    // Create the new queue ahead of time. The receiver is not told.
    let prepared = session.prepare_tracks(account, next_up).await?;
    // Load it, but only while the receiver still reports my queue.
    let guard = Guard { queue_id: mine.to_owned(), item_id: None };
    let cancel = Cancel::default();
    match session.load_prepared(account, &prepared, Start::default(), Some(&guard), &cancel).await {
        Ok(receipt) => println!("a load was written: {:?}", receipt.outcome),
        Err(Error::GuardFailed) => println!("the receiver is not reporting my queue; not sent"),
        Err(Error::NoBarrier) => println!("no echo to the ping this time; not sent"),
        Err(e) => return Err(e),
    }
    // The same for a pause or a seek.
    let _ = session.send_if(&guard, Guarded::Pause, &cancel).await;
    Ok(())
}
```

- **An error means the command was not sent.** `Ok`, with any outcome, means a write was begun
  and the command may have arrived. (A ping may have been sent either way; it changes nothing.)
- **How the check works.** The session sends a ping, waits for its echo, and by then has read
  everything the receiver reported before it. It compares the guard with that state and writes
  at once. It checks the latest queue and entry reports the receiver sent before the pong; the
  receiver can move afterwards. How often that happens has not been measured.
- **`Guard::item_id`** narrows the check to one entry: use it for a seek, which is meant for a
  particular track.
- **`Cancel`** takes a command back until the moment of the write. Keep a clone, call
  `cancel()` when the command is no longer wanted, and still await the call: it returns
  `Err(Cancelled)` when its turn comes, unless a failed guard, a missing echo or a closed
  connection answers first. Cancelling does not end the wait early. Dropping the call instead
  also takes it back, but tells you nothing. `Cancelled` with your flag still clear means the
  session gave the command up because its time ran out before its turn. (A set flag proves
  nothing: another holder may have set it afterwards.)
- **A receiver that never echoes pings** gives `Err(NoBarrier)` after the command timeout,
  every time. If you see that, load without a guard (`None`). `send_if` has no unguarded form:
  use `seek`. `pause` cannot reach such a receiver at all. None is known.
- **A failed attempt uses nothing up.** The same `PreparedQueue` can be loaded again, with a
  newer token if you have one.
- **`Options::load_spacing`** keeps loads apart: a load issued too soon after another waits
  inside the session while everything else carries on. It is zero unless you set it.

All of this has run against the simulator only.
````

- Section 12's error table: add three rows after `Cloud { status }`; add `prepare_tracks`,
  `load_prepared` and `send_if` to the "Returned by" cell of `InvalidArgument`; and make the
  `Cloud` row's cell "`play_track`, `play_tracks`, `prepare_tracks`":

```markdown
| `GuardFailed` | `load_prepared`, `send_if` | The receiver was not reporting the guard's queue or entry, or had reported no queue | Read the state. The command was not sent. |
| `NoBarrier` | `load_prepared`, `send_if` | The receiver did not echo the ping within the command timeout | Try again; if it never echoes, load unguarded. The command was not sent. |
| `Cancelled` | `load_prepared`, `send_if` | The `Cancel` flag was set when the command's turn came, or the session gave it up because its time ran out first (a flag still clear means the latter) | Nothing, or try again if it is still wanted. The command was not sent. |
```

- Section 10, "Leaving, and losing the connection", and section 8 "Outcomes": wherever the text
  says a dropped future never takes a command back, add the two exceptions (`send_if`,
  `load_prepared`).
- Section 14's table of what is sent where: the access-token row's last cell becomes
  "`play_track`, `play_tracks`, `prepare_tracks` (to the queue service); `play_track`,
  `play_tracks`, `load_prepared` (to the receiver)".
- Lines 40 and 54 (the diagram and its note on who contacts TIDAL): `prepare_tracks` contacts
  the queue service too. Line 398 (when the timeout starts): add the first spacing wait. Line
  563 (commands at a close): as `detach` in Step 3. Line 803 and README line 125 (frames that
  carry the token): name `load_prepared` as well.
- Section 15, the paragraph "**Tested only against the simulator:**": add "`prepare_tracks`,
  `load_prepared`, `send_if`, load spacing" to its list.
- `README.md`: in the feature list near line 46, add one bullet after the `play_tracks` one:
  "- **Act only if the receiver is still where you saw it**: create a queue ahead of time
  (`prepare_tracks`), and load, pause or seek only while the receiver still reports your queue
  (`load_prepared`, `send_if`). Simulator-tested only." Near line 112, where it says an
  unanswered command may still have happened, add: "(An error from `load_prepared` or `send_if`
  is different: that command was not sent.)"

The guide and README are compiled as doctests. The example above must compile as written.

- [ ] **Step 7: Run every gate**

```bash
set -euo pipefail
L="/home/andyo/.local/bin/run-limited env CARGO_BUILD_JOBS=4"
$L cargo clippy -j 4 --all-targets --all-features -- -D warnings
$L cargo test -j 4 --all-features -- --test-threads=4
$L cargo test -j 4 --no-default-features --features aws-lc-rs,sim -- --test-threads=4
$L env RUSTDOCFLAGS="-D warnings" cargo doc -j 4 --no-deps --all-features
scripts/coverage
```

Expected: clippy clean; both test runs pass, doctests included; the docs build with no warning
(this is where a broken `[`Session::…`]` link from Task 1 would show); `coverage gate: PASS`.
The aws-lc-rs run needs `cmake` and a C compiler; if they are missing, report that instead of
skipping silently.

- [ ] **Step 8: Commit**

```bash
git add -A
git commit -m "docs: prepared queues and guarded commands; v0.3.0"
```

---

## After the last task

Not part of this plan, and each needs the owner's go-ahead:

- Opening a pull request for `feat/v0.3.0`; merging it; tagging and releasing `v0.3.0`.
- Perigee: the pin bump, the ADR-0026 amendment, the adapter (`PreparedLoad` backing records,
  the mapping of the three errors to `RemoteError`, `RemoteCancel` handing its
  `Arc<AtomicBool>` to `Cancel::from`), and one sentence in its design for D1: a `Cancelled`
  the module did not ask for means the attempt was not written and the stage's own deadline
  decides.
- The live measurements of Perigee's design §7 (L1 to L6), of which L3 is the first time a
  guarded load meets a real receiver.

## Self-review record

Design §8's `tidalcon` line, item by item:

| Requirement | Where |
|---|---|
| `play_tracks` rejects an invalid start before creating anything | Task 3 Step 5; pinned by the existing `invalid_arguments_touch_nothing` in `tests/play_tracks.rs` |
| Guard mismatch submits nothing | Task 2 `a_guard_that_does_not_hold_submits_nothing`; Task 3 `a_guarded_load_is_written_only_while_the_guard_holds` |
| Absent queue id submits nothing | Task 2, same test (the `silent` receiver); unit `the_release_refuses_…` |
| No echo submits nothing | Task 2 `no_echo_is_no_barrier_and_submits_nothing`; Task 3 `a_load_with_no_echo_or_a_set_flag_submits_nothing` |
| Cancellation submits nothing | Task 2 `a_cancelled_command_submits_nothing_and_a_written_one_is_not_taken_back`; Task 3, same test as above |
| A cancel set after the pong and before the write submits nothing | Unit `the_release_refuses_…`: the job is taken from `held` as its pong would take it, then the flag is set, then the release refuses it. End to end the flag can only be set while the ping is held (nothing can interleave inside the task), then the ping is released. |
| Dropping the future cancels (§1.7) | Task 2 `a_dropped_call_is_not_written_and_a_dropped_pause_still_is`; unit `the_release_refuses_…` |
| Two loads released by one pong are written `load_spacing` apart, the guard checked again after the delay | Task 4 `two_loads_released_by_one_pong_…`, both ways: a guard that holds only after the wait, and a takeover staged ahead of the second pong; unit `a_respaced_load_reads_its_guard_after_the_wait` (a first wait) |
| A pause is serviced while a load waits for its spacing | Task 4 `a_pause_is_serviced_while_a_load_waits_for_its_spacing` |
| A load sent back to its spacing wait behind a newer held pause still expires at its own, earlier deadline | Task 4 unit `a_respaced_load_expires_at_its_own_deadline_behind_a_newer_pause` |

Design §1.7 items: `PreparedQueue` immutable with getters (Task 1); `Guard`, `Guarded`,
`Cancel` (Task 1); the three methods (Tasks 2, 3); the three errors (Task 1); `load_spacing`
default zero, enforced in the socket task (Task 4); the contract (Tasks 2, 3, spec addendum);
"the loop never sleeps inside a branch" (Task 4 Step 6: waits are list entries and one timer
arm); deadline order (Task 2 removes the prefix assumption, Task 4 exercises it); no echo gets
nothing (Tasks 2, 3).

## Review record

**2026-11-30, Astra (read-only, xhigh), first draft: CHANGES_REQUIRED.** Applied in this
revision; **not re-reviewed**.

| Finding | Resolution |
|---|---|
| Task 2's `sed` double-wrapped two new assertions; `one()` kept the old receiver type | Anchored pattern, counts to check, `one()` retyped (Task 2 Step 6) |
| `&here()` and `&Cancel::default()` temporaries inside `join!` | Bound to variables; rule stated after the tests |
| A dropped new call was still written | D11; `release` reads `reply.is_closed()`; tests |
| Pong and expiry could be handled in either order | D14: expire at the pong, then match |
| A pong read in time, then a failed write, reported `NoBarrier` for the jobs behind it | D12: `Closed` at the close |
| `due()` took every due job out at once; `admit` could ping for a job out of time | `due` returns one; `admit` checks the deadline first |
| `Expired` had no transition in Perigee's design | D1: `Cancelled`; `Expired` removed |
| `Cancel` could not share Perigee's flag | D13: `From<Arc<AtomicBool>>` |
| Tests: cancel-after-admission, cancel-after-write, cross-session URL and token, deadline from the end of the wait, guard after re-ping, `Empty` versus `Closed`, timing thresholds | Added or rewritten; end-to-end timing is now one-sided against an instant before the first write, exact intervals are unit-tested |
| `load_spacing` promised in Task 1, implemented in Task 4 | The field moved to Task 4 |
| Doc wording: "closes most of the gap", "took over", "does not echo", scope of "nothing was written"; released docs made false | Task 5's wording rules and Step 3 |



Declined in the first round, with reasons: strict first-come order between waiting and newly
arrived loads (stated as not guaranteed). Building the frame before the last check was declined
then and accepted in the second round, as D15.

**2026-11-30, Astra, targeted check of revision 2: CHANGES_REQUIRED.** Applied as revision 3;
**not re-reviewed**.

| Finding | Resolution |
|---|---|
| Serialising between the last check and the write | D15: the caller serialises; `Job` carries the frame |
| The cancel-after-pong test set the flag before the pong was matched | The job is taken from `held` first, then the flag is set |
| A keepalive could carry an expired job's payload | D14 extended: expire before building the keepalive |
| The timer pass admitted every due load before returning to the socket | One per pass |
| Guard after re-spacing was tested only where it holds | The shared-pong test runs both ways |
| A keepalive ping could be counted as a barrier ping | No keepalive inside the spacing tests |
| The cross-session load left the real queue URL configured | A second loopback mock, asserted untouched |
| The deadline-from-the-wait rule lived only in the loop | `Ending::deadline`, unit-asserted |
| `is_cancelled()` said to tell the causes apart | Only a clear flag proves anything; reworded |
| Released docs on closing and on "an error, and no ids" | Task 5 Step 3, two more rows; four more guide and README places |

Not done: the pause-during-spacing test still relies on a pause settling inside a real one
second window (the close test now uses a 60 s spacing), and no test fails a write to check
which list owns the jobs behind it. Both are listed in the spec addendum's "not tested end to
end".

**2026-11-30, Astra, check of revision 3 (commit `2dc2437`): CHANGES_REQUIRED.** The result
arrived while the plan was being executed. Its two blockers were applied in the code, not in
the task text above; its notes on wording were not.

| Finding | Resolution |
|---|---|
| Task 4's timer arm admitted a due load at the timestamp read before settling and expiring | The arm calls `end.admit(job, Instant::now())` |
| Task 2's cancel-after-pong unit test took the job from `held` without matching a pong | The matcher is `Ending::answered_by(payload, now)`, called by the pong arm and asserted in the test before the removal |

Found in execution: the coverage gate scores a function by its best single test binary. For
the session loop that is `tests/attach.rs`, which never let a command deadline fire, so the
timer arm (four lines since Task 4) read as uncovered. `an_unanswered_command_settles_at_its_deadline`
was added there.
