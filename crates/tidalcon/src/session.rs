//! One attached session: admission (protocol §8), then a task that owns the socket,
//! mirrors state into a `watch`, settles commands (§9.1), sends keepalive pings (§6.3)
//! and closes (§6.4).

use crate::protocol::{Command, Incoming, PlayerState, parse};
use crate::state::{CloseReason, Connection, State, apply};
use crate::transport::{self, Ws};
use crate::{Account, Error, Pin, Track, cloud};
use futures_util::{SinkExt, StreamExt};
use std::collections::hash_map::RandomState;
use std::collections::HashMap;
use std::hash::BuildHasher;
use std::fmt;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;
use tokio::sync::{mpsc, oneshot, watch};
use tokio::task::JoinHandle;
use tokio::time::{Instant, timeout, timeout_at};
use tokio_tungstenite::tungstenite::{Bytes, Message};

/// Bound on the close handshake, on `detach`, and on each write that has no deadline of its own.
const CLOSE_TIMEOUT: Duration = Duration::from_secs(3);

/// Timeouts and endpoints for [`Session::attach_with`].
///
/// The defaults follow the protocol research: the 5 s ping interval was observed in the
/// official Android app, and the 15 s timeouts are this crate's own choices, which worked with
/// a real receiver. Change them mainly in tests, where short timeouts keep failure cases fast.
///
/// # Examples
///
/// ```
/// use std::time::Duration;
/// use tidalcon::Options;
///
/// let options = Options { command_timeout: Duration::from_secs(5), ..Options::default() };
/// assert_eq!(options.ping_interval, Duration::from_secs(5));
/// ```
#[derive(Debug, Clone)]
pub struct Options {
    /// How long [`Session::attach_with`] waits, after connecting, for the receiver to admit
    /// the controller. Default: 15 s.
    pub admission_timeout: Duration,
    /// How long a command waits for its result and its target state before it settles with
    /// what it has. Default: 15 s. Only a load that is buffering goes on past it, to
    /// [`start_timeout`](Options::start_timeout). The clock starts when the session's task picks
    /// the command up to send it, so time spent queued behind other commands is not counted, nor
    /// is a load's first wait for [`load_spacing`](Options::load_spacing), and a stalled network
    /// write can delay the answer further.
    pub command_timeout: Duration,
    /// How long a load ([`Session::play_track`], [`Session::play_tracks`],
    /// [`Session::load_prepared`]) may take to start playing while the receiver reports that it
    /// is buffering the entry loaded. Default: 30 s. The clock is
    /// [`command_timeout`](Options::command_timeout)'s own, started at the same moment.
    ///
    /// It is there for a receiver in standby, which has to wake first: one measured (a Denon
    /// AVR-X1800H, 2026-12-22) reported `Buffering` within 0.4 s of the load and `Playing` 12.4 to
    /// 13.0 s after it, close to the default `command_timeout`. This is a second, later limit, not
    /// a replacement: a load whose entry is not reported as buffering when `command_timeout` runs
    /// out settles then, and one that stops buffering after that without playing settles at that
    /// report. A value no longer than `command_timeout` adds nothing.
    pub start_timeout: Duration,
    /// How often a keepalive ping is sent. Default: 5 s.
    pub ping_interval: Duration,
    /// How long a ping may go unanswered before the session closes with
    /// [`CloseReason::PingTimeout`]. Default: 15 s.
    pub ping_timeout: Duration,
    /// The TIDAL queue service that [`Session::play_track`] creates its queue at, as an `http`
    /// or `https` URL. Default: the service the official clients use. Point it at a local mock
    /// server in tests.
    pub queue_url: String,
    /// The least time between two loads written to the receiver, whichever method sent them
    /// ([`Session::play_track`], [`Session::play_tracks`], [`Session::load_prepared`]). A load
    /// that arrives sooner waits inside the session, without holding up other commands, and
    /// its [`command_timeout`](Options::command_timeout) starts when that wait first ends.
    /// Default: zero, no spacing. No least gap has been measured: the probes that measured
    /// loads kept every command at least 1.5 s from the one before, a pacing chosen by
    /// Perigee's probe rules, not a limit of the receiver.
    pub load_spacing: Duration,
}

impl Default for Options {
    /// Returns the default values: 15 s admission and command timeouts, 30 s for a start that is
    /// buffering, a ping every 5 s with a 15 s pong timeout, the queue service the official
    /// clients use, and no load spacing.
    fn default() -> Options {
        let s = Duration::from_secs;
        Options { admission_timeout: s(15), command_timeout: s(15), start_timeout: s(30), ping_interval: s(5), ping_timeout: s(15), queue_url: "https://connectqueue.tidal.com/v1/queues".into(), load_spacing: Duration::ZERO }
    }
}

impl Options {
    /// Every timeout nonzero; every duration, and `load_spacing` plus `command_timeout` or
    /// `start_timeout`, usable as an offset from now; `queue_url` an http(s) URL.
    fn valid(&self) -> bool {
        let now = Instant::now();
        [self.admission_timeout, self.command_timeout, self.start_timeout, self.ping_interval, self.ping_timeout].into_iter().all(|d| !d.is_zero() && now.checked_add(d).is_some())
            && self.load_spacing.checked_add(self.command_timeout.max(self.start_timeout)).is_some_and(|d| now.checked_add(d).is_some())
            && reqwest::Url::parse(&self.queue_url).is_ok_and(|u| matches!(u.scheme(), "http" | "https"))
    }
}

/// Process-unique request ids (§7.2), never reused.
static NEXT_ID: AtomicU64 = AtomicU64::new(1);

/// How far a command was confirmed by the receiver.
///
/// A receiver answers a command twice over: with a result code addressed to the sender, and
/// with a state report sent to every controller. `Outcome` records which of the two arrived
/// before [`Options::command_timeout`] ran out, or [`Options::start_timeout`] for a load whose
/// entry the receiver was still reporting as buffering then.
///
/// Each command aims for a particular state:
///
/// | Command | Target state |
/// | --- | --- |
/// | [`play`](Session::play) | player is playing |
/// | [`pause`](Session::pause) | player is paused, by its latest report sent after the call began, when the result arrives or after |
/// | [`set_volume`](Session::set_volume) | volume within 0.005 of the requested level, read after the command was registered and **before** its own result |
/// | [`set_mute`](Session::set_mute) | mute flag as requested, read after the command was registered and **before** its own result |
/// | [`play_track`](Session::play_track) | the track's entry is current and **then** the player is playing |
/// | [`play_tracks`](Session::play_tracks) | the start entry is current and **then** the player is playing |
/// | [`send_if`](Session::send_if) with `Pause` / `Seek` | as `pause` / as `seek` |
/// | [`load_prepared`](Session::load_prepared) | the start entry is current and **then** the player is playing |
/// | [`seek`](Session::seek), [`next`](Session::next), [`previous`](Session::previous) | none: never better than `Acknowledged` |
///
/// Only state reported after the command was issued counts; what the mirror already showed
/// does not. The report is not tied to the command, though: if another controller causes the
/// target state in the same window, that counts too. A target state is remembered once seen,
/// even if the state moves on before the result arrives; [`pause`](Session::pause) and
/// [`play_tracks`](Session::play_tracks) are stricter, as their own documentation says.
///
/// # Examples
///
/// ```no_run
/// use tidalcon::Outcome;
///
/// # async fn run(session: tidalcon::Session) -> Result<(), tidalcon::Error> {
/// match session.play().await? {
///     Outcome::Confirmed => println!("playing"),
///     Outcome::Acknowledged => println!("accepted, but not playing yet"),
///     Outcome::Unconfirmed => println!("no answer: check the state before trying again"),
///     Outcome::Rejected(code) => println!("refused with code {code}"),
/// }
/// # Ok(()) }
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    /// The receiver returned result 0 and reported the command's target state.
    Confirmed,
    /// The receiver returned result 0, but the target state was not reported in time, or the
    /// command has no target state. The command was accepted, but this outcome says nothing
    /// about its effect, which may or may not be visible in the state already.
    Acknowledged,
    /// No result arrived in time, or the connection closed first. The command may or may not
    /// have taken effect. It is never retried for you; check the state before repeating it.
    Unconfirmed,
    /// The receiver returned this nonzero result code. Observed: `1002` (not possible in the
    /// current state, for example pausing when nothing is loaded) and `1003`. A rejected
    /// command can still have changed something, so trust the state over the code. Protocol
    /// §14.1 lists the known codes.
    Rejected(i64),
}

/// Where [`Session::play_tracks`] starts. Two different things, and neither is an entry id:
/// `index` counts into the list of tracks given, and `position` is time within that track.
///
/// # Examples
///
/// ```
/// use std::time::Duration;
///
/// // The third track, a minute and a half in.
/// let start = tidalcon::Start { index: 2, position: Duration::from_secs(90) };
/// assert_eq!(tidalcon::Start::default(), tidalcon::Start { index: 0, position: Duration::ZERO });
/// # let _ = start;
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Start {
    /// Which of the tracks to start at, counted from 0.
    pub index: usize,
    /// How far into that track to start. Sent as whole milliseconds. A position beyond the
    /// track's length has not been measured.
    pub position: Duration,
}

/// What [`Session::play_tracks`] created, and how the receiver answered.
///
/// The ids are private to the account: `Debug` output shows only how many entries there are.
///
/// # Examples
///
/// ```
/// use tidalcon::{LoadReceipt, Outcome};
///
/// let receipt = LoadReceipt { queue_id: "q".into(), entry_ids: vec!["a".into(), "b".into()], outcome: Outcome::Confirmed };
/// assert_eq!(receipt.index_of("b"), Some(1));
/// assert_eq!(receipt.index_of("someone else's"), None);
/// assert!(!format!("{receipt:?}").contains("\"a\""));
/// ```
#[derive(Clone, PartialEq, Eq)]
pub struct LoadReceipt {
    /// The queue at TIDAL's queue service. The receiver reports it in
    /// [`QueueRef::queue_id`](crate::QueueRef::queue_id) while it plays this queue.
    pub queue_id: String,
    /// One entry id per track given, in the same order.
    pub entry_ids: Vec<String>,
    /// How far the receiver confirmed the load.
    pub outcome: Outcome,
}

impl LoadReceipt {
    /// The position, in the list of tracks given, of the entry the receiver reports in
    /// [`Media::item_id`](crate::Media::item_id). `None` for an entry of another queue.
    pub fn index_of(&self, entry_id: &str) -> Option<usize> { self.entry_ids.iter().position(|e| e == entry_id) }
}

impl fmt::Debug for LoadReceipt {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LoadReceipt").field("entries", &self.entry_ids.len()).field("outcome", &self.outcome).finish_non_exhaustive()
    }
}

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

/// A state a command aims for, checked against notifications received after it was registered.
/// Most targets latch: once seen they stay met, whatever is reported next. Two do not:
///
/// * `Paused` is met only while the latest player report since the command is paused **and** the
///   command's result has arrived (`answered`). Reports reach the session in the order the
///   receiver sent them, so a paused report from before the command that a later one contradicts
///   cannot confirm a pause.
/// * `Started`: the entry reported current in the queue loaded, and after that a playing state.
///   `current` follows the media and queue reports, so a playing report read before the entry,
///   or after a queue another controller loaded meanwhile, does not count. This is a guarantee
///   about report order only: a playing report carries no item id. Once another queue
///   is reported (`foreign`), the entry cannot become current until the loaded queue is reported again.
///   `buffering`: the latest player report since the entry became current is a buffering one, and
///   the entry is still current. By the same order, one read before the entry does not count.
enum Target { Playing, Paused { held: bool }, Level(f64), Mute(bool), Started { queue: String, entry: String, foreign: bool, current: bool, buffering: bool } }

impl Target {
    fn met(&mut self, msg: &Incoming, answered: bool) -> bool {
        match (self, msg) {
            (Target::Paused { held }, Incoming::PlayerStatus(p)) => { *held = p.state == PlayerState::Paused; *held && answered }
            (Target::Paused { held }, _) => *held && answered,
            (Target::Started { queue, foreign, current, buffering, .. }, Incoming::Queue(q)) => { *foreign = q.queue_id != *queue; *current &= !*foreign; *buffering &= *current; false }
            (Target::Started { entry, foreign, current, buffering, .. }, Incoming::Media(m)) => { *current = !*foreign && m.item_id == *entry; *buffering &= *current; false }
            (Target::Started { current, buffering, .. }, Incoming::PlayerStatus(p)) => { *buffering = *current && p.state == PlayerState::Buffering; *current && p.state == PlayerState::Playing }
            (Target::Playing, Incoming::PlayerStatus(p)) => p.state == PlayerState::Playing,
            (Target::Level(level), Incoming::Device(d)) => (d.level - *level).abs() <= 0.005,
            (Target::Mute(mute), Incoming::Device(d)) => d.mute == *mute,
            _ => false,
        }
    }
}

/// The reply to a command's caller: its outcome once it was written, or why it never was.
/// Dropped unanswered when the connection closes first: the caller returns `Err(Closed)`.
type Reply = oneshot::Sender<Result<Outcome, Error>>;

/// A command on its way to the socket.
///
/// * `frame`: the command as JSON, serialised by its caller, so the task does no work between
///   the last check and the write.
/// * `load`: a `loadCloudQueue`, subject to `load_spacing`.
/// * `targets`: none means a result 0 is `Acknowledged` at once.
/// * `barrier`: written only behind a pong. The task writes a Ping carrying 8 bytes, random per
///   ping, and holds the job until it reads a Pong carrying them, or those of a job held after
///   it: everything the receiver sent before that Pong has then been read, so none of it can
///   count for the command, and the mirror the guard is compared with includes it. Each payload
///   is fresh, so a Pong for an earlier ping cannot match; a chance match is about 1 in 2^64.
/// * `guard`: what the mirror must show at the write.
/// * `cancel`: `Some` for the calls whose error promises that the command was not sent (`send_if`,
///   `load_prepared`); `None` for the released commands.
/// * `deadline`: the command's one deadline before and at its write, and after it unless the
///   entry it loads is buffering. The caller's value is a placeholder: the task sets it when it
///   picks the job up.
/// * `limit`: the later deadline of a start that is buffering, never before `deadline`. Set with it.
struct Job { id: u64, frame: String, load: bool, targets: Vec<Target>, barrier: bool, guard: Option<Guard>, cancel: Option<Cancel>, deadline: Instant, limit: Instant, reply: Reply }

impl Job {
    /// Settles a job that was never written and never will be: `why` for a call that promises
    /// an error, `Unconfirmed` (unwritten, as released) for a released command.
    fn lapse(self, why: Error) { let _ = self.reply.send(if self.cancel.is_some() { Err(why) } else { Ok(Outcome::Unconfirmed) }); }
}

/// What the owner asks the session task to do.
enum Request { Detach, Command(Box<Job>) }

/// Eight unpredictable bytes: the standard library's per-process random hash keys, a new pair per call.
fn fresh() -> [u8; 8] { RandomState::new().hash_one(0u8).to_be_bytes() }

/// `unmet`: the targets not yet seen; one leaves once seen, so a later contrary state cannot undo it.
/// `deadline` and `limit` as in [`Job`].
struct Pending { targeted: bool, unmet: Vec<Target>, result: Option<i64>, deadline: Instant, limit: Instant, reply: Reply }

impl Pending {
    /// When this settles with what it has: `limit` while the entry it loaded is buffering.
    fn due(&self) -> Instant { if self.unmet.iter().any(|t| matches!(t, Target::Started { buffering: true, .. })) { self.limit } else { self.deadline } }

    /// The outcome once settled at `now`.
    fn outcome(&self, now: Instant) -> Option<Outcome> {
        match self.result {
            Some(code) if code != 0 => Some(Outcome::Rejected(code)),
            Some(_) if !self.targeted => Some(Outcome::Acknowledged),
            Some(_) if self.unmet.is_empty() => Some(Outcome::Confirmed),
            // A device target is not waited for past the result: the receiver measured never reports it.
            Some(_) if now >= self.due() || self.unmet.iter().any(|t| matches!(t, Target::Level(_) | Target::Mute(_))) => Some(Outcome::Acknowledged),
            None if now >= self.due() => Some(Outcome::Unconfirmed),
            _ => None,
        }
    }
}

/// The commands awaiting an outcome, by request id. Pure: every step is given the time it happens at.
#[derive(Default)]
struct Tracker(HashMap<u64, Pending>);

impl Tracker {
    fn insert(&mut self, id: u64, targets: Vec<Target>, deadline: Instant, limit: Instant, reply: Reply) { self.0.insert(id, Pending { targeted: !targets.is_empty(), unmet: targets, result: None, deadline, limit, reply }); }
    fn next_deadline(&self) -> Option<Instant> { self.0.values().map(Pending::due).min() }

    /// Sends and removes every entry that has settled by `now`.
    fn settle(&mut self, now: Instant) {
        let done: Vec<_> = self.0.iter().filter_map(|(&id, p)| Some((id, p.outcome(now)?))).collect();
        for (id, outcome) in done { if let Some(p) = self.0.remove(&id) { let _ = p.reply.send(Ok(outcome)); } }
    }

    /// The level and mute flag `msg` shows the receiver took: `msg` is an in-time result 0 for a
    /// command whose device targets no report has met. The receiver measured never reports them.
    fn taken(&mut self, msg: &Incoming, now: Instant) -> (Option<f64>, Option<bool>) {
        self.settle(now);
        let Incoming::RequestResult { request_id, result_code: 0 } = msg else { return (None, None) };
        let unmet = self.0.get(request_id).map(|p| p.unmet.as_slice()).unwrap_or_default();
        (unmet.iter().find_map(|t| if let Target::Level(l) = t { Some(*l) } else { None }), unmet.iter().find_map(|t| if let Target::Mute(m) = t { Some(*m) } else { None }))
    }

    /// Settles what is overdue at `now` first, so a result or state arriving at or after a deadline
    /// cannot count for that command; then counts `msg` for the rest and settles again.
    /// A result for an unknown (settled or foreign) id is ignored.
    fn incoming(&mut self, msg: &Incoming, now: Instant) {
        self.settle(now);
        if let Incoming::RequestResult { request_id, result_code } = *msg && let Some(p) = self.0.get_mut(&request_id) { p.result = Some(result_code); }
        for p in self.0.values_mut() {
            let answered = p.result.is_some();
            p.unmet.retain_mut(|t| !t.met(msg, answered));
            // A start that plays past `deadline` was waited for because it was buffering. Its result
            // may be right behind the playing report, so that is waited for too, to the same limit.
            if now >= p.deadline && p.unmet.is_empty() { p.deadline = p.limit; }
        }
        self.settle(now);
    }

    /// Settles what is overdue at `now` by the rules (a stalled write can hold the loop past a
    /// deadline), then every remaining entry `Unconfirmed` (it may have reached the receiver).
    fn close(&mut self, now: Instant) { self.settle(now); for (_, p) in self.0.drain() { let _ = p.reply.send(Ok(Outcome::Unconfirmed)); } }
}

/// A controller's connection to one receiver.
///
/// Create one with [`Session::attach`]. While it lives, a background Tokio task owns the
/// connection: it keeps the [`State`] current, sends keepalive pings, and matches results to
/// commands. The commands and [`state`](Session::state) take `&self`, and a `Session` is
/// `Send + Sync`, so it can be shared between tasks (in an [`Arc`](std::sync::Arc), say) and
/// commands can be awaited concurrently. Only [`detach`](Session::detach) needs ownership;
/// [`close`](Session::close) does the same through `&self`.
///
/// A session ends when you call [`detach`](Session::detach) or [`close`](Session::close) or drop
/// it, when the receiver ends it, or when the connection is lost. It never reconnects: watch
/// [`State::connection`] and attach again if you need to.
///
/// Dropping the future of a command does not take the command back. Once issued it may still
/// be sent and take effect, so check the state before trying again. The exceptions are
/// [`send_if`](Session::send_if) and [`load_prepared`](Session::load_prepared): dropping one of
/// those before its write takes it back.
///
/// `Debug` output shows only whether the session was joined.
///
/// # Examples
///
/// Attach, lower the volume, and leave:
///
/// ```no_run
/// use tidalcon::{Outcome, Pin, Session};
///
/// # async fn run(stored_pin: &str) -> Result<(), tidalcon::Error> {
/// let addr = "192.0.2.10:2019".parse().unwrap();
/// let pin: Pin = stored_pin.parse()?;
/// let session = Session::attach(addr, pin, "123456789").await?;
/// if session.set_volume(0.2).await? != Outcome::Confirmed {
///     eprintln!("the volume change was not confirmed");
/// }
/// session.detach().await;
/// # Ok(()) }
/// ```
pub struct Session { joined: bool, session_id: String, queue_url: String, state: watch::Receiver<State>, requests: mpsc::Sender<Request>, task: JoinHandle<()> }

/// Shows only `joined`: never the user id or session id.
impl fmt::Debug for Session {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result { f.debug_struct("Session").field("joined", &self.joined).finish_non_exhaustive() }
}

impl Session {
    /// Connects to the receiver at `addr` and joins its session, with the default [`Options`].
    ///
    /// * `addr` comes from [`Receiver::addr`](crate::Receiver::addr).
    /// * `pin` comes from [`enroll`](crate::enroll). The connection is refused unless the
    ///   receiver presents exactly that certificate.
    /// * `user_id` is the TIDAL account's numeric user id, in decimal. It is the only
    ///   credential sent to join a session; any TIDAL login returns it alongside its tokens. It
    ///   is sent only after the pin has been verified.
    ///
    /// Attaching changes nothing on the receiver: playback continues, and other controllers
    /// stay attached. This returns as soon as the receiver admits the controller, without
    /// waiting for its full state: parts of [`state`](Session::state) may already be filled in,
    /// and others may follow shortly. Parts the receiver never reports stay `None`.
    ///
    /// # Errors
    ///
    /// See [`attach_with`](Session::attach_with).
    ///
    /// # Panics
    ///
    /// See [`attach_with`](Session::attach_with).
    ///
    /// # Examples
    ///
    /// Attach, then wait (briefly) for the receiver to say what it is playing:
    ///
    /// ```no_run
    /// use std::time::Duration;
    /// use tidalcon::Session;
    ///
    /// # async fn run(addr: std::net::SocketAddr, pin: tidalcon::Pin) -> Result<(), tidalcon::Error> {
    /// let session = Session::attach(addr, pin, "123456789").await?;
    /// let mut state = session.state();
    /// let known = tokio::time::timeout(Duration::from_secs(3), state.wait_for(|s| s.player.is_some())).await;
    /// match known {
    ///     Ok(Ok(state)) => println!("{:?}", state.player),
    ///     _ => println!("the receiver reported no player state"),
    /// }
    /// # Ok(()) }
    /// ```
    pub async fn attach(addr: SocketAddr, pin: Pin, user_id: &str) -> Result<Session, Error> { Session::attach_with(addr, pin, user_id, Options::default()).await }

    /// Connects to the receiver at `addr` and joins its session, with explicit [`Options`].
    ///
    /// Like [`attach`](Session::attach) in every other respect.
    ///
    /// Connecting (TCP, TLS and the WebSocket upgrade) is bounded by 10 seconds; the admission
    /// that follows by [`Options::admission_timeout`] (§14.2).
    ///
    /// # Errors
    ///
    /// * [`Error::InvalidArgument`], before connecting, if `user_id` is empty or not all ASCII
    ///   digits, if any timeout in `options` is zero, if any duration (or `load_spacing` plus
    ///   `command_timeout` or `start_timeout`) is too large to add to the current time,
    ///   or if [`Options::queue_url`] is not an `http` or `https` URL.
    /// * [`Error::Tls`] if the TCP connection or TLS handshake fails or times out.
    /// * [`Error::PinMismatch`] if the receiver's certificate is not `pin`. The user id was
    ///   not sent.
    /// * [`Error::WebSocket`] if the WebSocket upgrade fails or times out, or the admission
    ///   request cannot be written.
    /// * [`Error::AdmissionTimeout`] if the receiver does not answer in time.
    /// * [`Error::SessionError`] if the receiver refuses the admission.
    /// * [`Error::SessionEnded`] if the receiver ends the session during admission.
    /// * [`Error::Closed`] if the connection closes during admission.
    ///
    /// # Panics
    ///
    /// Panics if called outside a Tokio runtime with the I/O and time drivers enabled: it uses
    /// Tokio's network and timer types and spawns the session's background task.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// use std::time::Duration;
    /// use tidalcon::{Options, Session};
    ///
    /// # async fn run(addr: std::net::SocketAddr, pin: tidalcon::Pin) -> Result<(), tidalcon::Error> {
    /// let options = Options { admission_timeout: Duration::from_secs(5), ..Options::default() };
    /// let session = Session::attach_with(addr, pin, "123456789", options).await?;
    /// # Ok(()) }
    /// ```
    pub async fn attach_with(addr: SocketAddr, pin: Pin, user_id: &str, options: Options) -> Result<Session, Error> {
        if user_id.is_empty() || !user_id.bytes().all(|b| b.is_ascii_digit()) || !options.valid() { return Err(Error::InvalidArgument); }
        let mut ws = transport::connect(addr, pin).await?;
        let deadline = Instant::now() + options.admission_timeout;
        let start = Message::text(Command::StartSession { user_id: user_id.into() }.to_json());
        match timeout_at(deadline, ws.send(start)).await {
            // A write that cannot finish leaves no room for a Close frame: the socket is dropped.
            Err(_) => return Err(Error::AdmissionTimeout),
            Ok(Err(_)) => return Err(Error::WebSocket),
            Ok(Ok(())) => {}
        }
        let (joined, session_id, state) = match timeout_at(deadline, admission(&mut ws, deadline)).await.unwrap_or(Err(Error::AdmissionTimeout)) {
            Ok(admitted) => admitted,
            // Also flushes the reply to a peer's Close frame.
            Err(e) => { let _ = timeout(CLOSE_TIMEOUT, ws.close(None)).await; return Err(e) }
        };
        let (tx, rx) = watch::channel(state);
        let (requests, inbox) = mpsc::channel(16);
        // Built before the spawn: a task dropped before its first poll still publishes `Closed`.
        let end = Ending { state: tx, pending: Tracker::default(), held: Vec::new(), deferred: Vec::new(), last_load: None, spacing: options.load_spacing };
        let queue_url = options.queue_url.clone();
        let task = tokio::spawn(run(ws, end, inbox, options));
        Ok(Session { joined, session_id, queue_url, state: rx, requests, task })
    }

    /// Returns whether the receiver already had a session when this controller attached (§8.2).
    ///
    /// `true` is the normal case when something is or was recently playing. `false` is believed
    /// to mean the receiver had no session and created an empty one; it is not a refusal, and
    /// the session is usable.
    pub fn joined(&self) -> bool { self.joined }

    /// Returns the receiver's id for this session.
    ///
    /// It identifies a playback session, so treat it as private: this crate never logs it.
    pub fn session_id(&self) -> &str { &self.session_id }

    /// Returns a watch channel holding the receiver's [`State`].
    ///
    /// Every part of the state is `None` until the receiver reports it. Each call returns an
    /// independent [`watch::Receiver`]: use
    /// [`borrow`](watch::Receiver::borrow) for the current value,
    /// [`changed`](watch::Receiver::changed) to wait for the next change, and
    /// [`wait_for`](watch::Receiver::wait_for) to wait for a condition. A watch channel keeps
    /// only the latest value, so a slow reader skips intermediate states rather than falling
    /// behind.
    ///
    /// When the session ends, the final state (with [`Connection::Closed`]) stays readable.
    /// `Closed` is published before the session finishes closing the connection; a receiver that
    /// has not yet seen it gets `Ok(())` from its next `changed`, and an error from `changed`
    /// only after that, once its terminal duties have run and the watch sender has dropped.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # async fn run(session: tidalcon::Session) {
    /// let mut state = session.state();
    /// while state.changed().await.is_ok() {
    ///     println!("{:?}", state.borrow_and_update().player);
    /// }
    /// # }
    /// ```
    pub fn state(&self) -> watch::Receiver<State> { self.state.clone() }

    /// Resumes playback of what the receiver has loaded.
    ///
    /// [`Outcome::Confirmed`] once the receiver reports that it is playing. To start something
    /// when nothing is loaded, use [`play_track`](Session::play_track).
    ///
    /// When the receiver answers result 0 and sends no player report, as an idle receiver did in
    /// both trials recorded (protocol reference §9.1), the call waits the full
    /// [`Options::command_timeout`] and returns [`Outcome::Acknowledged`]. Check [`State::player`]
    /// first.
    ///
    /// # Errors
    ///
    /// [`Error::Closed`] if the session has already ended.
    pub async fn play(&self) -> Result<Outcome, Error> { self.command(|request_id| Command::Play { request_id }, vec![Target::Playing], false, None, None).await }
    /// Pauses playback.
    ///
    /// [`Outcome::Confirmed`] means the receiver returned result 0 for this command, and that
    /// the latest player report it sent after this call began, up to that result or later within
    /// the timeout, showed paused. Unlike the other commands, a paused report that a later report
    /// contradicts before the result arrives does not count.
    ///
    /// When the receiver answers result 0 and sends no player report, as an already paused WiiM
    /// did in the one trial (2026-11-28), the call waits the full [`Options::command_timeout`]
    /// and returns [`Outcome::Acknowledged`]. Check [`State::player`] first.
    ///
    /// # The barrier
    ///
    /// A paused state from before the call never confirms, whether the mirror already held it
    /// or it was still on its way. To make sure of the second, the pause is not sent at once:
    ///
    /// 1. a WebSocket Ping carrying eight fresh random bytes is written;
    /// 2. the session waits for a Pong carrying those bytes (or those of a later command
    ///    waiting the same way). Everything
    ///    the receiver sent before that Pong has then been read, and is not counted. A Pong
    ///    carrying anything else releases nothing;
    /// 3. only then is the pause registered and written.
    ///
    /// All three steps share the one [`Options::command_timeout`]. On the one receiver measured
    /// (a WiiM, 2026-11-28) the Pong echoed the payload exactly, 10 times of 10, 5 to 11 ms
    /// after the Ping; a pause sent behind it was followed 48 ms later by two paused reports and
    /// then the result.
    ///
    /// A receiver that does not echo Ping payloads can never be paused through this method:
    /// if the connection stays open, the outcome is [`Outcome::Unconfirmed`] at the timeout
    /// **and the pause was not sent**. (With [`Options::ping_timeout`] shorter than
    /// [`Options::command_timeout`] the session may close as a ping timeout first, giving
    /// [`Error::Closed`]; the pause was not sent then either.) None is known, but only one
    /// receiver was measured, and two Pings written back to back were not.
    ///
    /// While a pause waits for its Pong, other commands are not held back: one issued just
    /// after it can reach the receiver first.
    ///
    /// # What it does not say
    ///
    /// Not that this command caused the pause: another controller's pause in the same window
    /// reads the same. Nor that the receiver stays paused: check [`State`] for what came after.
    /// Pausing during the first two seconds of a load, while the receiver passes through a short
    /// paused report by itself, has not been measured.
    ///
    /// # Errors
    ///
    /// [`Error::Closed`] if the session has already ended, or ends while the pause is still
    /// waiting for its Pong: the pause was not sent.
    pub async fn pause(&self) -> Result<Outcome, Error> { self.command(|request_id| Command::Pause { request_id }, vec![Target::Paused { held: false }], true, None, None).await }
    /// Skips to the next item in the receiver's queue.
    ///
    /// The best outcome is [`Outcome::Acknowledged`]; watch [`State::media`] for the new track.
    ///
    /// # Errors
    ///
    /// [`Error::Closed`] if the session has already ended.
    pub async fn next(&self) -> Result<Outcome, Error> { self.command(|request_id| Command::Next { request_id }, vec![], false, None, None).await }
    /// Goes back to the previous item in the receiver's queue.
    ///
    /// The best outcome is [`Outcome::Acknowledged`]; watch [`State::media`] for the new track.
    ///
    /// # Errors
    ///
    /// [`Error::Closed`] if the session has already ended.
    pub async fn previous(&self) -> Result<Outcome, Error> { self.command(|request_id| Command::Previous { request_id }, vec![], false, None, None).await }
    /// Jumps to `position` in the current track, measured from its start.
    ///
    /// The position is sent as whole milliseconds (§9.2). The best outcome is
    /// [`Outcome::Acknowledged`]; watch [`PlayerStatus::progress_ms`](crate::PlayerStatus::progress_ms)
    /// for the new position. A position beyond the end of the track is not checked here.
    ///
    /// # Errors
    ///
    /// * [`Error::InvalidArgument`] if `position` is more than `u64::MAX` milliseconds.
    /// * [`Error::Closed`] if the session has already ended.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # async fn run(session: tidalcon::Session) -> Result<(), tidalcon::Error> {
    /// session.seek(std::time::Duration::from_secs(90)).await?;
    /// # Ok(()) }
    /// ```
    pub async fn seek(&self, position: Duration) -> Result<Outcome, Error> {
        let position_ms = u64::try_from(position.as_millis()).map_err(|_| Error::InvalidArgument)?;
        self.command(|request_id| Command::Seek { position_ms, request_id }, vec![], false, None, None).await
    }
    /// Sets the receiver's volume to `level`, on a scale from `0.0` (lowest) to `1.0` (highest).
    ///
    /// This asks for the device's own volume, not a per-controller one. [`Outcome::Confirmed`]
    /// if the receiver reports a level within 0.005 of the request. How a level maps to
    /// loudness is up to the device.
    ///
    /// The call settles when its result arrives: [`Outcome::Confirmed`] is result 0 and a matching device report read after the command was registered and before its own result;
    /// result 0 without one is [`Outcome::Acknowledged`] at once. It never waits for a report
    /// after the result. In trials on one receiver (a WiiM, 2026-11-28: 8 commands, paused and
    /// playing) no device report arrived within 15 s of these commands, though the change applied,
    /// so expect `Acknowledged` there. On result 0 with
    /// no such report, the value sent is written into [`State::device`] before the call returns,
    /// so the mirror shows what was set rather than what was last reported. That is the
    /// receiver's acceptance, not a reading of its output; a later report replaces it. Nothing is
    /// written if no device status was ever reported, or on any other outcome.
    ///
    /// # Errors
    ///
    /// * [`Error::InvalidArgument`] if `level` is outside `0.0..=1.0` or is NaN. Nothing is
    ///   sent.
    /// * [`Error::Closed`] if the session has already ended.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # async fn run(session: tidalcon::Session) -> Result<(), tidalcon::Error> {
    /// session.set_volume(0.25).await?; // 25%
    /// # Ok(()) }
    /// ```
    pub async fn set_volume(&self, level: f32) -> Result<Outcome, Error> {
        if !(0.0..=1.0).contains(&level) { return Err(Error::InvalidArgument); }
        // Via the shortest decimal, so 0.3 goes on the wire as 0.3, not 0.30000001192092896.
        let level: f64 = level.to_string().parse().map_err(|_| Error::InvalidArgument)?;
        self.command(|request_id| Command::SetVolume { level, request_id }, vec![Target::Level(level)], false, None, None).await
    }
    /// Asks the receiver to mute (`true`) or unmute (`false`).
    ///
    /// [`Outcome::Confirmed`] if the receiver reports the requested mute flag. That the
    /// output actually goes silent, and that the volume level is kept, has not been verified on
    /// a real device.
    ///
    /// The call settles when its result arrives: [`Outcome::Confirmed`] is result 0 and a matching device report read after the command was registered and before its own result;
    /// result 0 without one is [`Outcome::Acknowledged`] at once. See
    /// [`set_volume`](Session::set_volume) for what was measured, and for [`State::device`].
    ///
    /// # Errors
    ///
    /// [`Error::Closed`] if the session has already ended.
    pub async fn set_mute(&self, mute: bool) -> Result<Outcome, Error> { self.command(|request_id| Command::SetMute { mute, request_id }, vec![Target::Mute(mute)], false, None, None).await }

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
    /// Run against the simulator only: this call has not been sent to a real receiver.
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

    /// Starts playing `track`, replacing whatever the receiver was playing.
    ///
    /// This command, [`play_tracks`](Session::play_tracks) and
    /// [`prepare_tracks`](Session::prepare_tracks) are the ones that contact TIDAL's servers. It
    /// works in two steps:
    ///
    /// 1. it creates a queue holding just this track at TIDAL's queue service
    ///    ([`Options::queue_url`]), authenticated with `account`;
    /// 2. it tells the receiver to load that queue. The receiver then fetches the audio itself.
    ///
    /// The receiver needs the access token for that, so the token is handed to it (as the
    /// official apps do). No refresh token is ever sent. Whether playback continues after the
    /// token expires has not been measured. The request always asks for TIDAL's highest audio
    /// quality; there is no option to choose another.
    ///
    /// [`Outcome::Confirmed`] means that, before the timeout, the receiver returned result 0,
    /// reported this track's queue entry as current in the new queue and, after that, reported a
    /// playing state. A playing report read before the matching entry does not count; that is a
    /// guarantee about the order of reports, since a playing report names no item. Once seen, the
    /// state can already have moved on (to paused, say) when `Confirmed` is returned. Other controllers
    /// attached to the receiver, including the official apps, see the new track too.
    ///
    /// Each HTTP request to the queue service is bounded by 15 seconds, on top of
    /// [`Options::command_timeout`] for the receiver's answer, or [`Options::start_timeout`]
    /// while the receiver reports this track as buffering: a receiver in standby has to wake
    /// first, and one measured played 12.4 to 13.0 s after the load. Nothing is retried, and
    /// redirects are not followed. Do not call this again because a start is slow: a second load
    /// restarts it and creates a second queue, and was measured to play no sooner. With
    /// [`Options::load_spacing`] set, the load may first wait its turn. If its time runs out while
    /// it waits, the outcome is [`Outcome::Unconfirmed`] and the load was not sent.
    ///
    /// # Errors
    ///
    /// With any of these, nothing was sent to the receiver:
    ///
    /// * [`Error::InvalidArgument`] if the track id or the access token is empty. No request is
    ///   made.
    /// * [`Error::Closed`] if the session has ended. If it had ended before the call, no
    ///   request is made; if it ends while the queue is being created, the queue service has
    ///   already been contacted.
    /// * [`Error::Cloud`] if the queue service cannot be reached, answers with an error status
    ///   (reported in `status`), or sends a reply that cannot be understood; also if the
    ///   request cannot be built at all, for example because the token contains a line break.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// use std::time::Duration;
    /// use tidalcon::{Account, Error, Outcome, Track};
    ///
    /// # async fn run(session: tidalcon::Session, token: String) -> Result<(), Error> {
    /// let account = Account { access_token: token, country_code: "US".into() };
    /// let track = Track {
    ///     id: "1234567".into(),
    ///     title: "A Song".into(),
    ///     artists: vec!["An Artist".into()],
    ///     album: "An Album".into(),
    ///     duration: Duration::from_secs(215),
    /// };
    /// match session.play_track(&account, &track).await {
    ///     Ok(Outcome::Confirmed) => println!("playing"),
    ///     Ok(other) => println!("not confirmed: {other:?}"),
    ///     Err(Error::Cloud { status: Some(401) }) => println!("the access token was refused"),
    ///     Err(e) => return Err(e),
    /// }
    /// # Ok(()) }
    /// ```
    pub async fn play_track(&self, account: &Account, track: &Track) -> Result<Outcome, Error> {
        Ok(self.play_tracks(account, std::slice::from_ref(track), Start::default()).await?.outcome)
    }

    /// Starts playing a list of tracks, replacing whatever the receiver was playing. The
    /// receiver holds the list and plays through it by itself.
    ///
    /// Like [`play_track`](Session::play_track) in what it sends and to whom (read its notes on
    /// the access token, audio quality and time bounds), with a queue of every track in
    /// `tracks`, in order. `start` chooses the track playback starts at and the position within
    /// it; [`Start::default()`] is the first track from its beginning. Repeat and shuffle are
    /// sent off. With [`Options::load_spacing`] set, the load may first wait its turn. If its
    /// time runs out while it waits, the outcome is [`Outcome::Unconfirmed`] and the load was
    /// not sent.
    ///
    /// The [`LoadReceipt`] names the queue and its entries. The receiver reports the entry it
    /// is playing in [`Media::item_id`](crate::Media::item_id);
    /// [`LoadReceipt::index_of`] maps that back to a position in `tracks`. A track listed twice
    /// has two entries.
    ///
    /// [`LoadReceipt::outcome`] is [`Outcome::Confirmed`] when, before the timeout, the
    /// receiver returned result 0, reported the start entry as current in this queue and, after
    /// that, reported a playing state.
    ///
    /// # What you get back
    ///
    /// * **A receipt, whatever the receiver answered.** Once the session's task has begun
    ///   writing the load, the queue id and every entry id come back with the outcome: confirmed,
    ///   acknowledged, refused ([`Outcome::Rejected`]) or unanswered ([`Outcome::Unconfirmed`],
    ///   which is also what a failed write, or a connection lost while the load was pending,
    ///   gives). An unanswered load may still have started: read the [`State`] before loading again.
    /// * **An error, and no ids**, if the write of the load was never begun: see Errors. With
    ///   [`Error::Cloud`] or [`Error::Closed`] a queue may already exist at the queue service.
    ///   It is never loaded and this crate cannot delete it. With [`Options::load_spacing`] set
    ///   there is one more case: a load that ran out of time waiting its turn returns a receipt
    ///   with [`Outcome::Unconfirmed`], and was not written.
    /// * **Nothing, if you drop the future.** The queue may have been created, and a load already
    ///   handed to the connection may still play. Nothing is ever retried for you.
    ///
    /// # What was measured
    ///
    /// On one WiiM receiver, 2026-11-28, with queues of three and five tracks created by the
    /// requests this function sends (protocol reference, §24): the receiver advances from entry
    /// to entry with or without a controller attached; it reports each entry as it starts;
    /// `next` and `previous` move between entries; a start index and a start position are
    /// honoured; after the last entry it reported paused, and nothing more in the 30 seconds
    /// watched. This function itself, as released, has run against the simulator only.
    ///
    /// # Limits
    ///
    /// * At most [`MAX_TRACKS`](crate::MAX_TRACKS) tracks; a longer list is refused whole,
    ///   never shortened. Lists longer than five tracks are accepted but were never measured.
    /// * This crate offers no way to edit a queue once loaded. (The official apps do edit
    ///   theirs; those requests were not captured whole.) To change the list, load a new one.
    /// * What a track that cannot be played does to the list is unknown.
    /// * The entry ids are mapped to `tracks` by the order of the queue service's listing,
    ///   which was the order sent in every measured reply.
    ///
    /// # Errors
    ///
    /// With any of these, the load was never written to the receiver:
    ///
    /// * [`Error::InvalidArgument`] if `tracks` is empty or longer than
    ///   [`MAX_TRACKS`](crate::MAX_TRACKS), if any track id or the access token is empty, if
    ///   `start.index` is not an index into `tracks`, or if `start.position` does not fit in 64
    ///   bits of milliseconds. No request is made.
    /// * [`Error::Closed`] if the session has ended. If it had ended before the call, no
    ///   request is made; if it ends while the queue is being created, the queue exists at the
    ///   queue service and was never loaded.
    /// * [`Error::Cloud`] as for [`play_track`](Session::play_track); also, without a status, if
    ///   the queue service does not list exactly the tracks sent, in order, each under its own
    ///   entry id, with a matching total. The queue may then exist; it was not loaded.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// use tidalcon::{Account, Error, Outcome, Start, Track};
    ///
    /// # async fn run(session: tidalcon::Session, account: Account, album: Vec<Track>) -> Result<(), Error> {
    /// let receipt = session.play_tracks(&account, &album, Start::default()).await?;
    /// if receipt.outcome != Outcome::Confirmed {
    ///     println!("not confirmed: {:?}", receipt.outcome);
    /// }
    /// // Later: which track of the album is the receiver on?
    /// let state = session.state().borrow().clone();
    /// if let Some(index) = state.media.and_then(|m| receipt.index_of(&m.item_id)) {
    ///     println!("current: {}", album[index].title);
    /// }
    /// # Ok(()) }
    /// ```
    pub async fn play_tracks(&self, account: &Account, tracks: &[Track], start: Start) -> Result<LoadReceipt, Error> {
        // The start is checked before anything is created.
        if u64::try_from(start.position.as_millis()).is_err() || start.index >= tracks.len() { return Err(Error::InvalidArgument); }
        let prepared = self.prepare_tracks(account, tracks).await?;
        self.load(account, &prepared, start, None, None).await
    }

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
    /// Guarded loads have run against one real receiver, a Denon AVR-X1800H, from standby and
    /// awake (2026-12-22, eight loads; protocol reference, section 26).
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
        let started = Target::Started { queue: prepared.queue_id.clone(), entry: entry.clone(), foreign: false, current: false, buffering: false };
        let outcome = self.command(|request_id| Command::LoadCloudQueue { access_token, queue_url, queue_id, item_id, track: track_box, position_ms, request_id },
            vec![started], guard.is_some(), guard.cloned(), cancel.cloned()).await?;
        Ok(LoadReceipt { queue_id: prepared.queue_id.clone(), entry_ids: prepared.entry_ids.clone(), outcome })
    }

    fn closed(&self) -> bool { matches!(self.state.borrow().connection, Connection::Closed(_)) }

    /// Hands the command to the session task and waits for it to settle (bounded by `command_timeout`
    /// there). `Err(Closed)` if the connection closed before the command could be written; any
    /// other error is the task's reason for not writing it.
    async fn command(&self, make: impl FnOnce(u64) -> Command, targets: Vec<Target>, barrier: bool, guard: Option<Guard>, cancel: Option<Cancel>) -> Result<Outcome, Error> {
        if self.closed() { return Err(Error::Closed); }
        let id = NEXT_ID.fetch_add(1, Ordering::Relaxed);
        let (reply, outcome) = oneshot::channel();
        let command = make(id);
        let job = Job { id, load: matches!(command, Command::LoadCloudQueue { .. }), frame: command.to_json(), targets, barrier, guard, cancel, deadline: Instant::now(), limit: Instant::now(), reply };
        self.requests.send(Request::Command(Box::new(job))).await.map_err(|_| Error::Closed)?;
        outcome.await.unwrap_or(Err(Error::Closed))
    }

    /// Leaves the session and closes the connection. Playback is not affected.
    ///
    /// Only this controller leaves: the receiver keeps playing and other controllers stay
    /// attached. (The protocol's "end session for everyone" message is never sent.)
    ///
    /// Waits up to 3 seconds for a clean WebSocket close, then gives up and drops the
    /// connection. When this returns, [`State::connection`] is [`Connection::Closed`], with
    /// [`CloseReason::Detached`] unless the session had already ended for another reason.
    /// Commands already sent settle, normally as [`Outcome::Unconfirmed`]; commands not yet
    /// sent return [`Error::Closed`] (a `pause`, or with `load_spacing` a `play_track` or
    /// `play_tracks`, that was already out of time settles [`Outcome::Unconfirmed`]).
    ///
    /// Dropping a `Session` without calling this also detaches, in the background and without
    /// the 3 second bound: a write in progress is allowed to finish or time out first.
    ///
    /// # Panics
    ///
    /// Panics if called outside a Tokio runtime with the time driver enabled.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// use tidalcon::{CloseReason, Connection};
    ///
    /// # async fn run(session: tidalcon::Session) {
    /// let state = session.state();
    /// session.detach().await;
    /// assert_eq!(state.borrow().connection, Connection::Closed(CloseReason::Detached));
    /// # }
    /// ```
    pub async fn detach(mut self) {
        let detach = async { let _ = self.requests.send(Request::Detach).await; let _ = (&mut self.task).await; };
        if timeout(CLOSE_TIMEOUT, detach).await.is_err() { self.task.abort(); let _ = (&mut self.task).await; }
    }

    /// Leaves the session as [`detach`](Session::detach) does, without consuming it: it can be
    /// called while other futures still borrow the session (through an
    /// [`Arc`](std::sync::Arc), say).
    ///
    /// When it returns, the session's terminal duties have run: [`State::connection`] is
    /// [`Connection::Closed`], with [`CloseReason::Detached`] unless the session had already
    /// ended for another reason; every command in flight has settled as `detach` describes; and
    /// the WebSocket close handshake has finished or been abandoned. The background task releases
    /// the socket immediately afterwards; `close` does not wait for that (`detach`, which joins
    /// the task, does). A later command returns [`Error::Closed`], unless it refuses its
    /// arguments first (an [`Error::InvalidArgument`], say).
    ///
    /// It waits up to 3 seconds, then aborts the task and waits for its cleanup. That last wait
    /// has no bound of its own: it needs the runtime that runs the session's task to make
    /// progress, and the caller must not hold a read guard of the [`state`](Session::state)
    /// watch ([`borrow`](watch::Receiver::borrow)) across the `.await`. The same holds for
    /// `detach`, which also waits for the aborted task, and whose task also writes to that watch.
    ///
    /// Calling it again changes nothing and returns at once. After the session ended for another
    /// reason it changes nothing, and returns once the task has run its terminal duties.
    ///
    /// # Panics
    ///
    /// Panics if called outside a Tokio runtime with the time driver enabled.
    pub async fn close(&self) {
        // The task's `Ending` holds the only sender of the state watch. It is dropped as the task
        // ends, after its terminal duties and the close handshake (or by the abort, which runs
        // them from `Drop`); the task's socket is released just after, which this does not await.
        let ended = || { let mut state = self.state.clone(); async move { while state.changed().await.is_ok() {} } };
        let close = async { let _ = self.requests.send(Request::Detach).await; ended().await };
        if timeout(CLOSE_TIMEOUT, close).await.is_err() { self.task.abort(); ended().await }
    }
}

/// Reads until `notifySessionStarted`, applying the snapshot that precedes it. Frames read at or
/// after `deadline` are not processed (a stream of ready frames must not outrun the deadline).
async fn admission(ws: &mut Ws, deadline: Instant) -> Result<(bool, String, State), Error> {
    let mut state = State::new();
    loop {
        let frame = ws.next().await;
        if Instant::now() >= deadline { return Err(Error::AdmissionTimeout) }
        match frame {
            Some(Ok(Message::Text(text))) => match parse(&text) {
                Incoming::SessionStarted { joined, session_id } => return Ok((joined, session_id, state)),
                Incoming::SessionEnded => return Err(Error::SessionEnded),
                // An explicit refusal (§10.7); its code and payload are not kept.
                Incoming::SessionError { .. } => return Err(Error::SessionError),
                msg => { apply(&mut state, &msg); }
            },
            Some(Ok(Message::Close(_))) | Some(Err(_)) | None => return Err(Error::Closed),
            Some(Ok(_)) => {}
        }
    }
}

/// One write, bounded by `deadline` and by `keepalive`, the deadline of the oldest unanswered ping
/// if any. `None` if it finished; else the close reason: `PingTimeout` once `keepalive` has passed.
async fn write(ws: &mut Ws, message: Message, deadline: Instant, keepalive: Option<Instant>) -> Option<CloseReason> {
    if let Ok(Ok(())) = timeout_at(keepalive.map_or(deadline, |k| k.min(deadline)), ws.send(message)).await { return None }
    Some(if keepalive.is_some_and(|k| Instant::now() >= k) { CloseReason::PingTimeout } else { CloseReason::Transport })
}

/// The task's state that outlives a single pass of its loop: the mirror; the commands written
/// and awaiting a result (`pending`); the jobs held behind a ping, in the order their pings
/// were written (`held`); the loads waiting for `spacing` to pass since the latest load write
/// was begun (`deferred`, each with the time its wait ends; `last_load`). Its gate methods are
/// pure: each is given the time it runs at.
///
/// It also carries the task's terminal duties, run exactly once: from `end` on a normal exit,
/// or from `Drop` when the task is aborted (by `detach`) or otherwise dropped. It lives as long
/// as the task, so the watch sender drops when the task ends.
struct Ending { state: watch::Sender<State>, pending: Tracker, held: Vec<([u8; 8], Job)>, deferred: Vec<(Instant, Job)>, last_load: Option<Instant>, spacing: Duration }

impl Ending {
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
        self.pending.insert(job.id, job.targets, job.deadline, job.limit, job.reply);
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

    /// A picked-up job's `deadline` or `limit`: `timeout` from now, or for a load that must wait,
    /// from the end of that wait.
    fn deadline(&self, job: &Job, now: Instant, timeout: Duration) -> Instant { self.spaced(job, now).unwrap_or(now) + timeout }

    /// Takes out the oldest load whose spacing wait has ended at `now`. One at a time: the
    /// others stay in `deferred`, where a close finds them.
    fn due(&mut self, now: Instant) -> Option<Job> { let i = self.deferred.iter().position(|(at, _)| now >= *at)?; Some(self.deferred.remove(i).1) }

    /// How many held jobs, from the front, a pong carrying `payload` read at `now` releases.
    /// Overdue jobs are expired first, at that one reading of the clock: the echo of an expired
    /// job's ping releases nothing, whichever of timer and socket was polled first. A pong
    /// carrying a held job's payload answers that job's ping, so also every earlier one (a
    /// receiver may answer only its latest ping, RFC 6455 §5.5.3). Any other pong releases nothing.
    fn answered_by(&mut self, payload: &[u8], now: Instant) -> usize { self.expire(now); self.held.iter().position(|(p, _)| p[..] == *payload).map_or(0, |i| i + 1) }

    /// Publishes `Closed(reason)` unless already closed, settles overdue commands by the rules
    /// and every other pending command `Unconfirmed` (it may have reached the receiver). A job
    /// still held or deferred was never written: a new call's returns `Closed` (overdue or not: its pong
    /// may have been read while an earlier write stalled); a released command's is
    /// `Unconfirmed` if overdue, else its reply is dropped and the caller returns `Closed`.
    fn end(&mut self, reason: CloseReason) {
        // One reading of the clock, taken before anything is settled, decides what was overdue.
        let now = Instant::now();
        self.state.send_if_modified(|s| !matches!(s.connection, Connection::Closed(_)) && { s.connection = Connection::Closed(reason); true });
        self.pending.close(now);
        for job in self.held.drain(..).map(|(_, j)| j).chain(self.deferred.drain(..).map(|(_, j)| j)) { if now >= job.deadline { job.lapse(Error::Closed) } }
    }
}

/// Only an abort by `detach` (or a runtime shutdown) drops the task before `end`.
impl Drop for Ending { fn drop(&mut self) { self.end(CloseReason::Detached); } }

/// What the task does with the socket once it has a close reason.
enum Finish { Handshake, FlushReply, Drop }

/// The session task: the only owner of the socket. Ends at the first close reason.
/// Notifications processed after a command's entry was inserted, and before its deadline, count as fresh for it.
/// A ping left without a pong for `ping_timeout` closes it as `PingTimeout` (§6.3, §14.2); any pong
/// answers every ping sent before it. A barrier job goes out behind a ping of its own (`Job`); that ping
/// does not start the keepalive clock. Every write is bounded by its own deadline (a command's, or
/// `ping_timeout` for a ping) and by that keepalive deadline: one that does not finish closes the
/// connection as `PingTimeout` if the keepalive deadline passed, else as `Transport`. A load is
/// written no sooner than `load_spacing` after the one before it; while it waits, the loop keeps
/// reading, writing other commands, expiring deadlines and sending keepalives.
async fn run(mut ws: Ws, mut end: Ending, mut requests: mpsc::Receiver<Request>, options: Options) {
    let mut ping = tokio::time::interval_at(Instant::now() + options.ping_interval, options.ping_interval);
    // When the oldest ping still waiting for a pong was sent.
    let mut unanswered: Option<Instant> = None;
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
                    let answered = end.answered_by(&payload, Instant::now());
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
                    // From the end of its spacing wait, if it has one.
                    job.deadline = end.deadline(&job, now, options.command_timeout);
                    job.limit = end.deadline(&job, now, options.start_timeout.max(options.command_timeout));
                    // Registered before the write; a failed write leaves it to settle Unconfirmed below.
                    if let Some((message, deadline)) = end.admit(job, now) && let Some(reason) = write(&mut ws, message, deadline, keepalive).await { break (reason, Finish::Drop) }
                }
                Some(Request::Detach) | None => break (CloseReason::Detached, Finish::Handshake),
            },
            _ = tokio::time::sleep_until(wake.unwrap_or_else(Instant::now)), if wake.is_some() => {
                let now = Instant::now();
                end.pending.settle(now);
                end.expire(now);
                // One load whose wait is over per pass, so reads and keepalives get their turn: another
                // still due leaves `next_wake` in the past, and the loop comes straight back. Admitted
                // at a fresh reading of the clock: its deadline may have passed since `now` was read.
                if let Some(job) = end.due(now) && let Some((message, deadline)) = end.admit(job, Instant::now()) && let Some(reason) = write(&mut ws, message, deadline, keepalive).await { break (reason, Finish::Drop) }
            }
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
    end.end(reason);
    // Queued commands were never sent: dropping their reply makes the caller return `Err(Closed)`.
    requests.close();
    while requests.try_recv().is_ok() {}
    match finish {
        Finish::Handshake => { let _ = timeout(CLOSE_TIMEOUT, async { if ws.close(None).await.is_ok() { while let Some(Ok(_)) = ws.next().await {} } }).await; }
        Finish::FlushReply => { let _ = timeout(CLOSE_TIMEOUT, ws.flush()).await; }
        Finish::Drop => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::{DeviceStatus, PlayerStatus};

    const D: Duration = Duration::from_secs(15);
    /// How long a start may take while its entry is reported as buffering.
    const LIMIT: Duration = Duration::from_secs(30);

    fn result(request_id: u64, result_code: i64) -> Incoming { Incoming::RequestResult { request_id, result_code } }
    fn player(state: PlayerState) -> Incoming { Incoming::PlayerStatus(PlayerStatus { state, progress_ms: 0, duration_ms: 0 }) }

    /// A tracker holding command 1 with `target`, registered at `t0`; and its reply.
    fn one(target: Option<Target>, t0: Instant) -> (Tracker, oneshot::Receiver<Result<Outcome, Error>>) {
        let (reply, rx) = oneshot::channel();
        let mut tracker = Tracker::default();
        tracker.insert(1, target.into_iter().collect(), t0 + D, t0 + LIMIT, reply);
        (tracker, rx)
    }

    #[test]
    fn settles_by_the_rules() {
        let t0 = Instant::now();
        let ms = Duration::from_millis;
        let (mut t, mut rx) = one(Some(Target::Playing), t0);
        t.incoming(&player(PlayerState::Playing), t0 + ms(1));
        assert!(rx.try_recv().is_err(), "a state alone does not settle");
        t.incoming(&player(PlayerState::Paused), t0 + ms(2));
        t.incoming(&result(1, 0), t0 + ms(3));
        assert_eq!(rx.try_recv(), Ok(Ok(Outcome::Confirmed)), "latched");
        let (mut t, mut rx) = one(Some(Target::Level(0.3)), t0);
        t.incoming(&Incoming::Device(DeviceStatus { level: 0.3, mute: false }), t0 + ms(1));
        t.incoming(&result(1, 0), t0 + ms(2));
        assert_eq!(rx.try_recv(), Ok(Ok(Outcome::Confirmed)), "device report first");
        let (mut t, mut rx) = one(Some(Target::Level(0.3)), t0);
        t.incoming(&result(1, 0), t0 + ms(1));
        assert_eq!(rx.try_recv(), Ok(Ok(Outcome::Acknowledged)), "a device target settles at the result");
        let (mut t, mut rx) = one(None, t0);
        t.incoming(&result(2, 0), t0 + ms(1));
        assert!(rx.try_recv().is_err(), "another id");
        t.incoming(&result(1, 0), t0 + ms(2));
        assert_eq!(rx.try_recv(), Ok(Ok(Outcome::Acknowledged)));
        let (mut t, mut rx) = one(Some(Target::Mute(true)), t0);
        t.incoming(&result(1, 1002), t0 + ms(1));
        assert_eq!(rx.try_recv(), Ok(Ok(Outcome::Rejected(1002))));
        let (mut t, mut rx) = one(Some(Target::Playing), t0);
        t.incoming(&result(1, 0), t0 + ms(1));
        assert_eq!(t.next_deadline(), Some(t0 + D));
        t.settle(t0 + D - ms(1));
        assert!(rx.try_recv().is_err());
        t.settle(t0 + D);
        assert_eq!(rx.try_recv(), Ok(Ok(Outcome::Acknowledged)));
        assert_eq!(t.next_deadline(), None);
        let (mut t, mut rx) = one(Some(Target::Playing), t0);
        t.settle(t0 + D);
        assert_eq!(rx.try_recv(), Ok(Ok(Outcome::Unconfirmed)));
        let (mut t, mut rx) = one(Some(Target::Playing), t0);
        t.close(t0 + ms(1));
        assert_eq!(rx.try_recv(), Ok(Ok(Outcome::Unconfirmed)));
    }

    /// `pause` does not latch: the latest player report must be paused once the result is in.
    #[test]
    fn a_pause_needs_paused_to_be_the_latest_report_at_or_after_the_result() {
        let t0 = Instant::now();
        let ms = Duration::from_millis;
        let paused = || Some(Target::Paused { held: false });
        // A paused report from before the command, read after it, then contradicted: not confirmed.
        let (mut t, mut rx) = one(paused(), t0);
        t.incoming(&player(PlayerState::Paused), t0 + ms(1));
        t.incoming(&player(PlayerState::Playing), t0 + ms(2));
        t.incoming(&result(1, 0), t0 + ms(3));
        assert!(rx.try_recv().is_err(), "playing was the latest word when the result came");
        t.settle(t0 + D);
        assert_eq!(rx.try_recv(), Ok(Ok(Outcome::Acknowledged)));
        // The measured order: paused, then the result.
        let (mut t, mut rx) = one(paused(), t0);
        t.incoming(&player(PlayerState::Paused), t0 + ms(1));
        assert!(rx.try_recv().is_err(), "a state alone does not settle");
        t.incoming(&result(1, 0), t0 + ms(2));
        assert_eq!(rx.try_recv(), Ok(Ok(Outcome::Confirmed)));
        // The result first, the report after; and a report that is not a player report in between.
        let (mut t, mut rx) = one(paused(), t0);
        t.incoming(&result(1, 0), t0 + ms(1));
        t.incoming(&Incoming::Device(DeviceStatus { level: 0.3, mute: false }), t0 + ms(2));
        assert!(rx.try_recv().is_err());
        t.incoming(&player(PlayerState::Paused), t0 + ms(3));
        assert_eq!(rx.try_recv(), Ok(Ok(Outcome::Confirmed)));
    }

    /// `play_tracks`: the entry current in the queue loaded, then PLAYING. A playing report for
    /// an earlier entry, another entry, or another controller's queue does not count.
    #[test]
    fn a_start_needs_the_entry_then_playing_in_the_same_queue() {
        let t0 = Instant::now();
        let ms = Duration::from_millis;
        let media = |item: &str| Incoming::Media(crate::Media { item_id: item.into(), media_id: "42".into(), title: None, artists: vec![], album: None, duration_ms: None, image_url: None });
        let queue = |id: &str| Incoming::Queue(crate::QueueRef { queue_id: id.into(), repeat_mode: "OFF".into(), shuffled: false });
        let started = || Some(Target::Started { queue: "q".into(), entry: "e-1".into(), foreign: false, current: false, buffering: false });
        // The measured order: queue, entry, paused, buffering, result, entry again, playing.
        let (mut t, mut rx) = one(started(), t0);
        for (i, m) in [queue("q"), media("e-1"), player(PlayerState::Paused), player(PlayerState::Buffering), result(1, 0), media("e-1")].iter().enumerate() { t.incoming(m, t0 + ms(i as u64)); }
        assert!(rx.try_recv().is_err(), "not playing yet");
        t.incoming(&player(PlayerState::Playing), t0 + ms(9));
        assert_eq!(rx.try_recv(), Ok(Ok(Outcome::Confirmed)));
        // Another controller's queue arrives between the entry and the playing report.
        let (mut t, mut rx) = one(started(), t0);
        for (i, m) in [queue("q"), media("e-1"), result(1, 0), queue("theirs"), player(PlayerState::Playing)].iter().enumerate() { t.incoming(m, t0 + ms(i as u64)); }
        // A late repeat of the start entry's report does not make it current in their queue.
        t.incoming(&media("e-1"), t0 + ms(5));
        t.incoming(&player(PlayerState::Playing), t0 + ms(6));
        assert!(rx.try_recv().is_err(), "the playing reports belong to the other queue");
        // Only the loaded queue reported again, then the entry, then playing.
        for (i, m) in [queue("q"), player(PlayerState::Playing), media("e-1")].iter().enumerate() { t.incoming(m, t0 + ms(7 + i as u64)); }
        assert!(rx.try_recv().is_err(), "the entry was not reported again before that playing report");
        t.incoming(&player(PlayerState::Playing), t0 + ms(10));
        assert_eq!(rx.try_recv(), Ok(Ok(Outcome::Confirmed)));
    }

    /// A tracker holding command 1, a load whose entry a receiver in standby has reported as
    /// buffering, in the order and at the times measured (protocol §26): nothing plays yet.
    fn waking(t0: Instant) -> (Tracker, oneshot::Receiver<Result<Outcome, Error>>) {
        let (mut t, rx) = one(Some(Target::Started { queue: "q".into(), entry: "e-1".into(), foreign: false, current: false, buffering: false }), t0);
        for (at, m) in [(42, queue("q")), (42, player(PlayerState::Idle)), (369, media("e-1")), (369, player(PlayerState::Buffering))] { t.incoming(&m, t0 + Duration::from_millis(at)); }
        (t, rx)
    }

    /// A receiver in standby starts late but says at once that it is loading (protocol §26):
    /// while it says so the start is waited for past the command's deadline, to its own limit.
    #[test]
    fn a_start_that_is_buffering_is_waited_for_to_its_own_limit() {
        let (t0, s, ms) = (Instant::now(), Duration::from_secs, Duration::from_millis(1));
        for answered in [true, false] {
            let (mut t, mut rx) = waking(t0);
            if answered { t.incoming(&result(1, 0), t0 + s(1)); }
            t.settle(t0 + D);
            assert!(waiting(&mut rx), "still buffering at the command's deadline");
            assert_eq!(t.next_deadline(), Some(t0 + LIMIT));
            t.incoming(&player(PlayerState::Playing), t0 + s(20));
            if !answered { assert!(waiting(&mut rx), "it plays, and its result may be right behind"); t.incoming(&result(1, 0), t0 + s(21)); }
            assert_eq!(rx.try_recv(), Ok(Ok(Outcome::Confirmed)), "answered before it played: {answered}");
        }
        // It never plays: the limit ends the wait, and a playing report at the limit is too late.
        for (answered, outcome) in [(true, Outcome::Acknowledged), (false, Outcome::Unconfirmed)] {
            let (mut t, mut rx) = waking(t0);
            if answered { t.incoming(&result(1, 0), t0 + s(1)); }
            t.settle(t0 + LIMIT - ms);
            assert!(waiting(&mut rx));
            t.incoming(&player(PlayerState::Playing), t0 + LIMIT);
            assert_eq!(rx.try_recv(), Ok(Ok(outcome)));
        }
        // It plays past the deadline and never answers.
        let (mut t, mut rx) = waking(t0);
        t.incoming(&player(PlayerState::Playing), t0 + s(20));
        t.settle(t0 + LIMIT - ms);
        assert!(waiting(&mut rx));
        t.settle(t0 + LIMIT);
        assert_eq!(rx.try_recv(), Ok(Ok(Outcome::Unconfirmed)));
        // A refusal ends the wait at once.
        let (mut t, mut rx) = waking(t0);
        t.incoming(&result(1, 1003), t0 + s(20));
        assert_eq!(rx.try_recv(), Ok(Ok(Outcome::Rejected(1003))));
    }

    /// Only a buffering report of the entry loaded buys the longer wait, and only while it is
    /// the receiver's latest word.
    #[test]
    fn a_start_that_is_not_buffering_ends_at_the_commands_deadline() {
        let (t0, s) = (Instant::now(), Duration::from_secs);
        // Stopped buffering before the deadline: settled there. After it: settled at that report.
        for stops in [player(PlayerState::Paused), player(PlayerState::Idle), media("e-2"), queue("theirs")] {
            for (at, settles) in [(s(10), D), (s(20), s(20))] {
                let (mut t, mut rx) = waking(t0);
                t.incoming(&result(1, 0), t0 + s(1));
                t.incoming(&stops, t0 + at);
                t.settle(t0 + settles.max(at) - if at < D { Duration::from_millis(1) } else { Duration::ZERO });
                if at < D { assert!(waiting(&mut rx), "{stops:?} at {at:?}"); t.settle(t0 + settles); }
                assert_eq!(rx.try_recv(), Ok(Ok(Outcome::Acknowledged)), "{stops:?} at {at:?}");
            }
        }
        // The same entry reported again (measured, protocol §24) does not end the wait.
        let (mut t, mut rx) = waking(t0);
        t.incoming(&media("e-1"), t0 + s(10));
        t.settle(t0 + D);
        assert!(waiting(&mut rx));
        // A buffering report read before the entry belongs to what was loaded before.
        let (mut t, mut rx) = one(Some(Target::Started { queue: "q".into(), entry: "e-1".into(), foreign: false, current: false, buffering: false }), t0);
        for (i, m) in [player(PlayerState::Buffering), queue("q"), media("e-1")].iter().enumerate() { t.incoming(m, t0 + Duration::from_millis(i as u64)); }
        t.settle(t0 + D);
        assert_eq!(rx.try_recv(), Ok(Ok(Outcome::Unconfirmed)));
    }

    /// A write can stall past a deadline (the loop does not poll deadlines meanwhile): closing
    /// settles what is overdue by the rules first, then drains the rest `Unconfirmed`.
    #[test]
    fn close_settles_overdue_entries_by_the_rules() {
        let t0 = Instant::now();
        let (mut t, mut overdue) = one(Some(Target::Paused { held: false }), t0);
        let (reply, mut fresh) = oneshot::channel();
        t.insert(2, vec![Target::Paused { held: false }], t0 + 2 * D, t0 + 2 * D, reply);
        t.incoming(&result(1, 0), t0 + Duration::from_millis(1));
        t.incoming(&result(2, 0), t0 + Duration::from_millis(1));
        t.close(t0 + D + Duration::from_secs(3));
        assert_eq!(overdue.try_recv(), Ok(Ok(Outcome::Acknowledged)), "result 0, no target state, past its deadline");
        assert_eq!(fresh.try_recv(), Ok(Ok(Outcome::Unconfirmed)), "not yet expired");
    }

    #[test]
    fn a_result_after_the_deadline_does_not_count() {
        let t0 = Instant::now();
        let late = t0 + D + Duration::from_millis(1);
        for (target, code) in [(Some(Target::Paused { held: false }), 0), (None, 0), (Some(Target::Paused { held: false }), 1002)] {
            let (mut t, mut rx) = one(target, t0);
            t.incoming(&player(PlayerState::Paused), t0 + Duration::from_millis(1));
            t.incoming(&result(1, code), late);
            assert_eq!(rx.try_recv(), Ok(Ok(Outcome::Unconfirmed)), "result {code} at t > deadline");
        }
    }

    #[test]
    fn a_state_after_the_deadline_does_not_count() {
        let t0 = Instant::now();
        let (mut t, mut rx) = one(Some(Target::Paused { held: false }), t0);
        t.incoming(&result(1, 0), t0 + Duration::from_millis(1));
        t.incoming(&player(PlayerState::Paused), t0 + D + Duration::from_millis(1));
        assert_eq!(rx.try_recv(), Ok(Ok(Outcome::Acknowledged)));
    }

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

    fn ending(spacing: Duration) -> Ending { Ending { state: watch::channel(State::new()).0, pending: Tracker::default(), held: vec![], deferred: vec![], last_load: None, spacing } }

    /// A job with no targets, and its reply.
    fn job(id: u64, command: Command, barrier: bool, guard: Option<Guard>, cancel: Option<Cancel>, deadline: Instant) -> (Job, oneshot::Receiver<Result<Outcome, Error>>) {
        let (reply, rx) = oneshot::channel();
        (Job { id, load: matches!(command, Command::LoadCloudQueue { .. }), frame: command.to_json(), targets: vec![], barrier, guard, cancel, deadline, limit: deadline, reply }, rx)
    }

    fn pause(id: u64) -> Command { Command::Pause { request_id: id } }
    /// Unanswered and still owned by the task: neither settled nor dropped.
    fn waiting(rx: &mut oneshot::Receiver<Result<Outcome, Error>>) -> bool { matches!(rx.try_recv(), Err(oneshot::error::TryRecvError::Empty)) }

    /// The last check before the write: guard, then cancel flag. A refusal registers nothing.
    #[test]
    fn the_release_refuses_a_failed_guard_or_a_set_flag_and_registers_nothing() {
        let t0 = Instant::now();
        let mut e = ending(Duration::ZERO);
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
        let Some((Message::Ping(payload), _)) = e.admit(j, t0) else { panic!("a ping") };
        assert!(waiting(&mut rx));
        assert_eq!(e.answered_by(&payload, t0), 1, "its pong is matched");
        let (_, j) = e.held.remove(0);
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
        let mut e = ending(Duration::ZERO);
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
        let mut e = ending(Duration::ZERO);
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
        let mut e = ending(Duration::ZERO);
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
}
