//! One attached session: admission (protocol §8), then a task that owns the socket,
//! mirrors state into a `watch`, settles commands (§9.1), sends keepalive pings (§6.3)
//! and closes (§6.4).

use crate::protocol::{Command, Incoming, PlayerState, parse};
use crate::state::{CloseReason, Connection, State, apply};
use crate::transport::{self, Ws};
use crate::{Error, Pin};
use futures_util::{SinkExt, StreamExt};
use std::collections::HashMap;
use std::fmt;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;
use tokio::sync::{mpsc, oneshot, watch};
use tokio::task::JoinHandle;
use tokio::time::{Instant, timeout, timeout_at};
use tokio_tungstenite::tungstenite::{Bytes, Message};

/// Bound on the close handshake, on `detach`, and on each write that has no deadline of its own.
const CLOSE_TIMEOUT: Duration = Duration::from_secs(3);

#[derive(Debug, Clone)]
pub struct Options { pub admission_timeout: Duration, pub command_timeout: Duration, pub ping_interval: Duration, pub ping_timeout: Duration }

impl Default for Options {
    /// The measured values: 15 s admission and command timeouts, ping every 5 s, 15 s pong timeout.
    fn default() -> Options {
        let s = Duration::from_secs;
        Options { admission_timeout: s(15), command_timeout: s(15), ping_interval: s(5), ping_timeout: s(15) }
    }
}

impl Options {
    /// Every duration nonzero and usable as an offset from now.
    fn valid(&self) -> bool {
        let now = Instant::now();
        [self.admission_timeout, self.command_timeout, self.ping_interval, self.ping_timeout].into_iter().all(|d| !d.is_zero() && now.checked_add(d).is_some())
    }
}

/// Process-unique request ids (§7.2), never reused.
static NEXT_ID: AtomicU64 = AtomicU64::new(1);

/// How a command settled. `Confirmed`: result 0 and a fresh matching state; `Acknowledged`:
/// result 0 only; `Unconfirmed`: no result by the deadline or the connection closed;
/// `Rejected`: a nonzero result code.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome { Confirmed, Acknowledged, Unconfirmed, Rejected(i64) }

/// The state a command aims for, checked against notifications received after it was registered.
#[derive(Clone, Copy)]
enum Target { Playing, Paused, Level(f64), Mute(bool) }

impl Target {
    fn met(self, msg: &Incoming) -> bool {
        match (self, msg) {
            (Target::Playing, Incoming::PlayerStatus(p)) => p.state == PlayerState::Playing,
            (Target::Paused, Incoming::PlayerStatus(p)) => p.state == PlayerState::Paused,
            (Target::Level(level), Incoming::Device(d)) => (d.level - level).abs() <= 0.005,
            (Target::Mute(mute), Incoming::Device(d)) => d.mute == mute,
            _ => false,
        }
    }
}

/// What the owner asks the session task to do.
enum Request { Detach, Command { id: u64, command: Command, target: Option<Target>, reply: oneshot::Sender<Outcome> } }

struct Pending { target: Option<Target>, seen: bool, result: Option<i64>, deadline: Instant, reply: oneshot::Sender<Outcome> }

impl Pending {
    /// The outcome once settled at `now`; `seen` is latched, so a later contrary state cannot undo it.
    fn outcome(&self, now: Instant) -> Option<Outcome> {
        match self.result {
            Some(code) if code != 0 => Some(Outcome::Rejected(code)),
            Some(_) if self.target.is_none() => Some(Outcome::Acknowledged),
            Some(_) if self.seen => Some(Outcome::Confirmed),
            Some(_) if now >= self.deadline => Some(Outcome::Acknowledged),
            None if now >= self.deadline => Some(Outcome::Unconfirmed),
            _ => None,
        }
    }
}

/// The commands awaiting an outcome, by request id. Pure: every step is given the time it happens at.
#[derive(Default)]
struct Tracker(HashMap<u64, Pending>);

impl Tracker {
    fn insert(&mut self, id: u64, target: Option<Target>, deadline: Instant, reply: oneshot::Sender<Outcome>) { self.0.insert(id, Pending { target, seen: false, result: None, deadline, reply }); }
    fn next_deadline(&self) -> Option<Instant> { self.0.values().map(|p| p.deadline).min() }

    /// Sends and removes every entry that has settled by `now`.
    fn settle(&mut self, now: Instant) {
        let done: Vec<_> = self.0.iter().filter_map(|(&id, p)| Some((id, p.outcome(now)?))).collect();
        for (id, outcome) in done { if let Some(p) = self.0.remove(&id) { let _ = p.reply.send(outcome); } }
    }

    /// Settles what is overdue at `now` first, so a result or state arriving at or after a deadline
    /// cannot count for that command; then counts `msg` for the rest and settles again.
    /// A result for an unknown (settled or foreign) id is ignored.
    fn incoming(&mut self, msg: &Incoming, now: Instant) {
        self.settle(now);
        if let Incoming::RequestResult { request_id, result_code } = *msg && let Some(p) = self.0.get_mut(&request_id) { p.result = Some(result_code); }
        for p in self.0.values_mut() { if p.target.is_some_and(|t| t.met(msg)) { p.seen = true; } }
        self.settle(now);
    }

    /// Settles what is overdue at `now` by the rules (a stalled write can hold the loop past a
    /// deadline), then every remaining entry `Unconfirmed` (it may have reached the receiver).
    fn close(&mut self, now: Instant) { self.settle(now); for (_, p) in self.0.drain() { let _ = p.reply.send(Outcome::Unconfirmed); } }
}

pub struct Session { joined: bool, session_id: String, state: watch::Receiver<State>, requests: mpsc::Sender<Request>, task: JoinHandle<()> }

/// Shows only `joined`: never the user id or session id.
impl fmt::Debug for Session {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result { f.debug_struct("Session").field("joined", &self.joined).finish_non_exhaustive() }
}

impl Session {
    pub async fn attach(addr: SocketAddr, pin: Pin, user_id: &str) -> Result<Session, Error> { Session::attach_with(addr, pin, user_id, Options::default()).await }

    /// Connects with the pin, sends `startSession` and returns once `notifySessionStarted`
    /// arrives; the snapshot keeps arriving into the watch. `user_id` must be ASCII digits and
    /// every `options` duration nonzero and representable, else `InvalidArgument` before connecting.
    /// One `admission_timeout` deadline covers the `startSession` write and the wait (§14.2).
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
        let end = Ending { state: tx, pending: Tracker::default() };
        let task = tokio::spawn(run(ws, end, inbox, options));
        Ok(Session { joined, session_id, state: rx, requests, task })
    }

    /// True if the receiver reported joining an existing session (§8.2).
    pub fn joined(&self) -> bool { self.joined }
    pub fn session_id(&self) -> &str { &self.session_id }
    /// The mirror; every part is `None` until the receiver reports it.
    pub fn state(&self) -> watch::Receiver<State> { self.state.clone() }

    pub async fn play(&self) -> Result<Outcome, Error> { self.command(|request_id| Command::Play { request_id }, Some(Target::Playing)).await }
    pub async fn pause(&self) -> Result<Outcome, Error> { self.command(|request_id| Command::Pause { request_id }, Some(Target::Paused)).await }
    pub async fn next(&self) -> Result<Outcome, Error> { self.command(|request_id| Command::Next { request_id }, None).await }
    pub async fn previous(&self) -> Result<Outcome, Error> { self.command(|request_id| Command::Previous { request_id }, None).await }
    /// Sent as whole milliseconds (§9.2).
    pub async fn seek(&self, position: Duration) -> Result<Outcome, Error> {
        let position_ms = u64::try_from(position.as_millis()).map_err(|_| Error::InvalidArgument)?;
        self.command(|request_id| Command::Seek { position_ms, request_id }, None).await
    }
    /// `level` in `0.0..=1.0`; anything else (NaN included) is `InvalidArgument` and nothing is sent.
    pub async fn set_volume(&self, level: f32) -> Result<Outcome, Error> {
        if !(0.0..=1.0).contains(&level) { return Err(Error::InvalidArgument); }
        // Via the shortest decimal, so 0.3 goes on the wire as 0.3, not 0.30000001192092896.
        let level: f64 = level.to_string().parse().map_err(|_| Error::InvalidArgument)?;
        self.command(|request_id| Command::SetVolume { level, request_id }, Some(Target::Level(level))).await
    }
    pub async fn set_mute(&self, mute: bool) -> Result<Outcome, Error> { self.command(|request_id| Command::SetMute { mute, request_id }, Some(Target::Mute(mute))).await }

    /// Hands the command to the session task and waits for it to settle (bounded by `command_timeout`
    /// there). `Err(Closed)` if the connection closed before the command could be sent.
    async fn command(&self, make: impl FnOnce(u64) -> Command, target: Option<Target>) -> Result<Outcome, Error> {
        if matches!(self.state.borrow().connection, Connection::Closed(_)) { return Err(Error::Closed); }
        let id = NEXT_ID.fetch_add(1, Ordering::Relaxed);
        let (reply, outcome) = oneshot::channel();
        self.requests.send(Request::Command { id, command: make(id), target, reply }).await.map_err(|_| Error::Closed)?;
        outcome.await.map_err(|_| Error::Closed)
    }

    /// Sends a Close frame (never `endSession`) and waits up to 3 s for the session task, then
    /// aborts it. The state is `Closed(..)` when this returns: `Detached` unless it was already closed.
    pub async fn detach(mut self) {
        let detach = async { let _ = self.requests.send(Request::Detach).await; let _ = (&mut self.task).await; };
        if timeout(CLOSE_TIMEOUT, detach).await.is_err() { self.task.abort(); let _ = (&mut self.task).await; }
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

/// The task's terminal duties, run exactly once: from `end` on a normal exit, or from `Drop` when the
/// task is aborted (by `detach`) or otherwise dropped. Lives as long as the task, so the watch sender
/// drops when the task ends.
struct Ending { state: watch::Sender<State>, pending: Tracker }

impl Ending {
    /// Publishes `Closed(reason)` unless already closed, settles overdue commands by the rules
    /// and every other pending command `Unconfirmed` (it may have reached the receiver).
    fn end(&mut self, reason: CloseReason) {
        self.state.send_if_modified(|s| !matches!(s.connection, Connection::Closed(_)) && { s.connection = Connection::Closed(reason); true });
        self.pending.close(Instant::now());
    }
}

/// Only an abort by `detach` (or a runtime shutdown) drops the task before `end`.
impl Drop for Ending { fn drop(&mut self) { self.end(CloseReason::Detached); } }

/// What the task does with the socket once it has a close reason.
enum Finish { Handshake, FlushReply, Drop }

/// The session task: the only owner of the socket. Ends at the first close reason.
/// Notifications processed after a command's entry was inserted, and before its deadline, count as fresh for it.
/// A ping left without a pong for `ping_timeout` closes it as `PingTimeout` (§6.3, §14.2); any pong
/// answers every ping sent before it. Every write is bounded by its own deadline (a command's, or
/// `ping_timeout` for a ping) and by that keepalive deadline: one that does not finish closes the
/// connection as `PingTimeout` if the keepalive deadline passed, else as `Transport`.
async fn run(mut ws: Ws, mut end: Ending, mut requests: mpsc::Receiver<Request>, options: Options) {
    let mut ping = tokio::time::interval_at(Instant::now() + options.ping_interval, options.ping_interval);
    // When the oldest ping still waiting for a pong was sent.
    let mut unanswered: Option<Instant> = None;
    let pending = &mut end.pending;
    let (reason, finish) = loop {
        let deadline = pending.next_deadline();
        let keepalive = unanswered.map(|t| t + options.ping_timeout);
        tokio::select! {
            frame = ws.next() => match frame {
                Some(Ok(Message::Text(text))) => {
                    let msg = parse(&text);
                    let now = Instant::now();
                    end.state.send_if_modified(|s| apply(s, &msg));
                    pending.incoming(&msg, now);
                    if matches!(msg, Incoming::SessionEnded) { break (CloseReason::SessionEnded, Finish::Handshake) }
                }
                // tungstenite queued the Close reply; it still has to be flushed.
                Some(Ok(Message::Close(_))) => break (CloseReason::Transport, Finish::FlushReply),
                Some(Err(_)) | None => break (CloseReason::Transport, Finish::Drop),
                Some(Ok(Message::Pong(_))) => unanswered = None,
                Some(Ok(_)) => {}
            },
            // A dropped `Session` detaches too.
            request = requests.recv() => match request {
                Some(Request::Command { id, command, target, reply }) => {
                    // Registered before the write; a failed write leaves it to settle Unconfirmed below.
                    let deadline = Instant::now() + options.command_timeout;
                    pending.insert(id, target, deadline, reply);
                    if let Some(reason) = write(&mut ws, Message::text(command.to_json()), deadline, keepalive).await { break (reason, Finish::Drop) }
                }
                Some(Request::Detach) | None => break (CloseReason::Detached, Finish::Handshake),
            },
            _ = tokio::time::sleep_until(deadline.unwrap_or_else(Instant::now)), if deadline.is_some() => pending.settle(Instant::now()),
            _ = tokio::time::sleep_until(keepalive.unwrap_or_else(Instant::now)), if keepalive.is_some() => break (CloseReason::PingTimeout, Finish::Drop),
            _ = ping.tick() => {
                // No later than `ping_timeout` from now: the keepalive deadline is the ping's own.
                let keepalive = *unanswered.get_or_insert_with(Instant::now) + options.ping_timeout;
                if let Some(reason) = write(&mut ws, Message::Ping(Bytes::from_static(&[0; 4])), keepalive, Some(keepalive)).await { break (reason, Finish::Drop) }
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

    fn result(request_id: u64, result_code: i64) -> Incoming { Incoming::RequestResult { request_id, result_code } }
    fn player(state: PlayerState) -> Incoming { Incoming::PlayerStatus(PlayerStatus { state, progress_ms: 0, duration_ms: 0 }) }

    /// A tracker holding command 1 with `target`, registered at `t0`; and its reply.
    fn one(target: Option<Target>, t0: Instant) -> (Tracker, oneshot::Receiver<Outcome>) {
        let (reply, rx) = oneshot::channel();
        let mut tracker = Tracker::default();
        tracker.insert(1, target, t0 + D, reply);
        (tracker, rx)
    }

    #[test]
    fn settles_by_the_rules() {
        let t0 = Instant::now();
        let ms = Duration::from_millis;
        let (mut t, mut rx) = one(Some(Target::Paused), t0);
        t.incoming(&player(PlayerState::Paused), t0 + ms(1));
        assert!(rx.try_recv().is_err(), "a state alone does not settle");
        t.incoming(&player(PlayerState::Playing), t0 + ms(2));
        t.incoming(&result(1, 0), t0 + ms(3));
        assert_eq!(rx.try_recv(), Ok(Outcome::Confirmed), "latched");
        let (mut t, mut rx) = one(Some(Target::Level(0.3)), t0);
        t.incoming(&result(1, 0), t0 + ms(1));
        t.incoming(&Incoming::Device(DeviceStatus { level: 0.3, mute: false }), t0 + ms(2));
        assert_eq!(rx.try_recv(), Ok(Outcome::Confirmed), "result first");
        let (mut t, mut rx) = one(None, t0);
        t.incoming(&result(2, 0), t0 + ms(1));
        assert!(rx.try_recv().is_err(), "another id");
        t.incoming(&result(1, 0), t0 + ms(2));
        assert_eq!(rx.try_recv(), Ok(Outcome::Acknowledged));
        let (mut t, mut rx) = one(Some(Target::Mute(true)), t0);
        t.incoming(&result(1, 1002), t0 + ms(1));
        assert_eq!(rx.try_recv(), Ok(Outcome::Rejected(1002)));
        let (mut t, mut rx) = one(Some(Target::Mute(true)), t0);
        t.incoming(&result(1, 0), t0 + ms(1));
        assert_eq!(t.next_deadline(), Some(t0 + D));
        t.settle(t0 + D - ms(1));
        assert!(rx.try_recv().is_err());
        t.settle(t0 + D);
        assert_eq!(rx.try_recv(), Ok(Outcome::Acknowledged));
        assert_eq!(t.next_deadline(), None);
        let (mut t, mut rx) = one(Some(Target::Playing), t0);
        t.settle(t0 + D);
        assert_eq!(rx.try_recv(), Ok(Outcome::Unconfirmed));
        let (mut t, mut rx) = one(Some(Target::Playing), t0);
        t.close(t0 + ms(1));
        assert_eq!(rx.try_recv(), Ok(Outcome::Unconfirmed));
    }

    /// A write can stall past a deadline (the loop does not poll deadlines meanwhile): closing
    /// settles what is overdue by the rules first, then drains the rest `Unconfirmed`.
    #[test]
    fn close_settles_overdue_entries_by_the_rules() {
        let t0 = Instant::now();
        let (mut t, mut overdue) = one(Some(Target::Paused), t0);
        let (reply, mut fresh) = oneshot::channel();
        t.insert(2, Some(Target::Paused), t0 + 2 * D, reply);
        t.incoming(&result(1, 0), t0 + Duration::from_millis(1));
        t.incoming(&result(2, 0), t0 + Duration::from_millis(1));
        t.close(t0 + D + Duration::from_secs(3));
        assert_eq!(overdue.try_recv(), Ok(Outcome::Acknowledged), "result 0, no target state, past its deadline");
        assert_eq!(fresh.try_recv(), Ok(Outcome::Unconfirmed), "not yet expired");
    }

    #[test]
    fn a_result_after_the_deadline_does_not_count() {
        let t0 = Instant::now();
        let late = t0 + D + Duration::from_millis(1);
        for (target, code) in [(Some(Target::Paused), 0), (None, 0), (Some(Target::Paused), 1002)] {
            let (mut t, mut rx) = one(target, t0);
            t.incoming(&player(PlayerState::Paused), t0 + Duration::from_millis(1));
            t.incoming(&result(1, code), late);
            assert_eq!(rx.try_recv(), Ok(Outcome::Unconfirmed), "result {code} at t > deadline");
        }
    }

    #[test]
    fn a_state_after_the_deadline_does_not_count() {
        let t0 = Instant::now();
        let (mut t, mut rx) = one(Some(Target::Paused), t0);
        t.incoming(&result(1, 0), t0 + Duration::from_millis(1));
        t.incoming(&player(PlayerState::Paused), t0 + D + Duration::from_millis(1));
        assert_eq!(rx.try_recv(), Ok(Outcome::Acknowledged));
    }
}
