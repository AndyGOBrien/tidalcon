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

/// Bound on the close handshake, in `detach` and when the session task closes the socket.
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

/// Sends and removes every pending entry that has settled by `now`.
fn settle(pending: &mut HashMap<u64, Pending>, now: Instant) {
    let done: Vec<_> = pending.iter().filter_map(|(&id, p)| Some((id, p.outcome(now)?))).collect();
    for (id, outcome) in done { if let Some(p) = pending.remove(&id) { let _ = p.reply.send(outcome); } }
}

pub struct Session { joined: bool, session_id: String, state: watch::Receiver<State>, requests: mpsc::Sender<Request>, task: JoinHandle<()> }

/// Shows only `joined`: never the user id or session id.
impl fmt::Debug for Session {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result { f.debug_struct("Session").field("joined", &self.joined).finish_non_exhaustive() }
}

impl Session {
    pub async fn attach(addr: SocketAddr, pin: Pin, user_id: &str) -> Result<Session, Error> { Session::attach_with(addr, pin, user_id, Options::default()).await }

    /// Connects with the pin, sends `startSession` and returns once `notifySessionStarted`
    /// arrives; the snapshot keeps arriving into the watch. `user_id` must be ASCII digits.
    pub async fn attach_with(addr: SocketAddr, pin: Pin, user_id: &str, options: Options) -> Result<Session, Error> {
        if user_id.is_empty() || !user_id.bytes().all(|b| b.is_ascii_digit()) { return Err(Error::InvalidArgument); }
        let mut ws = transport::connect(addr, pin).await?;
        let start = Command::StartSession { user_id: user_id.into() }.to_json();
        ws.send(Message::text(start)).await.map_err(|_| Error::WebSocket)?;
        let mut state = State::new();
        let deadline = Instant::now() + options.admission_timeout;
        let (joined, session_id) = loop {
            match timeout_at(deadline, ws.next()).await {
                Err(_) => { let _ = timeout(CLOSE_TIMEOUT, ws.close(None)).await; return Err(Error::AdmissionTimeout) }
                Ok(Some(Ok(Message::Text(text)))) => match parse(&text) {
                    Incoming::SessionStarted { joined, session_id } => break (joined, session_id),
                    Incoming::SessionEnded => return Err(Error::SessionEnded),
                    msg => { apply(&mut state, &msg); }
                },
                Ok(Some(Ok(_))) => {}
                Ok(_) => return Err(Error::Closed),
            }
        };
        let (tx, rx) = watch::channel(state);
        let (requests, inbox) = mpsc::channel(16);
        let task = tokio::spawn(run(ws, tx, inbox, options));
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

    /// Sends a Close frame (never `endSession`) and waits up to 3 s for the session task.
    /// The state becomes `Closed(Detached)` unless it was already closed.
    pub async fn detach(mut self) {
        let _ = self.requests.send(Request::Detach).await;
        if timeout(CLOSE_TIMEOUT, &mut self.task).await.is_err() { self.task.abort(); }
    }
}

/// The session task: the only owner of the socket. Ends at the first close reason.
/// Notifications processed after a command's entry was inserted count as fresh for it.
async fn run(mut ws: Ws, state: watch::Sender<State>, mut requests: mpsc::Receiver<Request>, options: Options) {
    let mut ping = tokio::time::interval_at(Instant::now() + options.ping_interval, options.ping_interval);
    let mut pending: HashMap<u64, Pending> = HashMap::new();
    let reason = loop {
        let deadline = pending.values().map(|p| p.deadline).min();
        tokio::select! {
            frame = ws.next() => match frame {
                Some(Ok(Message::Text(text))) => {
                    let msg = parse(&text);
                    state.send_if_modified(|s| apply(s, &msg));
                    // A result for an unknown (settled or foreign) id is ignored.
                    if let Incoming::RequestResult { request_id, result_code } = msg && let Some(p) = pending.get_mut(&request_id) { p.result = Some(result_code); }
                    for p in pending.values_mut() { if p.target.is_some_and(|t| t.met(&msg)) { p.seen = true; } }
                    settle(&mut pending, Instant::now());
                    if matches!(msg, Incoming::SessionEnded) { break CloseReason::SessionEnded }
                }
                Some(Ok(Message::Close(_))) | Some(Err(_)) | None => break CloseReason::Transport,
                Some(Ok(_)) => {} // Task 7: a Pong here records the time of the last pong.
            },
            // A dropped `Session` detaches too.
            request = requests.recv() => match request {
                Some(Request::Command { id, command, target, reply }) => {
                    // Registered before the write; a failed write leaves it to settle Unconfirmed below.
                    pending.insert(id, Pending { target, seen: false, result: None, deadline: Instant::now() + options.command_timeout, reply });
                    if ws.send(Message::text(command.to_json())).await.is_err() { break CloseReason::Transport }
                }
                Some(Request::Detach) | None => break CloseReason::Detached,
            },
            _ = tokio::time::sleep_until(deadline.unwrap_or_else(Instant::now)), if deadline.is_some() => settle(&mut pending, Instant::now()),
            _ = ping.tick() => {
                // Task 7: the ping timeout check (no pong for `ping_timeout` → PingTimeout) goes here.
                if ws.send(Message::Ping(Bytes::from_static(&[0; 4]))).await.is_err() { break CloseReason::Transport }
            }
        }
    };
    state.send_if_modified(|s| !matches!(s.connection, Connection::Closed(_)) && { s.connection = Connection::Closed(reason.clone()); true });
    // Pending commands may have reached the receiver: Unconfirmed. Queued ones were never sent:
    // dropping their reply makes the caller return `Err(Closed)`.
    for (_, p) in pending.drain() { let _ = p.reply.send(Outcome::Unconfirmed); }
    requests.close();
    while requests.try_recv().is_ok() {}
    if reason != CloseReason::Transport {
        let _ = timeout(CLOSE_TIMEOUT, async { if ws.close(None).await.is_ok() { while let Some(Ok(_)) = ws.next().await {} } }).await;
    }
}
