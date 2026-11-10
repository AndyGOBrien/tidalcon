//! One attached session: admission (protocol §8), then a task that owns the socket,
//! mirrors state into a `watch`, sends keepalive pings (§6.3) and closes (§6.4).

use crate::protocol::{Command, Incoming, parse};
use crate::state::{CloseReason, Connection, State, apply};
use crate::transport::{self, Ws};
use crate::{Error, Pin};
use futures_util::{SinkExt, StreamExt};
use std::fmt;
use std::net::SocketAddr;
use std::time::Duration;
use tokio::sync::{mpsc, watch};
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

/// What the owner asks the session task to do.
enum Request { Detach }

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

    /// Sends a Close frame (never `endSession`) and waits up to 3 s for the session task.
    /// The state becomes `Closed(Detached)` unless it was already closed.
    pub async fn detach(mut self) {
        let _ = self.requests.send(Request::Detach).await;
        if timeout(CLOSE_TIMEOUT, &mut self.task).await.is_err() { self.task.abort(); }
    }
}

/// The session task: the only owner of the socket. Ends at the first close reason.
async fn run(mut ws: Ws, state: watch::Sender<State>, mut requests: mpsc::Receiver<Request>, options: Options) {
    let mut ping = tokio::time::interval_at(Instant::now() + options.ping_interval, options.ping_interval);
    let reason = loop {
        tokio::select! {
            frame = ws.next() => match frame {
                Some(Ok(Message::Text(text))) => {
                    let msg = parse(&text);
                    state.send_if_modified(|s| apply(s, &msg));
                    if matches!(msg, Incoming::SessionEnded) { break CloseReason::SessionEnded }
                }
                Some(Ok(Message::Close(_))) | Some(Err(_)) | None => break CloseReason::Transport,
                Some(Ok(_)) => {} // Task 7: a Pong here records the time of the last pong.
            },
            // A dropped `Session` detaches too.
            request = requests.recv() => match request { Some(Request::Detach) | None => break CloseReason::Detached },
            _ = ping.tick() => {
                // Task 7: the ping timeout check (no pong for `ping_timeout` → PingTimeout) goes here.
                if ws.send(Message::Ping(Bytes::from_static(&[0; 4]))).await.is_err() { break CloseReason::Transport }
            }
        }
    };
    state.send_if_modified(|s| !matches!(s.connection, Connection::Closed(_)) && { s.connection = Connection::Closed(reason.clone()); true });
    if reason != CloseReason::Transport {
        let _ = timeout(CLOSE_TIMEOUT, async { if ws.close(None).await.is_ok() { while let Some(Ok(_)) = ws.next().await {} } }).await;
    }
}
