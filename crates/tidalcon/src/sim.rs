//! A simulated receiver for tests (feature `sim`).
//!
//! [`SimReceiver`] listens on `127.0.0.1` and behaves like a TIDAL Connect receiver: real TLS
//! with a self-signed certificate, a real WebSocket, admission, state reports and command
//! results. A [`Session`](crate::Session) cannot tell the difference, so your tests exercise
//! the same code paths as production, with no hardware, account or network.
//!
//! It is built for testing how your application reacts to a receiver, including a misbehaving
//! one:
//!
//! * **Script the start.** [`SimConfig`] sets whether the controller joins an existing
//!   session and what state the receiver reports first.
//! * **Break one reply.** [`SimReceiver::fault`] makes the next command go wrong in a chosen
//!   way ([`Fault`]): no result, a refusal, a late result, garbage.
//! * **Start slowly.** [`Fault::SlowStart`] is a receiver in standby: it reports the track it
//!   was given as buffering at once, and plays it after a delay you choose.
//! * **Break the connection.** [`drop_connections`](SimReceiver::drop_connections),
//!   [`end_session`](SimReceiver::end_session), [`ignore_pings`](SimReceiver::ignore_pings)
//!   and friends produce each [`CloseReason`](crate::CloseReason).
//! * **Act as another controller.** [`broadcast`](SimReceiver::broadcast) pushes any state
//!   report to every attached controller.
//! * **Inspect.** [`received`](SimReceiver::received) returns every message the simulator was
//!   sent.
//!
//! By default each command gets a simplified, scripted reply: `play` and
//! `pause` report the new player state, `set_volume` and `set_mute` the new device status,
//! `seek` the new position, `next` and `previous` a new queue item at position 0, and
//! `play_track` a new queue, the track, a buffering state and then a playing state. Each is
//! followed or interleaved with result 0. The `play` and `pause` sequences copy the order
//! observed from a real receiver; the others are synthesized.
//!
//! The simulator is not a player. It has no real queue: `next` and `previous` invent a new
//! item id and keep the same track id and metadata. The position never advances by itself;
//! to test code that follows the position, send player reports with
//! [`broadcast`](SimReceiver::broadcast). It also assumes well-formed commands, and can panic
//! on malformed ones.
//!
//! <div class="warning">
//!
//! The simulator follows this crate's protocol document. Passing against it shows that your
//! code agrees with that document, not that it works with every real receiver.
//!
//! </div>
//!
//! # Examples
//!
//! ```
//! use tidalcon::sim::{Fault, SimConfig, SimReceiver};
//! use tidalcon::{Outcome, PlayerState, Session};
//!
//! # #[tokio::main(flavor = "current_thread")]
//! # async fn main() -> Result<(), tidalcon::Error> {
//! let sim = SimReceiver::start(SimConfig::default()).await;
//! let session = Session::attach(sim.addr(), sim.pin(), "12345").await?;
//! assert!(session.joined());
//!
//! // A well-behaved reply.
//! assert_eq!(session.play().await?, Outcome::Confirmed);
//! assert_eq!(session.state().borrow().player.as_ref().unwrap().state, PlayerState::Playing);
//!
//! // The next command is refused.
//! sim.fault(Fault::ResultCode(1002));
//! assert_eq!(session.pause().await?, Outcome::Rejected(1002));
//!
//! session.detach().await;
//! # Ok(()) }
//! ```
//!
//! [`Session::play_track`](crate::Session::play_track) also talks to TIDAL's queue service
//! over HTTP. To test it, run a local mock HTTP server and put its address in
//! [`Options::queue_url`](crate::Options::queue_url); this crate's own tests use the
//! `wiremock` crate for that (`tests/play_track.rs`).

use crate::Pin;
use futures_util::{SinkExt, StreamExt};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::net::SocketAddr;
use std::task::{Context, Poll, ready};
use std::time::Duration;
use std::{fmt, io};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;
use tokio::task::{AbortHandle, JoinSet};
use tokio_rustls::TlsAcceptor;
use tokio_tungstenite::tungstenite::Message;

/// How a [`SimReceiver`] starts out.
///
/// `Debug` output shows only `joined`, the snapshot length and `tls12_only`.
///
/// # Examples
///
/// A receiver with no session and nothing loaded:
///
/// ```
/// use tidalcon::sim::SimConfig;
///
/// let empty = SimConfig { joined: false, snapshot: vec![], ..SimConfig::default() };
/// ```
#[derive(Clone)]
pub struct SimConfig {
    /// What the simulator answers for [`Session::joined`](crate::Session::joined).
    pub joined: bool,
    /// What the simulator answers for [`Session::session_id`](crate::Session::session_id).
    pub session_id: String,
    /// The state reports sent to each controller right after admission, in this order, as raw
    /// protocol JSON (`notifyQueueChanged`, `notifyDeviceStatusChanged`, `notifyMediaChanged`,
    /// `notifyPlayerStatusChanged`). Later commands and broadcasts update it.
    pub snapshot: Vec<Value>,
    /// Offers TLS 1.2 only, to exercise a controller's TLS 1.2 path. Default: 1.2 and 1.3.
    pub tls12_only: bool,
}

impl Default for SimConfig {
    /// Returns a joined session with id `"1"` that has a track loaded and paused: a queue, a
    /// volume of 0.14 (unmuted), one track of 200 s, and a paused player at 1 s. TLS 1.2 and
    /// 1.3 are offered.
    fn default() -> SimConfig {
        SimConfig { joined: true, session_id: "1".into(), snapshot: vec![
            json!({"command": "notifyQueueChanged", "queueInfo": {"maxAfterSize": 10, "maxBeforeSize": 10, "queueId": "sim-queue-1", "repeatMode": "OFF", "shuffled": false}}),
            json!({"command": "notifyDeviceStatusChanged", "volume": {"level": 0.14, "mute": false}}),
            json!({"command": "notifyMediaChanged", "mediaInfo": {"itemId": "sim-item-1", "mediaId": "1",
                "metadata": {"albumTitle": "Sim Album", "artists": ["Sim Artist"], "duration": 200000, "title": "Sim Title"}}}),
            json!({"command": "notifyPlayerStatusChanged", "duration": 200000, "playerState": "PAUSED", "progress": 1000}),
        ], tls12_only: false }
    }
}

/// Shows only `joined`, the snapshot length and `tls12_only`: never the session id or payloads.
impl fmt::Debug for SimConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SimConfig").field("joined", &self.joined).field("snapshot_len", &self.snapshot.len()).field("tls12_only", &self.tls12_only).finish_non_exhaustive()
    }
}

/// A way for the simulator to answer one command wrongly, or slowly. Set with [`SimReceiver::fault`].
///
/// A fault applies to the next command only; after that the simulator behaves normally again.
/// The outcomes below are what a [`Session`](crate::Session) command with a target state
/// (such as `play`) returns.
#[derive(Debug, Clone)]
pub enum Fault {
    /// Sends the state reports but no result. The command settles as
    /// [`Outcome::Unconfirmed`](crate::Outcome::Unconfirmed) at its timeout.
    NoResult,
    /// Sends the state reports, then result 0 after this delay. `Confirmed` if the result
    /// arrives before the command's deadline, else `Unconfirmed`.
    LateResult(Duration),
    /// Sends only a result with this code, and changes no state. A nonzero code gives
    /// [`Outcome::Rejected`](crate::Outcome::Rejected); `0` behaves like [`Fault::NoState`].
    ResultCode(i64),
    /// Sends only result 0, and changes no state. The command settles as
    /// [`Outcome::Acknowledged`](crate::Outcome::Acknowledged) at its timeout (`set_volume` and
    /// `set_mute` at the result).
    NoState,
    /// Sends result 0 before the state reports instead of among or after them. Still
    /// `Confirmed`, except for `set_volume` and `set_mute`, which settle `Acknowledged` at the result.
    ResultBeforeState,
    /// Sends the text `{not json` to the requester, then the normal reply. A controller must
    /// ignore it.
    MalformedJson,
    /// Sends a message with an unknown command name to the requester, then the normal reply. A
    /// controller must ignore it.
    UnknownCommand,
    /// Sends nothing and changes no state until [`SimReceiver::release`] is called, which then
    /// sends only result 0. Use it to hold a command pending while the test does something
    /// else. The command's own timeout keeps running: unreleased, it settles as `Unconfirmed`.
    HeldResult,
    /// Answers a load as a receiver waking from standby does: the new queue, its entry, a
    /// buffering state and result 0 at once, and the playing state only after this delay.
    /// `Confirmed` if the delay is within [`Options::start_timeout`](crate::Options::start_timeout),
    /// else [`Outcome::Acknowledged`](crate::Outcome::Acknowledged) at that limit.
    ///
    /// If the queue, the entry or the player state is reported anew before the delay is over (a
    /// pause, another load, a [`broadcast`](SimReceiver::broadcast)), the playing state is never
    /// sent. A command that is not a load uses the fault up and is answered normally.
    SlowStart(Duration),
}

/// The notification kinds a snapshot is made of.
const STATE_KINDS: [&str; 4] = ["notifyQueueChanged", "notifyDeviceStatusChanged", "notifyMediaChanged", "notifyPlayerStatusChanged"];

/// What the receiver currently reports: its snapshot, at first the configured one. Each state
/// notification sent to every controller replaces the earlier ones of its kind (and goes last).
#[derive(Clone)]
struct Playback { snapshot: Vec<Value>, items: u64 }

impl Playback {
    fn record(&mut self, message: &Value) {
        if !STATE_KINDS.iter().any(|kind| message["command"] == *kind) { return }
        self.snapshot.retain(|m| m["command"] != message["command"]);
        self.snapshot.push(message.clone());
    }

    /// The latest notification of `kind`, else `default`.
    fn last(&self, kind: &str, default: Value) -> Value { self.snapshot.iter().rev().find(|m| m["command"] == kind).cloned().unwrap_or(default) }

    /// Applies one command (§9.1–9.3 orderings): the notifications to broadcast and the index
    /// among them where the result goes. `None` for anything that is not a known command.
    /// Parts the snapshot lacks start IDLE, 0.14 unmuted, item `sim-item-1`.
    fn command(&mut self, command: &Value) -> Option<(Vec<Value>, usize)> {
        let mut player = self.last("notifyPlayerStatusChanged", json!({"command": "notifyPlayerStatusChanged", "duration": 0, "playerState": "IDLE", "progress": 0}));
        let mut device = self.last("notifyDeviceStatusChanged", json!({"command": "notifyDeviceStatusChanged", "volume": {"level": 0.14, "mute": false}}));
        let mut media = self.last("notifyMediaChanged", json!({"command": "notifyMediaChanged", "mediaInfo": {"itemId": "sim-item-1", "mediaId": "1"}}));
        let (state, at) = match command["command"].as_str()? {
            "pause" => { player["playerState"] = "PAUSED".into(); (vec![player.clone(), player], 2) }
            "play" => { player["playerState"] = "PLAYING".into(); (vec![player.clone(), device, player], 1) }
            "setVolume" => { device["volume"]["level"] = command.get("level")?.clone(); (vec![device], 1) }
            "setMute" => { device["volume"]["mute"] = command.get("mute")?.clone(); (vec![device], 1) }
            "seek" => { player["progress"] = command.get("position")?.clone(); (vec![player], 1) }
            "next" | "previous" => {
                // Never the current item, whatever id the configured snapshot started with.
                let item = loop { self.items += 1; let id = format!("sim-item-{}", self.items); if media["mediaInfo"]["itemId"] != id.as_str() { break id } };
                media["mediaInfo"]["itemId"] = item.into();
                player["progress"] = 0.into();
                (vec![media, player], 2)
            }
            // Spec addendum "starting a track": the new queue, its media from `currentMediaInfo`, BUFFERING, PLAYING, then the result.
            "loadCloudQueue" => {
                let info = command.get("currentMediaInfo")?.clone();
                // The receiver reports its own spelling, `OFF`, for the lowercase load value (§§9.4/10.2).
                let mut reported = command.get("queueInfo")?.clone();
                reported["repeatMode"] = "OFF".into();
                let queue = json!({"command": "notifyQueueChanged", "queueInfo": reported});
                player["duration"] = info["metadata"]["duration"].as_u64().unwrap_or(0).into();
                // The receiver starts where the load says (measured 2026-11-28).
                player["progress"] = command.get("position").and_then(Value::as_u64).unwrap_or(0).into();
                player["playerState"] = "BUFFERING".into();
                let buffering = player.clone();
                player["playerState"] = "PLAYING".into();
                (vec![queue, json!({"command": "notifyMediaChanged", "mediaInfo": info}), buffering, player], 4)
            }
            _ => return None,
        };
        for m in &state { self.record(m); }
        Some((state, at))
    }
}

struct Shared {
    config: SimConfig, upgrade: AtomicBool, admit: AtomicBool, reading: AtomicBool, ignore_pings: AtomicBool, ignored_pings: AtomicUsize, fault: Mutex<Option<Fault>>, playback: Mutex<Playback>,
    received: Mutex<Vec<Value>>, upgrades: AtomicUsize, app_bytes: AtomicUsize, finished: AtomicUsize, closes: AtomicUsize,
    /// Outgoing channel of every upgraded connection; its task writes whatever arrives in order.
    outgoing: Mutex<Vec<Outgoing>>,
    /// Results withheld by `Fault::HeldResult`, with the requester's channel.
    held: Mutex<Vec<(Outgoing, Value)>>,
    /// Set by `before_pong`.
    before_pong: Mutex<Option<Value>>,
    /// Set by `hold_pings`; the Ping frames held meanwhile, oldest first; frames released, for the
    /// connection's reader; and that reader's waker.
    hold_pings: AtomicBool, held_pings: Mutex<Vec<Vec<u8>>>, released: Mutex<Vec<u8>>, reader: Mutex<Option<std::task::Waker>>,
}
type Outgoing = mpsc::UnboundedSender<Out>;

/// What a connection task is told to do.
#[derive(Clone)]
enum Out {
    Send(Message),
    /// Send a Close frame, then keep the TCP connection open until the sim is dropped.
    CloseAndHold,
    /// Drop the connection without a Close frame.
    Drop,
}

impl Shared {
    /// Queues `messages` on every connection `to` selects; prunes ended connections.
    fn send(&self, to: impl Fn(&Outgoing) -> bool, messages: &[Value]) {
        self.post(to, &messages.iter().map(|m| Out::Send(Message::text(m.to_string()))).collect::<Vec<_>>());
    }
    fn post(&self, to: impl Fn(&Outgoing) -> bool, outs: &[Out]) {
        self.outgoing.lock().unwrap().retain(|tx| !to(tx) || outs.iter().all(|o| tx.send(o.clone()).is_ok()));
    }
}

/// A simulated receiver listening on `127.0.0.1`.
///
/// Start one per test; each gets its own port and certificate, so tests can run in parallel.
/// Dropping it closes the listener and every connection. See the [module documentation](self)
/// for an example.
pub struct SimReceiver { addr: SocketAddr, pin: Pin, shared: Arc<Shared>, task: AbortHandle }

impl SimReceiver {
    /// Starts a simulator on a free loopback port, with a fresh self-signed certificate that,
    /// like a real receiver's, names no host (protocol §5.2).
    ///
    /// Must be called inside a Tokio runtime.
    ///
    /// # Panics
    ///
    /// Panics if it cannot bind a loopback port or generate its certificate.
    pub async fn start(config: SimConfig) -> SimReceiver {
        let (cert, key) = certificate();
        let pin = Pin(Sha256::digest(&cert).into());
        let versions: &[_] = if config.tls12_only { &[&rustls::version::TLS12] } else { rustls::DEFAULT_VERSIONS };
        let tls = rustls::ServerConfig::builder_with_provider(Arc::new(crate::transport::provider()))
            .with_protocol_versions(versions).expect("the provider supports TLS 1.2 and 1.3")
            .with_no_client_auth().with_single_cert(vec![cert], key).expect("rcgen key matches its certificate");
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind loopback");
        let addr = listener.local_addr().expect("bound address");
        let playback = Mutex::new(Playback { snapshot: config.snapshot.clone(), items: 1 });
        let shared = Arc::new(Shared { config, upgrade: AtomicBool::new(true), admit: AtomicBool::new(true), reading: AtomicBool::new(true), ignore_pings: AtomicBool::new(false), ignored_pings: AtomicUsize::new(0), fault: Mutex::default(), playback, received: Mutex::default(), upgrades: AtomicUsize::new(0), app_bytes: AtomicUsize::new(0),
            finished: AtomicUsize::new(0), closes: AtomicUsize::new(0), outgoing: Mutex::default(), held: Mutex::default(), before_pong: Mutex::default(), hold_pings: AtomicBool::new(false), held_pings: Mutex::default(), released: Mutex::default(), reader: Mutex::default() });
        let task = tokio::spawn(serve(listener, TlsAcceptor::from(Arc::new(tls)), shared.clone())).abort_handle();
        SimReceiver { addr, pin, shared, task }
    }
    /// Returns the address to attach to.
    pub fn addr(&self) -> SocketAddr { self.addr }
    /// Returns the pin of the simulator's certificate, as [`enroll`](crate::enroll) would.
    pub fn pin(&self) -> Pin { self.pin }
    /// Returns every text message received from any controller, in arrival order.
    ///
    /// Messages are verbatim (text that is not JSON appears as a JSON string), so they include
    /// the user id sent at admission and the access token sent by `play_track`. Nothing else
    /// the simulator exposes carries the token.
    ///
    /// # Examples
    ///
    /// ```
    /// # use tidalcon::sim::{SimConfig, SimReceiver};
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() -> Result<(), tidalcon::Error> {
    /// let sim = SimReceiver::start(SimConfig::default()).await;
    /// let session = tidalcon::Session::attach(sim.addr(), sim.pin(), "12345").await?;
    /// session.set_mute(true).await?;
    /// let last = sim.received().pop().unwrap();
    /// assert_eq!((&last["command"], &last["mute"]), (&"setMute".into(), &true.into()));
    /// # Ok(()) }
    /// ```
    pub fn received(&self) -> Vec<Value> { self.shared.received.lock().unwrap().clone() }
    /// Returns how many WebSocket upgrades have completed, that is, how many controller
    /// connections got as far as being able to send messages.
    pub fn upgrades(&self) -> usize { self.shared.upgrades.load(Ordering::SeqCst) }
    /// Returns how many decrypted bytes the simulator has read from all controllers, the HTTP
    /// upgrade included. Bytes a controller sent that were never read are not counted.
    pub fn app_bytes(&self) -> usize { self.shared.app_bytes.load(Ordering::SeqCst) }
    /// Returns how many connections have fully ended on the simulator's side, failed TLS
    /// handshakes included.
    pub fn finished(&self) -> usize { self.shared.finished.load(Ordering::SeqCst) }
    /// Sends `message` (raw protocol JSON) to every connected controller, as if the receiver's
    /// state had changed by itself or through another controller.
    ///
    /// A state report also replaces its kind in the snapshot that later admissions get.
    ///
    /// # Examples
    ///
    /// ```
    /// # use tidalcon::sim::{SimConfig, SimReceiver};
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() -> Result<(), tidalcon::Error> {
    /// let sim = SimReceiver::start(SimConfig::default()).await;
    /// let session = tidalcon::Session::attach(sim.addr(), sim.pin(), "12345").await?;
    /// let mut state = session.state();
    /// sim.broadcast(serde_json::json!({"command": "notifyDeviceStatusChanged", "volume": {"level": 0.5, "mute": true}}));
    /// let muted = state.wait_for(|s| s.device.as_ref().is_some_and(|d| d.mute)).await.is_ok();
    /// assert!(muted);
    /// # Ok(()) }
    /// ```
    pub fn broadcast(&self, message: Value) {
        let mut playback = self.shared.playback.lock().unwrap();
        playback.record(&message);
        self.shared.send(|_| true, &[message]);
    }
    /// With `false`, drops each new connection after its TLS handshake without answering the
    /// WebSocket upgrade, so attaching fails with [`Error::WebSocket`](crate::Error::WebSocket).
    pub fn answer_upgrades(&self, answer: bool) { self.shared.upgrade.store(answer, Ordering::SeqCst); }
    /// With `false`, stays silent when a controller asks to be admitted, so attaching fails
    /// with [`Error::AdmissionTimeout`](crate::Error::AdmissionTimeout).
    pub fn answer_admission(&self, answer: bool) { self.shared.admit.store(answer, Ordering::SeqCst); }
    /// Returns how many WebSocket Close frames the simulator has received from controllers. A clean
    /// [`detach`](crate::Session::detach) sends one.
    pub fn closes(&self) -> usize { self.shared.closes.load(Ordering::SeqCst) }
    /// Makes the simulator answer the next command, from any controller, with `fault`. The
    /// command after that is answered normally.
    pub fn fault(&self, fault: Fault) { *self.shared.fault.lock().unwrap() = Some(fault); }
    /// Stops reading from every controller connection, current and future, so that
    /// controllers' writes eventually stall. Messages to controllers still go out. This cannot
    /// be undone.
    pub fn stop_reading(&self) { self.shared.reading.store(false, Ordering::SeqCst); }
    /// Sends a WebSocket Close frame to every connected controller, which ends their sessions
    /// with [`CloseReason::Transport`](crate::CloseReason::Transport).
    ///
    /// The TCP connections stay open until the simulator is dropped, so each controller's
    /// Close reply is still read and counted by [`closes`](SimReceiver::closes).
    pub fn send_close(&self) { self.shared.post(|_| true, &[Out::CloseAndHold]); }
    /// While `true`, leaves controllers' keepalive pings unanswered, which ends their sessions
    /// with [`CloseReason::PingTimeout`](crate::CloseReason::PingTimeout) once
    /// [`Options::ping_timeout`](crate::Options::ping_timeout) has passed.
    pub fn ignore_pings(&self, ignore: bool) { self.shared.ignore_pings.store(ignore, Ordering::SeqCst); }
    /// Returns how many pings have been left unanswered because of
    /// [`ignore_pings`](SimReceiver::ignore_pings).
    pub fn ignored_pings(&self) -> usize { self.shared.ignored_pings.load(Ordering::SeqCst) }
    /// Stages `message` (raw protocol JSON): the controller whose Ping the simulator reads next
    /// is sent it just ahead of the Pong, once. Like [`broadcast`](SimReceiver::broadcast), a
    /// state report also replaces its kind in the snapshot.
    ///
    /// This is the report a receiver sent before it read the Ping: a controller that uses a
    /// Ping as a barrier (as [`Session::pause`](crate::Session::pause) does) reads it before the
    /// Pong.
    pub fn before_pong(&self, message: Value) { *self.shared.before_pong.lock().unwrap() = Some(message); }
    /// While set, a controller's Ping frames are neither answered nor dropped but kept, in the
    /// order they arrived, until [`release_ping`](SimReceiver::release_ping). Use it to decide
    /// which Ping gets its Pong, and when. Meant for a single connection.
    pub fn hold_pings(&self, hold: bool) { self.shared.hold_pings.store(hold, Ordering::SeqCst); }
    /// Returns how many Ping frames are being held.
    pub fn held_pings(&self) -> usize { self.shared.held_pings.lock().unwrap().len() }
    /// Lets the held Ping at `index` (0 is the oldest) through: it is answered with a Pong
    /// carrying its payload. The others stay held.
    ///
    /// # Panics
    ///
    /// Panics if no Ping is held at `index`.
    pub fn release_ping(&self, index: usize) {
        let frame = self.shared.held_pings.lock().unwrap().remove(index);
        self.shared.released.lock().unwrap().extend(frame);
        if let Some(reader) = self.shared.reader.lock().unwrap().take() { reader.wake(); }
    }
    /// Sends a WebSocket Pong frame carrying `payload` to every connected controller, answering
    /// no Ping: a receiver may send one at any time (RFC 6455 §5.5.3).
    pub fn pong(&self, payload: &[u8]) { self.shared.post(|_| true, &[Out::Send(Message::Pong(payload.to_vec().into()))]); }
    /// Sends a WebSocket Ping frame to every connected controller.
    pub fn ping(&self) { self.shared.post(|_| true, &[Out::Send(Message::Ping(Default::default()))]); }
    /// Cuts every controller connection without a Close frame, like a receiver losing power.
    /// Sessions end with [`CloseReason::Transport`](crate::CloseReason::Transport).
    pub fn drop_connections(&self) { self.shared.post(|_| true, &[Out::Drop]); }
    /// Tells every controller that the session has ended. Sessions end with
    /// [`CloseReason::SessionEnded`](crate::CloseReason::SessionEnded).
    pub fn end_session(&self) { self.broadcast(json!({"command": "notifySessionEnded"})); }
    /// Sends every result withheld by [`Fault::HeldResult`] to the controller waiting for it.
    pub fn release(&self) {
        for (to, result) in self.shared.held.lock().unwrap().drain(..) { let _ = to.send(Out::Send(Message::text(result.to_string()))); }
    }
}

impl Drop for SimReceiver { fn drop(&mut self) { self.task.abort(); } }

fn certificate() -> (CertificateDer<'static>, PrivateKeyDer<'static>) {
    let key = rcgen::KeyPair::generate().expect("generate key");
    let cert = rcgen::CertificateParams::default().self_signed(&key).expect("self-sign");
    (cert.der().clone(), PrivatePkcs8KeyDer::from(key.serialize_der()).into())
}

async fn serve(listener: TcpListener, acceptor: TlsAcceptor, shared: Arc<Shared>) {
    // Aborting this task drops the set, which aborts every connection task.
    let mut conns = JoinSet::new();
    while let Ok((tcp, _)) = listener.accept().await {
        while conns.try_join_next().is_some() {}
        conns.spawn(connection(acceptor.clone(), tcp, shared.clone()));
    }
}

async fn connection(acceptor: TlsAcceptor, tcp: TcpStream, shared: Arc<Shared>) {
    handle(acceptor, tcp, &shared).await;
    shared.finished.fetch_add(1, Ordering::SeqCst);
}

async fn handle(acceptor: TlsAcceptor, tcp: TcpStream, shared: &Arc<Shared>) {
    let Ok(tls) = acceptor.accept(tcp).await else { return };
    if !shared.upgrade.load(Ordering::SeqCst) { return }
    let Ok(mut ws) = tokio_tungstenite::accept_async(Counted { inner: tls, shared: shared.clone(), upgraded: false, raw: Vec::new(), ready: Vec::new() }).await else { return };
    ws.get_mut().upgraded = true;
    shared.upgrades.fetch_add(1, Ordering::SeqCst);
    let (me, mut outgoing) = mpsc::unbounded_channel();
    shared.outgoing.lock().unwrap().push(me.clone());
    // tungstenite answers Ping frames with Pong and completes the close handshake itself.
    let mut hold = false;
    loop {
        tokio::select! {
            msg = ws.next() => match msg {
                Some(Ok(Message::Text(text))) => {
                    let value = serde_json::from_str(&text).unwrap_or_else(|_| Value::String(text.to_string()));
                    shared.received.lock().unwrap().push(value.clone());
                    on_message(shared, &me, &value);
                }
                Some(Ok(Message::Close(_))) => { shared.closes.fetch_add(1, Ordering::SeqCst); }
                // tungstenite queued the Pong and writes it after the next message sent.
                Some(Ok(Message::Ping(_))) => {
                    let staged = shared.before_pong.lock().unwrap().take();
                    if let Some(message) = staged {
                        shared.playback.lock().unwrap().record(&message);
                        if ws.send(Message::text(message.to_string())).await.is_err() { break }
                    }
                    // The Pong goes out now: a later Pong of the test's own must not replace it.
                    if ws.flush().await.is_err() { break }
                }
                Some(Ok(_)) => {}
                Some(Err(_)) | None => break,
            },
            Some(out) = outgoing.recv() => match out {
                Out::Send(message) => if ws.send(message).await.is_err() { break },
                Out::CloseAndHold => { hold = true; if ws.send(Message::Close(None)).await.is_err() { break } }
                Out::Drop => return,
            },
        }
    }
    if hold { std::future::pending::<()>().await }
}

/// The receiver's reply to one controller message. `me` is the sender's outgoing channel.
/// State notifications go to every controller, results only to the requester (§7.2).
fn on_message(shared: &Arc<Shared>, me: &Outgoing, value: &Value) {
    if value["command"] == "startSession" {
        if !shared.admit.load(Ordering::SeqCst) { return; }
        let config = &shared.config;
        let snapshot = &shared.playback.lock().unwrap().snapshot;
        let mut admitted = vec![json!({"command": "notifySessionStarted", "joined": config.joined, "sessionId": config.session_id})];
        admitted.extend(snapshot.iter().cloned());
        shared.send(|tx| tx.same_channel(me), &admitted);
        // §16.5: the snapshot is re-sent to the controllers already connected.
        shared.send(|tx| !tx.same_channel(me), snapshot);
        return;
    }
    let Some(id) = value["requestId"].as_u64() else { return };
    // Held while replying, so concurrent commands from several controllers stay coherent.
    let mut playback = shared.playback.lock().unwrap();
    let mut next = playback.clone();
    let Some((mut state, at)) = next.command(value) else { return };
    let fault = shared.fault.lock().unwrap().take();
    let result = |code: i64| json!({"command": "notifyRequestResult", "requestId": id, "resultCode": code});
    let all = |messages: &[Value]| shared.send(|_| true, messages);
    let mine = |messages: &[Value]| shared.send(|tx| tx.same_channel(me), messages);
    match fault {
        Some(Fault::ResultCode(code)) => return mine(&[result(code)]),
        Some(Fault::NoState) => return mine(&[result(0)]),
        Some(Fault::HeldResult) => return shared.held.lock().unwrap().push((me.clone(), result(0))),
        _ => *playback = next,
    }
    match fault {
        Some(Fault::NoResult) => all(&state),
        Some(Fault::LateResult(delay)) => {
            all(&state);
            let (me, late) = (me.clone(), Message::text(result(0).to_string()));
            tokio::spawn(async move { tokio::time::sleep(delay).await; let _ = me.send(Out::Send(late)); });
        }
        Some(Fault::ResultBeforeState) => { mine(&[result(0)]); all(&state); }
        Some(Fault::SlowStart(delay)) if value["command"] == "loadCloudQueue" => {
            // The queue, the entry and BUFFERING now; PLAYING, the last report of a load, later.
            let playing = state.split_off(3);
            playback.record(&state[2]);
            all(&state);
            mine(&[result(0)]);
            let shared = shared.clone();
            tokio::spawn(async move {
                tokio::time::sleep(delay).await;
                let mut playback = shared.playback.lock().unwrap();
                if state.iter().all(|m| playback.snapshot.contains(m)) { playback.record(&playing[0]); shared.send(|_| true, &playing); }
            });
        }
        fault => {
            if matches!(fault, Some(Fault::MalformedJson)) { let _ = me.send(Out::Send(Message::text("{not json"))); }
            if matches!(fault, Some(Fault::UnknownCommand)) { mine(&[json!({"command": "notifySomethingNew"})]); }
            all(&state[..at]);
            mine(&[result(0)]);
            all(&state[at..]);
        }
    }
}

/// Counts decrypted bytes read from the controller. After the upgrade it hands on whole frames,
/// discarding Ping frames while `ignore_pings` is set, keeping them back while `hold_pings` is, and reads nothing once `stop_reading` was called.
struct Counted<S> { inner: S, shared: Arc<Shared>, upgraded: bool, raw: Vec<u8>, ready: Vec<u8> }

impl<S: AsyncRead + Unpin> Counted<S> {
    fn read_counted(&mut self, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
        let before = buf.filled().len();
        let poll = std::pin::Pin::new(&mut self.inner).poll_read(cx, buf);
        self.shared.app_bytes.fetch_add(buf.filled().len() - before, Ordering::SeqCst);
        poll
    }
}

impl<S: AsyncRead + Unpin> AsyncRead for Counted<S> {
    fn poll_read(mut self: std::pin::Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
        let this = &mut *self;
        if !this.upgraded { return this.read_counted(cx, buf) }
        // Never woken again: stopped for good.
        if !this.shared.reading.load(Ordering::SeqCst) { return Poll::Pending }
        // Held Pings that were released come first; the waker lets `release_ping` wake this read.
        *this.shared.reader.lock().unwrap() = Some(cx.waker().clone());
        this.ready.append(&mut this.shared.released.lock().unwrap());
        while this.ready.is_empty() {
            let mut chunk = [0; 8192];
            let mut raw = ReadBuf::new(&mut chunk);
            ready!(this.read_counted(cx, &mut raw))?;
            if raw.filled().is_empty() { break } // EOF; a partial frame is dropped
            this.raw.extend_from_slice(raw.filled());
            while let Some(len) = frame_len(&this.raw) {
                let frame: Vec<u8> = this.raw.drain(..len).collect();
                if frame[0] & 0x0f == 0x9 && this.shared.ignore_pings.load(Ordering::SeqCst) { this.shared.ignored_pings.fetch_add(1, Ordering::SeqCst); }
                else if frame[0] & 0x0f == 0x9 && this.shared.hold_pings.load(Ordering::SeqCst) { this.shared.held_pings.lock().unwrap().push(frame); }
                else { this.ready.extend(frame); }
            }
        }
        let n = this.ready.len().min(buf.remaining());
        buf.put_slice(&this.ready[..n]);
        this.ready.drain(..n);
        Poll::Ready(Ok(()))
    }
}

/// The length of the first WebSocket frame in `b`, once all of it has arrived (RFC 6455 §5.2).
fn frame_len(b: &[u8]) -> Option<usize> {
    let (head, len) = match *b.get(1)? & 0x7f {
        126 => (4, u64::from(u16::from_be_bytes(b.get(2..4)?.try_into().ok()?))),
        127 => (10, u64::from_be_bytes(b.get(2..10)?.try_into().ok()?)),
        n => (2, u64::from(n)),
    };
    let mask = if b[1] & 0x80 != 0 { 4 } else { 0 };
    let total = usize::try_from(len).ok()?.checked_add(head + mask)?;
    (b.len() >= total).then_some(total)
}

impl<S: AsyncWrite + Unpin> AsyncWrite for Counted<S> {
    fn poll_write(mut self: std::pin::Pin<&mut Self>, cx: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<usize>> { std::pin::Pin::new(&mut self.inner).poll_write(cx, buf) }
    fn poll_flush(mut self: std::pin::Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> { std::pin::Pin::new(&mut self.inner).poll_flush(cx) }
    fn poll_shutdown(mut self: std::pin::Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> { std::pin::Pin::new(&mut self.inner).poll_shutdown(cx) }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn certificate_has_no_subject_alt_name() {
        let (cert, _) = certificate();
        const SAN_OID: [u8; 5] = [0x06, 0x03, 0x55, 0x1d, 0x11]; // 2.5.29.17
        assert!(!cert.windows(5).any(|w| w == SAN_OID));
        let with_san = rcgen::CertificateParams::new(vec!["sim.local".to_owned()]).unwrap().self_signed(&rcgen::KeyPair::generate().unwrap()).unwrap();
        assert!(with_san.der().windows(5).any(|w| w == SAN_OID));
    }

    #[test]
    fn frame_len_waits_for_the_whole_frame() {
        assert_eq!(frame_len(&[0x89, 0x84, 1, 2, 3, 4, 0, 0, 0, 0]), Some(10));
        assert_eq!(frame_len(&[0x89, 0x84, 1, 2, 3, 4, 0, 0, 0]), None);
        assert_eq!(frame_len(&[0x8a, 0x00]), Some(2));
        assert_eq!(frame_len(&[0x81]), None);
        let mut f = vec![0x81, 0xfe, 0x01, 0x00, 0, 0, 0, 0];
        f.extend([0; 256]);
        assert_eq!((frame_len(&f), frame_len(&f[..263])), (Some(264), None));
        let mut f = vec![0x81, 0xff];
        f.extend(70000u64.to_be_bytes());
        f.extend(vec![0; 4 + 70000]);
        assert_eq!((frame_len(&f), frame_len(&f[..70013])), (Some(70014), None));
        assert_eq!(frame_len(&[0x81, 0x7f, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff]), None, "no overflow");
    }

    #[test]
    fn unknown_commands_change_nothing() {
        let mut playback = Playback { snapshot: SimConfig::default().snapshot, items: 1 };
        for command in [json!({"command": "endSession", "requestId": 1}), json!({"requestId": 2}), json!({"command": "setVolume", "requestId": 3})] {
            assert!(playback.command(&command).is_none(), "{command}");
        }
        assert_eq!(playback.snapshot, SimConfig::default().snapshot);
    }

    #[test]
    fn load_cloud_queue_starts_the_track() {
        let mut playback = Playback { snapshot: SimConfig::default().snapshot, items: 1 };
        let queue = json!({"maxAfterSize": 10, "maxBeforeSize": 10, "queueId": "q-1", "repeatMode": "off", "shuffled": false});
        let media = json!({"itemId": "item-9", "mediaId": "42", "mediaType": 0, "metadata": {"duration": 5000, "title": "T"}});
        let token = format!("fake-token-{}", 4711);
        let load = json!({"command": "loadCloudQueue", "requestId": 7, "queueInfo": queue, "currentMediaInfo": media, "contentServerInfo": {"authInfo": {"headerAuth": token}}});
        let player = |state: &str| json!({"command": "notifyPlayerStatusChanged", "duration": 5000, "playerState": state, "progress": 0});
        let (state, at) = playback.command(&load).unwrap();
        // The load carries the lowercase load value; the receiver reports its own uppercase spelling (§§9.4/10.2).
        let mut reported = queue.clone();
        reported["repeatMode"] = "OFF".into();
        let changed = json!({"command": "notifyQueueChanged", "queueInfo": reported});
        assert_eq!(state, [changed.clone(), json!({"command": "notifyMediaChanged", "mediaInfo": media}), player("BUFFERING"), player("PLAYING")]);
        assert_eq!(at, 4, "result last");
        assert_eq!(playback.last("notifyQueueChanged", Value::Null), changed, "the retained snapshot keeps the receiver spelling");
        assert!(!format!("{:?}", playback.snapshot).contains(&token), "the snapshot keeps no token");
        assert!(playback.command(&json!({"command": "loadCloudQueue", "requestId": 8})).is_none(), "malformed");
    }

    #[test]
    fn config_debug_hides_session_id_and_snapshot() {
        let config = SimConfig { joined: false, session_id: "fake-sid-90210".into(), snapshot: vec![json!({"command": "notifyX", "secret": "snapshot-marker-31337"}), json!({})], tls12_only: true };
        for text in [format!("{config:?}"), format!("{config:#?}")] {
            assert!(!text.contains("90210") && !text.contains("31337") && !text.contains("notifyX"), "{text}");
            assert!(text.contains("joined: false") && text.contains('2') && text.contains("tls12_only: true"), "{text}");
        }
    }
}
