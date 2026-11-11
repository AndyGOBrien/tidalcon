//! Simulated receiver for tests (feature `sim`): a loopback TLS WebSocket server.
//! A simulator pass proves consistency with the protocol document only.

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

#[derive(Clone)]
pub struct SimConfig {
    pub joined: bool, pub session_id: String, pub snapshot: Vec<Value>,
    /// Offer TLS 1.2 only, so controllers verify a TLS 1.2 handshake signature (default: 1.2 and 1.3).
    pub tls12_only: bool,
}

impl Default for SimConfig {
    /// Joined session "1"; snapshot: queue, device (0.14, unmuted), media, player PAUSED 1000/200000; TLS 1.2 and 1.3.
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

/// A deviation from the default reply, for the next command only.
#[derive(Debug, Clone)]
pub enum Fault {
    /// State notifications only.
    NoResult,
    /// The result arrives this long after the state.
    LateResult(Duration),
    /// Only a result with this code; the state does not change.
    ResultCode(i64),
    /// Only result 0; the state does not change.
    NoState,
    /// The result before the state notifications.
    ResultBeforeState,
    /// `{not json` to the requester before the normal reply.
    MalformedJson,
    /// `{"command": "notifySomethingNew"}` to the requester before the normal reply.
    UnknownCommand,
    /// Nothing until `SimReceiver::release`, which sends only result 0; the state does not change.
    HeldResult,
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
                player["progress"] = 0.into();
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

/// Listens on `127.0.0.1`; dropping it closes the listener and every connection.
pub struct SimReceiver { addr: SocketAddr, pin: Pin, shared: Arc<Shared>, task: AbortHandle }

impl SimReceiver {
    /// Binds `127.0.0.1:0` with a fresh self-signed certificate that has no SAN (protocol §5.2).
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
            finished: AtomicUsize::new(0), closes: AtomicUsize::new(0), outgoing: Mutex::default(), held: Mutex::default() });
        let task = tokio::spawn(serve(listener, TlsAcceptor::from(Arc::new(tls)), shared.clone())).abort_handle();
        SimReceiver { addr, pin, shared, task }
    }
    pub fn addr(&self) -> SocketAddr { self.addr }
    pub fn pin(&self) -> Pin { self.pin }
    /// Every text message from any controller, in arrival order (non-JSON text as a JSON string),
    /// verbatim: `startSession`'s user id and `loadCloudQueue`'s access token included. Nothing else
    /// here (`SimConfig`'s `Debug`, the snapshot later admissions get) carries the token.
    pub fn received(&self) -> Vec<Value> { self.shared.received.lock().unwrap().clone() }
    /// Completed WebSocket upgrades (counted once the server side of the upgrade returned).
    pub fn upgrades(&self) -> usize { self.shared.upgrades.load(Ordering::SeqCst) }
    /// Decrypted application bytes read from all controllers (HTTP upgrade included).
    pub fn app_bytes(&self) -> usize { self.shared.app_bytes.load(Ordering::SeqCst) }
    /// Connections whose server-side handling has fully ended, failed TLS handshakes included.
    pub fn finished(&self) -> usize { self.shared.finished.load(Ordering::SeqCst) }
    /// Sends `message` to every connected controller; a state notification also becomes part of
    /// the snapshot later admissions get.
    pub fn broadcast(&self, message: Value) {
        let mut playback = self.shared.playback.lock().unwrap();
        playback.record(&message);
        self.shared.send(|_| true, &[message]);
    }
    /// `false`: drop each new connection once its TLS handshake is done, without answering the
    /// WebSocket upgrade.
    pub fn answer_upgrades(&self, answer: bool) { self.shared.upgrade.store(answer, Ordering::SeqCst); }
    /// `false`: stay silent on `startSession` (no `notifySessionStarted`, no snapshot).
    pub fn answer_admission(&self, answer: bool) { self.shared.admit.store(answer, Ordering::SeqCst); }
    /// Close frames received from controllers.
    pub fn closes(&self) -> usize { self.shared.closes.load(Ordering::SeqCst) }
    /// Applies `fault` to the next command from any controller, then reverts to the default.
    pub fn fault(&self, fault: Fault) { *self.shared.fault.lock().unwrap() = Some(fault); }
    /// Stops reading from every controller socket, current and future (after the WebSocket
    /// upgrade), so their writes back up. Messages to controllers still go out.
    pub fn stop_reading(&self) { self.shared.reading.store(false, Ordering::SeqCst); }
    /// Sends a WebSocket Close frame to every connected controller but keeps each TCP connection
    /// open (the controller's Close reply is still read and counted) until the sim is dropped.
    pub fn send_close(&self) { self.shared.post(|_| true, &[Out::CloseAndHold]); }
    /// While set, Ping frames from controllers are discarded unread, so none is answered.
    pub fn ignore_pings(&self, ignore: bool) { self.shared.ignore_pings.store(ignore, Ordering::SeqCst); }
    /// Ping frames discarded so far because of `ignore_pings`.
    pub fn ignored_pings(&self) -> usize { self.shared.ignored_pings.load(Ordering::SeqCst) }
    /// Sends a Ping frame (empty payload) to every connected controller.
    pub fn ping(&self) { self.shared.post(|_| true, &[Out::Send(Message::Ping(Default::default()))]); }
    /// Drops every controller connection without a Close frame.
    pub fn drop_connections(&self) { self.shared.post(|_| true, &[Out::Drop]); }
    /// Broadcasts `notifySessionEnded`.
    pub fn end_session(&self) { self.broadcast(json!({"command": "notifySessionEnded"})); }
    /// Sends every result withheld by `Fault::HeldResult` to its requester.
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
fn on_message(shared: &Shared, me: &Outgoing, value: &Value) {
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
    let Some((state, at)) = next.command(value) else { return };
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
/// discarding Ping frames while `ignore_pings` is set, and reads nothing once `stop_reading` was called.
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
        while this.ready.is_empty() {
            let mut chunk = [0; 8192];
            let mut raw = ReadBuf::new(&mut chunk);
            ready!(this.read_counted(cx, &mut raw))?;
            if raw.filled().is_empty() { break } // EOF; a partial frame is dropped
            this.raw.extend_from_slice(raw.filled());
            while let Some(len) = frame_len(&this.raw) {
                let frame: Vec<u8> = this.raw.drain(..len).collect();
                if frame[0] & 0x0f == 0x9 && this.shared.ignore_pings.load(Ordering::SeqCst) { this.shared.ignored_pings.fetch_add(1, Ordering::SeqCst); }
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
