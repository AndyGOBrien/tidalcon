//! Simulated receiver for tests (feature `sim`): a loopback TLS WebSocket server.
//! A simulator pass proves consistency with the protocol document only.

use crate::Pin;
use futures_util::{SinkExt, StreamExt};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::net::SocketAddr;
use std::task::{Context, Poll};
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
pub struct SimConfig { pub joined: bool, pub session_id: String, pub snapshot: Vec<Value> }

impl Default for SimConfig {
    /// Joined session "1"; snapshot: queue, device (0.14, unmuted), media, player PAUSED 1000/200000.
    fn default() -> SimConfig {
        SimConfig { joined: true, session_id: "1".into(), snapshot: vec![
            json!({"command": "notifyQueueChanged", "queueInfo": {"maxAfterSize": 10, "maxBeforeSize": 10, "queueId": "sim-queue-1", "repeatMode": "OFF", "shuffled": false}}),
            json!({"command": "notifyDeviceStatusChanged", "volume": {"level": 0.14, "mute": false}}),
            json!({"command": "notifyMediaChanged", "mediaInfo": {"itemId": "sim-item-1", "mediaId": "1",
                "metadata": {"albumTitle": "Sim Album", "artists": ["Sim Artist"], "duration": 200000, "title": "Sim Title"}}}),
            json!({"command": "notifyPlayerStatusChanged", "duration": 200000, "playerState": "PAUSED", "progress": 1000}),
        ] }
    }
}

/// Shows only `joined` and the snapshot length: never the session id or payloads.
impl fmt::Debug for SimConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SimConfig").field("joined", &self.joined).field("snapshot_len", &self.snapshot.len()).finish_non_exhaustive()
    }
}

struct Shared {
    config: SimConfig, admit: AtomicBool,
    received: Mutex<Vec<Value>>, upgrades: AtomicUsize, app_bytes: AtomicUsize, finished: AtomicUsize, closes: AtomicUsize,
    /// Outgoing channel of every upgraded connection; its task writes whatever arrives in order.
    outgoing: Mutex<Vec<Outgoing>>,
}
type Outgoing = mpsc::UnboundedSender<Message>;

impl Shared {
    /// Queues `messages` on every connection `to` selects; prunes ended connections.
    fn send(&self, to: impl Fn(&Outgoing) -> bool, messages: &[Value]) {
        self.outgoing.lock().unwrap().retain(|tx| !to(tx) || messages.iter().all(|m| tx.send(Message::text(m.to_string())).is_ok()));
    }
}

/// Listens on `127.0.0.1`; dropping it closes the listener and every connection.
pub struct SimReceiver { addr: SocketAddr, pin: Pin, shared: Arc<Shared>, task: AbortHandle }

impl SimReceiver {
    /// Binds `127.0.0.1:0` with a fresh self-signed certificate that has no SAN (protocol §5.2).
    pub async fn start(config: SimConfig) -> SimReceiver {
        let (cert, key) = certificate();
        let pin = Pin(Sha256::digest(&cert).into());
        let tls = rustls::ServerConfig::builder_with_provider(Arc::new(rustls::crypto::ring::default_provider()))
            .with_safe_default_protocol_versions().expect("ring supports the default versions")
            .with_no_client_auth().with_single_cert(vec![cert], key).expect("rcgen key matches its certificate");
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind loopback");
        let addr = listener.local_addr().expect("bound address");
        let shared = Arc::new(Shared { config, admit: AtomicBool::new(true), received: Mutex::default(), upgrades: AtomicUsize::new(0), app_bytes: AtomicUsize::new(0),
            finished: AtomicUsize::new(0), closes: AtomicUsize::new(0), outgoing: Mutex::default() });
        let task = tokio::spawn(serve(listener, TlsAcceptor::from(Arc::new(tls)), shared.clone())).abort_handle();
        SimReceiver { addr, pin, shared, task }
    }
    pub fn addr(&self) -> SocketAddr { self.addr }
    pub fn pin(&self) -> Pin { self.pin }
    /// Every text message from any controller, in arrival order (non-JSON text as a JSON string).
    pub fn received(&self) -> Vec<Value> { self.shared.received.lock().unwrap().clone() }
    /// Completed WebSocket upgrades (counted once the server side of the upgrade returned).
    pub fn upgrades(&self) -> usize { self.shared.upgrades.load(Ordering::SeqCst) }
    /// Decrypted application bytes read from all controllers (HTTP upgrade included).
    pub fn app_bytes(&self) -> usize { self.shared.app_bytes.load(Ordering::SeqCst) }
    /// Connections whose server-side handling has fully ended, failed TLS handshakes included.
    pub fn finished(&self) -> usize { self.shared.finished.load(Ordering::SeqCst) }
    /// Sends `message` to every connected controller.
    pub fn broadcast(&self, message: Value) { self.shared.send(|_| true, &[message]); }
    /// `false`: stay silent on `startSession` (no `notifySessionStarted`, no snapshot).
    pub fn answer_admission(&self, answer: bool) { self.shared.admit.store(answer, Ordering::SeqCst); }
    /// Close frames received from controllers.
    pub fn closes(&self) -> usize { self.shared.closes.load(Ordering::SeqCst) }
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
    let Ok(mut ws) = tokio_tungstenite::accept_async(Counted { inner: tls, shared: shared.clone() }).await else { return };
    shared.upgrades.fetch_add(1, Ordering::SeqCst);
    let (me, mut outgoing) = mpsc::unbounded_channel();
    shared.outgoing.lock().unwrap().push(me.clone());
    // tungstenite answers Ping frames with Pong and completes the close handshake itself.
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
                Some(Err(_)) | None => return,
            },
            Some(out) = outgoing.recv() => if ws.send(out).await.is_err() { return },
        }
    }
}

/// The receiver's reply to one controller message. `me` is the sender's outgoing channel.
fn on_message(shared: &Shared, me: &Outgoing, value: &Value) {
    if value["command"] == "startSession" && shared.admit.load(Ordering::SeqCst) {
        let config = &shared.config;
        let mut admitted = vec![json!({"command": "notifySessionStarted", "joined": config.joined, "sessionId": config.session_id})];
        admitted.extend(config.snapshot.iter().cloned());
        shared.send(|tx| tx.same_channel(me), &admitted);
        // §16.5: the snapshot is re-sent to the controllers already connected.
        shared.send(|tx| !tx.same_channel(me), &config.snapshot);
    }
}

/// Counts decrypted bytes read from the controller.
struct Counted<S> { inner: S, shared: Arc<Shared> }

impl<S: AsyncRead + Unpin> AsyncRead for Counted<S> {
    fn poll_read(mut self: std::pin::Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
        let before = buf.filled().len();
        let poll = std::pin::Pin::new(&mut self.inner).poll_read(cx, buf);
        self.shared.app_bytes.fetch_add(buf.filled().len() - before, Ordering::SeqCst);
        poll
    }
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
    fn config_debug_hides_session_id_and_snapshot() {
        let config = SimConfig { joined: false, session_id: "fake-sid-90210".into(), snapshot: vec![json!({"command": "notifyX", "secret": "snapshot-marker-31337"}), json!({})] };
        for text in [format!("{config:?}"), format!("{config:#?}")] {
            assert!(!text.contains("90210") && !text.contains("31337") && !text.contains("notifyX"), "{text}");
            assert!(text.contains("joined: false") && text.contains('2'), "{text}");
        }
    }
}
