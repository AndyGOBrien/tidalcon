//! Pinned TLS and the WebSocket upgrade (protocol §5, §6.1, §16.4).

use crate::{Error, Pin};
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::crypto::{CryptoProvider, verify_tls12_signature, verify_tls13_signature};
use rustls::pki_types::{CertificateDer, ServerName, UnixTime};
use rustls::{CertificateError, DigitallySignedStruct, SignatureScheme};
use sha2::{Digest, Sha256};
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::net::TcpStream;
use tokio::time::{Instant, timeout_at};
use tokio_rustls::{TlsConnector, client::TlsStream};

pub(crate) type Ws = tokio_tungstenite::WebSocketStream<TlsStream<TcpStream>>;

/// Bound on TCP + TLS + WebSocket upgrade.
const TIMEOUT: Duration = Duration::from_secs(10);

/// Pins the leaf instead of chain and hostname validation, but keeps the handshake
/// signature checks that prove possession of the pinned key (§5.3). Records the leaf
/// hash it saw; with `expect` set, any other leaf fails the handshake.
#[derive(Debug)]
struct Pinned { expect: Option<Pin>, seen: Mutex<Option<Pin>>, provider: Arc<CryptoProvider> }

impl ServerCertVerifier for Pinned {
    fn verify_server_cert(&self, end_entity: &CertificateDer<'_>, _: &[CertificateDer<'_>], _: &ServerName<'_>, _: &[u8], _: UnixTime) -> Result<ServerCertVerified, rustls::Error> {
        let pin = Pin(Sha256::digest(end_entity).into());
        *self.seen.lock().unwrap() = Some(pin);
        match self.expect {
            Some(expect) if expect != pin => Err(rustls::Error::InvalidCertificate(CertificateError::ApplicationVerificationFailure)),
            _ => Ok(ServerCertVerified::assertion()),
        }
    }
    fn verify_tls12_signature(&self, message: &[u8], cert: &CertificateDer<'_>, dss: &DigitallySignedStruct) -> Result<HandshakeSignatureValid, rustls::Error> {
        verify_tls12_signature(message, cert, dss, &self.provider.signature_verification_algorithms)
    }
    fn verify_tls13_signature(&self, message: &[u8], cert: &CertificateDer<'_>, dss: &DigitallySignedStruct) -> Result<HandshakeSignatureValid, rustls::Error> {
        verify_tls13_signature(message, cert, dss, &self.provider.signature_verification_algorithms)
    }
    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> { self.provider.signature_verification_algorithms.supported_schemes() }
}

#[cfg(not(any(feature = "ring", feature = "aws-lc-rs")))]
compile_error!("tidalcon needs a rustls crypto provider: enable feature `ring` (default) or `aws-lc-rs`");

/// The crypto provider, always passed explicitly (never installed as the process default):
/// ring with feature `ring`, else aws-lc-rs.
pub(crate) fn provider() -> CryptoProvider {
    #[cfg(feature = "ring")] return rustls::crypto::ring::default_provider();
    #[cfg(not(feature = "ring"))] return rustls::crypto::aws_lc_rs::default_provider();
}

/// TCP connect and TLS handshake (TLS 1.2+, `provider()`, no ALPN; an IP server name sends no SNI).
/// Returns the stream and the leaf pin. A leaf other than `expect` is `PinMismatch`.
async fn handshake(addr: SocketAddr, expect: Option<Pin>, deadline: Instant) -> Result<(TlsStream<TcpStream>, Pin), Error> {
    let provider = Arc::new(provider());
    let verifier = Arc::new(Pinned { expect, seen: Mutex::new(None), provider: provider.clone() });
    let config = rustls::ClientConfig::builder_with_provider(provider).with_safe_default_protocol_versions().expect("the provider supports the default versions")
        .dangerous().with_custom_certificate_verifier(verifier.clone()).with_no_client_auth();
    let tls = async {
        let tcp = TcpStream::connect(addr).await.ok()?;
        TlsConnector::from(Arc::new(config)).connect(ServerName::IpAddress(addr.ip().into()), tcp).await.ok()
    };
    let stream = timeout_at(deadline, tls).await.ok().flatten();
    let seen = *verifier.seen.lock().unwrap();
    match (stream, seen) {
        (Some(stream), Some(pin)) => Ok((stream, pin)),
        (None, Some(pin)) if expect.is_some_and(|e| e != pin) => Err(Error::PinMismatch),
        _ => Err(Error::Tls),
    }
}

/// Pinned TLS, then the WebSocket upgrade on `/` (no subprotocol, no extensions).
/// A pin mismatch fails inside the TLS handshake, before any HTTP is sent.
pub(crate) async fn connect(addr: SocketAddr, pin: Pin) -> Result<Ws, Error> {
    let deadline = Instant::now() + TIMEOUT;
    let (tls, _) = handshake(addr, Some(pin), deadline).await?;
    match timeout_at(deadline, tokio_tungstenite::client_async(format!("wss://{addr}/"), tls)).await {
        Ok(Ok((ws, _))) => Ok(ws),
        _ => Err(Error::WebSocket),
    }
}

/// Reads the certificate fingerprint of the receiver at `addr`, for [`Session::attach`](crate::Session::attach)
/// to check on every later connection.
///
/// It performs a TLS handshake and closes: no HTTP request, message or credential is sent, and
/// no session is started. The handshake still proves the device holds the certificate's private key.
///
/// This is trust on first use: whatever certificate the device at `addr` presents is accepted.
/// Call it once per receiver, on a network you trust, and store the result keyed by
/// [`Receiver::id`](crate::Receiver::id). Do not call it again automatically after an
/// [`Error::PinMismatch`]; that would defeat the pin.
///
/// # Errors
///
/// [`Error::Tls`] if the connection or handshake fails or takes longer than 10 seconds.
///
/// # Panics
///
/// Panics if called outside a Tokio runtime with the I/O and time drivers enabled.
///
/// # Examples
///
/// ```no_run
/// # async fn run(receiver: tidalcon::Receiver) -> Result<(), tidalcon::Error> {
/// let pin = tidalcon::enroll(receiver.addr).await?;
/// println!("store this for {:?}: {pin}", receiver.id);
/// # Ok(()) }
/// ```
pub async fn enroll(addr: SocketAddr) -> Result<Pin, Error> {
    handshake(addr, None, Instant::now() + TIMEOUT).await.map(|(_, pin)| pin)
}

#[cfg(all(test, feature = "sim"))]
mod tests {
    use super::*;
    use crate::sim::{SimConfig, SimReceiver};
    use futures_util::SinkExt;
    use std::io::Write;
    use tokio_tungstenite::tungstenite::Message;

    /// Waits up to 5 s for `done`; a failure cannot hang the suite.
    async fn until(done: impl Fn() -> bool) {
        tokio::time::timeout(Duration::from_secs(5), async { while !done() { tokio::time::sleep(Duration::from_millis(5)).await } }).await.expect("condition within 5 s");
    }

    #[tokio::test]
    async fn right_pin_upgrades_and_sim_records_text() {
        let sim = SimReceiver::start(SimConfig::default()).await;
        let mut ws = connect(sim.addr(), sim.pin()).await.unwrap();
        until(|| sim.upgrades() == 1).await;
        assert!(sim.app_bytes() > 0);
        ws.send(Message::text(r#"{"command": "pause", "requestId": 1}"#)).await.unwrap();
        for _ in 0..100 { if !sim.received().is_empty() { break } tokio::time::sleep(Duration::from_millis(10)).await; }
        assert_eq!(sim.received(), vec![serde_json::json!({"command": "pause", "requestId": 1})]);
    }

    /// Runs in every feature configuration: both ends use `provider()` (ring, or aws-lc-rs without
    /// `ring`), so the TLS 1.2 and 1.3 handshake signature checks are that provider's.
    #[tokio::test]
    async fn attaches_with_the_selected_provider() {
        #[cfg(feature = "ring")] let expected = rustls::crypto::ring::default_provider();
        #[cfg(not(feature = "ring"))] let expected = rustls::crypto::aws_lc_rs::default_provider();
        let names = |p: &CryptoProvider| p.kx_groups.iter().map(|g| g.name()).collect::<Vec<_>>();
        assert_eq!(names(&provider()), names(&expected));
        for tls12_only in [true, false] {
            let sim = SimReceiver::start(SimConfig { tls12_only, ..SimConfig::default() }).await;
            assert_eq!(enroll(sim.addr()).await.unwrap(), sim.pin());
            let session = crate::Session::attach(sim.addr(), sim.pin(), "12345").await.unwrap();
            session.detach().await;
        }
    }

    #[tokio::test]
    async fn wrong_pin_fails_before_upgrade() {
        let sim = SimReceiver::start(SimConfig::default()).await;
        let mut wrong = sim.pin();
        wrong.0[0] ^= 1;
        assert!(matches!(connect(sim.addr(), wrong).await, Err(Error::PinMismatch)));
        until(|| sim.finished() == 1).await;
        assert_eq!((sim.app_bytes(), sim.upgrades()), (0, 0));
        assert!(sim.received().is_empty());
    }

    #[tokio::test]
    async fn closed_port_is_tls_error() {
        let addr = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap();
        assert!(matches!(connect(addr, Pin([0; 32])).await, Err(Error::Tls)));
    }

    #[tokio::test]
    async fn garbage_listener_is_tls_error() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        std::thread::spawn(move || { let _ = listener.accept().unwrap().0.write_all(b"HTTP/1.1 400 nope\r\n\r\ngarbage"); });
        assert!(matches!(connect(addr, Pin([0; 32])).await, Err(Error::Tls)));
    }
}
