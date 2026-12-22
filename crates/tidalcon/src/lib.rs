//! A TIDAL Connect controller: find a receiver on the local network, attach to its playback
//! session, watch what it is playing, and control it.
//!
//! A TIDAL Connect *receiver* (a streamer, speaker or AV receiver) fetches and plays TIDAL audio
//! by itself. A *controller* (normally the TIDAL app) only tells it what to do over the local
//! network. This crate is a controller. It needs a [Tokio] runtime and nothing else from your
//! application.
//!
//! ```no_run
//! use std::time::Duration;
//! use tidalcon::{Outcome, Session, discover, enroll};
//!
//! # async fn run() -> Result<(), tidalcon::Error> {
//! // Find receivers, then pick one. Here: the first.
//! let receivers = discover(Duration::from_secs(3)).await?;
//! let Some(receiver) = receivers.first() else { return Ok(()) };
//!
//! // Remember the receiver's certificate (once), then attach as a TIDAL user.
//! let pin = enroll(receiver.addr).await?;
//! let session = Session::attach(receiver.addr, pin, "123456789").await?;
//!
//! // Control it. Every command reports how far it was confirmed.
//! if session.pause().await? == Outcome::Confirmed {
//!     println!("{:?} is paused", receiver.name);
//! }
//! session.detach().await;
//! # Ok(()) }
//! ```
//!
//! # Overview
//!
//! The whole API is three functions and one type:
//!
//! * [`discover`] lists the receivers on the local network as [`Receiver`]s.
//! * [`enroll`] reads a receiver's certificate fingerprint, a [`Pin`]. Store it; every later
//!   connection is refused unless the receiver presents the same certificate.
//! * [`Session::attach`] connects and joins the receiver's session. A [`Session`] then gives you
//!   * the receiver's [`State`] (player, media, queue, volume, connection), updated from the
//!     receiver's reports and published in a [`tokio::sync::watch`] channel by
//!     [`Session::state`];
//!   * the commands [`play`](Session::play), [`pause`](Session::pause), [`seek`](Session::seek),
//!     [`next`](Session::next), [`previous`](Session::previous),
//!     [`set_volume`](Session::set_volume), [`set_mute`](Session::set_mute) and
//!     [`play_track`](Session::play_track), each returning an [`Outcome`];
//!   * [`prepare_tracks`](Session::prepare_tracks), [`load_prepared`](Session::load_prepared)
//!     and [`send_if`](Session::send_if), for a controller that shares the receiver with
//!     others: create a queue ahead of time, and load, pause or seek only if the receiver is
//!     still reporting the queue you last saw;
//!   * [`detach`](Session::detach), which leaves without stopping playback.
//!
//! Attaching does not interrupt anything: other controllers, including the official apps, stay
//! attached and see the same state.
//!
//! # Trusting a receiver
//!
//! Receivers present a certificate with no hostname in it, so ordinary TLS validation cannot
//! work. This crate pins the certificate instead: [`enroll`] returns the SHA-256 of whatever
//! certificate the device at that address presents, and [`Session::attach`] fails with
//! [`Error::PinMismatch`] if it later differs. That check happens inside the TLS handshake,
//! before the user id or any other message is sent.
//!
//! Enrollment is trust on first use. Do it on a network you trust, show the user which device
//! they are enrolling, and store the pin (its [`Display`](std::fmt::Display) and
//! [`FromStr`] forms are 64 hex digits). A later [`Error::PinMismatch`] means
//! the device was replaced or reset, or something is impersonating it: ask the user before
//! enrolling again.
//!
//! # Reading state
//!
//! [`Session::state`] returns a [`watch::Receiver`](tokio::sync::watch::Receiver) of [`State`].
//! Every part of the state is `None` until the receiver reports it. [`Session::attach`] does
//! not wait for a complete picture: some parts may already be there when it returns, and the
//! others may follow shortly. Parts the receiver never reports stay `None`.
//!
//! ```no_run
//! # async fn run(session: tidalcon::Session) {
//! let mut state = session.state();
//! while state.changed().await.is_ok() {
//!     let now = state.borrow_and_update().clone();
//!     if let (Some(player), Some(media)) = (&now.player, &now.media) {
//!         println!("{:?}: {:?} at {} ms", player.state, media.title, player.progress_ms);
//!     }
//! }
//! // The loop ends when the session has closed; `connection` says why.
//! println!("closed: {:?}", state.borrow().connection);
//! # }
//! ```
//!
//! The receiver reports its position roughly twice a second while playing and sends no periodic
//! updates while paused, so [`PlayerStatus::progress_ms`] is the last reported position, not a
//! running clock.
//!
//! # Command outcomes
//!
//! A command is not simply "ok" or "failed". The receiver answers with a result code and,
//! separately, reports its new state. [`Outcome`] says which of those arrived within the command
//! timeout (15 s by default; longer for a track that is [still buffering](#starting-a-track)):
//!
//! | Outcome | The receiver sent | Treat it as |
//! | --- | --- | --- |
//! | [`Confirmed`](Outcome::Confirmed) | result 0 and the state the command aims for (for `set_volume` and `set_mute`, a matching device report read after the command was registered and before its own result) | done |
//! | [`Acknowledged`](Outcome::Acknowledged) | result 0 only | accepted; watch the state |
//! | [`Unconfirmed`](Outcome::Unconfirmed) | no result (or the connection closed) | unknown; it may still have happened |
//! | [`Rejected(code)`](Outcome::Rejected) | a nonzero result code | refused; check the state anyway |
//!
//! `seek`, `next` and `previous` have no single state to aim for, so their best outcome is
//! `Acknowledged`. This crate never retries or replays a command. Do not blindly repeat an
//! `Unconfirmed` one: look at the state first. Dropping a command's future does not take the
//! command back; it may still be sent and take effect. (Two calls differ:
//! [`Session::send_if`] and [`Session::load_prepared`].)
//!
//! # Starting a track
//!
//! The commands above act on whatever the receiver is already playing.
//! [`Session::play_track`] starts something new: it creates a one-track queue at TIDAL's queue
//! service and tells the receiver to load it. It needs an [`Account`] (a TIDAL access token and
//! country code) and a [`Track`]. It always asks for the highest audio quality.
//!
//! [`Session::play_tracks`] does the same for a list: the receiver holds the queue and plays
//! through it by itself, attached or not. Its [`LoadReceipt`] tells you which entry of the
//! list the receiver later reports as playing.
//!
//! A receiver in standby accepts the load at once and plays much later: one measured took 12.4
//! to 13.0 s. While the receiver reports the track as buffering these calls wait for it, up to
//! [`Options::start_timeout`] (30 s by default). Do not load again meanwhile.
//!
//! <div class="warning">
//!
//! `play_track` gives the access token to the receiver, as the official apps do, and sends it
//! to TIDAL's queue service. No refresh token is ever sent.
//!
//! </div>
//!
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
//! been measured. Guarded loads have run against one real receiver; `send_if` has not.
//!
//! # Errors
//!
//! Every fallible call returns [`Error`]. Its messages are fixed text: they never contain user
//! ids, session ids, tokens, URLs or payloads, so they are safe to log and show.
//!
//! A session never reconnects. When the connection ends, [`State::connection`] becomes
//! [`Connection::Closed`] with a [`CloseReason`]. Commands already sent settle, normally as
//! [`Outcome::Unconfirmed`]; commands not yet sent, and all later ones, return
//! [`Error::Closed`]. Attach again to continue.
//!
//! Errors that a receiver reports *after* admission (a failed track, say) are not surfaced as
//! [`Error`]s: the protocol's error notifications are ignored, and you see only the resulting
//! state. [`Error::Cloud`] is about this crate's own requests to TIDAL's queue service.
//!
//! # Panics
//!
//! The async functions must run inside a Tokio runtime with its I/O and time drivers enabled,
//! and panic otherwise. Apart from that, the controller side of this crate does not panic on
//! anything a receiver or TIDAL sends. (The [simulator](#testing-without-a-receiver) is a test
//! tool and can panic on malformed controller messages.)
//!
//! # Crate features
//!
//! * **`ring`** *(enabled by default)*: use rustls with the ring crypto provider.
//! * **`aws-lc-rs`**: use the aws-lc-rs provider instead. Choose it with
//!   `default-features = false, features = ["aws-lc-rs"]` if your application already uses
//!   aws-lc-rs, to avoid building two crypto libraries. It needs `cmake` and a C compiler.
//! * **`sim`**: the `tidalcon::sim` module, a simulated receiver for tests.
//!
//! One of `ring` and `aws-lc-rs` is required. With both, ring is used. The provider is always
//! passed to rustls explicitly; this crate never installs a process-wide default.
//!
//! # Testing without a receiver
//!
//! With the `sim` feature, `tidalcon::sim::SimReceiver` is a receiver on `127.0.0.1` that speaks the
//! same protocol over real TLS, and can be told to misbehave. Use it in your own tests:
//!
//! ```toml
//! [dev-dependencies]
//! tidalcon = { path = "../tidalcon/crates/tidalcon", features = ["sim"] }
//! ```
//!
//! # Limits
//!
//! This crate implements only what was measured against real devices, and says so where it is
//! guessing.
//!
//! * Verified against one receiver model (a WiiM streamer), alongside the official Android and
//!   Windows apps, for discovery, enrollment, attaching, state, pause and starting a track; one
//!   live pass (2026-11-28) also ran `play`, `set_volume` and `set_mute`. `seek`, `next`,
//!   `previous`, `play_tracks` as released, `send_if`, `Options::load_spacing` and a start that
//!   takes longer than `Options::command_timeout` are tested against the simulator only.
//! * One other model, a Denon AVR-X1800H, was attached to, loaded with `prepare_tracks` and
//!   `load_prepared`, and paused, from standby and awake (2026-12-22). Other receivers are
//!   untested.
//! * [`Session::play_tracks`] starts a list of at most [`MAX_TRACKS`] tracks, measured with
//!   lists of three and five. This crate offers no way to edit a loaded queue: the official
//!   apps' edit requests were never captured whole. What a track that cannot be played does to a list is
//!   unknown. Shuffle, repeat and a choice of audio quality are not implemented. Whether
//!   playback survives the access token expiring is unknown.
//! * No automatic reconnect, and no way to end the receiver's session for everyone.
//! * There is no list of the other controllers attached; the protocol showed none.
//! * Shuffle and repeat changes made by another controller are not reflected in
//!   [`QueueRef`]: the receiver announces them in a message this crate does not read.
//! * An IPv6-only receiver on a link-local address cannot be reached.
//!
//! # Privacy and logging
//!
//! `Debug` and `Display` output of this crate's types leaves out user ids, session ids and
//! access tokens. One dependency does not: `tungstenite` logs complete WebSocket frames at
//! `TRACE` level (and close frames at `DEBUG`) through the `log` crate, and those frames carry
//! the user id and, for every load (`play_track`, `play_tracks`, `load_prepared`), the access
//! token.
//!
//! <div class="warning">
//!
//! Do not enable `TRACE` or `DEBUG` logging for the `tungstenite` and `tokio_tungstenite`
//! targets in a build that handles real sessions.
//!
//! </div>
//!
//! # More documentation
//!
//! In the repository: `docs/guide.md` is the long-form user guide (worked examples, an error
//! reference, troubleshooting), and `docs/tidal-connect-protocol.md` is the protocol reference
//! this crate was built from. Section numbers such as "§8.2" in these docs refer to the latter.
//!
//! [Tokio]: https://tokio.rs

#![warn(missing_docs)]
#![cfg_attr(docsrs, feature(doc_cfg))]

pub mod discovery;
pub mod protocol;
mod cloud;
mod session;
#[cfg(feature = "sim")]
#[cfg_attr(docsrs, doc(cfg(feature = "sim")))]
pub mod sim;
pub mod state;
mod transport;

// The examples in the Markdown docs are compiled and run as doctests.
#[cfg(all(doctest, feature = "sim"))]
#[doc = include_str!("../../../README.md")]
#[doc = include_str!("../../../docs/guide.md")]
struct MarkdownDocs;

pub use cloud::{Account, MAX_TRACKS, Track};
pub use discovery::{Receiver, Record, discover, select};
pub use protocol::{DeviceStatus, Media, PlayerState, PlayerStatus, QueueRef};
pub use session::{Cancel, Guard, Guarded, LoadReceipt, Options, Outcome, PreparedQueue, Session, Start};
pub use state::{CloseReason, Connection, State};
pub use transport::enroll;

use std::{fmt, str::FromStr};

/// Everything that can go wrong in this crate.
///
/// The messages are fixed text and never contain user ids, session ids, tokens, URLs or
/// payloads. The enum is `#[non_exhaustive]`: match with a wildcard arm.
///
/// | Variant | Returned by | Meaning |
/// | --- | --- | --- |
/// | `Discovery` | [`discover`] | mDNS could not be started or stopped working |
/// | `Ambiguous` | [`discover`], [`select`] | one receiver id was advertised at two endpoints |
/// | `Tls` | [`enroll`], [`Session::attach`] | the TCP connection or TLS handshake failed or timed out |
/// | `PinMismatch` | [`Session::attach`] | the receiver's certificate is not the enrolled one |
/// | `WebSocket` | [`Session::attach`] | the WebSocket upgrade or the first write failed |
/// | `AdmissionTimeout` | [`Session::attach`] | the receiver did not admit the controller in time |
/// | `SessionEnded` | [`Session::attach`] | the receiver ended the session during admission |
/// | `SessionError` | [`Session::attach`] | the receiver refused the admission |
/// | `Closed` | [`Session::attach`], every command | the connection is closed |
/// | `InvalidArgument` | most calls | an argument was rejected before anything was sent |
/// | `Cloud` | [`Session::play_track`], [`Session::play_tracks`], [`Session::prepare_tracks`] | TIDAL's queue service failed |
/// | `GuardFailed` | [`Session::load_prepared`], [`Session::send_if`] | the receiver's latest report did not satisfy the guard; the command was not sent |
/// | `NoBarrier` | [`Session::load_prepared`], [`Session::send_if`] | the receiver did not echo the ping; the command was not sent |
/// | `Cancelled` | [`Session::load_prepared`], [`Session::send_if`] | the [`Cancel`] flag was set, or time ran out before the write; the command was not sent |
///
/// # Examples
///
/// ```no_run
/// use tidalcon::{Error, Session};
///
/// # async fn run(addr: std::net::SocketAddr, pin: tidalcon::Pin) {
/// match Session::attach(addr, pin, "123456789").await {
///     Ok(session) => session.detach().await,
///     Err(Error::PinMismatch) => eprintln!("this is not the receiver that was enrolled"),
///     Err(Error::Tls | Error::WebSocket | Error::AdmissionTimeout) => eprintln!("receiver unreachable"),
///     Err(other) => eprintln!("{other}"),
/// }
/// # }
/// ```
#[derive(Debug, PartialEq, Eq, thiserror::Error)] #[non_exhaustive]
pub enum Error {
    /// The mDNS browse could not be started, or its event channel failed.
    #[error("receiver discovery failed")] Discovery,
    /// Advertisements for one receiver id disagree on host name or port, so there is no single
    /// address to connect to.
    #[error("receiver identity is ambiguous")] Ambiguous,
    /// The TCP connection or TLS handshake failed or did not finish within 10 seconds, for a
    /// reason other than a pin mismatch.
    #[error("TLS connection failed")] Tls,
    /// The receiver presented a certificate other than the enrolled one. The connection was
    /// dropped during the TLS handshake: no user id or other message was sent.
    #[error("receiver certificate does not match the enrolled pin")] PinMismatch,
    /// The WebSocket upgrade failed or timed out, or the admission request could not be written.
    #[error("WebSocket connection failed")] WebSocket,
    /// The receiver did not answer the admission request within
    /// [`Options::admission_timeout`].
    #[error("receiver did not answer the admission in time")] AdmissionTimeout,
    /// The receiver announced the end of the session while the controller was being admitted.
    #[error("the session was ended by the receiver")] SessionEnded,
    /// The receiver answered the admission request with an error. Its code is not kept.
    #[error("the receiver reported a session error")] SessionError,
    /// The connection is closed: either it closed during admission, or a command was called on
    /// a session that had already ended. [`State::connection`] holds the reason.
    #[error("the connection is closed")] Closed,
    /// An argument was rejected before anything was sent. Each function documents its rules.
    #[error("invalid argument")] InvalidArgument,
    /// TIDAL's queue service failed while a queue was being created. Nothing was sent to the
    /// receiver.
    #[error("the queue service request failed")] Cloud {
        /// The HTTP status, if the service answered with a non-success status. `None` for a
        /// connection failure, a timeout, a reply that could not be understood, or a request
        /// that could not be built (for example an access token containing a line break), in
        /// which case nothing was sent. A `401` usually means the access token has expired.
        status: Option<u16>,
    },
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
}

/// A receiver's certificate fingerprint: the SHA-256 of its leaf certificate (protocol §5.3).
///
/// Get one from [`enroll`], store it, and pass it to [`Session::attach`]. It is not secret.
/// `Display` and `Debug` print 64 lowercase hex digits; [`FromStr`] reads them back.
///
/// # Examples
///
/// ```
/// use tidalcon::Pin;
///
/// let text = "00".repeat(32);
/// let pin: Pin = text.parse()?;
/// assert_eq!(pin, Pin([0; 32]));
/// assert_eq!(pin.to_string(), text);
/// assert!("not a pin".parse::<Pin>().is_err());
/// # Ok::<(), tidalcon::Error>(())
/// ```
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct Pin(
    /// The SHA-256 digest.
    pub [u8; 32],
);

impl fmt::Display for Pin {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result { self.0.iter().try_for_each(|b| write!(f, "{b:02x}")) }
}
impl fmt::Debug for Pin { fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result { fmt::Display::fmt(self, f) } }

impl FromStr for Pin {
    type Err = Error;
    /// Parses exactly 64 hex digits, in either case.
    ///
    /// # Errors
    ///
    /// [`Error::InvalidArgument`] for anything else.
    fn from_str(s: &str) -> Result<Pin, Error> {
        if s.len() != 64 || !s.bytes().all(|b| b.is_ascii_hexdigit()) { return Err(Error::InvalidArgument); }
        let mut pin = [0; 32];
        for (i, b) in pin.iter_mut().enumerate() { *b = u8::from_str_radix(&s[2 * i..2 * i + 2], 16).map_err(|_| Error::InvalidArgument)?; }
        Ok(Pin(pin))
    }
}
