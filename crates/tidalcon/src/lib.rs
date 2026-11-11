//! TIDAL Connect controller library. See `docs/spec.md`.

pub mod discovery;
pub mod protocol;
mod cloud;
mod session;
#[cfg(feature = "sim")]
pub mod sim;
pub mod state;
mod transport;

pub use cloud::{Account, Track};
pub use discovery::{Receiver, Record, discover, select};
pub use protocol::{DeviceStatus, Media, PlayerState, PlayerStatus, QueueRef};
pub use session::{Options, Outcome, Session};
pub use state::{CloseReason, Connection, State};
pub use transport::enroll;

use std::{fmt, str::FromStr};

#[derive(Debug, thiserror::Error)] #[non_exhaustive]
pub enum Error {
    #[error("receiver discovery failed")] Discovery,
    #[error("receiver identity is ambiguous")] Ambiguous,
    #[error("TLS connection failed")] Tls,
    #[error("receiver certificate does not match the enrolled pin")] PinMismatch,
    #[error("WebSocket connection failed")] WebSocket,
    #[error("receiver did not answer the admission in time")] AdmissionTimeout,
    #[error("the session was ended by the receiver")] SessionEnded,
    #[error("the receiver reported a session error")] SessionError,
    #[error("the connection is closed")] Closed,
    #[error("invalid argument")] InvalidArgument,
    /// The TIDAL queue service failed; carries only the HTTP status, if there was one.
    #[error("the queue service request failed")] Cloud { status: Option<u16> },
}

/// SHA-256 of a receiver's leaf certificate DER (protocol §5.3). Shown as 64 lowercase hex digits.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct Pin(pub [u8; 32]);

impl fmt::Display for Pin {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result { self.0.iter().try_for_each(|b| write!(f, "{b:02x}")) }
}
impl fmt::Debug for Pin { fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result { fmt::Display::fmt(self, f) } }

impl FromStr for Pin {
    type Err = Error;
    /// Exactly 64 hex digits, either case.
    fn from_str(s: &str) -> Result<Pin, Error> {
        if s.len() != 64 || !s.bytes().all(|b| b.is_ascii_hexdigit()) { return Err(Error::InvalidArgument); }
        let mut pin = [0; 32];
        for (i, b) in pin.iter_mut().enumerate() { *b = u8::from_str_radix(&s[2 * i..2 * i + 2], 16).map_err(|_| Error::InvalidArgument)?; }
        Ok(Pin(pin))
    }
}
