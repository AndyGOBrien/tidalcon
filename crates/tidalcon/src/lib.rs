//! TIDAL Connect controller library. See `docs/spec.md`.

pub mod discovery;
pub mod protocol;
pub mod state;

pub use discovery::{Receiver, Record, discover, select};

#[derive(Debug, thiserror::Error)] #[non_exhaustive]
pub enum Error {
    #[error("receiver discovery failed")] Discovery,
    #[error("receiver identity is ambiguous")] Ambiguous,
    #[error("TLS connection failed")] Tls,
    #[error("receiver certificate does not match the enrolled pin")] PinMismatch,
    #[error("WebSocket connection failed")] WebSocket,
    #[error("receiver did not answer the admission in time")] AdmissionTimeout,
    #[error("the session was ended by the receiver")] SessionEnded,
    #[error("the connection is closed")] Closed,
    #[error("invalid argument")] InvalidArgument,
}
