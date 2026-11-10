//! Manual live check against a real receiver (docs/live-test.md). Ignored: it contacts real
//! hardware and runs only with the owner's go-ahead. Sends no commands; prints `joined` and
//! whether each part of the state is known, never a value or identifier.
//!
//! TIDALCON_LIVE_ADDR=ip:port TIDALCON_LIVE_PIN=<64 hex> TIDALCON_LIVE_USER_ID=<digits> \
//!   cargo test --test live -- --ignored --nocapture

use std::time::Duration;
use tidalcon::{Pin, Session};

/// The variable's value; a missing one names only the variable.
fn var(name: &str) -> String { std::env::var(name).unwrap_or_else(|_| panic!("{name} is not set")) }

#[tokio::test]
#[ignore = "contacts a real receiver; needs the owner's go-ahead (docs/live-test.md)"]
async fn live_attach_and_detach() {
    // Parse errors carry no input, so nothing configured is echoed.
    let addr = var("TIDALCON_LIVE_ADDR").parse().map_err(|_| "TIDALCON_LIVE_ADDR is not ip:port").unwrap();
    let pin: Pin = var("TIDALCON_LIVE_PIN").parse().map_err(|_| "TIDALCON_LIVE_PIN is not 64 hex digits").unwrap();
    let user = var("TIDALCON_LIVE_USER_ID");
    let session = tokio::time::timeout(Duration::from_secs(30), Session::attach(addr, pin, &user)).await.expect("attach within 30 s").expect("attach");
    // The snapshot follows `notifySessionStarted`; give it up to 3 s.
    let mut rx = session.state();
    let _ = tokio::time::timeout(Duration::from_secs(3), rx.wait_for(|s| s.player.is_some() && s.media.is_some() && s.queue.is_some() && s.device.is_some())).await;
    let state = rx.borrow().clone();
    println!("joined: {}", session.joined());
    println!("player known: {}", state.player.is_some());
    println!("media known: {}", state.media.is_some());
    println!("queue known: {}", state.queue.is_some());
    println!("device known: {}", state.device.is_some());
    println!("attached: {}", state.connection == tidalcon::Connection::Attached);
    session.detach().await;
}
