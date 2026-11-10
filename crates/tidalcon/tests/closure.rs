//! Closure paths against the simulated receiver (ping 50 ms / timeout 200 ms): ping timeout,
//! transport loss and session end each close the mirror, settle pending commands and never reconnect.

use std::future::Future;
use std::time::{Duration, Instant};
use tidalcon::sim::{Fault, SimConfig, SimReceiver};
use tidalcon::{CloseReason, Connection, Error, Options, Outcome, Session, State};

const USER: &str = "12345";
const WAIT: Duration = Duration::from_secs(5);
/// Long enough that a pending command can only settle early through the close.
const COMMAND_TIMEOUT: Duration = Duration::from_secs(2);

async fn bounded<T>(f: impl Future<Output = T>) -> T { tokio::time::timeout(WAIT, f).await.expect("within 5 s") }

async fn wait_for(session: &Session, done: impl Fn(&State) -> bool) -> State {
    let mut rx = session.state();
    let reached = tokio::time::timeout(WAIT, rx.wait_for(|s| done(s))).await.ok().and_then(|r| r.ok()).map(|s| s.clone());
    reached.unwrap_or_else(|| panic!("state not reached within 5 s; last: {:?}", *rx.borrow()))
}

async fn until(done: impl Fn() -> bool) { bounded(async { while !done() { tokio::time::sleep(Duration::from_millis(5)).await } }).await }

async fn attach(sim: &SimReceiver) -> Session {
    let options = Options { command_timeout: COMMAND_TIMEOUT, ping_interval: Duration::from_millis(50), ping_timeout: Duration::from_millis(200), ..Options::default() };
    let session = Session::attach_with(sim.addr(), sim.pin(), USER, options).await.unwrap();
    wait_for(&session, |s| s.player.is_some() && s.media.is_some() && s.queue.is_some() && s.device.is_some()).await;
    session
}

/// With a pause pending (the sim sends no result), `close` ends the connection: the mirror shows
/// `reason`, the pause settles `Unconfirmed` through the close, a later command is `Err(Closed)`,
/// nothing reconnects, and `detach` returns promptly.
async fn close_while_pending(close: impl FnOnce(&SimReceiver), reason: CloseReason) -> SimReceiver {
    let sim = SimReceiver::start(SimConfig::default()).await;
    let session = attach(&sim).await;
    sim.fault(Fault::NoResult);
    let started = Instant::now();
    let (outcome, ()) = bounded(async { tokio::join!(session.pause(), async { tokio::time::sleep(Duration::from_millis(50)).await; close(&sim) }) }).await;
    assert_eq!(outcome.unwrap(), Outcome::Unconfirmed);
    assert!(started.elapsed() < COMMAND_TIMEOUT / 2, "settled by the close, not the timeout: {:?}", started.elapsed());
    assert_eq!(session.state().borrow().connection, Connection::Closed(reason));
    assert!(matches!(bounded(session.play()).await, Err(Error::Closed)));
    tokio::time::sleep(Duration::from_millis(300)).await; // room for a reconnect, were there one
    assert_eq!(sim.upgrades(), 1, "never reconnects");
    let started = Instant::now();
    bounded(session.detach()).await;
    assert!(started.elapsed() < Duration::from_millis(500), "detach after a remote close: {:?}", started.elapsed());
    assert_eq!(sim.upgrades(), 1);
    sim
}

#[tokio::test]
async fn answered_pings_keep_the_session_attached() {
    let sim = SimReceiver::start(SimConfig::default()).await;
    let session = attach(&sim).await;
    tokio::time::sleep(Duration::from_millis(600)).await; // three ping timeouts
    assert_eq!(session.state().borrow().connection, Connection::Attached);
}

#[tokio::test]
async fn ping_timeout() {
    let started = Instant::now();
    close_while_pending(|sim| sim.ignore_pings(true), CloseReason::PingTimeout).await;
    assert!(started.elapsed() < Duration::from_secs(3));
}

#[tokio::test]
async fn transport_loss() {
    close_while_pending(|sim| sim.drop_connections(), CloseReason::Transport).await;
}

#[tokio::test]
async fn session_end() {
    let sim = close_while_pending(|sim| sim.end_session(), CloseReason::SessionEnded).await;
    until(|| sim.closes() == 1).await; // the session closed the socket with a Close frame
    assert!(sim.received().iter().all(|m| m["command"] != "endSession"));
}

#[tokio::test]
async fn pings_answered_again_after_ignoring_stops() {
    let sim = SimReceiver::start(SimConfig::default()).await;
    sim.ignore_pings(true);
    sim.ignore_pings(false);
    let session = attach(&sim).await;
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert_eq!(session.state().borrow().connection, Connection::Attached);
}
