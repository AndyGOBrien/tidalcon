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

/// With a play pending (the sim sends no result), `close` ends the connection: the mirror shows
/// `reason`, the play settles `Unconfirmed` through the close, a later command is `Err(Closed)`,
/// nothing reconnects, and `detach` returns promptly.
async fn close_while_pending(close: impl FnOnce(&SimReceiver), reason: CloseReason) -> SimReceiver {
    let sim = SimReceiver::start(SimConfig::default()).await;
    let session = attach(&sim).await;
    sim.fault(Fault::NoResult);
    let started = Instant::now();
    let (outcome, ()) = bounded(async { tokio::join!(session.play(), async { tokio::time::sleep(Duration::from_millis(50)).await; close(&sim) }) }).await;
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
    // A pause's barrier ping and the keepalive pings share the connection without harm.
    assert_eq!(bounded(session.pause()).await.unwrap(), Outcome::Confirmed);
    tokio::time::sleep(Duration::from_millis(300)).await;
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
    let session = attach(&sim).await;
    sim.ignore_pings(true);
    until(|| sim.ignored_pings() >= 1).await;
    // The ignored ping was sent before now, so its 200 ms deadline is less than 200 ms away.
    sim.ignore_pings(false);
    let ignored = sim.ignored_pings();
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert_eq!(sim.ignored_pings(), ignored, "no ping ignored after re-enabling");
    assert_eq!(session.state().borrow().connection, Connection::Attached);
}

#[tokio::test]
async fn a_blocked_write_does_not_outlast_the_ping_timeout() {
    // Pings every microsecond, interleaved with 200 commands that have a 20 s deadline, fill the
    // socket buffers once the sim stops reading (about 0.7 s here); then the next write blocks.
    // It may not hold the session open past the deadline of the oldest unanswered ping (1.5 s).
    // The blocked write is usually a ping (select! picks at random), whose own bound is 1.5 s
    // from when it started; a command's would be 20 s. Both go through the same bound.
    let sim = SimReceiver::start(SimConfig::default()).await;
    let options = Options { command_timeout: Duration::from_secs(20), ping_interval: Duration::from_micros(1), ping_timeout: Duration::from_millis(1500), ..Options::default() };
    let session = std::sync::Arc::new(Session::attach_with(sim.addr(), sim.pin(), USER, options).await.unwrap());
    let mut rx = session.state();
    sim.stop_reading();
    let started = Instant::now();
    let mut flood = tokio::task::JoinSet::new();
    for _ in 0..200 { let s = session.clone(); flood.spawn(async move { s.set_mute(true).await }); }
    let closed = tokio::time::timeout(WAIT, rx.wait_for(|s| matches!(s.connection, Connection::Closed(_)))).await.expect("closes within 5 s").unwrap().connection.clone();
    let elapsed = started.elapsed();
    assert_eq!(closed, Connection::Closed(CloseReason::PingTimeout), "after {elapsed:?}");
    assert!(elapsed < Duration::from_millis(1800), "{elapsed:?}");
    while let Some(outcome) = bounded(flood.join_next()).await { assert!(matches!(outcome.unwrap(), Ok(Outcome::Unconfirmed) | Err(Error::Closed))); }
}

/// A keepalive ping sent while a pause waits at the barrier carries the pause's payload, so a
/// receiver that answers only its latest ping (RFC 6455 §5.5.3) still releases the pause.
#[tokio::test]
async fn a_keepalive_pong_releases_a_pause_waiting_at_the_barrier() {
    let sim = SimReceiver::start(SimConfig::default()).await;
    let session = attach(&sim).await;
    sim.hold_pings(true);
    let answer_the_latest = async {
        until(|| sim.held_pings() >= 3).await; // one barrier ping among them, so the last is a keepalive sent after it
        sim.hold_pings(false);
        sim.release_ping(sim.held_pings() - 1);
    };
    let (outcome, ()) = bounded(async { tokio::join!(session.pause(), answer_the_latest) }).await;
    assert_eq!(outcome.unwrap(), Outcome::Confirmed);
    assert_eq!(session.state().borrow().connection, Connection::Attached);
}

/// Within the 3 second bound `close` shares with `detach`.
const CLOSE_BOUND: Duration = Duration::from_secs(3);

/// `close` through `&session` while a play borrows it: the written play settles `Unconfirmed`
/// through the close, as under `detach`.
#[tokio::test]
async fn close_through_a_shared_reference_while_a_command_is_pending() {
    let sim = SimReceiver::start(SimConfig::default()).await;
    let session = attach(&sim).await;
    sim.fault(Fault::NoResult);
    let s = &session;
    let started = Instant::now();
    let closer = async { until(|| sim.received().iter().any(|m| m["command"] == "play")).await; let at = Instant::now(); s.close().await; at.elapsed() };
    let (outcome, took) = bounded(async { tokio::join!(s.play(), closer) }).await;
    assert_eq!(outcome.unwrap(), Outcome::Unconfirmed);
    assert!(started.elapsed() < COMMAND_TIMEOUT / 2, "settled by the close, not the timeout: {:?}", started.elapsed());
    assert!(took < CLOSE_BOUND, "{took:?}");
    assert_eq!(session.state().borrow().connection, Connection::Closed(CloseReason::Detached));
}

#[tokio::test]
async fn close_is_idempotent_and_safe_after_another_end() {
    let sim = SimReceiver::start(SimConfig::default()).await;
    let session = attach(&sim).await;
    for bound in [CLOSE_BOUND, Duration::from_millis(100)] {
        let started = Instant::now();
        bounded(session.close()).await;
        assert!(started.elapsed() < bound, "{:?}", started.elapsed());
        assert_eq!(session.state().borrow().connection, Connection::Closed(CloseReason::Detached));
    }
    // Ended by the receiver first: the reason stays the receiver's.
    let session = attach(&sim).await;
    sim.end_session();
    wait_for(&session, |s| s.connection == Connection::Closed(CloseReason::SessionEnded)).await;
    let started = Instant::now();
    bounded(session.close()).await;
    assert!(started.elapsed() < Duration::from_millis(500), "{:?}", started.elapsed());
    assert_eq!(session.state().borrow().connection, Connection::Closed(CloseReason::SessionEnded));
}

#[tokio::test]
async fn detach_after_close_returns() {
    let sim = SimReceiver::start(SimConfig::default()).await;
    let session = attach(&sim).await;
    bounded(session.close()).await;
    assert_eq!(session.state().borrow().connection, Connection::Closed(CloseReason::Detached));
    let started = Instant::now();
    bounded(session.detach()).await;
    assert!(started.elapsed() < CLOSE_BOUND, "{:?}", started.elapsed());
}

/// The task has ended once its `Ending`, the state watch's only sender, is gone.
fn ended(session: &Session) -> bool { session.state().has_changed().is_err() }

/// Room for scheduling on top of the 3 second bound.
const SLACK: Duration = Duration::from_millis(500);

/// No keepalive ping fires inside the test, so a sim that stops reading cannot time it out first.
fn quiet() -> Options { Options { command_timeout: COMMAND_TIMEOUT, ping_interval: Duration::from_secs(60), ping_timeout: Duration::from_secs(60), ..Options::default() } }

/// The sim never reads the Close frame, so the handshake is never answered: `close` returns
/// only once the task is over, the handshake abandoned, within the bound.
#[tokio::test]
async fn close_returns_only_after_the_task_has_ended() {
    let sim = SimReceiver::start(SimConfig::default()).await;
    let session = Session::attach_with(sim.addr(), sim.pin(), USER, quiet()).await.unwrap();
    sim.stop_reading();
    let started = Instant::now();
    bounded(session.close()).await;
    let took = started.elapsed();
    assert!(ended(&session), "the task is over when close returns (after {took:?})");
    assert!(took < CLOSE_BOUND + SLACK, "{took:?}");
    assert_eq!(session.state().borrow().connection, Connection::Closed(CloseReason::Detached));
}

/// A write that stalls (the sim stopped reading and the socket buffers are full) keeps the task
/// from reading `Detach`: `close` aborts it at the bound. Written commands settle `Unconfirmed`;
/// queued ones, never written, return `Err(Closed)`.
#[tokio::test]
async fn close_falls_back_to_abort_and_settles_by_the_written_rule() {
    let sim = SimReceiver::start(SimConfig::default()).await;
    let long = Duration::from_secs(20);
    let options = Options { command_timeout: long, ping_interval: Duration::from_micros(1), ping_timeout: long, ..Options::default() };
    let session = std::sync::Arc::new(Session::attach_with(sim.addr(), sim.pin(), USER, options).await.unwrap());
    sim.stop_reading();
    let mut flood = tokio::task::JoinSet::new();
    for _ in 0..200 { let s = session.clone(); flood.spawn(async move { s.set_mute(true).await }); }
    tokio::time::sleep(Duration::from_millis(1500)).await; // the buffers fill in about 0.7 s
    assert_eq!(session.state().borrow().connection, Connection::Attached);
    // Issued behind the stalled write: it stays in the queue, never written.
    let late = { let s = session.clone(); tokio::spawn(async move { s.set_mute(false).await }) };
    let started = Instant::now();
    bounded(session.close()).await;
    let took = started.elapsed();
    assert_eq!(bounded(late).await.unwrap(), Err(Error::Closed));
    assert!(took >= CLOSE_BOUND && took < CLOSE_BOUND + SLACK, "aborted at the bound: {took:?}");
    assert!(ended(&session));
    assert_eq!(session.state().borrow().connection, Connection::Closed(CloseReason::Detached));
    let mut unconfirmed = 0;
    while let Some(outcome) = bounded(flood.join_next()).await {
        match outcome.unwrap() { Ok(Outcome::Unconfirmed) => unconfirmed += 1, Err(Error::Closed) => {}, other => panic!("{other:?}") }
    }
    assert!(unconfirmed > 0, "a written command settles Unconfirmed");
}
