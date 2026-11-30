//! `prepare_tracks`, and the two calls whose error means the command was not sent to the
//! receiver (`send_if`, `load_prepared`), against the simulator on loopback (every wait bounded by 5 s).

use serde_json::{Value, json};
use std::future::Future;
use std::time::{Duration, Instant};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use tidalcon::sim::{Fault, SimConfig, SimReceiver};
use tidalcon::{Cancel, Error, Guard, Guarded, Options, Outcome, Session, State};

const USER: &str = "12345";
const WAIT: Duration = Duration::from_secs(5);
const TIMEOUT: Duration = Duration::from_millis(300);

async fn bounded<T>(f: impl Future<Output = T>) -> T { tokio::time::timeout(WAIT, f).await.expect("settled within 5 s") }
async fn until(done: impl Fn() -> bool) { bounded(async { while !done() { tokio::time::sleep(Duration::from_millis(2)).await } }).await }

async fn wait_for(session: &Session, done: impl Fn(&State) -> bool) -> State {
    let mut rx = session.state();
    let reached = tokio::time::timeout(WAIT, rx.wait_for(|s| done(s))).await.ok().and_then(|r| r.ok()).map(|s| s.clone());
    reached.unwrap_or_else(|| panic!("state not reached within 5 s; last: {:?}", *rx.borrow()))
}

/// Attaches and waits for the whole default snapshot, so the mirror is the guard's `here`.
async fn attach(sim: &SimReceiver, options: Options) -> Session {
    let session = Session::attach_with(sim.addr(), sim.pin(), USER, options).await.unwrap();
    wait_for(&session, |s| s.player.is_some() && s.media.is_some() && s.queue.is_some() && s.device.is_some()).await;
    session
}

fn quick() -> Options { Options { command_timeout: TIMEOUT, ..Options::default() } }

async fn setup() -> (SimReceiver, Session) {
    let sim = SimReceiver::start(SimConfig::default()).await;
    let session = attach(&sim, quick()).await;
    (sim, session)
}

/// Everything the sim received except `startSession`, and just the command names.
fn commands(sim: &SimReceiver) -> Vec<Value> { sim.received().into_iter().filter(|m| m["command"] != "startSession").collect() }
fn names(sim: &SimReceiver) -> Vec<String> { commands(sim).iter().map(|m| m["command"].as_str().unwrap().to_owned()).collect() }

/// Where the simulator's default snapshot is.
fn here() -> Guard { Guard { queue_id: "sim-queue-1".into(), item_id: Some("sim-item-1".into()) } }
fn queue(id: &str) -> Value { json!({"command": "notifyQueueChanged", "queueInfo": {"maxAfterSize": 10, "maxBeforeSize": 10, "queueId": id, "repeatMode": "OFF", "shuffled": false}}) }

#[tokio::test]
async fn a_guarded_pause_and_seek_are_sent_while_the_guard_holds() {
    let (sim, s) = setup().await;
    let cancel = Cancel::default();
    assert_eq!(bounded(s.send_if(&here(), Guarded::Seek(Duration::from_secs(5)), &cancel)).await, Ok(Outcome::Acknowledged));
    assert_eq!(bounded(s.send_if(&here(), Guarded::Pause, &cancel)).await, Ok(Outcome::Confirmed));
    assert_eq!(bounded(s.send_if(&Guard { item_id: None, ..here() }, Guarded::Pause, &cancel)).await, Ok(Outcome::Confirmed), "the queue alone");
    assert_eq!(names(&sim), ["seek", "pause", "pause"]);
    assert_eq!(commands(&sim)[0]["position"], 5000);
    assert!(matches!(bounded(s.send_if(&here(), Guarded::Seek(Duration::MAX), &cancel)).await, Err(Error::InvalidArgument)));
    assert_eq!(commands(&sim).len(), 3);
}

#[tokio::test]
async fn a_guard_that_does_not_hold_submits_nothing() {
    let (sim, s) = setup().await;
    let cancel = Cancel::default();
    for guard in [Guard { queue_id: "another".into(), item_id: None }, Guard { item_id: Some("another".into()), ..here() }] {
        assert_eq!(bounded(s.send_if(&guard, Guarded::Pause, &cancel)).await, Err(Error::GuardFailed));
        assert_eq!(bounded(s.send_if(&guard, Guarded::Seek(Duration::ZERO), &cancel)).await, Err(Error::GuardFailed));
    }
    // A receiver that has reported no queue: there is nothing to compare with.
    let silent = SimReceiver::start(SimConfig { snapshot: vec![], ..SimConfig::default() }).await;
    let other = Session::attach_with(silent.addr(), silent.pin(), USER, quick()).await.unwrap();
    assert_eq!(bounded(other.send_if(&here(), Guarded::Pause, &cancel)).await, Err(Error::GuardFailed));
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(commands(&sim).is_empty() && commands(&silent).is_empty(), "nothing was written");
}

/// The guard is read behind the pong: a takeover the receiver reported before it read the ping
/// is in the mirror by then, though it was not when the call was made.
#[tokio::test]
async fn a_takeover_reported_before_the_pong_fails_the_guard() {
    let (sim, s) = setup().await;
    sim.before_pong(queue("theirs"));
    assert_eq!(bounded(s.send_if(&here(), Guarded::Pause, &Cancel::default())).await, Err(Error::GuardFailed));
    assert_eq!(s.state().borrow().queue.as_ref().unwrap().queue_id, "theirs");
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(commands(&sim).is_empty());
}

#[tokio::test]
async fn no_echo_is_no_barrier_and_submits_nothing() {
    let (sim, s) = setup().await;
    sim.ignore_pings(true);
    let started = Instant::now();
    assert_eq!(bounded(s.send_if(&here(), Guarded::Pause, &Cancel::default())).await, Err(Error::NoBarrier));
    assert!(started.elapsed() >= TIMEOUT, "it waited out the command timeout");
    assert_eq!(bounded(s.pause()).await, Ok(Outcome::Unconfirmed), "the plain pause keeps its released answer");
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(commands(&sim).is_empty());
}

#[tokio::test]
async fn a_cancelled_command_submits_nothing_and_a_written_one_is_not_taken_back() {
    let (sim, s) = setup().await;
    let (guard, set) = (here(), Cancel::default());
    set.cancel();
    assert_eq!(bounded(s.send_if(&guard, Guarded::Pause, &set)).await, Err(Error::Cancelled));
    // Cancelled while it waits for its pong, through a flag the caller owns: decided when the pong arrives.
    sim.hold_pings(true);
    let flag = Arc::new(AtomicBool::new(false));
    let cancel = Cancel::from(flag.clone());
    let late = async { until(|| sim.held_pings() == 1).await; flag.store(true, Ordering::SeqCst); sim.release_ping(0); };
    let (outcome, ()) = bounded(async { tokio::join!(s.send_if(&guard, Guarded::Seek(Duration::ZERO), &cancel), late) }).await;
    assert_eq!(outcome, Err(Error::Cancelled));
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(commands(&sim).is_empty());
    // Cancelled after the write: too late. The answer is the outcome.
    sim.hold_pings(false);
    sim.fault(Fault::HeldResult);
    let cancel = Cancel::default();
    let after = async { until(|| commands(&sim).len() == 1).await; cancel.cancel(); sim.release(); };
    let (outcome, ()) = bounded(async { tokio::join!(s.send_if(&guard, Guarded::Seek(Duration::ZERO), &cancel), after) }).await;
    assert_eq!(outcome, Ok(Outcome::Acknowledged));
}

/// Dropping the future of a `send_if` before its write takes the command back. Dropping a
/// released command's future does not.
#[tokio::test]
async fn a_dropped_call_is_not_written_and_a_dropped_pause_still_is() {
    let (sim, s) = setup().await;
    let (guard, cancel) = (here(), Cancel::default());
    sim.hold_pings(true);
    tokio::select! { r = s.send_if(&guard, Guarded::Pause, &cancel) => panic!("settled while held: {r:?}"), () = until(|| sim.held_pings() == 1) => {} }
    sim.release_ping(0);
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(commands(&sim).is_empty(), "the dropped call was not written");
    assert!(!cancel.is_cancelled(), "the caller's flag, which other calls may share, is untouched");
    tokio::select! { r = s.pause() => panic!("settled while held: {r:?}"), () = until(|| sim.held_pings() == 1) => {} }
    sim.release_ping(0);
    until(|| commands(&sim).len() == 1).await;
    assert_eq!(names(&sim), ["pause"]);
}

/// Still waiting for its pong when the connection closes, or called on a closed session: `Closed`.
#[tokio::test]
async fn a_closed_connection_is_closed_and_submits_nothing() {
    let (sim, s) = setup().await;
    let (guard, cancel) = (here(), Cancel::default());
    sim.hold_pings(true);
    let closer = async { until(|| sim.held_pings() == 1).await; sim.drop_connections(); };
    let (outcome, ()) = bounded(async { tokio::join!(s.send_if(&guard, Guarded::Pause, &cancel), closer) }).await;
    assert_eq!(outcome, Err(Error::Closed));
    assert_eq!(bounded(s.send_if(&guard, Guarded::Pause, &cancel)).await, Err(Error::Closed));
    assert!(commands(&sim).is_empty());
}
