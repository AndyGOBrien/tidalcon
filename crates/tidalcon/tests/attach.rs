//! `Session` attach, state mirror and detach against the simulated receiver.

use serde_json::{Value, json};
use std::time::Duration;
use tidalcon::protocol::parse;
use tidalcon::sim::{SimConfig, SimReceiver};
use tidalcon::state::apply;
use tidalcon::{CloseReason, Connection, Error, Options, PlayerState, Session, State};

const USER: &str = "12345";
const WAIT: Duration = Duration::from_secs(5);

/// Waits (bounded) until the session's watch satisfies `done`; returns that state.
async fn wait_for(session: &Session, done: impl Fn(&State) -> bool) -> State {
    let mut rx = session.state();
    let reached = tokio::time::timeout(WAIT, rx.wait_for(|s| done(s))).await.ok().and_then(|r| r.ok()).map(|s| s.clone());
    reached.unwrap_or_else(|| panic!("state not reached within 5 s; last: {:?}", *rx.borrow()))
}

/// Waits up to 5 s for a sim counter condition.
async fn until(done: impl Fn() -> bool) {
    tokio::time::timeout(WAIT, async { while !done() { tokio::time::sleep(Duration::from_millis(5)).await } }).await.expect("condition within 5 s");
}

/// The state a correct mirror reaches after `snapshot`.
fn expected(snapshot: &[Value]) -> State {
    let mut state = State::new();
    for m in snapshot { apply(&mut state, &parse(&m.to_string())); }
    state
}

fn parts(s: &State) -> [bool; 4] { [s.player.is_some(), s.media.is_some(), s.queue.is_some(), s.device.is_some()] }

fn queue() -> Value { json!({"command": "notifyQueueChanged", "queueInfo": {"maxAfterSize": 10, "maxBeforeSize": 10, "queueId": "q-1", "repeatMode": "OFF", "shuffled": false}}) }
fn device(level: f64) -> Value { json!({"command": "notifyDeviceStatusChanged", "volume": {"level": level, "mute": false}}) }
fn media() -> Value { json!({"command": "notifyMediaChanged", "mediaInfo": {"itemId": "item-1", "mediaId": "42", "metadata": {"title": "T", "artists": ["A"], "duration": 1000}}}) }
fn player(state: &str, progress: u64, duration: u64) -> Value { json!({"command": "notifyPlayerStatusChanged", "duration": duration, "playerState": state, "progress": progress}) }

#[tokio::test]
async fn attach_to_default_sim() {
    let sim = SimReceiver::start(SimConfig::default()).await;
    let session = Session::attach(sim.addr(), sim.pin(), USER).await.unwrap();
    assert!(session.joined());
    assert_eq!(session.session_id(), "1");
    let state = wait_for(&session, |s| parts(s) == [true; 4]).await;
    assert_eq!(state, expected(&SimConfig::default().snapshot));
    assert_eq!(state.connection, Connection::Attached);
    assert_eq!(sim.received(), vec![json!({"appId": "tidal", "appName": "TIDAL", "command": "startSession", "sessionCredential": USER})]);
}

#[tokio::test]
async fn joined_false() {
    let sim = SimReceiver::start(SimConfig { joined: false, session_id: "fake-sid-2".into(), snapshot: vec![device(0.2)] }).await;
    let session = Session::attach(sim.addr(), sim.pin(), USER).await.unwrap();
    assert!(!session.joined());
    assert_eq!(session.session_id(), "fake-sid-2");
}

#[tokio::test]
async fn snapshot_orders() {
    let orders = [
        (vec![queue(), device(0.14), media(), player("PAUSED", 500, 1000)], [true; 4]),
        (vec![queue(), media(), player("PAUSED", 500, 1000), device(0.14)], [true; 4]),
        (vec![device(0.14), player("IDLE", 0, 0)], [true, false, false, true]),
        (vec![device(0.14), device(0.3)], [false, false, false, true]),
    ];
    for (snapshot, present) in orders {
        let want = expected(&snapshot);
        assert_eq!(parts(&want), present);
        let sim = SimReceiver::start(SimConfig { snapshot, ..SimConfig::default() }).await;
        let session = Session::attach(sim.addr(), sim.pin(), USER).await.unwrap();
        assert_eq!(wait_for(&session, |s| *s == want).await, want);
    }
    // the last device status of the device-only order wins
    assert_eq!(expected(&[device(0.14), device(0.3)]).device.unwrap().level, 0.3);
}

#[tokio::test]
async fn broadcast_updates_the_watch() {
    let sim = SimReceiver::start(SimConfig::default()).await;
    let session = Session::attach(sim.addr(), sim.pin(), USER).await.unwrap();
    wait_for(&session, |s| s.player.is_some()).await;
    sim.broadcast(player("PLAYING", 4000, 200000));
    let state = wait_for(&session, |s| s.player.as_ref().is_some_and(|p| p.state == PlayerState::Playing)).await;
    assert_eq!(state.player.unwrap().progress_ms, 4000);
}

#[tokio::test]
async fn admission_silence_times_out_and_closes() {
    let sim = SimReceiver::start(SimConfig::default()).await;
    sim.answer_admission(false);
    let options = Options { admission_timeout: Duration::from_millis(200), ..Options::default() };
    let started = std::time::Instant::now();
    assert!(matches!(Session::attach_with(sim.addr(), sim.pin(), USER, options).await, Err(Error::AdmissionTimeout)));
    assert!(started.elapsed() < Duration::from_secs(4));
    until(|| sim.closes() == 1).await;
}

#[tokio::test]
async fn invalid_user_id_never_connects() {
    let sim = SimReceiver::start(SimConfig::default()).await;
    for bad in ["", "12a", "１２"] {
        assert!(matches!(Session::attach(sim.addr(), sim.pin(), bad).await, Err(Error::InvalidArgument)), "{bad:?}");
    }
    assert_eq!((sim.upgrades(), sim.app_bytes(), sim.finished()), (0, 0, 0));
}

#[tokio::test]
async fn wrong_pin_sends_nothing() {
    let sim = SimReceiver::start(SimConfig::default()).await;
    let mut wrong = sim.pin();
    wrong.0[31] ^= 1;
    assert!(matches!(Session::attach(sim.addr(), wrong, USER).await, Err(Error::PinMismatch)));
    until(|| sim.finished() == 1).await;
    assert_eq!((sim.app_bytes(), sim.upgrades()), (0, 0));
    assert!(sim.received().is_empty());
}

#[tokio::test]
async fn detach_closes_without_end_session() {
    let sim = SimReceiver::start(SimConfig::default()).await;
    let session = Session::attach(sim.addr(), sim.pin(), USER).await.unwrap();
    let state = session.state();
    tokio::time::timeout(WAIT, session.detach()).await.expect("detach is bounded");
    assert_eq!(state.borrow().connection, Connection::Closed(CloseReason::Detached));
    until(|| sim.closes() == 1).await;
    assert!(sim.received().iter().all(|m| m["command"] != "endSession"));
    assert_eq!(sim.received().len(), 1);
}

#[tokio::test]
async fn two_sessions_see_broadcasts_and_the_resent_snapshot() {
    let sim = SimReceiver::start(SimConfig::default()).await;
    let a = Session::attach(sim.addr(), sim.pin(), USER).await.unwrap();
    wait_for(&a, |s| parts(s) == [true; 4]).await;
    sim.broadcast(player("PLAYING", 7000, 200000));
    wait_for(&a, |s| s.player.as_ref().is_some_and(|p| p.state == PlayerState::Playing)).await;
    // B's admission makes the sim re-send its snapshot (player PAUSED) to A
    let b = Session::attach(sim.addr(), sim.pin(), USER).await.unwrap();
    wait_for(&a, |s| s.player.as_ref().is_some_and(|p| p.state == PlayerState::Paused)).await;
    wait_for(&b, |s| parts(s) == [true; 4]).await;
    sim.broadcast(device(0.5));
    for session in [&a, &b] { wait_for(session, |s| s.device.as_ref().is_some_and(|d| d.level == 0.5)).await; }
}

#[tokio::test]
async fn session_ended_and_transport_loss_close_the_mirror() {
    let sim = SimReceiver::start(SimConfig::default()).await;
    let session = Session::attach(sim.addr(), sim.pin(), USER).await.unwrap();
    sim.broadcast(json!({"command": "notifySessionEnded"}));
    wait_for(&session, |s| s.connection == Connection::Closed(CloseReason::SessionEnded)).await;
    until(|| sim.closes() == 1).await;
    tokio::time::timeout(WAIT, session.detach()).await.expect("detach after close is bounded");

    let sim = SimReceiver::start(SimConfig::default()).await;
    let options = Options { ping_interval: Duration::from_millis(10), ..Options::default() };
    let session = Session::attach_with(sim.addr(), sim.pin(), USER, options).await.unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await; // a few keepalive pings go out
    assert_eq!(session.state().borrow().connection, Connection::Attached);
    drop(sim);
    wait_for(&session, |s| s.connection == Connection::Closed(CloseReason::Transport)).await;
}

#[tokio::test]
async fn debug_shows_neither_user_id_nor_session_id() {
    let sim = SimReceiver::start(SimConfig { session_id: "fake-sid-90210".into(), ..SimConfig::default() }).await;
    let session = Session::attach(sim.addr(), sim.pin(), USER).await.unwrap();
    for text in [format!("{session:?}"), format!("{session:#?}")] {
        assert!(!text.contains(USER) && !text.contains("90210"), "{text}");
        assert!(text.contains("joined"), "{text}");
    }
}

#[test]
fn default_options_are_the_measured_values() {
    let o = Options::default();
    let s = Duration::from_secs;
    assert_eq!((o.admission_timeout, o.command_timeout, o.ping_interval, o.ping_timeout), (s(15), s(15), s(5), s(15)));
}
