//! `Session` attach, state mirror and detach against the simulated receiver.

use serde_json::{Value, json};
use std::time::Duration;
use tidalcon::protocol::parse;
use tidalcon::sim::{Fault, SimConfig, SimReceiver};
use tidalcon::state::apply;
use tidalcon::{CloseReason, Connection, Error, Options, Outcome, PlayerState, Session, State};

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
    let sim = SimReceiver::start(SimConfig { joined: false, session_id: "fake-sid-2".into(), snapshot: vec![device(0.2)], tls12_only: false }).await;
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
    // a new queue id clears A's media until the next media message (§11.2) ...
    sim.broadcast(queue());
    wait_for(&a, |s| s.media.is_none() && s.queue.as_ref().is_some_and(|q| q.queue_id == "q-1")).await;
    // ... and B's admission makes the sim re-send its current snapshot, media included, to A
    let b = Session::attach(sim.addr(), sim.pin(), USER).await.unwrap();
    wait_for(&a, |s| s.media.is_some()).await;
    // the current snapshot carries the broadcast queue, not the configured one
    assert_eq!(wait_for(&b, |s| parts(s) == [true; 4]).await.queue.unwrap().queue_id, "q-1");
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
    assert_eq!((o.admission_timeout, o.command_timeout, o.start_timeout, o.ping_interval, o.ping_timeout), (s(15), s(15), s(30), s(5), s(15)));
}

// ---- review fixes: bounded writes, admission deadline, options, session error, close frames ----

fn started() -> Value { json!({"command": "notifySessionStarted", "joined": true, "sessionId": "fake-sid-3"}) }

/// The watch shows `Closed(_)` within `bound`, and then the session task ends (its sender drops).
async fn closed_and_gone(mut rx: tokio::sync::watch::Receiver<State>, bound: Duration) -> CloseReason {
    let closed = tokio::time::timeout(bound, rx.wait_for(|s| matches!(s.connection, Connection::Closed(_)))).await;
    let reason = match closed.ok().and_then(|r| r.ok()).map(|s| s.connection.clone()) {
        Some(Connection::Closed(reason)) => reason,
        _ => panic!("not Closed within {bound:?}; last: {:?}", rx.borrow().connection),
    };
    tokio::time::timeout(WAIT, async { while rx.changed().await.is_ok() {} }).await.expect("the session task ends");
    reason
}

/// Attaches with a ping every microsecond, then stops the sim reading: the pings fill the socket
/// buffers (in about 0.4 s here), after which the session task's next write cannot complete.
/// Ping writes are bounded by `ping_timeout` from the oldest unanswered ping.
/// The 1 s sleep is a margin, not a proof: neither side exposes a blocked write cheaply.
async fn jammed(sim: &SimReceiver, ping_timeout: Duration) -> Session {
    let options = Options { ping_interval: Duration::from_micros(1), ping_timeout, ..Options::default() };
    let session = Session::attach_with(sim.addr(), sim.pin(), USER, options).await.unwrap();
    sim.stop_reading();
    tokio::time::sleep(Duration::from_secs(1)).await;
    session
}

#[tokio::test]
async fn dropping_a_jammed_session_closes_the_watch() {
    let sim = SimReceiver::start(SimConfig::default()).await;
    let session = jammed(&sim, Duration::from_secs(2)).await;
    let rx = session.state();
    drop(session);
    closed_and_gone(rx, Duration::from_secs(3)).await;
}

#[tokio::test]
async fn detaching_a_jammed_session_closes_the_watch() {
    // The blocked write would outlast detach's 3 s wait: detach aborts the task, which still publishes Closed.
    let sim = SimReceiver::start(SimConfig::default()).await;
    let session = jammed(&sim, Duration::from_secs(30)).await;
    let rx = session.state();
    let started = std::time::Instant::now();
    tokio::time::timeout(WAIT, session.detach()).await.expect("detach is bounded");
    assert!(started.elapsed() < Duration::from_millis(3500));
    assert!(matches!(rx.borrow().connection, Connection::Closed(_)), "Closed when detach returns");
    closed_and_gone(rx, Duration::from_millis(100)).await;
}

#[tokio::test]
async fn cancelling_detach_of_a_jammed_session_closes_the_watch() {
    let sim = SimReceiver::start(SimConfig::default()).await;
    let session = jammed(&sim, Duration::from_secs(2)).await;
    let rx = session.state();
    assert!(tokio::time::timeout(Duration::from_millis(50), session.detach()).await.is_err(), "detach was cancelled, not completed");
    closed_and_gone(rx, Duration::from_secs(3)).await;
}

#[tokio::test]
async fn admission_deadline_covers_the_start_session_write() {
    // A user id far larger than the socket buffers: the write cannot finish while the sim does not read.
    let sim = SimReceiver::start(SimConfig::default()).await;
    sim.stop_reading();
    let user = "1".repeat(16 << 20);
    let options = Options { admission_timeout: Duration::from_millis(300), ..Options::default() };
    let started = std::time::Instant::now();
    let attached = tokio::time::timeout(WAIT, Session::attach_with(sim.addr(), sim.pin(), &user, options)).await.expect("attach is bounded");
    assert!(matches!(attached, Err(Error::AdmissionTimeout)), "{attached:?}");
    assert!(started.elapsed() < Duration::from_secs(2));
}

#[tokio::test]
async fn invalid_options_never_connect() {
    let sim = SimReceiver::start(SimConfig::default()).await;
    let ok = Options::default();
    for bad in [Duration::ZERO, Duration::MAX] {
        for options in [Options { admission_timeout: bad, ..ok.clone() }, Options { command_timeout: bad, ..ok.clone() },
            Options { start_timeout: bad, ..ok.clone() }, Options { ping_interval: bad, ..ok.clone() }, Options { ping_timeout: bad, ..ok.clone() }] {
            let attached = tokio::time::timeout(WAIT, Session::attach_with(sim.addr(), sim.pin(), USER, options.clone())).await.expect("bounded");
            assert!(matches!(attached, Err(Error::InvalidArgument)), "{options:?}: {attached:?}");
        }
    }
    assert_eq!((sim.upgrades(), sim.app_bytes(), sim.finished()), (0, 0, 0));
}

/// Starts `attach_with` with the sim silent, waits until the sim holds the `startSession`, then runs `then`.
async fn during_admission(sim: &SimReceiver, options: Options, then: impl FnOnce()) -> tokio::task::JoinHandle<Result<Session, Error>> {
    sim.answer_admission(false);
    let attach = tokio::spawn(Session::attach_with(sim.addr(), sim.pin(), USER, options));
    until(|| sim.received().len() == 1).await;
    then();
    attach
}

#[tokio::test]
async fn session_error_during_admission_is_reported() {
    let sim = SimReceiver::start(SimConfig::default()).await;
    let options = Options { admission_timeout: Duration::from_secs(3), ..Options::default() };
    let t0 = std::time::Instant::now();
    let attach = during_admission(&sim, options, || {
        sim.broadcast(json!({"command": "notifySessionError", "errorCode": 1102, "requestedCommand": "startSession"}));
        sim.broadcast(started());
    }).await;
    let attached = tokio::time::timeout(WAIT, attach).await.expect("bounded").unwrap();
    assert!(matches!(attached, Err(Error::SessionError)), "{attached:?}");
    assert!(t0.elapsed() < Duration::from_secs(2), "not the admission timeout");
    for text in [format!("{:?}", Error::SessionError), Error::SessionError.to_string()] { assert!(!text.contains("1102"), "{text}"); }
    until(|| sim.closes() == 1).await;
}

#[tokio::test]
async fn session_error_after_admission_changes_nothing() {
    let sim = SimReceiver::start(SimConfig::default()).await;
    let session = Session::attach(sim.addr(), sim.pin(), USER).await.unwrap();
    wait_for(&session, |s| parts(s) == [true; 4]).await;
    sim.broadcast(json!({"command": "notifySessionError", "errorCode": 1102}));
    sim.broadcast(device(0.5));
    let state = wait_for(&session, |s| s.device.as_ref().is_some_and(|d| d.level == 0.5)).await;
    assert_eq!(state.connection, Connection::Attached);
}

fn current_thread() -> tokio::runtime::Runtime { tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap() }

/// A default sim served by its own thread's runtime, and the call that drops it and joins that thread.
fn sim_thread() -> (SimReceiver, impl FnOnce(SimReceiver)) {
    let (tx, rx) = std::sync::mpsc::channel();
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let thread = std::thread::spawn(move || current_thread().block_on(async {
        tx.send(SimReceiver::start(SimConfig::default()).await).unwrap();
        let _ = stopped.await;
    }));
    let sim = rx.recv_timeout(WAIT).expect("sim started");
    (sim, move |sim| { drop(sim); let _ = stop.send(()); thread.join().unwrap() })
}

#[test]
fn admission_frames_after_the_deadline_are_not_accepted() {
    // The sim runs on its own thread, so this runtime can be blocked past the deadline while
    // the snapshot and notifySessionStarted arrive: on resume they are all immediately ready.
    let (sim, stop) = sim_thread();
    current_thread().block_on(async {
        let options = Options { admission_timeout: Duration::from_millis(200), ..Options::default() };
        let attach = during_admission(&sim, options, || { sim.broadcast(device(0.2)); sim.broadcast(started()); }).await;
        std::thread::sleep(Duration::from_millis(400));
        let attached = tokio::time::timeout(WAIT, attach).await.expect("bounded").unwrap();
        assert!(matches!(attached, Err(Error::AdmissionTimeout)), "{attached:?}");
    });
    stop(sim);
}

#[test]
fn a_runtime_dropped_before_the_task_first_runs_closes_the_watch() {
    // On a current-thread runtime `attach` returns before the spawned session task is first polled.
    let (sim, stop) = sim_thread();
    let rt = current_thread();
    let (session, rx) = rt.block_on(async { let session = Session::attach(sim.addr(), sim.pin(), USER).await.unwrap(); let rx = session.state(); (session, rx) });
    drop(rt);
    assert_eq!(rx.borrow().connection, Connection::Closed(CloseReason::Detached));
    assert!(rx.has_changed().is_err(), "the sender is gone");
    drop(session);
    stop(sim);
}

#[tokio::test]
async fn close_frame_during_admission_ends_it() {
    let sim = SimReceiver::start(SimConfig::default()).await;
    let options = Options { admission_timeout: Duration::from_secs(3), ..Options::default() };
    let started = std::time::Instant::now();
    let attach = during_admission(&sim, options, || sim.send_close()).await;
    let attached = tokio::time::timeout(WAIT, attach).await.expect("bounded").unwrap();
    assert!(matches!(attached, Err(Error::Closed)), "{attached:?}");
    assert!(started.elapsed() < Duration::from_secs(1), "promptly, though the sim keeps TCP open");
}

#[tokio::test]
async fn close_frame_after_admission_is_answered() {
    let sim = SimReceiver::start(SimConfig::default()).await;
    let session = Session::attach(sim.addr(), sim.pin(), USER).await.unwrap();
    sim.send_close();
    wait_for(&session, |s| s.connection == Connection::Closed(CloseReason::Transport)).await;
    until(|| sim.closes() == 1).await; // the Close reply reached the sim, which keeps TCP open
}

#[tokio::test]
async fn admission_snapshot_is_the_current_state() {
    let mut config = SimConfig::default();
    config.snapshot[3] = player("PLAYING", 1000, 200000);
    let sim = SimReceiver::start(config).await;
    let a = Session::attach(sim.addr(), sim.pin(), USER).await.unwrap();
    wait_for(&a, |s| parts(s) == [true; 4]).await;
    assert_eq!(tokio::time::timeout(WAIT, a.pause()).await.unwrap().unwrap(), tidalcon::Outcome::Confirmed);
    assert_eq!(tokio::time::timeout(WAIT, a.set_mute(true)).await.unwrap().unwrap(), tidalcon::Outcome::Confirmed);
    tokio::time::timeout(WAIT, a.detach()).await.unwrap();
    let b = Session::attach(sim.addr(), sim.pin(), USER).await.unwrap();
    let state = wait_for(&b, |s| parts(s) == [true; 4]).await; // the player status comes last
    assert!(state.device.unwrap().mute);
    assert_eq!(state.player.unwrap().state, PlayerState::Paused);
}

#[tokio::test]
async fn tls12_only_receiver_attaches() {
    let sim = SimReceiver::start(SimConfig { tls12_only: true, ..SimConfig::default() }).await;
    assert_eq!(tidalcon::enroll(sim.addr()).await.unwrap(), sim.pin());
    let session = Session::attach(sim.addr(), sim.pin(), USER).await.unwrap();
    assert!(session.joined());
    wait_for(&session, |s| parts(s) == [true; 4]).await;
}

#[tokio::test]
async fn unanswered_upgrade_is_a_websocket_error() {
    let sim = SimReceiver::start(SimConfig::default()).await;
    sim.answer_upgrades(false);
    let attached = tokio::time::timeout(WAIT, Session::attach(sim.addr(), sim.pin(), USER)).await.expect("bounded");
    assert!(matches!(attached, Err(Error::WebSocket)), "{attached:?}");
    assert_eq!(sim.upgrades(), 0);
}

#[tokio::test]
async fn reset_during_the_start_session_write_is_a_websocket_error() {
    // The sim does not read, so the oversized write blocks; dropping the connection with its bytes
    // unread resets it, and the blocked write fails.
    let sim = SimReceiver::start(SimConfig::default()).await;
    sim.stop_reading();
    let user = "1".repeat(16 << 20);
    let options = Options { admission_timeout: Duration::from_secs(4), ..Options::default() };
    let (addr, pin) = (sim.addr(), sim.pin());
    let attach = tokio::spawn(async move { Session::attach_with(addr, pin, &user, options).await });
    until(|| sim.upgrades() == 1).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    sim.drop_connections();
    let attached = tokio::time::timeout(WAIT, attach).await.expect("bounded").unwrap();
    assert!(matches!(attached, Err(Error::WebSocket)), "{attached:?}");
}

#[tokio::test]
async fn admission_ignores_pings_and_keeps_state_sent_before_the_start() {
    let sim = SimReceiver::start(SimConfig::default()).await;
    let attach = during_admission(&sim, Options::default(), || { sim.ping(); sim.broadcast(device(0.5)); sim.broadcast(started()); }).await;
    let session = tokio::time::timeout(WAIT, attach).await.expect("bounded").unwrap().unwrap();
    assert_eq!(session.session_id(), "fake-sid-3");
    assert_eq!(session.state().borrow().device.as_ref().map(|d| d.level), Some(0.5));
}

#[tokio::test]
async fn session_ended_during_admission_is_reported() {
    let sim = SimReceiver::start(SimConfig::default()).await;
    let attach = during_admission(&sim, Options::default(), || sim.end_session()).await;
    let attached = tokio::time::timeout(WAIT, attach).await.expect("bounded").unwrap();
    assert!(matches!(attached, Err(Error::SessionEnded)), "{attached:?}");
    until(|| sim.closes() == 1).await;
}

#[tokio::test]
async fn a_ping_from_the_receiver_changes_nothing() {
    let sim = SimReceiver::start(SimConfig::default()).await;
    let session = Session::attach(sim.addr(), sim.pin(), USER).await.unwrap();
    wait_for(&session, |s| parts(s) == [true; 4]).await;
    sim.ping();
    sim.broadcast(device(0.5));
    let state = wait_for(&session, |s| s.device.as_ref().is_some_and(|d| d.level == 0.5)).await;
    assert_eq!(state.connection, Connection::Attached);
}

/// A command the receiver never answers settles at its deadline: the task's timer wakes it, not a frame.
#[tokio::test]
async fn an_unanswered_command_settles_at_its_deadline() {
    let sim = SimReceiver::start(SimConfig::default()).await;
    let session = Session::attach_with(sim.addr(), sim.pin(), USER, Options { command_timeout: Duration::from_millis(100), ..Options::default() }).await.unwrap();
    sim.fault(Fault::NoResult);
    assert_eq!(tokio::time::timeout(WAIT, session.play()).await.expect("settled within 5 s"), Ok(Outcome::Unconfirmed));
}
