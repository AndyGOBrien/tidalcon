//! Commands and their outcomes against the simulated receiver (command_timeout 300 ms).

use serde_json::{Value, json};
use std::future::Future;
use std::time::{Duration, Instant};
use tidalcon::sim::{Fault, SimConfig, SimReceiver};
use tidalcon::{CloseReason, Connection, Error, Options, Outcome, PlayerState, Session, State};

const USER: &str = "12345";
const WAIT: Duration = Duration::from_secs(5);
const TIMEOUT: Duration = Duration::from_millis(300);

/// Any wait in this file: at most 5 s, so a broken settle rule cannot hang the suite.
async fn bounded<T>(f: impl Future<Output = T>) -> T { tokio::time::timeout(WAIT, f).await.expect("settled within 5 s") }

async fn until(done: impl Fn() -> bool) { bounded(async { while !done() { tokio::time::sleep(Duration::from_millis(2)).await } }).await }

async fn wait_for(session: &Session, done: impl Fn(&State) -> bool) -> State {
    let mut rx = session.state();
    let reached = tokio::time::timeout(WAIT, rx.wait_for(|s| done(s))).await.ok().and_then(|r| r.ok()).map(|s| s.clone());
    reached.unwrap_or_else(|| panic!("state not reached within 5 s; last: {:?}", *rx.borrow()))
}

/// Attaches and waits for the whole default snapshot, so no snapshot message can count as fresh.
async fn attach(sim: &SimReceiver, command_timeout: Duration) -> Session {
    let options = Options { command_timeout, ..Options::default() };
    let session = Session::attach_with(sim.addr(), sim.pin(), USER, options).await.unwrap();
    wait_for(&session, |s| s.player.is_some() && s.media.is_some() && s.queue.is_some() && s.device.is_some()).await;
    session
}

async fn setup() -> (SimReceiver, Session) {
    let sim = SimReceiver::start(SimConfig::default()).await;
    let session = attach(&sim, TIMEOUT).await;
    (sim, session)
}

/// Everything the sim received except `startSession`.
fn commands(sim: &SimReceiver) -> Vec<Value> { sim.received().into_iter().filter(|m| m["command"] != "startSession").collect() }

fn playing(s: &State) -> bool { s.player.as_ref().is_some_and(|p| p.state == PlayerState::Playing) }

#[tokio::test]
async fn each_command_settles_and_sends_the_documented_json() {
    let (sim, s) = setup().await;
    assert_eq!(bounded(s.play()).await.unwrap(), Outcome::Confirmed);
    assert_eq!(bounded(s.pause()).await.unwrap(), Outcome::Confirmed);
    assert_eq!(bounded(s.next()).await.unwrap(), Outcome::Acknowledged);
    assert_eq!(bounded(s.previous()).await.unwrap(), Outcome::Acknowledged);
    assert_eq!(bounded(s.seek(Duration::from_millis(144309))).await.unwrap(), Outcome::Acknowledged);
    assert_eq!(bounded(s.set_volume(0.3)).await.unwrap(), Outcome::Confirmed);
    assert_eq!(bounded(s.set_mute(true)).await.unwrap(), Outcome::Confirmed);
    let want = [json!({"command": "play"}), json!({"command": "pause"}), json!({"command": "next"}), json!({"command": "previous"}),
        json!({"command": "seek", "position": 144309}), json!({"command": "setVolume", "level": 0.3}), json!({"command": "setMute", "mute": true})];
    let sent = commands(&sim);
    assert_eq!(sent.len(), want.len(), "{sent:?}");
    let mut ids = vec![];
    for (mut m, want) in sent.into_iter().zip(want) {
        let id = m.as_object_mut().unwrap().remove("requestId").and_then(|v| v.as_u64()).expect("integer requestId");
        assert!(id > 0);
        ids.push(id);
        assert_eq!(m, want);
    }
    ids.sort_unstable();
    ids.dedup();
    assert_eq!(ids.len(), 7, "request ids are distinct");
}

#[tokio::test]
async fn the_watch_reflects_the_new_state() {
    let (_sim, s) = setup().await;
    assert_eq!(bounded(s.play()).await.unwrap(), Outcome::Confirmed);
    assert!(playing(&s.state().borrow()), "Confirmed means the target state is already mirrored");
    assert_eq!(bounded(s.set_volume(0.3)).await.unwrap(), Outcome::Confirmed);
    assert_eq!(s.state().borrow().device.as_ref().unwrap().level, 0.3);
    assert_eq!(bounded(s.set_mute(true)).await.unwrap(), Outcome::Confirmed);
    assert!(s.state().borrow().device.as_ref().unwrap().mute);
    bounded(s.seek(Duration::from_secs(5))).await.unwrap();
    wait_for(&s, |st| st.player.as_ref().is_some_and(|p| p.progress_ms == 5000 && p.state == PlayerState::Playing)).await;
    bounded(s.next()).await.unwrap();
    wait_for(&s, |st| st.media.as_ref().is_some_and(|m| m.item_id != "sim-item-1") && st.player.as_ref().is_some_and(|p| p.progress_ms == 0)).await;
}

#[tokio::test]
async fn result_before_state_confirms_play_and_acknowledges_volume() {
    let (sim, s) = setup().await;
    sim.fault(Fault::ResultBeforeState);
    assert_eq!(bounded(s.play()).await.unwrap(), Outcome::Confirmed);
    sim.fault(Fault::ResultBeforeState);
    assert_eq!(bounded(s.set_volume(0.8)).await.unwrap(), Outcome::Acknowledged, "a device target settles at the result");
}

#[tokio::test]
async fn nonzero_result_is_rejected_immediately() {
    let (sim, s) = setup().await;
    sim.fault(Fault::ResultCode(1002));
    let started = Instant::now();
    assert_eq!(bounded(s.pause()).await.unwrap(), Outcome::Rejected(1002));
    assert!(started.elapsed() < Duration::from_millis(250), "rejection does not wait for the timeout");
}

#[tokio::test]
async fn result_without_state_is_acknowledged_at_the_timeout() {
    let (sim, s) = setup().await;
    sim.fault(Fault::NoState);
    let started = Instant::now();
    assert_eq!(bounded(s.pause()).await.unwrap(), Outcome::Acknowledged);
    assert!(started.elapsed() >= TIMEOUT, "waited for the target until the timeout");
}

/// The receiver measured sends no device report after these commands: result 0 settles them at once.
#[tokio::test]
async fn volume_and_mute_settle_at_the_result() {
    let sim = SimReceiver::start(SimConfig::default()).await;
    let s = attach(&sim, Duration::from_secs(5)).await;
    let second = Duration::from_secs(1);
    sim.fault(Fault::NoState);
    assert_eq!(tokio::time::timeout(second, s.set_volume(0.3)).await.expect("volume settled within 1 s").unwrap(), Outcome::Acknowledged);
    sim.fault(Fault::NoState);
    assert_eq!(tokio::time::timeout(second, s.set_mute(true)).await.expect("mute settled within 1 s").unwrap(), Outcome::Acknowledged);
}

/// The receiver measured reports no level a controller set, so result 0 puts the value sent into
/// the mirror, before the call returns. A refused command changes nothing.
#[tokio::test]
async fn a_volume_or_mute_answered_0_shows_in_the_mirror() {
    let sim = SimReceiver::start(SimConfig::default()).await;
    let s = attach(&sim, Duration::from_secs(5)).await;
    let device = || s.state().borrow().device.clone().map(|d| (d.level, d.mute));
    assert_eq!(device(), Some((0.14, false)), "the snapshot");
    sim.fault(Fault::NoState);
    assert_eq!(bounded(s.set_volume(0.3)).await.unwrap(), Outcome::Acknowledged);
    assert_eq!(device(), Some((0.3, false)));
    sim.fault(Fault::NoState);
    assert_eq!(bounded(s.set_mute(true)).await.unwrap(), Outcome::Acknowledged);
    assert_eq!(device(), Some((0.3, true)));
    sim.fault(Fault::ResultCode(1002));
    assert_eq!(bounded(s.set_volume(0.9)).await.unwrap(), Outcome::Rejected(1002));
    assert_eq!(device(), Some((0.3, true)), "a refused level is not shown");
}

/// The consumer contract of `pause`: a paused state already in the mirror is not evidence. Only a
/// paused report received after the command was issued confirms it.
#[tokio::test]
async fn a_stale_cached_paused_does_not_confirm_a_pause() {
    let (sim, s) = setup().await;
    assert_eq!(s.state().borrow().player.as_ref().map(|p| p.state.clone()), Some(PlayerState::Paused), "the mirror already shows paused");
    sim.fault(Fault::NoState);
    assert_eq!(bounded(s.pause()).await.unwrap(), Outcome::Acknowledged, "result 0 and a cached paused: not confirmed");
    assert_eq!(bounded(s.pause()).await.unwrap(), Outcome::Confirmed, "a fresh paused report confirms");
}

#[tokio::test]
async fn no_result_is_unconfirmed_and_not_retried() {
    let (sim, s) = setup().await;
    sim.fault(Fault::NoResult);
    let started = Instant::now();
    assert_eq!(bounded(s.pause()).await.unwrap(), Outcome::Unconfirmed);
    assert!(started.elapsed() >= TIMEOUT);
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(commands(&sim).len(), 1, "sent exactly once");
}

#[tokio::test]
async fn a_late_result_does_not_affect_the_next_command() {
    let (sim, s) = setup().await;
    sim.fault(Fault::LateResult(Duration::from_millis(600)));
    let started = Instant::now();
    assert_eq!(bounded(s.pause()).await.unwrap(), Outcome::Unconfirmed);
    // The next command is pending (registered ~450 ms, deadline ~750 ms) when the late result lands at ~600 ms.
    tokio::time::sleep(Duration::from_millis(150)).await;
    sim.fault(Fault::NoResult);
    assert_eq!(bounded(s.pause()).await.unwrap(), Outcome::Unconfirmed);
    assert!(started.elapsed() > Duration::from_millis(600));
    // and a later default command is untouched too
    assert_eq!(bounded(s.play()).await.unwrap(), Outcome::Confirmed);
}

#[tokio::test]
async fn malformed_json_and_unknown_notifications_do_not_disturb() {
    let (sim, s) = setup().await;
    sim.fault(Fault::MalformedJson);
    assert_eq!(bounded(s.pause()).await.unwrap(), Outcome::Confirmed);
    sim.fault(Fault::UnknownCommand);
    assert_eq!(bounded(s.play()).await.unwrap(), Outcome::Confirmed);
}

#[tokio::test]
async fn target_seen_before_the_result_is_latched() {
    let sim = SimReceiver::start(SimConfig::default()).await;
    // A's deadline is far away, so only the latch can make its outcome Confirmed.
    let a = attach(&sim, Duration::from_secs(3)).await;
    let b = attach(&sim, TIMEOUT).await;
    sim.fault(Fault::HeldResult);
    let mut play = std::pin::pin!(a.play());
    let others = async {
        // A's play is registered and on the wire; the sim answers it with nothing yet.
        bounded(async { while commands(&sim).is_empty() { tokio::time::sleep(Duration::from_millis(5)).await } }).await;
        // B supplies the PLAYING A is waiting for, then overwrites it.
        assert_eq!(b.play().await.unwrap(), Outcome::Confirmed);
        assert_eq!(b.pause().await.unwrap(), Outcome::Confirmed);
        wait_for(&a, |s| !playing(s)).await;
    };
    bounded(async { tokio::select! { outcome = &mut play => panic!("A settled before its result: {outcome:?}"), () = others => {} } }).await;
    sim.release();
    assert_eq!(bounded(play).await.unwrap(), Outcome::Confirmed);
    assert!(!playing(&a.state().borrow()), "Confirmed although the mirror has moved on");
    assert_eq!(commands(&sim).iter().map(|m| m["command"].as_str().unwrap()).collect::<Vec<_>>(), ["play", "play", "pause"]);
}

/// `pause` is the exception: a paused report that a later report contradicts before the result
/// arrives does not confirm it.
#[tokio::test]
async fn a_pause_contradicted_before_its_result_is_not_confirmed() {
    let sim = SimReceiver::start(SimConfig::default()).await;
    let a = attach(&sim, Duration::from_millis(1500)).await;
    let b = attach(&sim, TIMEOUT).await;
    sim.fault(Fault::HeldResult);
    let mut pause = std::pin::pin!(a.pause());
    let others = async {
        bounded(async { while commands(&sim).is_empty() { tokio::time::sleep(Duration::from_millis(5)).await } }).await;
        // B supplies a PAUSED after A's command, then starts playback again.
        assert_eq!(b.pause().await.unwrap(), Outcome::Confirmed);
        assert_eq!(b.play().await.unwrap(), Outcome::Confirmed);
        wait_for(&a, playing).await;
    };
    bounded(async { tokio::select! { outcome = &mut pause => panic!("A settled before its result: {outcome:?}"), () = others => {} } }).await;
    sim.release();
    assert_eq!(bounded(pause).await.unwrap(), Outcome::Acknowledged, "result 0, but the receiver's latest word is playing");
}

#[tokio::test]
async fn next_never_repeats_the_configured_item_id() {
    let mut config = SimConfig::default();
    config.snapshot[2]["mediaInfo"]["itemId"] = "sim-item-2".into();
    let sim = SimReceiver::start(config).await;
    let s = attach(&sim, TIMEOUT).await;
    assert_eq!(bounded(s.next()).await.unwrap(), Outcome::Acknowledged);
    let first = s.state().borrow().media.as_ref().unwrap().item_id.clone();
    assert_ne!(first, "sim-item-2");
    assert_eq!(bounded(s.previous()).await.unwrap(), Outcome::Acknowledged);
    assert_ne!(s.state().borrow().media.as_ref().unwrap().item_id, first);
}

#[tokio::test]
async fn invalid_volume_sends_nothing() {
    let (sim, s) = setup().await;
    for bad in [1.5, f32::NAN, -0.01, f32::INFINITY] {
        assert!(matches!(s.set_volume(bad).await, Err(Error::InvalidArgument)), "{bad}");
    }
    assert!(commands(&sim).is_empty());
}

#[tokio::test]
async fn concurrent_commands_settle_independently() {
    let (sim, s) = setup().await;
    sim.fault(Fault::NoResult); // the first command sent (play) only
    let started = Instant::now();
    let (play, volume) = bounded(async { tokio::join!(s.play(), async {
        let outcome = s.set_volume(0.6).await;
        (outcome, started.elapsed())
    }) }).await;
    assert_eq!(play.unwrap(), Outcome::Unconfirmed);
    assert_eq!(volume.0.unwrap(), Outcome::Confirmed);
    assert!(volume.1 < TIMEOUT, "the volume command did not wait for the play");
    assert_eq!(commands(&sim).iter().map(|m| m["command"].as_str().unwrap()).collect::<Vec<_>>(), ["play", "setVolume"]);
}

#[tokio::test]
async fn close_settles_pending_and_refuses_later_commands() {
    let (sim, s) = setup().await;
    sim.fault(Fault::NoResult);
    let started = Instant::now();
    let end = async {
        until(|| commands(&sim).len() == 1).await; // the pause itself has been written
        sim.broadcast(json!({"command": "notifySessionEnded"}));
    };
    let (outcome, ()) = bounded(async { tokio::join!(s.pause(), end) }).await;
    assert_eq!(outcome.unwrap(), Outcome::Unconfirmed);
    assert!(started.elapsed() < TIMEOUT, "settled by the close, not the timeout");
    assert_eq!(s.state().borrow().connection, Connection::Closed(CloseReason::SessionEnded));
    assert!(matches!(bounded(s.play()).await, Err(Error::Closed)));
    assert_eq!(commands(&sim).len(), 1);
}

fn paused_report() -> Value { json!({"command": "notifyPlayerStatusChanged", "duration": 200000, "playerState": "PAUSED", "progress": 1000}) }

/// The barrier: `pause` first sends a Ping of its own and writes the pause only once the Pong
/// carrying that Ping's payload is read. With no Pong the pause is never written.
#[tokio::test]
async fn a_pause_is_not_written_until_its_ping_is_answered() {
    let (sim, s) = setup().await;
    sim.ignore_pings(true);
    let started = Instant::now();
    assert_eq!(bounded(s.pause()).await.unwrap(), Outcome::Unconfirmed);
    assert!(started.elapsed() >= TIMEOUT, "the barrier waits out the command's one deadline");
    assert_eq!(sim.ignored_pings(), 1, "one barrier ping");
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(commands(&sim), Vec::<Value>::new(), "the pause was never written");
    // The session is still usable: the next pause goes through.
    sim.ignore_pings(false);
    assert_eq!(bounded(s.pause()).await.unwrap(), Outcome::Confirmed);
    assert_eq!(commands(&sim).len(), 1);
}

/// The gap the barrier closes: a paused report the receiver sent before it read this call's
/// Ping is read before the pause is registered, so it cannot confirm it. Then: result 0 and no
/// player report → not `Confirmed`.
#[tokio::test]
async fn a_paused_report_sent_before_the_barrier_pong_does_not_confirm() {
    let (sim, s) = setup().await;
    assert_eq!(bounded(s.play()).await.unwrap(), Outcome::Confirmed);
    sim.before_pong(paused_report());
    sim.fault(Fault::NoState);
    assert_eq!(bounded(s.pause()).await.unwrap(), Outcome::Acknowledged, "the stale paused report does not count");
    assert!(!playing(&s.state().borrow()), "the stale report was delivered ahead of the Pong, and mirrored");
    assert_eq!(commands(&sim).last().unwrap()["command"], "pause");
}

/// A receiver may answer only the latest of several Pings (RFC 6455 §5.5.3): the Pong for the
/// newest pause's Ping releases every pause held before it.
#[tokio::test]
async fn a_pong_for_the_latest_ping_releases_every_earlier_pause() {
    let (sim, s) = setup().await;
    sim.hold_pings(true);
    let release = async { until(|| sim.held_pings() == 3).await; assert!(commands(&sim).is_empty()); sim.release_ping(2); };
    let (a, b, c, ()) = bounded(async { tokio::join!(s.pause(), s.pause(), s.pause(), release) }).await;
    assert_eq!([a.unwrap(), b.unwrap(), c.unwrap()], [Outcome::Confirmed; 3]);
    assert_eq!(commands(&sim).len(), 3);
    assert_eq!(sim.held_pings(), 2, "the two older Pings were never answered");
}

/// Only the echo of a waiting pause's own Ping opens the barrier: not an unsolicited Pong, not
/// one carrying a guessable number, and not the late echo of a pause that has already expired.
#[tokio::test]
async fn a_pong_that_echoes_no_waiting_pause_releases_nothing() {
    let (sim, s) = setup().await;
    sim.hold_pings(true);
    assert_eq!(bounded(s.pause()).await.unwrap(), Outcome::Unconfirmed, "expired at the barrier");
    let mut second = std::pin::pin!(s.pause());
    let others = async {
        until(|| sim.held_pings() == 2).await;
        for payload in [&[][..], &[0; 4], &1u64.to_be_bytes(), &2u64.to_be_bytes(), &[0xff; 8]] { sim.pong(payload); }
        sim.release_ping(0); // the expired pause's Ping, answered late
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(commands(&sim).is_empty(), "nothing was written");
    };
    bounded(async { tokio::select! { outcome = &mut second => panic!("settled without its Pong: {outcome:?}"), () = others => {} } }).await;
    sim.release_ping(0);
    assert_eq!(bounded(second).await.unwrap(), Outcome::Confirmed);
    assert_eq!(commands(&sim).len(), 1);
}

/// A pause waiting at the barrier when the connection closes was never written: `Err(Closed)`.
#[tokio::test]
async fn a_pause_held_at_the_barrier_when_the_connection_closes_is_an_error() {
    let (sim, s) = setup().await;
    sim.hold_pings(true);
    let closer = async { until(|| sim.held_pings() == 1).await; sim.drop_connections(); };
    let (outcome, ()) = bounded(async { tokio::join!(s.pause(), closer) }).await;
    assert!(matches!(outcome, Err(Error::Closed)), "{outcome:?}");
    assert_eq!(commands(&sim), Vec::<Value>::new());
}

/// A pause waits for its Pong; a command issued meanwhile does not wait with it, and reaches the
/// receiver first.
#[tokio::test]
async fn a_command_issued_during_the_barrier_overtakes_the_pause() {
    let sim = SimReceiver::start(SimConfig::default()).await;
    let s = attach(&sim, WAIT).await;
    sim.hold_pings(true);
    let volume = async {
        until(|| sim.held_pings() == 1).await;
        assert_eq!(s.set_volume(0.6).await.unwrap(), Outcome::Confirmed, "settled while the pause is still held");
        sim.release_ping(0);
    };
    let (pause, ()) = bounded(async { tokio::join!(s.pause(), volume) }).await;
    assert_eq!(pause.unwrap(), Outcome::Confirmed);
    assert_eq!(commands(&sim).iter().map(|m| m["command"].as_str().unwrap()).collect::<Vec<_>>(), ["setVolume", "pause"]);
}
