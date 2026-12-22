//! `prepare_tracks`, and the two calls whose error means the command was not sent to the
//! receiver (`send_if`, `load_prepared`), against the simulator on loopback (every wait bounded by 5 s).

use serde_json::{Value, json};
use std::future::Future;
use std::time::{Duration, Instant};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use tidalcon::sim::{Fault, SimConfig, SimReceiver};
use tidalcon::{Account, Cancel, CloseReason, Connection, Error, Guard, Guarded, MAX_TRACKS, Options, Outcome, Session, Start, State, Track};
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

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

/// An obvious fake, built at runtime.
fn account() -> Account { Account { access_token: format!("fake-token-{}", 4711), country_code: "NL".into() } }
fn track(id: &str) -> Track { Track { id: id.into(), title: format!("Title {id}"), artists: vec!["Fake Artist".into()], album: "Fake Album".into(), duration: Duration::from_secs(40) } }
/// Three tracks, the first one again at the end.
fn tracks() -> Vec<Track> { vec![track("111"), track("222"), track("111")] }

/// A queue service that creates `q-1` holding `e-1`, `e-2`, `e-3` for [`tracks`].
async fn queue_service() -> MockServer {
    let s = MockServer::start().await;
    Mock::given(method("POST")).and(path("/v1/queues")).respond_with(ResponseTemplate::new(200).set_body_json(json!({"id": "q-1"}))).mount(&s).await;
    let items: Vec<Value> = [("e-1", "111"), ("e-2", "222"), ("e-3", "111")].iter().map(|(id, media)| json!({"id": id, "media_id": media, "type": "track", "properties": {}})).collect();
    Mock::given(method("GET")).and(path("/v1/queues/q-1/items")).respond_with(ResponseTemplate::new(200).set_body_json(json!({"items": items, "offset": 0, "limit": 100, "total": 3}))).mount(&s).await;
    s
}

/// A session with `options`, its queue service pointed at a fresh mock.
async fn with_queue(options: Options) -> (MockServer, SimReceiver, Session) {
    let q = queue_service().await;
    let sim = SimReceiver::start(SimConfig::default()).await;
    let s = attach(&sim, Options { queue_url: format!("{}/v1/queues", q.uri()), ..options }).await;
    (q, sim, s)
}

#[tokio::test]
async fn prepare_creates_the_queue_and_sends_nothing_to_the_receiver() {
    let (q, sim, s) = with_queue(quick()).await;
    let prepared = bounded(s.prepare_tracks(&account(), &tracks())).await.unwrap();
    assert_eq!((prepared.queue_id(), prepared.entry_ids()), ("q-1", &["e-1".to_owned(), "e-2".to_owned(), "e-3".to_owned()][..]));
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(commands(&sim).is_empty(), "the receiver was told nothing");
    assert_eq!(q.received_requests().await.unwrap().len(), 2, "created and listed");
    // Loaded later, at the second track, 7 s in, on another session whose own queue service is a
    // different one, with a newer token: no further request, the service the queue was prepared
    // at, and the token given to the load.
    let elsewhere = MockServer::start().await;
    let other = attach(&sim, Options { queue_url: format!("{}/v1/queues", elsewhere.uri()), ..quick() }).await;
    let newer = Account { access_token: format!("fake-token-{}", 4712), ..account() };
    let start = Start { index: 1, position: Duration::from_secs(7) };
    let receipt = bounded(other.load_prepared(&newer, &prepared, start, None, &Cancel::default())).await.unwrap();
    assert_eq!((receipt.queue_id.as_str(), receipt.entry_ids.as_slice(), receipt.outcome), ("q-1", prepared.entry_ids(), Outcome::Confirmed));
    let sent = commands(&sim);
    assert_eq!(sent.len(), 1);
    assert_eq!((sent[0]["command"].as_str(), sent[0]["currentMediaInfo"]["itemId"].as_str(), sent[0]["currentMediaInfo"]["mediaId"].as_str(), sent[0]["position"].as_u64(), sent[0]["queueInfo"]["queueId"].as_str()),
        (Some("loadCloudQueue"), Some("e-2"), Some("222"), Some(7000), Some("q-1")));
    assert_eq!(sent[0]["queueServerInfo"]["serverUrl"], format!("{}/v1/queues", q.uri()), "the service it was prepared at");
    assert_eq!(sent[0]["queueServerInfo"]["authInfo"]["headerAuth"], format!("Bearer {}", newer.access_token), "the load's own token");
    assert!(elsewhere.received_requests().await.unwrap().is_empty(), "a load makes no request of its own");
    assert_eq!(q.received_requests().await.unwrap().len(), 2);
}

#[tokio::test]
async fn prepare_and_load_refuse_bad_arguments_before_anything_is_sent() {
    let (q, sim, s) = with_queue(quick()).await;
    let no_token = Account { access_token: String::new(), ..account() };
    let mut no_id = tracks();
    no_id[1].id.clear();
    let too_many = vec![track("111"); MAX_TRACKS + 1];
    for (a, t) in [(&account(), &Vec::new()), (&account(), &too_many), (&account(), &no_id), (&no_token, &tracks())] {
        assert!(matches!(bounded(s.prepare_tracks(a, t)).await, Err(Error::InvalidArgument)));
    }
    assert!(q.received_requests().await.unwrap().is_empty());
    let prepared = bounded(s.prepare_tracks(&account(), &tracks())).await.unwrap();
    let cancel = Cancel::default();
    for (a, start) in [(&account(), Start { index: 3, position: Duration::ZERO }), (&account(), Start { index: 0, position: Duration::MAX }), (&no_token, Start::default())] {
        assert!(matches!(bounded(s.load_prepared(a, &prepared, start, None, &cancel)).await, Err(Error::InvalidArgument)));
    }
    assert!(commands(&sim).is_empty());
    // A closed session: no request to the queue service, and no load.
    sim.end_session();
    wait_for(&s, |st| st.connection != tidalcon::Connection::Attached).await;
    assert!(matches!(bounded(s.prepare_tracks(&account(), &tracks())).await, Err(Error::Closed)));
    assert!(matches!(bounded(s.load_prepared(&account(), &prepared, Start::default(), None, &cancel)).await, Err(Error::Closed)));
    assert_eq!(q.received_requests().await.unwrap().len(), 2);
}

/// A failed guard writes nothing and uses nothing up: the same preparation loads on the next try.
#[tokio::test]
async fn a_guarded_load_is_written_only_while_the_guard_holds() {
    let (q, sim, s) = with_queue(quick()).await;
    let prepared = bounded(s.prepare_tracks(&account(), &tracks())).await.unwrap();
    let cancel = Cancel::default();
    let elsewhere = Guard { queue_id: "another".into(), item_id: None };
    assert_eq!(bounded(s.load_prepared(&account(), &prepared, Start::default(), Some(&elsewhere), &cancel)).await.unwrap_err(), Error::GuardFailed);
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(commands(&sim).is_empty());
    let receipt = bounded(s.load_prepared(&account(), &prepared, Start::default(), Some(&here()), &cancel)).await.unwrap();
    assert_eq!(receipt.outcome, Outcome::Confirmed);
    assert_eq!(names(&sim), ["loadCloudQueue"]);
    let state = s.state().borrow().clone();
    assert_eq!((state.queue.unwrap().queue_id.as_str(), state.media.unwrap().item_id.as_str()), ("q-1", "e-1"));
    assert_eq!(q.received_requests().await.unwrap().len(), 2, "one preparation, loaded once");
}

/// No echo and a set flag each write nothing. An unguarded load needs no pong, but still obeys its flag.
#[tokio::test]
async fn a_load_with_no_echo_or_a_set_flag_submits_nothing() {
    let (_q, sim, s) = with_queue(quick()).await;
    let prepared = bounded(s.prepare_tracks(&account(), &tracks())).await.unwrap();
    let set = Cancel::default();
    set.cancel();
    assert_eq!(bounded(s.load_prepared(&account(), &prepared, Start::default(), Some(&here()), &set)).await.unwrap_err(), Error::Cancelled);
    assert_eq!(bounded(s.load_prepared(&account(), &prepared, Start::default(), None, &set)).await.unwrap_err(), Error::Cancelled, "unguarded, and still cancellable");
    sim.ignore_pings(true);
    assert_eq!(bounded(s.load_prepared(&account(), &prepared, Start::default(), Some(&here()), &Cancel::default())).await.unwrap_err(), Error::NoBarrier);
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(commands(&sim).is_empty());
    // What a consumer does once it knows the receiver never echoes: the same preparation, unguarded.
    let receipt = bounded(s.load_prepared(&account(), &prepared, Start::default(), None, &Cancel::default())).await.unwrap();
    assert_eq!((receipt.outcome, names(&sim)), (Outcome::Confirmed, vec!["loadCloudQueue".to_owned()]));
}

/// A receiver in standby (protocol reference, section 26), through the guarded path: the load
/// goes out behind its pong, once, and is waited for past the command timeout.
#[tokio::test]
async fn a_guarded_load_waits_for_a_slow_start() {
    let (_q, sim, s) = with_queue(quick()).await;
    let prepared = bounded(s.prepare_tracks(&account(), &tracks())).await.unwrap();
    sim.fault(Fault::SlowStart(TIMEOUT * 3));
    let started = Instant::now();
    let receipt = bounded(s.load_prepared(&account(), &prepared, Start::default(), Some(&here()), &Cancel::default())).await.unwrap();
    assert_eq!(receipt.outcome, Outcome::Confirmed);
    assert!(started.elapsed() >= TIMEOUT * 3, "not before it played");
    assert_eq!(names(&sim), ["loadCloudQueue"]);
}

const SPACING: Duration = Duration::from_secs(1);
/// No keepalive ping inside a test: `held_pings` then counts barrier pings only.
fn spaced() -> Options { Options { load_spacing: SPACING, command_timeout: Duration::from_secs(3), ping_interval: Duration::from_secs(60), ..Options::default() } }

/// When the simulator has received `n` commands (observed, so never earlier than the write).
async fn seen(sim: &SimReceiver, n: usize) -> Instant { until(|| commands(sim).len() >= n).await; Instant::now() }
fn second() -> Start { Start { index: 1, position: Duration::ZERO } }

/// Two loads issued together: the second is written `load_spacing` after the first.
#[tokio::test]
async fn two_loads_are_written_load_spacing_apart() {
    let (_q, sim, s) = with_queue(spaced()).await;
    let prepared = bounded(s.prepare_tracks(&account(), &tracks())).await.unwrap();
    let (account, cancel) = (account(), Cancel::default());
    let before = Instant::now();
    let (a, b, both) = bounded(async { tokio::join!(
        s.load_prepared(&account, &prepared, Start::default(), None, &cancel),
        s.load_prepared(&account, &prepared, second(), None, &cancel),
        seen(&sim, 2)) }).await;
    assert_eq!((a.unwrap().outcome, b.unwrap().outcome), (Outcome::Confirmed, Outcome::Confirmed));
    assert!(both.duration_since(before) >= SPACING, "{:?}", both.duration_since(before));
    assert_eq!(commands(&sim).iter().map(|m| m["currentMediaInfo"]["itemId"].as_str().unwrap().to_owned()).collect::<Vec<_>>(), ["e-1", "e-2"], "in the order issued");
}

/// Two guarded loads released by one pong: the first is written, the second waits out the
/// spacing and is then checked behind a pong of its own. Its guard names the queue the first
/// load brings in, so it fails if read at the shared pong and holds only if read after the wait.
#[tokio::test]
async fn two_loads_released_by_one_pong_are_spaced_and_the_second_guard_is_read_after_the_wait() {
    // `takeover`: another controller's queue is reported just ahead of the second load's own pong.
    for takeover in [false, true] {
        let (_q, sim, s) = with_queue(spaced()).await;
        let prepared = bounded(s.prepare_tracks(&account(), &tracks())).await.unwrap();
        let (account, cancel) = (account(), Cancel::default());
        let (old, new) = (Guard { queue_id: "sim-queue-1".into(), item_id: None }, Guard { queue_id: "q-1".into(), item_id: None });
        sim.hold_pings(true);
        let drive = async {
            until(|| sim.held_pings() == 2).await;
            assert!(commands(&sim).is_empty(), "both wait for a pong");
            let released = Instant::now();
            sim.release_ping(1); // the pong for the second ping releases both
            seen(&sim, 1).await;
            // The first load's ping was never answered and is still held; the second load pings again.
            until(|| sim.held_pings() == 2).await;
            let pinged_again = Instant::now();
            assert_eq!(commands(&sim).len(), 1, "the second load is not written before its own pong");
            if takeover { sim.before_pong(queue("theirs")); }
            sim.release_ping(1);
            pinged_again.duration_since(released)
        };
        let (a, b, waited) = bounded(async { tokio::join!(
            s.load_prepared(&account, &prepared, Start::default(), Some(&old), &cancel),
            s.load_prepared(&account, &prepared, second(), Some(&new), &cancel),
            drive) }).await;
        assert_eq!(a.unwrap().outcome, Outcome::Confirmed);
        assert!(waited >= SPACING, "{waited:?}");
        if takeover { assert_eq!(b.unwrap_err(), Error::GuardFailed); } else { assert_eq!(b.unwrap().outcome, Outcome::Confirmed); }
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(commands(&sim).len(), if takeover { 1 } else { 2 });
    }
}

/// A waiting load holds nothing up: a pause issued meanwhile is written and settles first.
#[tokio::test]
async fn a_pause_is_serviced_while_a_load_waits_for_its_spacing() {
    let (_q, sim, s) = with_queue(spaced()).await;
    let prepared = bounded(s.prepare_tracks(&account(), &tracks())).await.unwrap();
    let (account, cancel) = (account(), Cancel::default());
    let pause = async { seen(&sim, 1).await; (s.pause().await, names(&sim)) };
    let (a, b, (paused, at_the_pause)) = bounded(async { tokio::join!(
        s.load_prepared(&account, &prepared, Start::default(), None, &cancel),
        s.load_prepared(&account, &prepared, second(), None, &cancel),
        pause) }).await;
    assert_eq!((paused, at_the_pause), (Ok(Outcome::Confirmed), vec!["loadCloudQueue".to_owned(), "pause".to_owned()]), "settled while the second load still waited");
    assert!(a.is_ok() && b.is_ok());
    assert_eq!(names(&sim), ["loadCloudQueue", "pause", "loadCloudQueue"]);
}

/// A load still waiting for its spacing when the connection closes was never written: `Closed`.
/// The one that was written keeps its receipt.
#[tokio::test]
async fn a_load_waiting_for_its_spacing_when_the_connection_closes_is_an_error() {
    // A spacing the test never reaches: the second load cannot have been written at the close.
    let (_q, sim, s) = with_queue(Options { load_spacing: Duration::from_secs(60), ..spaced() }).await;
    let prepared = bounded(s.prepare_tracks(&account(), &tracks())).await.unwrap();
    let (account, cancel) = (account(), Cancel::default());
    let closer = async { seen(&sim, 1).await; sim.drop_connections(); };
    let (a, b, ()) = bounded(async { tokio::join!(
        s.load_prepared(&account, &prepared, Start::default(), None, &cancel),
        s.load_prepared(&account, &prepared, second(), None, &cancel),
        closer) }).await;
    assert_eq!(a.unwrap().entry_ids.len(), 3, "written: a receipt, whatever its outcome");
    assert_eq!(b.unwrap_err(), Error::Closed);
    assert_eq!(commands(&sim).len(), 1);
}

/// The timeout starts when the spacing wait ends: a wait longer than the timeout does not use
/// it up. The released methods are spaced too.
#[tokio::test]
async fn a_load_keeps_its_whole_timeout_after_its_spacing_wait() {
    let (_q, sim, s) = with_queue(Options { load_spacing: Duration::from_millis(600), command_timeout: TIMEOUT, ..Options::default() }).await;
    let (account, tracks) = (account(), tracks());
    let before = Instant::now();
    let (a, b) = bounded(async { tokio::join!(s.play_tracks(&account, &tracks, Start::default()), s.play_tracks(&account, &tracks, second())) }).await;
    assert_eq!((a.unwrap().outcome, b.unwrap().outcome), (Outcome::Confirmed, Outcome::Confirmed));
    assert!(before.elapsed() >= Duration::from_millis(600));
    assert_eq!(commands(&sim).len(), 2);
}

/// A guarded load still waiting for its pong when `close` is called was never written: `Closed`.
#[tokio::test]
async fn close_settles_an_unwritten_guarded_load_as_closed_and_writes_nothing() {
    let (_q, sim, s) = with_queue(quick()).await;
    let prepared = bounded(s.prepare_tracks(&account(), &tracks())).await.unwrap();
    let (account, guard, cancel) = (account(), here(), Cancel::default());
    sim.hold_pings(true);
    let closer = async { until(|| sim.held_pings() >= 1).await; s.close().await; };
    let (outcome, ()) = bounded(async { tokio::join!(s.load_prepared(&account, &prepared, Start::default(), Some(&guard), &cancel), closer) }).await;
    assert_eq!(outcome.unwrap_err(), Error::Closed);
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(commands(&sim).is_empty());
}

/// A guarded load written and not yet answered when `close` is called keeps its receipt.
#[tokio::test]
async fn close_after_the_write_keeps_the_receipt() {
    let long = Duration::from_secs(3);
    let (_q, sim, s) = with_queue(Options { command_timeout: long, ..Options::default() }).await;
    let prepared = bounded(s.prepare_tracks(&account(), &tracks())).await.unwrap();
    let (account, guard, cancel) = (account(), here(), Cancel::default());
    sim.fault(Fault::NoResult);
    let started = Instant::now();
    let closer = async { until(|| commands(&sim).len() == 1).await; s.close().await; };
    let (outcome, ()) = bounded(async { tokio::join!(s.load_prepared(&account, &prepared, Start::default(), Some(&guard), &cancel), closer) }).await;
    let receipt = outcome.unwrap();
    assert_eq!((receipt.queue_id.as_str(), receipt.entry_ids.as_slice(), receipt.outcome), ("q-1", prepared.entry_ids(), Outcome::Unconfirmed));
    assert!(started.elapsed() < long / 2, "settled by the close, not the timeout: {:?}", started.elapsed());
    assert_eq!(names(&sim), ["loadCloudQueue"]);
}

/// After `close`, every command is `Closed` and nothing is written.
#[tokio::test]
async fn commands_after_close_are_closed() {
    let (_q, sim, s) = with_queue(quick()).await;
    let prepared = bounded(s.prepare_tracks(&account(), &tracks())).await.unwrap();
    bounded(s.close()).await;
    let cancel = Cancel::default();
    assert_eq!(bounded(s.play()).await, Err(Error::Closed));
    assert_eq!(bounded(s.pause()).await, Err(Error::Closed));
    assert_eq!(bounded(s.seek(Duration::ZERO)).await, Err(Error::Closed));
    assert_eq!(bounded(s.send_if(&here(), Guarded::Pause, &cancel)).await, Err(Error::Closed));
    assert_eq!(bounded(s.load_prepared(&account(), &prepared, Start::default(), None, &cancel)).await.unwrap_err(), Error::Closed);
    assert!(commands(&sim).is_empty());
}

/// A write that stalls (the sim stopped reading and the socket buffers are full) keeps the task
/// from reading `Detach`: `close` aborts it at the bound. Written commands settle `Unconfirmed`;
/// a queued one, never written, returns `Err(Closed)`.
///
/// The stall is observed, not waited for: a load whose cancel flag is already set is refused by a
/// responsive task as soon as it picks it up (microseconds), without a write. The task awaits
/// nothing but writes in its loop, so a probe left unanswered for `STALLED` is strong evidence, not proof, that it is
/// inside one (scheduling or the request channel can also delay it); that probe is then the queued, unwritten command.
#[tokio::test]
async fn close_falls_back_to_abort_and_settles_by_the_written_rule() {
    const STALLED: Duration = Duration::from_millis(500);
    let long = Duration::from_secs(20);
    let (_q, sim, s) = with_queue(Options { command_timeout: long, ping_interval: Duration::from_micros(1), ping_timeout: long, ..Options::default() }).await;
    let s = Arc::new(s);
    let prepared = Arc::new(bounded(s.prepare_tracks(&account(), &tracks())).await.unwrap());
    let set = Cancel::default();
    set.cancel();
    sim.stop_reading();
    let mut flood = tokio::task::JoinSet::new();
    for _ in 0..200 { let s = s.clone(); flood.spawn(async move { s.set_mute(true).await }); }
    let mut probe = None;
    for _ in 0..200 {
        let (s, prepared, set) = (s.clone(), prepared.clone(), set.clone());
        let mut p = tokio::spawn(async move { s.load_prepared(&account(), &prepared, Start::default(), None, &set).await.map(|r| r.outcome) });
        match tokio::time::timeout(STALLED, &mut p).await {
            Ok(answered) => { assert_eq!(answered.unwrap(), Err(Error::Cancelled), "a responsive task refuses it"); tokio::time::sleep(Duration::from_millis(50)).await; }
            Err(_) => { probe = Some(p); break }
        }
    }
    let late = probe.expect("the task stalled in a write");
    assert_eq!(s.state().borrow().connection, Connection::Attached);
    let started = Instant::now();
    bounded(s.close()).await;
    let took = started.elapsed();
    assert_eq!(bounded(late).await.unwrap(), Err(Error::Closed), "queued behind the stalled write, never written");
    assert!(took >= Duration::from_secs(3) && took < Duration::from_millis(3500), "aborted at the bound: {took:?}");
    assert!(s.state().has_changed().is_err(), "the terminal duties have run");
    assert_eq!(s.state().borrow().connection, Connection::Closed(CloseReason::Detached));
    let mut unconfirmed = 0;
    while let Some(outcome) = bounded(flood.join_next()).await {
        match outcome.unwrap() { Ok(Outcome::Unconfirmed) => unconfirmed += 1, Err(Error::Closed) => {}, other => panic!("{other:?}") }
    }
    assert!(unconfirmed > 0, "a written command settles Unconfirmed");
}
