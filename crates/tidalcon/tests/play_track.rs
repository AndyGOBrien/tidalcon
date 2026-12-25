//! `Session::play_track` end to end: wiremock as the queue service, the simulator as the
//! receiver, both on loopback (command_timeout 300 ms; every wait bounded by 5 s).

use serde_json::{Value, json};
use std::future::Future;
use std::time::{Duration, Instant};
use tidalcon::sim::{Fault, SimConfig, SimReceiver};
use tidalcon::{Account, Error, Options, Outcome, PlayerState, Session, State, Track};
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

const USER: &str = "12345";
const WAIT: Duration = Duration::from_secs(5);
const TIMEOUT: Duration = Duration::from_millis(300);

async fn bounded<T>(f: impl Future<Output = T>) -> T { tokio::time::timeout(WAIT, f).await.expect("settled within 5 s") }

async fn wait_for(session: &Session, done: impl Fn(&State) -> bool) -> State {
    let mut rx = session.state();
    let reached = tokio::time::timeout(WAIT, rx.wait_for(|s| done(s))).await.ok().and_then(|r| r.ok()).map(|s| s.clone());
    reached.unwrap_or_else(|| panic!("state not reached within 5 s; last: {:?}", *rx.borrow()))
}

/// An obvious fake, built at runtime.
fn account() -> Account { Account { access_token: format!("fake-token-{}", 4711), country_code: "NL".into() } }
fn track() -> Track { Track { id: "424242".into(), title: "Fake Title".into(), artists: vec!["Fake Artist".into()], album: "Fake Album".into(), duration: Duration::from_millis(183000) } }

/// A queue service that creates `q-1` holding `item-9`, or fails the POST with `status`.
async fn queue_service(status: u16) -> MockServer {
    let s = MockServer::start().await;
    let created = if status == 200 { ResponseTemplate::new(200).set_body_json(json!({"id": "q-1"})) } else { ResponseTemplate::new(status) };
    Mock::given(method("POST")).and(path("/v1/queues")).respond_with(created).mount(&s).await;
    Mock::given(method("GET")).and(path("/v1/queues/q-1/items"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"items": [{"id": "item-9", "media_id": "424242", "type": "track", "properties": {}}], "offset": 0, "limit": 100, "total": 1})))
        .mount(&s).await;
    s
}

fn queue_url(q: &MockServer) -> String { format!("{}/v1/queues", q.uri()) }

/// Attaches with the queue service at `q` and waits for the whole default snapshot.
async fn attach(sim: &SimReceiver, q: &MockServer) -> Session { attach_with(sim, q, Options::default().start_timeout).await }

async fn attach_with(sim: &SimReceiver, q: &MockServer, start_timeout: Duration) -> Session {
    let options = Options { command_timeout: TIMEOUT, start_timeout, queue_url: queue_url(q), ..Options::default() };
    let session = Session::attach_with(sim.addr(), sim.pin(), USER, options).await.unwrap();
    wait_for(&session, |s| s.player.is_some() && s.media.is_some() && s.queue.is_some() && s.device.is_some()).await;
    session
}

async fn setup(status: u16) -> (MockServer, SimReceiver, Session) {
    let q = queue_service(status).await;
    let sim = SimReceiver::start(SimConfig::default()).await;
    let s = attach(&sim, &q).await;
    (q, sim, s)
}

fn commands(sim: &SimReceiver) -> Vec<Value> { sim.received().into_iter().filter(|m| m["command"] != "startSession").collect() }

fn started(s: &State) -> bool {
    s.media.as_ref().is_some_and(|m| m.media_id == "424242") && s.player.as_ref().is_some_and(|p| p.state == PlayerState::Playing)
}

#[tokio::test]
async fn play_track_is_confirmed_and_sends_the_documented_json() {
    let (q, sim, s) = setup(200).await;
    let other = attach(&sim, &q).await;
    assert_eq!(bounded(s.play_track(&account(), &track())).await.unwrap(), Outcome::Confirmed);
    let mut sent = commands(&sim);
    assert_eq!(sent.len(), 1, "{sent:?}");
    let id = sent[0].as_object_mut().unwrap().remove("requestId").and_then(|v| v.as_u64()).expect("integer requestId");
    assert!(id > 0);
    let bearer = format!("Bearer {}", account().access_token);
    assert_eq!(sent[0], json!({"autoplay": true, "command": "loadCloudQueue",
        "contentServerInfo": {"authInfo": {"headerAuth": bearer, "oauthServerInfo": {
            "authInfo": {"oauthParameters": {"accessToken": account().access_token, "refreshToken": "NO TOKEN"}},
            "formParameters": {"grant_type": "switch_client", "scope": "r_usr"}, "serverUrl": "https://auth.tidal.com/v1/oauth2/token/"}},
            "queryParameters": {"audioquality": "HI_RES_LOSSLESS"}, "serverUrl": "https://api.tidal.com/v1"},
        "currentMediaInfo": {"itemId": "item-9", "mediaId": "424242", "mediaType": 0,
            "metadata": {"albumTitle": "Fake Album", "artists": ["Fake Artist"], "duration": 183000, "title": "Fake Title"}},
        "position": 0,
        "queueInfo": {"maxAfterSize": 10, "maxBeforeSize": 10, "queueId": "q-1", "repeatMode": "off", "shuffled": false},
        "queueServerInfo": {"authInfo": {"headerAuth": bearer}, "serverUrl": queue_url(&q)}}));
    // Confirmed means both conditions are already mirrored.
    let state = s.state().borrow().clone();
    assert!(started(&state), "{state:?}");
    let media = state.media.as_ref().unwrap();
    assert_eq!((media.item_id.as_str(), media.title.as_deref()), ("item-9", Some("Fake Title")));
    assert_eq!(state.queue.as_ref().unwrap().queue_id, "q-1");
    let seen = wait_for(&other, started).await;
    assert_eq!((seen.media, seen.queue, seen.player.map(|p| p.state)), (state.media.clone(), state.queue.clone(), Some(PlayerState::Playing)));
    assert_eq!(q.received_requests().await.unwrap().len(), 2);
}

#[tokio::test]
async fn queue_service_failure_sends_nothing_to_the_receiver() {
    let (q, sim, s) = setup(401).await;
    let e = bounded(s.play_track(&account(), &track())).await.unwrap_err();
    assert!(matches!(e, Error::Cloud { status: Some(401) }), "{e:?}");
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(commands(&sim).is_empty(), "nothing after admission");
    assert_eq!(q.received_requests().await.unwrap().len(), 1, "not retried");
}

#[tokio::test]
async fn faults_settle_by_the_rules() {
    let (_q, sim, s) = setup(200).await;
    sim.fault(Fault::NoResult);
    assert_eq!(bounded(s.play_track(&account(), &track())).await.unwrap(), Outcome::Unconfirmed);
    sim.fault(Fault::ResultCode(1002));
    assert_eq!(bounded(s.play_track(&account(), &track())).await.unwrap(), Outcome::Rejected(1002));
    sim.fault(Fault::NoState);
    let t = Instant::now();
    assert_eq!(bounded(s.play_track(&account(), &track())).await.unwrap(), Outcome::Acknowledged);
    assert!(t.elapsed() >= TIMEOUT, "waited for the target until the timeout");
    assert_eq!(commands(&sim).iter().filter(|m| m["command"] == "loadCloudQueue").count(), 3, "each sent once");
}

// ---- a receiver in standby: loading at once, playing much later (protocol reference, section 26) ----

/// The delay is three times the command timeout. One queue is created and one load is sent.
#[tokio::test]
async fn a_start_slower_than_the_command_timeout_is_confirmed() {
    let (q, sim, s) = setup(200).await;
    let delay = TIMEOUT * 3;
    sim.fault(Fault::SlowStart(delay));
    let t = Instant::now();
    assert_eq!(bounded(s.play_track(&account(), &track())).await.unwrap(), Outcome::Confirmed);
    assert!(t.elapsed() >= delay, "not before it played");
    assert!(started(&s.state().borrow()));
    assert_eq!((commands(&sim).len(), q.received_requests().await.unwrap().len()), (1, 2), "one load; one queue, created and listed");
}

#[tokio::test]
async fn a_start_that_never_plays_ends_at_the_start_limit() {
    let q = queue_service(200).await;
    let sim = SimReceiver::start(SimConfig::default()).await;
    let limit = TIMEOUT * 3;
    let s = attach_with(&sim, &q, limit).await;
    sim.fault(Fault::SlowStart(WAIT * 10));
    let t = Instant::now();
    assert_eq!(bounded(s.play_track(&account(), &track())).await.unwrap(), Outcome::Acknowledged);
    assert!(t.elapsed() >= limit, "waited for it to the start limit");
    assert_eq!(s.state().borrow().player.as_ref().unwrap().state, PlayerState::Buffering);
    assert_eq!((commands(&sim).len(), q.received_requests().await.unwrap().len()), (1, 2), "one load; one queue, created and listed");
}

/// The start limit here is the default, 30 s: a wait that ran to it would not be `bounded`.
#[tokio::test]
async fn a_receiver_that_reports_nothing_ends_at_the_command_timeout() {
    let (_q, sim, s) = setup(200).await;
    sim.fault(Fault::HeldResult);
    let t = Instant::now();
    assert_eq!(bounded(s.play_track(&account(), &track())).await.unwrap(), Outcome::Unconfirmed);
    assert!(t.elapsed() >= TIMEOUT);
    assert_eq!(commands(&sim).len(), 1, "sent once");
}

/// The simulator's own part: BUFFERING goes out at once, to every controller and to one that
/// attaches meanwhile, and a pause in between ends the start for good.
#[tokio::test]
async fn a_slow_start_gives_way_to_a_pause() {
    let (q, sim, s) = setup(200).await;
    let delay = TIMEOUT * 2;
    sim.fault(Fault::SlowStart(delay));
    let interrupted = async {
        let loading = |s: &State| s.media.as_ref().is_some_and(|m| m.item_id == "item-9") && s.player.as_ref().is_some_and(|p| p.state == PlayerState::Buffering);
        wait_for(&s, loading).await;
        assert!(loading(&wait_for(&attach(&sim, &q).await, |s| s.player.is_some()).await), "a later controller sees it loading");
        assert_eq!(bounded(s.pause()).await, Ok(Outcome::Confirmed));
    };
    let (account, track) = (account(), track());
    let (outcome, ()) = bounded(async { tokio::join!(s.play_track(&account, &track), interrupted) }).await;
    assert_eq!(outcome.unwrap(), Outcome::Acknowledged);
    tokio::time::sleep(delay * 2).await;
    assert_eq!(s.state().borrow().player.as_ref().unwrap().state, PlayerState::Paused);
}

/// The requested track and PLAYING, then result 0, but under another entry: not Confirmed.
/// The result is held until both reports are sent, so they are read before it, in time.
#[tokio::test]
async fn a_different_entry_is_only_acknowledged() {
    let (_q, sim, s) = setup(200).await;
    sim.fault(Fault::HeldResult);
    let broadcast = async {
        bounded(async { while commands(&sim).is_empty() { tokio::time::sleep(Duration::from_millis(5)).await } }).await;
        sim.broadcast(json!({"command": "notifyMediaChanged", "mediaInfo": {"itemId": "item-8", "mediaId": "424242"}}));
        sim.broadcast(json!({"command": "notifyPlayerStatusChanged", "duration": 1000, "playerState": "PLAYING", "progress": 0}));
        sim.release();
    };
    let (account, track) = (account(), track());
    let (outcome, ()) = bounded(async { tokio::join!(s.play_track(&account, &track), broadcast) }).await;
    assert_eq!(outcome.unwrap(), Outcome::Acknowledged);
    let state = s.state().borrow().clone();
    assert_eq!(state.media.unwrap().item_id, "item-8", "the other entry was mirrored in time");
}

/// The receiver is already playing another item. A PLAYING report for that item after the load,
/// then the new track reported current, which never starts, then result 0: not Confirmed. The
/// result is held until the three reports are sent, so they are read before it, in time.
#[tokio::test]
async fn playing_before_the_new_track_is_current_does_not_count() {
    let q = queue_service(200).await;
    let mut config = SimConfig::default();
    *config.snapshot.last_mut().unwrap() = json!({"command": "notifyPlayerStatusChanged", "duration": 200000, "playerState": "PLAYING", "progress": 1000});
    let sim = SimReceiver::start(config).await;
    let s = attach(&sim, &q).await;
    sim.fault(Fault::HeldResult);
    let broadcast = async {
        bounded(async { while commands(&sim).is_empty() { tokio::time::sleep(Duration::from_millis(5)).await } }).await;
        sim.broadcast(json!({"command": "notifyPlayerStatusChanged", "duration": 200000, "playerState": "PLAYING", "progress": 2000}));
        sim.broadcast(json!({"command": "notifyQueueChanged", "queueInfo": {"maxAfterSize": 10, "maxBeforeSize": 10, "queueId": "q-1", "repeatMode": "OFF", "shuffled": false}}));
        sim.broadcast(json!({"command": "notifyMediaChanged", "mediaInfo": {"itemId": "item-9", "mediaId": "424242"}}));
        sim.release();
    };
    let (account, track) = (account(), track());
    let (outcome, ()) = bounded(async { tokio::join!(s.play_track(&account, &track), broadcast) }).await;
    assert_eq!(outcome.unwrap(), Outcome::Acknowledged);
    let state = s.state().borrow().clone();
    assert_eq!(state.media.unwrap().item_id, "item-9", "the new track was mirrored in time");
}

#[tokio::test]
async fn closed_session_makes_no_request() {
    let (q, sim, s) = setup(200).await;
    sim.end_session();
    wait_for(&s, |st| st.connection != tidalcon::Connection::Attached).await;
    assert!(matches!(bounded(s.play_track(&account(), &track())).await, Err(Error::Closed)));
    assert!(q.received_requests().await.unwrap().is_empty());
}

#[tokio::test]
async fn invalid_arguments_touch_nothing() {
    let (q, sim, s) = setup(200).await;
    let no_token = Account { access_token: String::new(), ..account() };
    let no_id = Track { id: String::new(), ..track() };
    for (a, t) in [(&no_token, &track()), (&account(), &no_id)] {
        assert!(matches!(bounded(s.play_track(a, t)).await, Err(Error::InvalidArgument)));
    }
    assert!(q.received_requests().await.unwrap().is_empty());
    assert!(commands(&sim).is_empty());
    for bad in ["", "not a url", "ftp://q.example/v1/queues", "file:///tmp/q"] {
        let options = Options { queue_url: bad.into(), ..Options::default() };
        assert!(matches!(Session::attach_with(sim.addr(), sim.pin(), USER, options).await, Err(Error::InvalidArgument)), "{bad:?}");
    }
    assert_eq!(Options::default().queue_url, "https://connectqueue.tidal.com/v1/queues");
}
