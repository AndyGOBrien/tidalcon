//! `Session::play_tracks` end to end: wiremock as the queue service, the simulator as the
//! receiver, both on loopback (command_timeout 300 ms; every wait bounded by 5 s).

use serde_json::{Value, json};
use std::future::Future;
use std::time::Duration;
use tidalcon::sim::{Fault, SimConfig, SimReceiver};
use tidalcon::{Account, Error, MAX_TRACKS, Options, Outcome, PlayerState, Session, Start, State, Track};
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
fn track(id: &str, secs: u64) -> Track { Track { id: id.into(), title: format!("Title {id}"), artists: vec!["Fake Artist".into()], album: "Fake Album".into(), duration: Duration::from_secs(secs) } }
/// Three tracks, the first one again at the end.
fn tracks() -> Vec<Track> { vec![track("111", 38), track("222", 44), track("111", 38)] }

/// A queue service that creates `q-1` holding `e-1`, `e-2`, `e-3` for [`tracks`], or fails the POST with `status`.
async fn queue_service(status: u16) -> MockServer {
    let s = MockServer::start().await;
    let created = if status == 200 { ResponseTemplate::new(200).set_body_json(json!({"id": "q-1"})) } else { ResponseTemplate::new(status) };
    Mock::given(method("POST")).and(path("/v1/queues")).respond_with(created).mount(&s).await;
    let items: Vec<Value> = [("e-1", "111"), ("e-2", "222"), ("e-3", "111")].iter().map(|(id, media)| json!({"id": id, "media_id": media, "type": "track", "properties": {}})).collect();
    Mock::given(method("GET")).and(path("/v1/queues/q-1/items")).respond_with(ResponseTemplate::new(200).set_body_json(json!({"items": items, "offset": 0, "limit": 100, "total": 3}))).mount(&s).await;
    s
}

async fn setup(status: u16) -> (MockServer, SimReceiver, Session) {
    let q = queue_service(status).await;
    let sim = SimReceiver::start(SimConfig::default()).await;
    let options = Options { command_timeout: TIMEOUT, queue_url: format!("{}/v1/queues", q.uri()), ..Options::default() };
    let s = Session::attach_with(sim.addr(), sim.pin(), USER, options).await.unwrap();
    wait_for(&s, |s| s.player.is_some() && s.media.is_some() && s.queue.is_some() && s.device.is_some()).await;
    (q, sim, s)
}

fn commands(sim: &SimReceiver) -> Vec<Value> { sim.received().into_iter().filter(|m| m["command"] != "startSession").collect() }
fn media(item: &str, id: &str) -> Value { json!({"command": "notifyMediaChanged", "mediaInfo": {"itemId": item, "mediaId": id}}) }
fn queue(id: &str) -> Value { json!({"command": "notifyQueueChanged", "queueInfo": {"maxAfterSize": 10, "maxBeforeSize": 10, "queueId": id, "repeatMode": "OFF", "shuffled": false}}) }
fn player(state: &str) -> Value { json!({"command": "notifyPlayerStatusChanged", "duration": 1000, "playerState": state, "progress": 0}) }

#[tokio::test]
async fn a_list_is_loaded_at_the_start_and_the_receipt_maps_entries() {
    let (q, sim, s) = setup(200).await;
    let start = Start { index: 2, position: Duration::from_millis(15_000) };
    let receipt = bounded(s.play_tracks(&account(), &tracks(), start)).await.unwrap();
    assert_eq!((receipt.queue_id.as_str(), receipt.entry_ids.as_slice(), receipt.outcome), ("q-1", &["e-1".to_owned(), "e-2".to_owned(), "e-3".to_owned()][..], Outcome::Confirmed));
    // The POST carried every track, in order.
    let requests = q.received_requests().await.unwrap();
    assert_eq!(requests.len(), 2);
    let posted: Value = serde_json::from_slice(&requests[0].body).unwrap();
    assert_eq!(posted["items"].as_array().unwrap().iter().map(|i| i["media_id"].as_str().unwrap()).collect::<Vec<_>>(), ["111", "222", "111"]);
    assert_eq!((posted["repeat_mode"].clone(), posted["shuffled"].clone()), (json!("off"), json!(false)));
    // The load names the start entry (the second occurrence of track 111) and the position.
    let sent = commands(&sim);
    assert_eq!(sent.len(), 1);
    assert_eq!((sent[0]["command"].as_str(), sent[0]["currentMediaInfo"]["itemId"].as_str(), sent[0]["currentMediaInfo"]["mediaId"].as_str(), sent[0]["position"].as_u64()),
        (Some("loadCloudQueue"), Some("e-3"), Some("111"), Some(15_000)));
    assert_eq!((sent[0]["queueInfo"]["queueId"].as_str(), sent[0]["queueInfo"]["repeatMode"].as_str(), sent[0]["queueInfo"]["shuffled"].as_bool()), (Some("q-1"), Some("off"), Some(false)));
    let state = s.state().borrow().clone();
    assert_eq!(state.media.as_ref().and_then(|m| receipt.index_of(&m.item_id)), Some(2));
    assert_eq!(state.player.as_ref().map(|p| (p.state.clone(), p.progress_ms)), Some((PlayerState::Playing, 15_000)));
    assert_eq!(receipt.index_of("sim-item-1"), None, "an entry of another queue");
    let shown = format!("{receipt:?}");
    assert!(!shown.contains("q-1") && !shown.contains("e-1") && shown.contains("Confirmed"), "{shown}");
}

/// The receiver moves on by itself: each entry it reports maps back into the list, the two
/// occurrences of one track apart.
#[tokio::test]
async fn entries_reported_as_the_receiver_advances_map_to_the_list() {
    let (_q, sim, s) = setup(200).await;
    let receipt = bounded(s.play_tracks(&account(), &tracks(), Start::default())).await.unwrap();
    assert_eq!(receipt.outcome, Outcome::Confirmed);
    let index = |st: &State| st.media.as_ref().and_then(|m| receipt.index_of(&m.item_id));
    assert_eq!(index(&s.state().borrow()), Some(0));
    for (entry, id, at) in [("e-2", "222", 1), ("e-3", "111", 2)] {
        sim.broadcast(media(entry, id));
        let state = wait_for(&s, |st| index(st) == Some(at)).await;
        assert_eq!(state.media.unwrap().media_id, id);
    }
}

/// The queue exists either way: a refused or unanswered load still returns the receipt.
#[tokio::test]
async fn a_refused_or_unanswered_load_keeps_the_receipt() {
    let (_q, sim, s) = setup(200).await;
    for (fault, outcome) in [(Fault::ResultCode(1002), Outcome::Rejected(1002)), (Fault::NoResult, Outcome::Unconfirmed), (Fault::NoState, Outcome::Acknowledged)] {
        sim.fault(fault);
        let receipt = bounded(s.play_tracks(&account(), &tracks(), Start::default())).await.unwrap();
        assert_eq!((receipt.outcome, receipt.entry_ids.len(), receipt.queue_id.as_str()), (outcome, 3, "q-1"));
    }
    assert_eq!(commands(&sim).len(), 3, "each sent once");
}

/// A playing report only counts once the start entry is the current one.
#[tokio::test]
async fn playing_counts_only_after_the_start_entry_is_current() {
    for (reports, outcome) in [
        (vec![player("PLAYING"), media("e-1", "111")], Outcome::Acknowledged),                                  // the old entry's playing report
        (vec![media("e-1", "111"), media("e-9", "999"), player("PLAYING")], Outcome::Acknowledged),             // another entry took over
        (vec![media("e-3", "111"), player("PLAYING")], Outcome::Acknowledged),                                  // the same track, the other entry
        (vec![media("e-1", "111"), queue("theirs"), player("PLAYING")], Outcome::Acknowledged),                 // another controller's queue
        (vec![media("e-1", "111"), queue("theirs"), media("e-1", "111"), player("PLAYING")], Outcome::Acknowledged), // and a late repeat of the entry
        (vec![media("e-1", "111"), player("BUFFERING"), player("PLAYING")], Outcome::Confirmed),
    ] {
        let (_q, sim, s) = setup(200).await;
        sim.fault(Fault::NoState);
        let broadcast = async {
            bounded(async { while commands(&sim).is_empty() { tokio::time::sleep(Duration::from_millis(5)).await } }).await;
            for r in reports { sim.broadcast(r); }
        };
        let (account, tracks) = (account(), tracks());
        let (receipt, ()) = bounded(async { tokio::join!(s.play_tracks(&account, &tracks, Start::default()), broadcast) }).await;
        assert_eq!(receipt.unwrap().outcome, outcome);
    }
}

#[tokio::test]
async fn invalid_arguments_touch_nothing() {
    let (q, sim, s) = setup(200).await;
    let no_token = Account { access_token: String::new(), ..account() };
    let mut no_id = tracks();
    no_id[1].id.clear();
    let too_many = vec![track("111", 1); MAX_TRACKS + 1];
    let at = |index| Start { index, position: Duration::ZERO };
    for (a, t, start) in [(&account(), &Vec::new(), at(0)), (&account(), &too_many, at(0)), (&account(), &no_id, at(0)), (&no_token, &tracks(), at(0)),
        (&account(), &tracks(), at(3)), (&account(), &tracks(), Start { index: 0, position: Duration::MAX })] {
        assert!(matches!(bounded(s.play_tracks(a, t, start)).await, Err(Error::InvalidArgument)));
    }
    assert!(q.received_requests().await.unwrap().is_empty());
    assert!(commands(&sim).is_empty());
}

#[tokio::test]
async fn queue_service_failure_sends_nothing_to_the_receiver() {
    let (q, sim, s) = setup(401).await;
    let e = bounded(s.play_tracks(&account(), &tracks(), Start::default())).await.unwrap_err();
    assert!(matches!(e, Error::Cloud { status: Some(401) }), "{e:?}");
    // A listing that is not the list sent: the queue was created, and is not loaded.
    let two = [track("111", 38), track("222", 44)];
    let (q2, sim2, s2) = setup(200).await;
    assert!(matches!(bounded(s2.play_tracks(&account(), &two, Start::default())).await, Err(Error::Cloud { status: None })));
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(commands(&sim).is_empty() && commands(&sim2).is_empty(), "nothing after admission");
    assert_eq!((q.received_requests().await.unwrap().len(), q2.received_requests().await.unwrap().len()), (1, 2), "not retried");
}

#[tokio::test]
async fn closed_session_makes_no_request() {
    let (q, sim, s) = setup(200).await;
    sim.end_session();
    wait_for(&s, |st| st.connection != tidalcon::Connection::Attached).await;
    assert!(matches!(bounded(s.play_tracks(&account(), &tracks(), Start::default())).await, Err(Error::Closed)));
    assert!(q.received_requests().await.unwrap().is_empty());
}

/// The session ends while the queue is being created: the queue exists, nothing is loaded, no receipt.
#[tokio::test]
async fn a_session_that_ends_during_queue_creation_loads_nothing() {
    let q = MockServer::start().await;
    Mock::given(method("POST")).and(path("/v1/queues")).respond_with(ResponseTemplate::new(200).set_body_json(json!({"id": "q-1"})).set_delay(Duration::from_millis(300))).mount(&q).await;
    let items = json!({"items": [{"id": "e-1", "media_id": "111"}], "offset": 0, "limit": 100, "total": 1});
    Mock::given(method("GET")).and(path("/v1/queues/q-1/items")).respond_with(ResponseTemplate::new(200).set_body_json(items)).mount(&q).await;
    let sim = SimReceiver::start(SimConfig::default()).await;
    let options = Options { command_timeout: TIMEOUT, queue_url: format!("{}/v1/queues", q.uri()), ..Options::default() };
    let s = Session::attach_with(sim.addr(), sim.pin(), USER, options).await.unwrap();
    let (account, one) = (account(), [track("111", 38)]);
    // `join!` polls the call first, so it is past its closed check and waiting on the POST
    // (300 ms) when the session is ended; the close is observed long before the POST answers.
    let end = async { sim.end_session(); wait_for(&s, |st| st.connection != tidalcon::Connection::Attached).await; q.received_requests().await.unwrap().len() };
    let (r, listed_at_close) = bounded(async { tokio::join!(s.play_tracks(&account, &one, Start::default()), end) }).await;
    assert!(matches!(r, Err(Error::Closed)), "{r:?}");
    assert!(listed_at_close < 2, "the session closed before the listing was fetched");
    assert_eq!(q.received_requests().await.unwrap().len(), 2, "the queue was created and listed");
    assert!(commands(&sim).is_empty(), "and never loaded");
}

/// The connection is lost after the load was sent: the receipt comes back, unconfirmed, ids intact.
#[tokio::test]
async fn a_connection_lost_while_the_load_is_pending_returns_an_unconfirmed_receipt() {
    // A command timeout beyond the 5 s bound: only the lost connection can settle the load.
    let q = queue_service(200).await;
    let sim = SimReceiver::start(SimConfig::default()).await;
    let options = Options { command_timeout: WAIT * 4, queue_url: format!("{}/v1/queues", q.uri()), ..Options::default() };
    let s = Session::attach_with(sim.addr(), sim.pin(), USER, options).await.unwrap();
    sim.fault(Fault::HeldResult);
    let drop = async {
        bounded(async { while commands(&sim).is_empty() { tokio::time::sleep(Duration::from_millis(5)).await } }).await;
        sim.drop_connections();
    };
    let (account, tracks) = (account(), tracks());
    let (receipt, ()) = bounded(async { tokio::join!(s.play_tracks(&account, &tracks, Start::default()), drop) }).await;
    let receipt = receipt.unwrap();
    assert_eq!((receipt.outcome, receipt.queue_id.as_str(), receipt.entry_ids), (Outcome::Unconfirmed, "q-1", vec!["e-1".to_owned(), "e-2".to_owned(), "e-3".to_owned()]));
}
