//! The TIDAL cloud queue service (docs/spec.md, addendum "starting a track", steps 1 and 2).

use crate::{Error, transport::provider};
use reqwest::{Url, header::ACCEPT, redirect::Policy};
use rustls_platform_verifier::BuilderVerifierExt;
use serde_json::{Value, json};
use std::{fmt, sync::Arc, time::Duration};

/// The TIDAL account that [`Session::play_track`](crate::Session::play_track) starts playback
/// for.
///
/// This crate does not log in to TIDAL: your application supplies the token. `Debug` output
/// replaces the token with `<redacted>`.
///
/// # Examples
///
/// ```
/// let account = tidalcon::Account { access_token: "secret".into(), country_code: "US".into() };
/// assert!(!format!("{account:?}").contains("secret"));
/// ```
#[derive(Clone, PartialEq)]
pub struct Account {
    /// An OAuth access token for the account, without the `Bearer ` prefix. It is sent to
    /// TIDAL's queue service and handed to the receiver.
    pub access_token: String,
    /// The account's two-letter country code, for example `US`.
    pub country_code: String,
}

impl fmt::Debug for Account {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Account").field("access_token", &"<redacted>").field("country_code", &self.country_code).finish()
    }
}

/// The track that [`Session::play_track`](crate::Session::play_track) starts.
///
/// Only `id` decides what is played. The other fields are display metadata passed to the
/// receiver as given; this crate does not look anything up.
///
/// # Examples
///
/// ```
/// use std::time::Duration;
///
/// let track = tidalcon::Track {
///     id: "1234567".into(),
///     title: "A Song".into(),
///     artists: vec!["An Artist".into()],
///     album: "An Album".into(),
///     duration: Duration::from_secs(215),
/// };
/// ```
#[derive(Debug, Clone, PartialEq)]
pub struct Track {
    /// TIDAL's numeric track id, as a string: the number at the end of a `tidal.com/track/…`
    /// link. Must not be empty.
    pub id: String,
    /// The track title.
    pub title: String,
    /// The artist names, main artist first.
    pub artists: Vec<String>,
    /// The album title.
    pub album: String,
    /// The track length. Sent as whole milliseconds.
    pub duration: Duration,
}

/// Bound on each queue-service request, connect to body.
const TIMEOUT: Duration = Duration::from_secs(15);

const fn cloud(status: Option<u16>) -> Error { Error::Cloud { status } }

/// Step 1's request body: one item per track, in order. `source_type` must be a value the official
/// Android app knows, or that app cannot display the queue when it joins (measured 2026-11-11: it
/// rejects `TRACK`; `tidalConnect` works).
fn queue_body(tracks: &[Track]) -> Value {
    let items: Vec<Value> = tracks.iter().enumerate().map(|(i, t)| json!({"media_id": t.id, "type": "track",
        "properties": {"active": "false", "original_order": i.to_string(), "source_id": t.id, "source_type": "tidalConnect"}})).collect();
    json!({"items": items, "properties": {"position": 0}, "repeat_mode": "off", "shuffled": false})
}

/// rustls with the crate's provider (never the process default) and the platform's roots;
/// no redirects, no retries, no pooled connection to replay a request on.
fn client() -> Result<reqwest::Client, Error> {
    let tls = rustls::ClientConfig::builder_with_provider(Arc::new(provider())).with_safe_default_protocol_versions().expect("the provider supports the default versions")
        .with_platform_verifier().ok().ok_or(cloud(None))?.with_no_client_auth();
    reqwest::Client::builder().tls_backend_preconfigured(tls).redirect(Policy::none()).retry(reqwest::retry::never()).pool_max_idle_per_host(0).timeout(TIMEOUT).build().ok().ok_or(cloud(None))
}

/// Sends and decodes a JSON reply. The reqwest error is dropped: its `Display` can carry the URL.
async fn fetch(request: reqwest::RequestBuilder, account: &Account) -> Result<Value, Error> {
    let response = request.bearer_auth(&account.access_token).header(ACCEPT, "application/json").send().await.map_err(|_| cloud(None))?;
    if !response.status().is_success() { return Err(cloud(Some(response.status().as_u16()))); }
    response.json().await.map_err(|_| cloud(None))
}

/// The most tracks one queue is created with: one page of the item listing (see
/// [`Session::play_tracks`](crate::Session::play_tracks)).
pub const MAX_TRACKS: usize = 100;

/// Creates a cloud queue of `tracks` (steps 1 and 2); returns the queue id and one item id per
/// track, in the order of `tracks`. A listing that is not exactly the tracks sent, in order, each
/// under its own item id, with a `total` that agrees, is an error: the caller is never handed a
/// partial or reordered queue. Items are matched to tracks by the listing's order (the order sent,
/// in every measured reply); two entries of the same track cannot be told apart any other way.
pub(crate) async fn create_queue(queue_url: &str, account: &Account, tracks: &[Track]) -> Result<(String, Vec<String>), Error> {
    let client = client()?;
    let query = [("countryCode", account.country_code.as_str()), ("locale", "en_US"), ("deviceType", "DESKTOP")];
    let mut url = Url::parse_with_params(queue_url, query).map_err(|_| cloud(None))?;
    let created = fetch(client.post(url.clone()).json(&queue_body(tracks)), account).await?;
    let queue_id = created.get("id").and_then(Value::as_str).filter(|id| !id.is_empty()).ok_or(cloud(None))?;
    url.path_segments_mut().ok().ok_or(cloud(None))?.pop_if_empty().push(queue_id).push("items");
    url.query_pairs_mut().append_pair("offset", "0").append_pair("limit", "100");
    let items = fetch(client.get(url), account).await?;
    let listed = items.get("items").and_then(Value::as_array).ok_or(cloud(None))?;
    // `media_id` is accepted as a string or as a number.
    let same = |item: &Value, track: &Track| item.get("media_id").is_some_and(|m| m.as_str() == Some(&track.id) || m.as_u64().is_some_and(|n| n.to_string() == track.id));
    let ids: Vec<String> = listed.iter().filter_map(|i| i.get("id")?.as_str().filter(|id| !id.is_empty()).map(str::to_owned)).collect();
    let distinct = ids.iter().collect::<std::collections::HashSet<_>>().len() == ids.len();
    // One page must be the whole queue: the service's own count has to agree, and the page must start at 0.
    let whole = items.get("total").and_then(Value::as_u64) == Some(tracks.len() as u64) && items.get("offset").is_none_or(|o| o.as_u64() == Some(0));
    if ids.len() != tracks.len() || listed.len() != tracks.len() || !distinct || !whole || !listed.iter().zip(tracks).all(|(i, t)| same(i, t)) { return Err(cloud(None)); }
    Ok((queue_id.to_owned(), ids))
}

#[cfg(test)]
mod tests {
    use super::*;
    use wiremock::matchers::{body_json, header, method, path, query_param};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    fn account() -> Account { Account { access_token: format!("fake-token-{}", 4711), country_code: "NL".into() } }
    fn track() -> Track { Track { id: "42".into(), title: "T".into(), artists: vec!["A".into()], album: "B".into(), duration: Duration::from_millis(1234) } }

    #[test]
    fn account_debug_redacts_token() {
        let a = account();
        for s in [format!("{a:?}"), format!("{a:#?}")] { assert!(!s.contains(&a.access_token) && s.contains("<redacted>") && s.contains("NL"), "{s}"); }
    }

    #[test]
    fn queue_body_is_the_observed_shape() {
        assert_eq!(queue_body(&[track()]), json!({"items": [{"media_id": "42", "type": "track",
            "properties": {"active": "false", "original_order": "0", "source_id": "42", "source_type": "tidalConnect"}}],
            "properties": {"position": 0}, "repeat_mode": "off", "shuffled": false}));
    }

    /// A server whose POST and GET only match the documented requests (anything else is a 404).
    async fn server(created: ResponseTemplate, items: ResponseTemplate) -> MockServer {
        let s = MockServer::start().await;
        let common = |m: wiremock::MockBuilder| m.and(query_param("countryCode", "NL")).and(query_param("locale", "en_US")).and(query_param("deviceType", "DESKTOP"))
            .and(header("authorization", format!("Bearer {}", account().access_token))).and(header("accept", "application/json"));
        common(Mock::given(method("POST")).and(path("/v1/queues"))).and(header("content-type", "application/json")).and(body_json(queue_body(&[track()])))
            .respond_with(created).expect(1).mount(&s).await;
        common(Mock::given(method("GET")).and(path("/v1/queues/q-1/items"))).and(query_param("offset", "0")).and(query_param("limit", "100"))
            .respond_with(items).mount(&s).await;
        s
    }

    fn ok(v: Value) -> ResponseTemplate { ResponseTemplate::new(200).set_body_json(v) }
    fn items() -> ResponseTemplate { ok(json!({"items": [{"id": "item-9", "media_id": "42", "type": "track", "properties": {}}], "offset": 0, "limit": 100, "total": 1})) }

    async fn run(s: &MockServer) -> Result<(String, Vec<String>), Error> { create_queue(&format!("{}/v1/queues", s.uri()), &account(), &[track()]).await }

    #[tokio::test]
    async fn creates_queue_and_returns_both_ids() {
        let s = server(ok(json!({"id": "q-1"})), items()).await;
        assert_eq!(run(&s).await.unwrap(), ("q-1".to_owned(), vec!["item-9".to_owned()]));
        assert_eq!(s.received_requests().await.unwrap().len(), 2);
    }

    fn assert_cloud(r: Result<(String, Vec<String>), Error>, status: Option<u16>) {
        let e = r.unwrap_err();
        assert!(matches!(e, Error::Cloud { status: s } if s == status), "{e:?}");
        let token = account().access_token;
        for s in [e.to_string(), format!("{e:?}")] { assert!(!s.contains(&token) && !s.contains("127.0.0.1") && !s.contains("http"), "{s}"); }
    }

    #[tokio::test]
    async fn http_failures_carry_only_the_status() {
        for code in [401, 500, 302] {
            let s = server(ResponseTemplate::new(code).insert_header("location", "http://127.0.0.1:1/x").set_body_string("secret body"), items()).await;
            assert_cloud(run(&s).await, Some(code));
        }
        let s = server(ok(json!({"id": "q-1"})), ResponseTemplate::new(503)).await;
        assert_cloud(run(&s).await, Some(503));
    }

    #[tokio::test]
    async fn bad_payloads_have_no_status() {
        let malformed = ResponseTemplate::new(200).set_body_string("{not json");
        for (created, items) in [(malformed.clone(), items()), (ok(json!({"id": 5})), items()), (ok(json!({})), items()),
            (ok(json!({"id": ""})), items()), (ok(json!({"id": "q-1"})), malformed), (ok(json!({"id": "q-1"})), ok(json!({"items": []}))), (ok(json!({"id": "q-1"})), ok(json!({"items": [{}]})))] {
            let s = server(created, items).await;
            assert_cloud(run(&s).await, None);
        }
    }

    #[tokio::test]
    async fn transport_failures_have_no_status() {
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}/v1/queues", l.local_addr().unwrap());
        drop(l);
        assert_cloud(create_queue(&url, &account(), &[track()]).await, None);
        assert_cloud(create_queue("not a url", &account(), &[track()]).await, None);
    }

    #[tokio::test]
    async fn malformed_token_sends_nothing() {
        let s = MockServer::start().await;
        Mock::given(method("POST")).respond_with(ok(json!({"id": "q-1"}))).mount(&s).await;
        Mock::given(method("GET")).respond_with(items()).mount(&s).await;
        let bad = Account { access_token: "bad\ntoken".into(), country_code: "NL".into() };
        assert!(matches!(create_queue(&format!("{}/v1/queues", s.uri()), &bad, &[track()]).await, Err(Error::Cloud { status: None })));
        assert!(s.received_requests().await.unwrap().is_empty());
    }

    /// A server that reads the request and hangs up unanswered gets exactly one connection.
    #[tokio::test]
    async fn dropped_request_is_not_replayed() {
        use std::io::Read;
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}/v1/queues", l.local_addr().unwrap());
        let accept = l.try_clone().unwrap();
        let first = std::thread::spawn(move || { let (mut c, _) = accept.accept().unwrap(); let _ = c.read(&mut [0; 4096]); });
        assert_cloud(create_queue(&url, &account(), &[track()]).await, None);
        first.join().unwrap();
        l.set_nonblocking(true).unwrap();
        assert_eq!(l.accept().map(|_| ()).unwrap_err().kind(), std::io::ErrorKind::WouldBlock, "a second connection arrived");
    }

    fn three() -> Vec<Track> { ["7", "8", "7"].map(|id| Track { id: id.into(), ..track() }).to_vec() }
    fn item(id: &str, media: Value) -> Value { json!({"id": id, "media_id": media, "type": "track", "properties": {}}) }

    /// A list, one track twice: one item per track with `original_order` counting up, and the
    /// entry ids back in the order sent.
    #[tokio::test]
    async fn a_list_is_sent_in_order_and_every_entry_id_returned() {
        let body = queue_body(&three());
        let order: Vec<_> = body["items"].as_array().unwrap().iter().map(|i| (i["media_id"].clone(), i["properties"]["original_order"].clone(), i["properties"]["source_id"].clone())).collect();
        assert_eq!(order, [(json!("7"), json!("0"), json!("7")), (json!("8"), json!("1"), json!("8")), (json!("7"), json!("2"), json!("7"))]);
        let s = MockServer::start().await;
        Mock::given(method("POST")).and(path("/v1/queues")).and(body_json(body)).respond_with(ok(json!({"id": "q-1"}))).expect(1).mount(&s).await;
        // The second `media_id` is a number: accepted as the same track.
        Mock::given(method("GET")).and(path("/v1/queues/q-1/items")).and(query_param("offset", "0")).and(query_param("limit", "100"))
            .respond_with(ok(json!({"items": [item("e-1", json!("7")), item("e-2", json!(8)), item("e-3", json!("7"))], "offset": 0, "limit": 100, "total": 3}))).mount(&s).await;
        let got = create_queue(&format!("{}/v1/queues", s.uri()), &account(), &three()).await.unwrap();
        assert_eq!(got, ("q-1".to_owned(), vec!["e-1".to_owned(), "e-2".to_owned(), "e-3".to_owned()]));
    }

    /// Anything but exactly the tracks sent, in order, each under its own id, is refused.
    #[tokio::test]
    async fn a_listing_that_is_not_the_list_sent_is_an_error() {
        let good = [item("e-1", json!("7")), item("e-2", json!("8")), item("e-3", json!("7"))];
        let listed = |items: Value| json!({"items": items, "total": 3});
        let listings = [
            listed(json!(good[..2])),                                                           // short
            json!({"items": [good[0], good[1], good[2], item("e-4", json!("7"))], "total": 4}), // long
            listed(json!([good[1], good[0], good[2]])),                                         // reordered
            listed(json!([good[0], good[1], item("e-1", json!("7"))])),                         // an id twice
            listed(json!([good[0], good[1], item("", json!("7"))])),                            // an empty id
            listed(json!([good[0], good[1], {"media_id": "7"}])),                               // no id
            listed(json!([good[0], good[1], item("e-3", json!(null))])),                        // no track
            json!({"items": good, "total": 4}),                                                 // more exist than were listed
            json!({"items": good}),                                                             // no count to check against
            json!({"items": good, "total": 3, "offset": 1}),                                    // not the first page
        ];
        for listing in listings {
            let s = MockServer::start().await;
            Mock::given(method("POST")).respond_with(ok(json!({"id": "q-1"}))).mount(&s).await;
            Mock::given(method("GET")).respond_with(ok(listing.clone())).mount(&s).await;
            assert_cloud(create_queue(&format!("{}/v1/queues", s.uri()), &account(), &three()).await, None);
        }
    }
}
