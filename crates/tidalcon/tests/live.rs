//! Manual live checks against a real receiver (docs/live-test.md). Ignored: they contact real
//! hardware (and, for `live_play_track`, TIDAL) and run only with the owner's go-ahead. They print
//! no value or identifier.
//!
//! TIDALCON_LIVE_ADDR=ip:port TIDALCON_LIVE_PIN=<64 hex> TIDALCON_LIVE_USER_ID=<digits> \
//!   cargo test --test live -- --ignored --nocapture --exact live_attach_and_detach
//! plus TIDALCON_LIVE_TOKEN, TIDALCON_LIVE_COUNTRY, TIDALCON_LIVE_TRACK_ID (optional
//! TIDALCON_LIVE_TITLE) for `live_play_track`.

use std::time::Duration;
use tidalcon::{Account, Outcome, Pin, Session, State, Track};

/// The variable's value; a missing one names only the variable.
fn var(name: &str) -> String { std::env::var(name).unwrap_or_else(|_| panic!("{name} is not set")) }

/// Attaches from the environment and waits up to 3 s for the snapshot.
async fn attach() -> Session {
    // Parse errors carry no input, so nothing configured is echoed.
    let addr = var("TIDALCON_LIVE_ADDR").parse().map_err(|_| "TIDALCON_LIVE_ADDR is not ip:port").unwrap();
    let pin: Pin = var("TIDALCON_LIVE_PIN").parse().map_err(|_| "TIDALCON_LIVE_PIN is not 64 hex digits").unwrap();
    let session = tokio::time::timeout(Duration::from_secs(30), Session::attach(addr, pin, &var("TIDALCON_LIVE_USER_ID"))).await.expect("attach within 30 s").expect("attach");
    // The snapshot follows `notifySessionStarted`; give it up to 3 s.
    let mut rx = session.state();
    let _ = tokio::time::timeout(Duration::from_secs(3), rx.wait_for(|s| s.player.is_some() && s.media.is_some() && s.queue.is_some() && s.device.is_some())).await;
    session
}

#[tokio::test]
#[ignore = "contacts a real receiver; needs the owner's go-ahead (docs/live-test.md)"]
async fn live_attach_and_detach() {
    let session = attach().await;
    let state = session.state().borrow().clone();
    println!("joined: {}", session.joined());
    println!("player known: {}", state.player.is_some());
    println!("media known: {}", state.media.is_some());
    println!("queue known: {}", state.queue.is_some());
    println!("device known: {}", state.device.is_some());
    println!("attached: {}", state.connection == tidalcon::Connection::Attached);
    session.detach().await;
}

fn progress(state: &State) -> Option<u64> { state.player.as_ref().map(|p| p.progress_ms) }

/// Starts one track at device volume 0 (docs/live-test.md, "Starting a track"). Refuses unless the
/// mirrored volume is known and exactly 0; never changes the volume itself.
#[tokio::test]
#[ignore = "contacts a real receiver and TIDAL; needs the owner's go-ahead (docs/live-test.md)"]
async fn live_play_track() {
    let account = Account { access_token: var("TIDALCON_LIVE_TOKEN"), country_code: var("TIDALCON_LIVE_COUNTRY") };
    let title = std::env::var("TIDALCON_LIVE_TITLE").unwrap_or_default();
    // ponytail: no album, artists or duration; the receiver fetches its own metadata if it wants it.
    let track = Track { id: var("TIDALCON_LIVE_TRACK_ID"), title, artists: vec![], album: String::new(), duration: Duration::ZERO };
    let session = attach().await;
    let silent = session.state().borrow().device.as_ref().is_some_and(|d| d.level == 0.0);
    if !silent { session.detach().await; panic!("refusing: the device volume is not known to be exactly 0"); }
    let outcome = tokio::time::timeout(Duration::from_secs(60), session.play_track(&account, &track)).await.expect("settled within 60 s");
    // Only the variant: never a code that could identify anything, never the error's payload.
    let variant = match &outcome { Ok(Outcome::Rejected(_)) => "Rejected".to_owned(), Ok(o) => format!("{o:?}"), Err(e) => format!("error: {e}") };
    println!("outcome: {variant}");
    let before = progress(&session.state().borrow());
    tokio::time::sleep(Duration::from_secs(5)).await;
    let after = progress(&session.state().borrow());
    let advanced = matches!((before, after), (Some(b), Some(a)) if a > b);
    println!("position advanced: {advanced}");
    session.detach().await;
    // Messages name only the variant, never a code, id, title or token.
    assert!(matches!(outcome, Ok(Outcome::Confirmed)), "outcome was {variant}, not Confirmed");
    assert!(advanced, "the player position did not advance");
}
