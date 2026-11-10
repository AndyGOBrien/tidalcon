//! The state mirror, changed only by incoming notifications (protocol §8.3, §11).

use crate::protocol::{DeviceStatus, Incoming, Media, PlayerStatus, QueueRef};

#[derive(Debug, Clone, PartialEq)]
pub enum CloseReason { Detached, SessionEnded, PingTimeout, Transport }
#[derive(Debug, Clone, PartialEq)]
pub enum Connection { Attached, Closed(CloseReason) }
#[derive(Debug, Clone, PartialEq)]
pub struct State { pub player: Option<PlayerStatus>, pub media: Option<Media>, pub queue: Option<QueueRef>, pub device: Option<DeviceStatus>, pub connection: Connection }

impl State {
    /// Every part unknown, connection attached.
    pub fn new() -> State { State { player: None, media: None, queue: None, device: None, connection: Connection::Attached } }
}

impl Default for State { fn default() -> State { State::new() } }

/// Applies one notification; returns true if the state changed.
/// Each notification replaces its whole part (§10.3, §11.2); IDLE clears nothing.
pub fn apply(state: &mut State, msg: &Incoming) -> bool {
    fn set<T: PartialEq>(part: &mut T, new: T) -> bool { if *part == new { false } else { *part = new; true } }
    match msg {
        Incoming::PlayerStatus(p) => set(&mut state.player, Some(p.clone())),
        Incoming::Media(m) => set(&mut state.media, Some(m.clone())),
        Incoming::Queue(q) => set(&mut state.queue, Some(q.clone())),
        Incoming::Device(d) => set(&mut state.device, Some(d.clone())),
        Incoming::SessionEnded => set(&mut state.connection, Connection::Closed(CloseReason::SessionEnded)),
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::{PlayerState, parse};

    const STARTED: &str = r#"{"command": "notifySessionStarted", "joined": true, "sessionId": "777"}"#;
    const QUEUE: &str = r#"{"command": "notifyQueueChanged", "queueInfo": {"maxAfterSize": 10, "maxBeforeSize": 10, "queueId": "q-1", "repeatMode": "OFF", "shuffled": false}}"#;
    const DEVICE: &str = r#"{"command": "notifyDeviceStatusChanged", "volume": {"level": 0.14, "mute": false}}"#;
    const MEDIA: &str = r#"{"command": "notifyMediaChanged", "mediaInfo": {"customData": "{\"audioMode\": \"STEREO\"}", "itemId": "item-1", "mediaId": "42",
        "metadata": {"albumTitle": "Album", "artists": ["A"], "duration": 366000, "images": {"high": {"url": "https://x/1280x1280.jpg"}}, "title": "Title"}}}"#;
    const PAUSED: &str = r#"{"command": "notifyPlayerStatusChanged", "duration": 366000, "playerState": "PAUSED", "progress": 209398}"#;
    const IDLE: &str = r#"{"command": "notifyPlayerStatusChanged", "duration": 0, "playerState": "IDLE", "progress": 0}"#;

    fn run(msgs: &[&str]) -> State {
        let mut s = State::new();
        for m in msgs { apply(&mut s, &parse(m)); }
        s
    }

    #[test]
    fn new_is_empty_and_attached() {
        assert_eq!(State::new(), State { player: None, media: None, queue: None, device: None, connection: Connection::Attached });
        assert_eq!(State::default(), State::new());
    }

    #[test]
    fn snapshot_orders_converge() {
        let active = run(&[STARTED, QUEUE, DEVICE, MEDIA, PAUSED]);
        assert_eq!(active, run(&[STARTED, QUEUE, MEDIA, PAUSED, DEVICE]));
        let PlayerStatus { state, progress_ms, duration_ms } = active.player.clone().unwrap();
        assert_eq!((state, progress_ms, duration_ms), (PlayerState::Paused, 209398, 366000));
        assert_eq!(active.queue.as_ref().unwrap().queue_id, "q-1");
        assert_eq!(active.media.as_ref().unwrap().item_id, "item-1");
        assert_eq!(active.device, Some(DeviceStatus { level: 0.14, mute: false }));
        assert_eq!(active.connection, Connection::Attached);
        // IDLE session and joined:false (device only): absent parts stay unknown.
        let idle = run(&[STARTED, DEVICE, IDLE]);
        assert_eq!(idle, State { player: Some(PlayerStatus { state: PlayerState::Idle, progress_ms: 0, duration_ms: 0 }), device: active.device.clone(), ..State::new() });
        assert_eq!(run(&[DEVICE, DEVICE]), State { device: active.device.clone(), ..State::new() });
    }

    #[test]
    fn apply_reports_change() {
        let mut s = State::new();
        assert!(apply(&mut s, &parse(DEVICE)));
        assert!(!apply(&mut s, &parse(DEVICE)));
        assert!(apply(&mut s, &parse(r#"{"command": "notifyDeviceStatusChanged", "volume": {"level": 0.14, "mute": true}}"#)));
        assert!(apply(&mut s, &parse(PAUSED)));
        assert!(!apply(&mut s, &parse(PAUSED)));
        assert!(apply(&mut s, &parse(QUEUE)) && !apply(&mut s, &parse(QUEUE)));
        assert!(apply(&mut s, &parse(MEDIA)) && !apply(&mut s, &parse(MEDIA)));
        let before = s.clone();
        for m in [STARTED, r#"{"command": "notifySessionError", "errorCode": 1102}"#, r#"{"command": "notifyRequestResult", "requestId": 1, "resultCode": 0}"#, "garbage"] {
            assert!(!apply(&mut s, &parse(m)), "{m}");
        }
        assert_eq!(s, before);
    }

    #[test]
    fn media_replacement_drops_absent_fields() {
        let mut s = run(&[MEDIA]);
        assert!(apply(&mut s, &parse(r#"{"command": "notifyMediaChanged", "mediaInfo": {"itemId": "item-1", "mediaId": "42"}}"#)));
        assert_eq!(s.media, Some(Media { item_id: "item-1".into(), media_id: "42".into(), title: None, artists: vec![], album: None, duration_ms: None, image_url: None }));
    }

    #[test]
    fn idle_keeps_media_and_queue() {
        let mut s = run(&[QUEUE, MEDIA, PAUSED]);
        let (queue, media) = (s.queue.clone(), s.media.clone());
        assert!(apply(&mut s, &parse(IDLE)));
        assert_eq!((s.queue, s.media), (queue, media));
    }

    #[test]
    fn session_ended_closes() {
        let mut s = run(&[DEVICE]);
        assert!(apply(&mut s, &Incoming::SessionEnded));
        assert_eq!(s.connection, Connection::Closed(CloseReason::SessionEnded));
        assert!(s.device.is_some());
        assert!(!apply(&mut s, &Incoming::SessionEnded));
    }
}
