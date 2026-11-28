//! The messages that travel between controller and receiver (protocol §7–§10).
//!
//! Most applications never touch this module: [`Session`](crate::Session) builds every
//! [`Command`] and reads every [`Incoming`] message for you. The types that appear in a
//! [`State`](crate::State) ([`PlayerStatus`], [`Media`], [`QueueRef`], [`DeviceStatus`]) are
//! defined here and re-exported from the crate root.
//!
//! Each message is one JSON object in a WebSocket text frame. Use [`Command::to_json`] and
//! [`parse`] directly only if you are building your own transport, a test double, or a tool
//! that inspects traffic.

use crate::Track;
use serde::Serialize;
use serde_json::{Value, json};
use std::{fmt, io};

/// A message from controller to receiver.
///
/// Every variant except `StartSession` carries a `request_id`: the receiver echoes it in its
/// result ([`Incoming::RequestResult`]), which is how a result is matched to its command. Ids
/// must not be reused within a connection.
///
/// `Debug` output replaces the user id and the access token with `<redacted>`.
#[derive(Clone, PartialEq)]
pub enum Command {
    /// Asks to be admitted to the receiver's session. Always the first message.
    StartSession {
        /// The TIDAL account's numeric user id, in decimal.
        user_id: String,
    },
    /// Resumes playback.
    Play {
        /// Echoed in the result.
        request_id: u64,
    },
    /// Pauses playback.
    Pause {
        /// Echoed in the result.
        request_id: u64,
    },
    /// Skips to the next queue item.
    Next {
        /// Echoed in the result.
        request_id: u64,
    },
    /// Goes back to the previous queue item.
    Previous {
        /// Echoed in the result.
        request_id: u64,
    },
    /// Jumps to a position in the current track.
    Seek {
        /// The position, in milliseconds from the start.
        position_ms: u64,
        /// Echoed in the result.
        request_id: u64,
    },
    /// Sets the device volume.
    SetVolume {
        /// The volume, from `0.0` (lowest) to `1.0` (highest).
        level: f64,
        /// Echoed in the result.
        request_id: u64,
    },
    /// Mutes or unmutes the device.
    SetMute {
        /// `true` to mute.
        mute: bool,
        /// Echoed in the result.
        request_id: u64,
    },
    /// Tells the receiver to load a queue from TIDAL's queue service and play one of its items.
    LoadCloudQueue {
        /// The account's access token. The receiver uses it to fetch the queue and the audio.
        access_token: String,
        /// The queue service's base URL, as used to create the queue.
        queue_url: String,
        /// The queue to load.
        queue_id: String,
        /// The queue item to start with.
        item_id: String,
        /// The track that item refers to, with the metadata the receiver shows until it has
        /// fetched its own.
        track: Box<Track>,
        /// Where in that track playback starts, in milliseconds.
        position_ms: u64,
        /// Echoed in the result.
        request_id: u64,
    },
}

impl Command {
    /// Returns the JSON text to send for this command.
    ///
    /// The formatting copies the official clients byte for byte (§7.3): keys sorted, `", "`
    /// between members and `": "` after keys.
    ///
    /// # Examples
    ///
    /// ```
    /// use tidalcon::protocol::Command;
    ///
    /// let json = Command::Seek { position_ms: 30_000, request_id: 7 }.to_json();
    /// assert_eq!(json, r#"{"command": "seek", "position": 30000, "requestId": 7}"#);
    /// ```
    pub fn to_json(&self) -> String {
        let req = |command: &str, request_id: u64| json!({"command": command, "requestId": request_id});
        let v = match *self {
            Command::StartSession { ref user_id } =>
                json!({"appId": "tidal", "appName": "TIDAL", "command": "startSession", "sessionCredential": user_id}),
            Command::Play { request_id } => req("play", request_id),
            Command::Pause { request_id } => req("pause", request_id),
            Command::Next { request_id } => req("next", request_id),
            Command::Previous { request_id } => req("previous", request_id),
            Command::Seek { position_ms, request_id } => json!({"command": "seek", "position": position_ms, "requestId": request_id}),
            Command::SetVolume { level, request_id } => json!({"command": "setVolume", "level": level, "requestId": request_id}),
            Command::SetMute { mute, request_id } => json!({"command": "setMute", "mute": mute, "requestId": request_id}),
            Command::LoadCloudQueue { ref access_token, ref queue_url, ref queue_id, ref item_id, ref track, position_ms, request_id } => {
                let bearer = format!("Bearer {access_token}");
                json!({"autoplay": true, "command": "loadCloudQueue",
                    "contentServerInfo": {"authInfo": {"headerAuth": bearer, "oauthServerInfo": {
                        "authInfo": {"oauthParameters": {"accessToken": access_token, "refreshToken": "NO TOKEN"}},
                        "formParameters": {"grant_type": "switch_client", "scope": "r_usr"}, "serverUrl": "https://auth.tidal.com/v1/oauth2/token/"}},
                        // ponytail: fixed quality and a one-track queue; add parameters when a consumer needs them.
                        "queryParameters": {"audioquality": "HI_RES_LOSSLESS"}, "serverUrl": "https://api.tidal.com/v1"},
                    "currentMediaInfo": {"itemId": item_id, "mediaId": track.id, "mediaType": 0, "metadata": {"albumTitle": track.album,
                        "artists": track.artists, "duration": u64::try_from(track.duration.as_millis()).unwrap_or(u64::MAX), "title": track.title}},
                    "position": position_ms,
                    "queueInfo": {"maxAfterSize": 10, "maxBeforeSize": 10, "queueId": queue_id, "repeatMode": "off", "shuffled": false},
                    "queueServerInfo": {"authInfo": {"headerAuth": bearer}, "serverUrl": queue_url},
                    "requestId": request_id})
            }
        };
        let mut out = Vec::new();
        v.serialize(&mut serde_json::Serializer::with_formatter(&mut out, Json11)).expect("Value serializes to a Vec");
        String::from_utf8(out).expect("serde_json emits UTF-8")
    }
}

struct Json11;
impl serde_json::ser::Formatter for Json11 {
    fn begin_array_value<W: ?Sized + io::Write>(&mut self, w: &mut W, first: bool) -> io::Result<()> { if first { Ok(()) } else { w.write_all(b", ") } }
    fn begin_object_key<W: ?Sized + io::Write>(&mut self, w: &mut W, first: bool) -> io::Result<()> { if first { Ok(()) } else { w.write_all(b", ") } }
    fn begin_object_value<W: ?Sized + io::Write>(&mut self, w: &mut W) -> io::Result<()> { w.write_all(b": ") }
}

impl fmt::Debug for Command {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut req = |name: &str, id: &u64| f.debug_struct(name).field("request_id", id).finish();
        match self {
            Command::StartSession { .. } => f.debug_struct("StartSession").field("user_id", &"<redacted>").finish(),
            Command::Play { request_id } => req("Play", request_id),
            Command::Pause { request_id } => req("Pause", request_id),
            Command::Next { request_id } => req("Next", request_id),
            Command::Previous { request_id } => req("Previous", request_id),
            Command::Seek { position_ms, request_id } => f.debug_struct("Seek").field("position_ms", position_ms).field("request_id", request_id).finish(),
            Command::SetVolume { level, request_id } => f.debug_struct("SetVolume").field("level", level).field("request_id", request_id).finish(),
            Command::SetMute { mute, request_id } => f.debug_struct("SetMute").field("mute", mute).field("request_id", request_id).finish(),
            Command::LoadCloudQueue { queue_url, queue_id, item_id, track, request_id, .. } => f.debug_struct("LoadCloudQueue").field("access_token", &"<redacted>")
                .field("queue_url", queue_url).field("queue_id", queue_id).field("item_id", item_id).field("track", track).field("request_id", request_id).finish(),
        }
    }
}

/// What the receiver's player is doing.
#[derive(Debug, Clone, PartialEq)]
pub enum PlayerState {
    /// Nothing is playing or loaded for playback.
    Idle,
    /// Loading audio; playback is about to start or resume.
    Buffering,
    /// Playing.
    Playing,
    /// Paused.
    Paused,
    /// A state name this crate does not know, exactly as the receiver sent it.
    Unknown(String),
}

/// The receiver's play state and position, as last reported.
///
/// Receivers were observed to report roughly twice a second while playing, with no guarantee,
/// and not periodically otherwise (only at transitions, and when a controller joins). `progress_ms` does not advance between reports; to draw a
/// moving progress bar, extrapolate from the last report yourself and treat the result as
/// approximate. Right after a track change, position and length can briefly still describe the
/// previous track.
#[derive(Debug, Clone, PartialEq)]
pub struct PlayerStatus {
    /// The play state.
    pub state: PlayerState,
    /// The position in the current track, in milliseconds.
    pub progress_ms: u64,
    /// The length of the current track, in milliseconds. `0` when nothing is loaded.
    pub duration_ms: u64,
}

/// The track the receiver has loaded.
///
/// The two ids are always present. The metadata is whatever the receiver chose to include:
/// treat every other field as optional, and as untrusted text.
#[derive(Debug, Clone, PartialEq)]
pub struct Media {
    /// The id of this entry in the receiver's queue. It changes when the same track is queued
    /// again.
    pub item_id: String,
    /// TIDAL's id for the track itself.
    pub media_id: String,
    /// The track title.
    pub title: Option<String>,
    /// The artist names. Empty if the receiver sent none.
    pub artists: Vec<String>,
    /// The album title.
    pub album: Option<String>,
    /// The track length, in milliseconds.
    pub duration_ms: Option<u64>,
    /// A cover image URL: the highest resolution the receiver offered.
    pub image_url: Option<String>,
}

/// The queue the receiver is playing from.
///
/// The queue's contents live at TIDAL's queue service; the receiver reports only this summary.
///
/// It is updated when the receiver announces a new queue. Later shuffle or repeat changes made
/// by another controller arrive in a different message that this crate does not read, so
/// `repeat_mode` and `shuffled` can be out of date.
#[derive(Debug, Clone, PartialEq)]
pub struct QueueRef {
    /// The queue's id at TIDAL's queue service. A new id means a controller loaded something
    /// new.
    pub queue_id: String,
    /// The repeat mode, exactly as the receiver spells it (`OFF` was observed).
    pub repeat_mode: String,
    /// Whether the queue is shuffled.
    pub shuffled: bool,
}

/// The receiver's volume, as last reported.
///
/// The values are passed on as the receiver sent them, without range checks. What a level or
/// the mute flag does to the audible output is up to the device and has not been measured.
#[derive(Debug, Clone, PartialEq)]
pub struct DeviceStatus {
    /// The volume, normally from `0.0` (lowest) to `1.0` (highest).
    pub level: f64,
    /// Whether the device reports itself muted.
    pub mute: bool,
}

/// A message from receiver to controller, as understood by [`parse`].
///
/// `Debug` output replaces the session id with `<redacted>`.
#[derive(Clone, PartialEq)]
pub enum Incoming {
    /// The answer to [`Command::StartSession`]: the controller is admitted.
    SessionStarted {
        /// `true` if the controller joined a session that already existed. `false` is believed
        /// to mean that there was none and the receiver created one (§8.2).
        joined: bool,
        /// The receiver's id for the session.
        session_id: String,
    },
    /// The session has ended for every controller.
    SessionEnded,
    /// The receiver reports a session-level error, for example a refused admission.
    SessionError {
        /// The receiver's error code, if it sent one.
        code: Option<i64>,
    },
    /// The result of one command, sent only to the controller that issued it.
    RequestResult {
        /// The `request_id` of the command this answers.
        request_id: u64,
        /// `0` for success; anything else is a refusal (§14.1 lists the known codes).
        result_code: i64,
    },
    /// New play state or position.
    PlayerStatus(PlayerStatus),
    /// A new current track.
    Media(Media),
    /// A new or changed queue.
    Queue(QueueRef),
    /// New volume or mute state.
    Device(DeviceStatus),
    /// Anything else: an unknown command, a known one missing a required field, or text that is
    /// not a JSON object. Receivers are free to send messages this crate has never seen.
    Unknown,
}

impl fmt::Debug for Incoming {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Incoming::SessionStarted { joined, .. } => f.debug_struct("SessionStarted").field("joined", joined).field("session_id", &"<redacted>").finish(),
            Incoming::SessionEnded => f.write_str("SessionEnded"),
            Incoming::SessionError { code } => f.debug_struct("SessionError").field("code", code).finish(),
            Incoming::RequestResult { request_id, result_code } => f.debug_struct("RequestResult").field("request_id", request_id).field("result_code", result_code).finish(),
            Incoming::PlayerStatus(p) => f.debug_tuple("PlayerStatus").field(p).finish(),
            Incoming::Media(m) => f.debug_tuple("Media").field(m).finish(),
            Incoming::Queue(q) => f.debug_tuple("Queue").field(q).finish(),
            Incoming::Device(d) => f.debug_tuple("Device").field(d).finish(),
            Incoming::Unknown => f.write_str("Unknown"),
        }
    }
}

/// Parses one text frame from a receiver.
///
/// Never fails and never panics: whatever is not recognized becomes [`Incoming::Unknown`].
/// Unknown fields inside a recognized message are ignored.
///
/// # Examples
///
/// ```
/// use tidalcon::protocol::{Incoming, parse};
///
/// let result = parse(r#"{"command": "notifyRequestResult", "requestId": 7, "resultCode": 0}"#);
/// assert_eq!(result, Incoming::RequestResult { request_id: 7, result_code: 0 });
/// assert_eq!(parse("not json"), Incoming::Unknown);
/// ```
pub fn parse(text: &str) -> Incoming {
    serde_json::from_str::<Value>(text).ok().and_then(|v| incoming(&v)).unwrap_or(Incoming::Unknown)
}

fn incoming(v: &Value) -> Option<Incoming> {
    let s = |v: &Value| v.as_str().map(str::to_owned);
    Some(match v.get("command")?.as_str()? {
        "notifySessionStarted" => Incoming::SessionStarted { joined: v.get("joined")?.as_bool()?, session_id: s(v.get("sessionId")?)? },
        "notifySessionEnded" => Incoming::SessionEnded,
        "notifySessionError" => Incoming::SessionError { code: v.get("errorCode").and_then(Value::as_i64) },
        "notifyRequestResult" => Incoming::RequestResult { request_id: v.get("requestId")?.as_u64()?, result_code: v.get("resultCode")?.as_i64()? },
        "notifyPlayerStatusChanged" => {
            let state = match v.get("playerState")?.as_str()? {
                "IDLE" => PlayerState::Idle, "BUFFERING" => PlayerState::Buffering,
                "PLAYING" => PlayerState::Playing, "PAUSED" => PlayerState::Paused,
                other => PlayerState::Unknown(other.to_owned()),
            };
            Incoming::PlayerStatus(PlayerStatus { state, progress_ms: v.get("progress")?.as_u64()?, duration_ms: v.get("duration")?.as_u64()? })
        }
        "notifyMediaChanged" => {
            let mi = v.get("mediaInfo")?;
            let md = mi.get("metadata").unwrap_or(&Value::Null);
            let images = md.get("images").unwrap_or(&Value::Null);
            Incoming::Media(Media {
                item_id: s(mi.get("itemId")?)?, media_id: s(mi.get("mediaId")?)?,
                title: md.get("title").and_then(s), album: md.get("albumTitle").and_then(s),
                artists: md.get("artists").and_then(Value::as_array).map(|a| a.iter().filter_map(s).collect()).unwrap_or_default(),
                duration_ms: md.get("duration").and_then(Value::as_u64),
                image_url: ["high", "medium", "low"].iter().find_map(|k| images.get(k)?.get("url").and_then(s)),
            })
        }
        "notifyQueueChanged" => {
            let q = v.get("queueInfo")?;
            Incoming::Queue(QueueRef { queue_id: s(q.get("queueId")?)?, repeat_mode: s(q.get("repeatMode")?)?, shuffled: q.get("shuffled")?.as_bool()? })
        }
        "notifyDeviceStatusChanged" => {
            let vol = v.get("volume")?;
            Incoming::Device(DeviceStatus { level: vol.get("level")?.as_f64()?, mute: vol.get("mute")?.as_bool()? })
        }
        _ => return None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{Value, json};

    fn val(c: &Command) -> Value { serde_json::from_str(&c.to_json()).unwrap() }

    #[test]
    fn commands_serialize_to_documented_shapes() {
        let start = val(&Command::StartSession { user_id: "12345".into() });
        assert_eq!(start, json!({"appId": "tidal", "appName": "TIDAL", "command": "startSession", "sessionCredential": "12345"}));
        assert_eq!(start.as_object().unwrap().len(), 4);
        assert_eq!(val(&Command::Play { request_id: 2 }), json!({"command": "play", "requestId": 2}));
        assert_eq!(val(&Command::Pause { request_id: 1 }), json!({"command": "pause", "requestId": 1}));
        assert_eq!(val(&Command::Next { request_id: 3 }), json!({"command": "next", "requestId": 3}));
        assert_eq!(val(&Command::Previous { request_id: 4 }), json!({"command": "previous", "requestId": 4}));
        assert_eq!(val(&Command::Seek { position_ms: 144309, request_id: 5 }), json!({"command": "seek", "position": 144309, "requestId": 5}));
        assert_eq!(val(&Command::SetVolume { level: 0.14, request_id: 6 }), json!({"command": "setVolume", "level": 0.14, "requestId": 6}));
        assert_eq!(val(&Command::SetMute { mute: true, request_id: 7 }), json!({"command": "setMute", "mute": true, "requestId": 7}));
    }

    #[test]
    fn commands_use_json11_style() {
        assert_eq!(Command::Pause { request_id: 8 }.to_json(), r#"{"command": "pause", "requestId": 8}"#);
        assert_eq!(Command::StartSession { user_id: "12345".into() }.to_json(),
            r#"{"appId": "tidal", "appName": "TIDAL", "command": "startSession", "sessionCredential": "12345"}"#);
    }

    #[test]
    fn json11_separates_array_items_too() {
        let mut out = Vec::new();
        json!({"a": [1, 2, 3]}).serialize(&mut serde_json::Serializer::with_formatter(&mut out, Json11)).unwrap();
        assert_eq!(String::from_utf8(out).unwrap(), r#"{"a": [1, 2, 3]}"#);
    }

    #[test]
    fn debug_shows_each_variant() {
        let commands = [(Command::Play { request_id: 1 }, "Play { request_id: 1 }"), (Command::Pause { request_id: 2 }, "Pause { request_id: 2 }"),
            (Command::Next { request_id: 3 }, "Next { request_id: 3 }"), (Command::Previous { request_id: 4 }, "Previous { request_id: 4 }"),
            (Command::Seek { position_ms: 9, request_id: 5 }, "Seek { position_ms: 9, request_id: 5 }"),
            (Command::SetVolume { level: 0.5, request_id: 6 }, "SetVolume { level: 0.5, request_id: 6 }"),
            (Command::SetMute { mute: true, request_id: 7 }, "SetMute { mute: true, request_id: 7 }")];
        for (c, want) in commands { assert_eq!(format!("{c:?}"), want); }
        let player = PlayerStatus { state: PlayerState::Paused, progress_ms: 1, duration_ms: 2 };
        let media = Media { item_id: "i".into(), media_id: "m".into(), title: None, artists: vec![], album: None, duration_ms: None, image_url: None };
        let queue = QueueRef { queue_id: "q".into(), repeat_mode: "OFF".into(), shuffled: false };
        let incoming = [(Incoming::SessionError { code: Some(1102) }, "SessionError { code: Some(1102) }".to_owned()),
            (Incoming::PlayerStatus(player.clone()), format!("PlayerStatus({player:?})")), (Incoming::Media(media.clone()), format!("Media({media:?})")),
            (Incoming::Queue(queue.clone()), format!("Queue({queue:?})")), (Incoming::Unknown, "Unknown".to_owned())];
        for (m, want) in incoming { assert_eq!(format!("{m:?}"), want); }
    }

    #[test]
    fn start_session_debug_redacts_user_id() {
        let s = format!("{:?}", Command::StartSession { user_id: "12345".into() });
        assert!(!s.contains("12345"), "{s}");
        assert!(s.contains("<redacted>"), "{s}");
        assert!(format!("{:?}", Command::Seek { position_ms: 9, request_id: 1 }).contains("Seek"));
    }

    fn load() -> Command {
        let track = crate::Track { id: "42".into(), title: "Title".into(), artists: vec!["A".into(), "B".into()], album: "Album".into(), duration: std::time::Duration::from_millis(366000) };
        Command::LoadCloudQueue { access_token: format!("fake-token-{}", 4711), queue_url: "https://q.example/v1/queues".into(),
            queue_id: "q-1".into(), item_id: "item-9".into(), track: Box::new(track), position_ms: 0, request_id: 3 }
    }

    #[test]
    fn load_cloud_queue_serializes_to_the_android_shape() {
        let auth = json!({"headerAuth": "Bearer fake-token-4711"});
        assert_eq!(val(&load()), json!({"autoplay": true, "command": "loadCloudQueue",
            "contentServerInfo": {"authInfo": {"headerAuth": "Bearer fake-token-4711", "oauthServerInfo": {
                "authInfo": {"oauthParameters": {"accessToken": "fake-token-4711", "refreshToken": "NO TOKEN"}},
                "formParameters": {"grant_type": "switch_client", "scope": "r_usr"}, "serverUrl": "https://auth.tidal.com/v1/oauth2/token/"}},
                "queryParameters": {"audioquality": "HI_RES_LOSSLESS"}, "serverUrl": "https://api.tidal.com/v1"},
            "currentMediaInfo": {"itemId": "item-9", "mediaId": "42", "mediaType": 0,
                "metadata": {"albumTitle": "Album", "artists": ["A", "B"], "duration": 366000, "title": "Title"}},
            "position": 0,
            "queueInfo": {"maxAfterSize": 10, "maxBeforeSize": 10, "queueId": "q-1", "repeatMode": "off", "shuffled": false},
            "queueServerInfo": {"authInfo": auth, "serverUrl": "https://q.example/v1/queues"},
            "requestId": 3}));
    }

    #[test]
    fn load_cloud_queue_debug_redacts_token() {
        for s in [format!("{:?}", load()), format!("{:#?}", load())] {
            assert!(!s.contains("fake-token-4711") && s.contains("<redacted>") && s.contains("LoadCloudQueue") && s.contains("q-1"), "{s}");
        }
    }

    #[test]
    fn parses_session_started() {
        assert_eq!(parse(r#"{"command": "notifySessionStarted", "joined": true, "sessionId": "777"}"#),
            Incoming::SessionStarted { joined: true, session_id: "777".into() });
        assert_eq!(parse(r#"{"command": "notifySessionStarted", "joined": false}"#), Incoming::Unknown);
    }

    #[test]
    fn session_started_debug_redacts_session_id() {
        let m = Incoming::SessionStarted { joined: true, session_id: "fake-sid-90817".into() };
        for s in [format!("{m:?}"), format!("{m:#?}")] {
            assert!(!s.contains("fake-sid-90817"), "{s}");
            assert!(s.contains("<redacted>") && s.contains("joined"), "{s}");
        }
        assert_eq!(format!("{:?}", Incoming::SessionEnded), "SessionEnded");
        assert_eq!(format!("{:?}", Incoming::RequestResult { request_id: 1, result_code: 0 }), "RequestResult { request_id: 1, result_code: 0 }");
        assert_eq!(format!("{:?}", Incoming::Device(DeviceStatus { level: 0.5, mute: false })), "Device(DeviceStatus { level: 0.5, mute: false })");
    }

    #[test]
    fn parses_session_ended_and_error() {
        assert_eq!(parse(r#"{"command": "notifySessionEnded", "sessionId": "777", "suspended": false}"#), Incoming::SessionEnded);
        assert_eq!(parse(r#"{"command": "notifySessionError", "errorCode": 1102, "requestedCommand": "resumeSession"}"#),
            Incoming::SessionError { code: Some(1102) });
        assert_eq!(parse(r#"{"command": "notifySessionError"}"#), Incoming::SessionError { code: None });
    }

    #[test]
    fn parses_player_status() {
        let p = |s: &str, state| parse(&format!(r#"{{"command": "notifyPlayerStatusChanged", "duration": 366000, "playerState": "{s}", "progress": 209398}}"#))
            == Incoming::PlayerStatus(PlayerStatus { state, progress_ms: 209398, duration_ms: 366000 });
        assert!(p("PLAYING", PlayerState::Playing));
        assert!(p("PAUSED", PlayerState::Paused));
        assert!(p("IDLE", PlayerState::Idle));
        assert!(p("BUFFERING", PlayerState::Buffering));
        assert!(p("X", PlayerState::Unknown("X".into())));
        assert_eq!(parse(r#"{"command": "notifyPlayerStatusChanged", "playerState": "PAUSED", "progress": 1}"#), Incoming::Unknown);
    }

    #[test]
    fn parses_queue_device_and_result() {
        assert_eq!(parse(r#"{"command": "notifyQueueChanged", "queueInfo": {"maxAfterSize": 10, "maxBeforeSize": 10, "queueId": "q-1", "repeatMode": "OFF", "shuffled": false}}"#),
            Incoming::Queue(QueueRef { queue_id: "q-1".into(), repeat_mode: "OFF".into(), shuffled: false }));
        assert_eq!(parse(r#"{"command": "notifyDeviceStatusChanged", "volume": {"level": 0.14, "mute": false}}"#),
            Incoming::Device(DeviceStatus { level: 0.14, mute: false }));
        assert_eq!(parse(r#"{"command": "notifyRequestResult", "requestId": 1, "resultCode": 0}"#),
            Incoming::RequestResult { request_id: 1, result_code: 0 });
        assert_eq!(parse(r#"{"command": "notifyRequestResult", "requestId": 1, "resultCode": 1003}"#),
            Incoming::RequestResult { request_id: 1, result_code: 1003 });
        assert_eq!(parse(r#"{"command": "notifyDeviceStatusChanged", "volume": {"mute": false}}"#), Incoming::Unknown);
        assert_eq!(parse(r#"{"command": "notifyQueueChanged"}"#), Incoming::Unknown);
    }

    const MEDIA: &str = r#"{"command": "notifyMediaChanged", "mediaInfo": {
        "customData": "{\"audioMode\": \"STEREO\"}", "itemId": "item-1", "mediaId": "42", "mediaType": 0,
        "metadata": {"albumTitle": "Album", "artists": ["A", "B"], "duration": 366000,
            "images": {"high": {"height": 1280, "url": "https://x/1280x1280.jpg", "width": 1280},
                "low": {"height": 320, "url": "https://x/320x320.jpg", "width": 320},
                "medium": {"height": 640, "url": "https://x/640x640.jpg", "width": 640}},
            "title": "Title"},
        "properties": {"active": "false"}}}"#;

    #[test]
    fn parses_media() {
        assert_eq!(parse(MEDIA), Incoming::Media(Media { item_id: "item-1".into(), media_id: "42".into(), title: Some("Title".into()),
            artists: vec!["A".into(), "B".into()], album: Some("Album".into()), duration_ms: Some(366000), image_url: Some("https://x/1280x1280.jpg".into()) }));
    }

    #[test]
    fn media_optional_parts_and_image_fallback() {
        let m = |images: Value| {
            let v = json!({"command": "notifyMediaChanged", "mediaInfo": {"itemId": "i", "mediaId": "1", "metadata": {"images": images}}});
            match parse(&v.to_string()) { Incoming::Media(m) => m, o => panic!("{o:?}") }
        };
        let bare = m(json!({}));
        assert_eq!(bare, Media { item_id: "i".into(), media_id: "1".into(), title: None, artists: vec![], album: None, duration_ms: None, image_url: None });
        assert_eq!(m(json!({"low": {"url": "L"}, "medium": {"url": "M"}})).image_url.as_deref(), Some("M"));
        assert_eq!(m(json!({"low": {"url": "L"}})).image_url.as_deref(), Some("L"));
        assert_eq!(m(json!({"high": {"url": "H"}, "low": {"url": "L"}})).image_url.as_deref(), Some("H"));
        assert!(matches!(parse(r#"{"command": "notifyMediaChanged", "mediaInfo": {"itemId": "i", "mediaId": "1"}}"#), Incoming::Media(_)));
        assert_eq!(parse(r#"{"command": "notifyMediaChanged", "mediaInfo": {"mediaId": "1"}}"#), Incoming::Unknown);
    }

    #[test]
    fn unknown_inputs() {
        for s in ["", "garbage", "[1, 2]", "null", "{}", r#"{"command": 5}"#, r#"{"command": "notifySomethingNew"}"#,
            r#"{"command": "notifyQueueItemsChanged", "queueInfo": {"queueId": "q", "repeatMode": "OFF", "shuffled": false}, "reason": "REFRESH_REQUESTED"}"#] {
            assert_eq!(parse(s), Incoming::Unknown, "{s}");
        }
    }

    const HANDLED: [&str; 8] = ["notifySessionStarted", "notifySessionEnded", "notifySessionError", "notifyRequestResult",
        "notifyPlayerStatusChanged", "notifyMediaChanged", "notifyQueueChanged", "notifyDeviceStatusChanged"];

    /// Every `{"message": {...}}` excerpt in an observed fixture file, at any depth.
    fn messages(v: &Value, out: &mut Vec<Value>) {
        match v {
            Value::Object(o) => {
                if let Some(m) = o.get("message").filter(|m| m.get("command").is_some_and(Value::is_string)) { out.push(m.clone()); }
                o.values().for_each(|c| messages(c, out));
            }
            Value::Array(a) => a.iter().for_each(|c| messages(c, out)),
            _ => {}
        }
    }

    #[test]
    fn observed_fixtures_parse() {
        let mut all = vec![];
        for f in [include_str!("../../../fixtures/observed/wiim-official-messages.json"), include_str!("../../../fixtures/observed/wiim-lifecycle-messages.json")] {
            messages(&serde_json::from_str(f).unwrap(), &mut all);
        }
        assert_eq!(all.len(), 59);
        let handled: Vec<_> = all.iter().filter(|m| HANDLED.contains(&m["command"].as_str().unwrap())).collect();
        for m in &all { parse(&m.to_string()); }
        // No handled fixture message lost a required field to sanitization.
        assert_eq!(handled.len(), 33);
        assert_eq!(handled.iter().filter(|m| parse(&m.to_string()) != Incoming::Unknown).count(), 33);
    }
}
