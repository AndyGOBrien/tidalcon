# tidalcon user guide

This guide explains how to use the `tidalcon` library to control a TIDAL Connect receiver from
your own Rust program. It assumes you know Rust and async basics, and nothing about TIDAL
Connect.

For the API item by item, build the reference with `cargo doc --all-features --open`. For how
the protocol works on the wire, see [tidal-connect-protocol.md](tidal-connect-protocol.md).

**Contents**

1. [How TIDAL Connect works](#1-how-tidal-connect-works)
2. [Before you start](#2-before-you-start)
3. [A complete program](#3-a-complete-program)
4. [Finding receivers](#4-finding-receivers)
5. [Trusting a receiver](#5-trusting-a-receiver)
6. [Attaching](#6-attaching)
7. [Reading state](#7-reading-state)
8. [Controlling playback](#8-controlling-playback)
9. [Starting a track](#9-starting-a-track)
10. [Leaving, and losing the connection](#10-leaving-and-losing-the-connection)
11. [Sharing a receiver with the official apps](#11-sharing-a-receiver-with-the-official-apps)
12. [Error reference](#12-error-reference)
13. [Testing with the simulator](#13-testing-with-the-simulator)
14. [Security, privacy and logging](#14-security-privacy-and-logging)
15. [What is verified and what is not](#15-what-is-verified-and-what-is-not)
16. [Troubleshooting](#16-troubleshooting)

## 1. How TIDAL Connect works

Three parties are involved:

```text
  your program                    receiver                      TIDAL
  (controller)                 (streamer, AVR)                 (cloud)
       |                             |                            |
       |-- commands (local network) ->|                            |
       |<- state reports -------------|                            |
       |                             |-- fetches queue and audio ->|
       |-- creates a queue (play_track, play_tracks, prepare_tracks) >|
```

- A **receiver** is a device that plays TIDAL by itself: a network streamer, a speaker, an AV
  receiver. It downloads the audio directly from TIDAL.
- A **controller** tells a receiver what to do. The TIDAL apps are controllers. This library
  makes your program one.
- A **session** is the receiver's current playback context: its queue, current track, position
  and volume. Several controllers can be attached to one session at once. They all see the same
  state, and any of them can control it.

Audio never passes through the controller. If your program exits, the music keeps playing.

Everything between controller and receiver happens on the local network, over an encrypted
WebSocket. The only time this library contacts TIDAL is when you ask it to create a queue:
`play_track`, `play_tracks` and `prepare_tracks` ([section 9](#9-starting-a-track)).

## 2. Before you start

You need:

- **A Tokio runtime.** The library is async and spawns one background task per session.
- **A receiver on the same local network** as the machine running your program.
- **The TIDAL account's numeric user id.** This is the only credential sent to join a session.
  Any TIDAL login returns it next to its tokens; this library does not log in for you.
- **Only for starting a track:** a TIDAL access token and the account's country code. The
  token is handed to the receiver ([section 9](#9-starting-a-track)).
- **To call the library inside a Tokio runtime** with its I/O and time drivers enabled (the
  default with `#[tokio::main]`). Outside one, the async functions panic.

Add the dependency. The crate is not on crates.io yet, so use a path or git dependency:

```toml
[dependencies]
tidalcon = { path = "../tidalcon/crates/tidalcon" }
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
```

See [the README](../README.md#crate-features) for the crate's feature flags.

## 3. A complete program

This program finds the first receiver, attaches, prints what is playing, pauses, and leaves.

```rust,no_run
use std::time::Duration;
use tidalcon::{Outcome, Session, discover, enroll};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), tidalcon::Error> {
    // 1. Find receivers on the local network.
    let receivers = discover(Duration::from_secs(3)).await?;
    let Some(receiver) = receivers.first() else {
        println!("no receivers found");
        return Ok(());
    };
    // Names come from the network: print them escaped ({:?}), never raw.
    println!("using {:?} ({:?})", receiver.name, receiver.model);

    // 2. Read the receiver's certificate fingerprint. A real program does this once,
    //    stores the pin, and reuses it (section 5).
    let pin = enroll(receiver.addr).await?;

    // 3. Attach with the TIDAL account's numeric user id.
    let session = Session::attach(receiver.addr, pin, "123456789").await?;

    // 4. The receiver reports its state right after admission. Wait for it, briefly.
    let mut state = session.state();
    let _ = tokio::time::timeout(Duration::from_secs(3), state.wait_for(|s| s.player.is_some())).await;
    if let Some(media) = &state.borrow().media {
        println!("now playing: {:?} by {:?}", media.title, media.artists);
    }

    // 5. Send a command and look at how far it was confirmed.
    match session.pause().await? {
        Outcome::Confirmed => println!("paused"),
        other => println!("pause was not confirmed: {other:?}"),
    }

    // 6. Leave. Playback is not affected.
    session.detach().await;
    Ok(())
}
```

The rest of this guide takes each step in turn.

## 4. Finding receivers

`discover` browses the local network (mDNS) for the given time and returns what answered.

```rust
use std::time::Duration;

async fn list() -> Result<(), tidalcon::Error> {
    for r in tidalcon::discover(Duration::from_secs(3)).await? {
        println!("{:?}  {:?} ({:?})  {}", r.id, r.name, r.model, r.addr);
    }
    Ok(())
}
```

Things to know:

- It always waits the full timeout. There is no way to know that every receiver has answered.
- Finding nothing is an empty list, not an error.
- The list is sorted by id and has one entry per device, even if the device was seen on
  several network interfaces.
- `Receiver::id` is the stable identity. Names and addresses can change; store things by id.
- `id`, `name` and `model` are text from the network. Escape them before printing to a
  terminal, as the `{:?}` above does.

If you already know the address (`ip:port`), you do not need discovery at all: `enroll` and
`Session::attach` take a `SocketAddr`.

If your application already runs an mDNS browser, do not start a second one. Convert each
resolved `_tidalconnect._tcp.local.` service into a `tidalcon::Record` and call
`tidalcon::select`, which applies the same rules without doing any I/O.

## 5. Trusting a receiver

A receiver's TLS certificate names no host, so the usual "does the certificate match the host
name" check is impossible. The library uses **certificate pinning** instead:

1. `enroll(addr)` connects once and returns a `Pin`: the SHA-256 of the certificate the device
   presented. Nothing else is exchanged, and no session is started.
2. You store the pin.
3. Every `Session::attach` with that pin checks the certificate during the TLS handshake. If it
   differs, the attach fails with `Error::PinMismatch` **before the user id or any other
   message is sent**.

The pin identifies a certificate and its private key. Whether every unit has its own
certificate is not known.

A `Pin` prints as 64 hex digits and parses back from them, so it can be stored in any text
format. It is not a secret.

```rust
use std::collections::BTreeMap;
use tidalcon::{Error, Pin, Receiver, enroll};

/// Returns the stored pin for `receiver`, enrolling it first if it is new.
async fn pin_for(receiver: &Receiver, store: &mut BTreeMap<String, String>) -> Result<Pin, Error> {
    if let Some(hex) = store.get(&receiver.id) {
        return hex.parse();
    }
    // First contact: ask the user before trusting a new device.
    let pin = enroll(receiver.addr).await?;
    store.insert(receiver.id.clone(), pin.to_string());
    Ok(pin)
}
```

Enrollment is *trust on first use*: `enroll` accepts whatever certificate the device at that
address presents. So:

- Enroll on a network you trust, as a deliberate user action ("add this device").
- Never re-enroll automatically after `Error::PinMismatch`. A mismatch means the device was
  replaced or factory-reset, or something else is answering at its address. Tell the user and
  let them decide.

## 6. Attaching

```rust
use tidalcon::{Error, Pin, Session};
use std::net::SocketAddr;

async fn connect(addr: SocketAddr, pin: Pin, user_id: &str) -> Result<Session, Error> {
    let session = Session::attach(addr, pin, user_id).await?;
    println!("joined an existing session: {}", session.joined());
    Ok(session)
}
```

`attach` opens the connection, verifies the pin, asks the receiver to admit the controller, and
returns when it does. It does not change anything on the receiver.

- `joined()` is `true` when the receiver already had a session. `false` is believed to mean it
  had none and created an empty one. Both are usable.
- `attach` does not wait for the receiver's full state. Some parts of `state()` may already be
  filled in when it returns, and others may follow within milliseconds. Parts the receiver
  never reports stay `None`.
  [Section 7](#7-reading-state) shows how to wait for the parts you need.
- Connecting is bounded by 10 seconds and admission by 15 seconds. `Session::attach_with` takes
  an `Options` value to change the admission, command, start and keepalive timings. The default
  ping interval (5 s) is the one the official Android app uses; the 15 second timeouts and the
  30 second start limit are this library's own choices.
- A receiver in standby can accept the connection as fast as one that is awake, and attaching does
  not wake it. The first track does: see
  [Starting a receiver that is in standby](#starting-a-receiver-that-is-in-standby).

A `Session` is `Send + Sync`, and its commands and `state()` take `&self`. Put it in an `Arc` to
use it from several tasks; commands may be awaited concurrently. Only `detach` needs ownership
of the session; `close()` does the same through `&self`, while other tasks still hold it.

## 7. Reading state

`session.state()` returns a `tokio::sync::watch::Receiver<State>`. A `State` has five parts:

| Field | Type | What it holds |
| --- | --- | --- |
| `player` | `Option<PlayerStatus>` | play state (`Idle`, `Buffering`, `Playing`, `Paused`), position and track length in milliseconds |
| `media` | `Option<Media>` | the current track: ids, title, artists, album, length, cover URL |
| `queue` | `Option<QueueRef>` | the queue's id, repeat mode and shuffle flag |
| `device` | `Option<DeviceStatus>` | volume (`0.0` to `1.0`) and mute |
| `connection` | `Connection` | `Attached`, or `Closed(reason)` |

The state is a **mirror**: it changes only when the receiver reports something, never because
you sent a command. Each part is `None` until first reported, and a receiver with nothing
loaded may never report `media` or `queue`.

### Reading it once

```rust
use tidalcon::Session;

fn volume_percent(session: &Session) -> Option<u8> {
    let state = session.state();
    let level = state.borrow().device.as_ref()?.level;
    Some((level * 100.0).round() as u8)
}
```

Do not hold the value returned by `borrow()` across an `.await`; clone what you need.

### Waiting for a condition

```rust
use std::time::Duration;
use tidalcon::{PlayerState, Session};

/// Waits up to five seconds for the receiver to report that it is playing.
async fn wait_until_playing(session: &Session) -> bool {
    let mut state = session.state();
    let playing = state.wait_for(|s| s.player.as_ref().is_some_and(|p| p.state == PlayerState::Playing));
    matches!(tokio::time::timeout(Duration::from_secs(5), playing).await, Ok(Ok(_)))
}
```

Always put a timeout around `wait_for`: the condition may never come true.

### Following changes

```rust
use tidalcon::Session;

async fn follow(session: &Session) {
    let mut state = session.state();
    while state.changed().await.is_ok() {
        let now = state.borrow_and_update().clone();
        println!("{:?} {:?}", now.player.map(|p| p.state), now.media.and_then(|m| m.title));
    }
    // `changed` fails once the session has closed. The last state says why.
    println!("closed: {:?}", state.borrow().connection);
}
```

A watch channel holds only the latest value. A slow reader skips intermediate states instead of
queueing them, which is what a user interface wants.

### The position is not a clock

While playing, the receiver reports its position roughly every 500 ms, with no guarantee.
While paused it sends no periodic updates. `PlayerStatus::progress_ms` is therefore the *last
reported* position. For a smooth progress bar, remember when each report arrived and
extrapolate:

```rust
use std::time::Instant;
use tidalcon::{PlayerState, PlayerStatus};

/// Estimates the current position in milliseconds from the last report.
fn position_now(status: &PlayerStatus, reported_at: Instant) -> u64 {
    let elapsed = match status.state {
        PlayerState::Playing => reported_at.elapsed().as_millis() as u64,
        _ => 0,
    };
    let position = status.progress_ms + elapsed;
    if status.duration_ms > 0 { position.min(status.duration_ms) } else { position }
}
```

Treat the result as an estimate. Right after a track change, the reported position and length
can briefly still belong to the previous track.

### Other rules of the mirror

- A report replaces its whole part. You never see half-updated media.
- An `Idle` player does not clear `media` or `queue`; they keep their last values.
- When the queue id changes, `media` is cleared until the receiver reports the new track.
- After the connection closes, the other parts keep their last values and stop changing.

## 8. Controlling playback

| Method | Does | Best outcome |
| --- | --- | --- |
| `play()` | resumes what is loaded | `Confirmed` |
| `pause()` | pauses | `Confirmed` |
| `seek(position)` | jumps within the current track | `Acknowledged` |
| `next()` / `previous()` | moves in the queue | `Acknowledged` |
| `set_volume(level)` | sets device volume, `0.0` to `1.0` | `Confirmed`; `Acknowledged` on the receiver measured |
| `set_mute(mute)` | sets the device's mute flag | `Confirmed`; `Acknowledged` on the receiver measured |
| `play_track(account, track)` | starts a new track ([section 9](#9-starting-a-track)) | `Confirmed` |
| `play_tracks(account, tracks, start)` | starts a list of tracks; returns a `LoadReceipt` ([section 9](#9-starting-a-track)) | `Confirmed` |
| `prepare_tracks(account, tracks)` then `load_prepared(account, &prepared, start, guard, &cancel)` | the two halves of `play_tracks`: create now, load later, optionally only while the receiver still reports a given queue ([section 11](#11-sharing-a-receiver-with-the-official-apps)) | `Confirmed` |
| `send_if(&guard, Guarded::Pause or Guarded::Seek(position), &cancel)` | a pause or seek sent only while the receiver still reports a given queue or entry | as `pause` or `seek` |

### Outcomes

A receiver answers a command in two independent ways: a **result code** sent to the controller
that asked, and a **state report** sent to everyone. They can arrive in either order, and either
can go missing. So a command does not return "ok" or "failed"; it returns an `Outcome`
describing what arrived before the command timeout (15 seconds by default):

| Outcome | What arrived | What it means for you |
| --- | --- | --- |
| `Confirmed` | result 0 **and** the state the command aims for | Done. |
| `Acknowledged` | result 0, without the reports that would confirm it | Accepted. The effect is not visible yet, or the command has no single state to aim for. |
| `Unconfirmed` | no result, or the connection closed | Unknown. It may have happened. |
| `Rejected(code)` | a nonzero result code | Refused. `1002` means "not possible in the current state". |

```rust
use tidalcon::{Error, Outcome, Session};

async fn pause(session: &Session) -> Result<(), Error> {
    match session.pause().await? {
        Outcome::Confirmed => println!("paused"),
        Outcome::Acknowledged => println!("accepted; waiting for the receiver to report it"),
        Outcome::Unconfirmed => println!("no answer from the receiver"),
        Outcome::Rejected(code) => println!("refused (code {code})"),
    }
    Ok(())
}
```

Three rules follow from this design:

1. **The library never retries.** A command is sent at most once.
2. **Do not blindly repeat an `Unconfirmed` command.** Repeating `next()` could skip two
   tracks. Look at the state, then decide.
3. **The state is the truth.** Even a `Rejected` command was seen to change things on occasion.

**Volume and mute settle at the result.** `set_volume` and `set_mute` return as soon as the result
arrives. `Confirmed` is result 0 and a matching device report read after the command was
registered and before its own result; result 0 without one is `Acknowledged` at once. In trials on
one receiver (a WiiM, 2026-11-28: 8 commands, paused and playing) no device report arrived within
15 s of these commands, though the change applied, so expect `Acknowledged` there. On result 0 with no
such report, the library writes the value you sent into `state().device` before the call returns,
so the mirror shows what was set. That records the receiver's acceptance, not a reading of its
output; a later report replaces it. Nothing is written on any other outcome, or if the receiver
never reported a device status.

**Pausing when already paused, or playing when idle.** When the receiver answers result 0 and sends
no player report, the call waits the full command timeout and returns `Acknowledged`. That is what
happened in the one already-paused `pause` measured (2026-11-28) and in both idle `play` trials
recorded (protocol reference, section 9.1). Check `state().player` first.
   Show the user what the mirror says, not what you asked for.

`Err(Error::Closed)` is different from all four outcomes: it means the session ended before
the command could be sent.

Two details of timing:

- The command timeout starts when the session picks the command up to send it. Time spent
  queued behind other commands is not counted, nor is a load's first wait for
  `Options::load_spacing`. A load that is still buffering when it runs out is given until
  `Options::start_timeout`, counted from the same moment ([section 9](#9-starting-a-track)).
- Dropping a command's future (for example with `tokio::time::timeout` or `select!`) does not
  take the command back. It may still be sent and take effect. The exceptions are `send_if`
  and `load_prepared`: dropping one of those before its write takes it back.

### Volume

`set_volume` changes the device's own volume, for every listener in the room, not a
per-controller one. `0.0` is the bottom of the scale and `1.0` the top; how that maps to
loudness is up to the device. Values outside that range are refused with
`Error::InvalidArgument` before anything is sent.

This library's `set_volume` and `set_mute` ran against the receiver once, in one live pass on
2026-11-28 (three commands, all `Acknowledged`; protocol reference, section 25). The
research behind the library did capture the official Windows app sending the same two commands
to the tested receiver (protocol reference, section 9.3):

- Levels of 0.04 and 0.14 matched 4 and 14 on that device's own 0 to 100 volume scale. Two
  points on one device; no general mapping is claimed.
- When the app muted, it sent the mute flag *and* a level of 0, and the device's own mute
  indicator stayed off. Whether `set_mute` alone silences a device is unknown.

```rust
use tidalcon::{Error, Session};

async fn quieter(session: &Session) -> Result<(), Error> {
    let current = session.state().borrow().device.as_ref().map(|d| d.level);
    if let Some(level) = current {
        session.set_volume((level - 0.05).max(0.0) as f32).await?;
    }
    Ok(())
}
```

## 9. Starting a track

The commands in section 8 act on what the receiver already has loaded. `play_track` loads
something new: one track, replacing the current queue.

```rust
use std::time::Duration;
use tidalcon::{Account, Error, Outcome, Session, Track};

async fn start(session: &Session, access_token: String) -> Result<(), Error> {
    let account = Account { access_token, country_code: "US".into() };
    let track = Track {
        id: "1234567".into(),                  // the number at the end of a tidal.com/track/… link
        title: "A Song".into(),
        artists: vec!["An Artist".into()],
        album: "An Album".into(),
        duration: Duration::from_secs(215),
    };
    match session.play_track(&account, &track).await {
        Ok(Outcome::Confirmed) => println!("playing"),
        Ok(other) => println!("sent, but not confirmed: {other:?}"),
        Err(Error::Cloud { status: Some(401) }) => println!("the access token was refused"),
        Err(e) => return Err(e),
    }
    Ok(())
}
```

What happens:

1. The library creates a queue holding that one track at TIDAL's queue service, using your
   access token.
2. It tells the receiver to load the queue. The receiver fetches the audio itself.
3. `Confirmed` means that, within the timeout (or the start limit, below), the receiver returned
   result 0 **and** reported the new track as current in the new queue **and, after that,**
   reported a playing state. A playing report read before the matching entry does not count. This
   is about the order of reports: a playing report does not say which item it is for.

Things to know:

- **The access token is given to the receiver.** The receiver needs it to fetch the audio, and
  the official apps do the same. The token also goes to TIDAL's queue service. A refresh token
  is never sent to either.
- **Only `id` selects the track.** Title, artists, album and duration are shown by the receiver
  and by other controllers as you gave them; the library does not look anything up. Pass
  accurate metadata.
- **Nothing is sent to the receiver if the queue service fails.** You get
  `Error::Cloud { status }` and the current playback is untouched.
- **For more assurance that it is playing**, check that the reported position advances: read
  `progress_ms`, wait a few seconds, read it again. That corroborates the receiver's own
  report; it cannot prove that sound comes out.
- **The audio quality is fixed.** The request always asks for TIDAL's highest quality.
- Each request to the queue service is bounded by 15 seconds, is never retried, and does not
  follow redirects.

### Starting a receiver that is in standby

A receiver in standby has to wake before it can play. It says so, in the ordinary status reports:
it takes the queue, reports the new track as `Buffering`, and reports `Playing` when it is ready.
So `play_track`, `play_tracks` and `load_prepared` have a limit of their own,
`Options::start_timeout` (30 seconds by default), next to the command timeout (15 seconds):

| When the command timeout runs out, the receiver | The call |
| --- | --- |
| reports your track as `Buffering` | goes on waiting, to the start limit at most. `Playing` in time and result 0: `Confirmed`. |
| stops reporting `Buffering` after that, without playing | settles at that report |
| reports anything else, another track or nothing | settles there, as every other command does |

Measured on a Denon AVR-X1800H, 2026-12-22, five first tracks sent after about 1 to 15 minutes in
standby and two sent while it was awake (protocol reference, section 26):

| | In standby | Awake |
| --- | --- | --- |
| Connected and admitted after | 0.15 s | 0.15 s |
| `Buffering` on the new track after | 0.05–0.4 s | 0.05–0.1 s |
| `Playing` after | 12.4–13.0 s | 0.1–1.4 s |

Times in the last two rows count from the load. The 30 seconds are a choice, a little over twice the
slowest start measured. Show the user that the track is loading: `state().player` is `Buffering`
all along.

**Why a slow start is not repeated.** This library never attaches again or loads again for you, and
your program should not do it because a start is slow:

- **There is nothing to reconnect.** Attaching to the receiver in standby never failed, including 12
  times while it powered up. A connection was not what it was short of.
- **A second load does not help.** Sent 5 seconds after the first, it made the receiver begin again
  and left a second queue on the TIDAL account, which this library cannot delete. The music came
  12.4 seconds after the *first* load, as without it.
- **An unanswered load may still play.** Leaving or loading something else in the meantime does not
  take it back.

If the call returns without `Confirmed`, read the state before doing anything else. To wait less
than 30 seconds, set `start_timeout`; a value no longer than `command_timeout` turns the extra wait
off.

### Starting a list of tracks

`play_tracks` does the same for a list, an album say. The receiver holds the queue and plays
through it by itself, whether or not a controller stays attached.

```rust,no_run
use tidalcon::{Account, Error, Outcome, Session, Start, Track};

async fn start_album(session: &Session, account: &Account, album: &[Track]) -> Result<(), Error> {
    // `Start::default()` is the first track from its beginning. `index` counts into `album`;
    // `position` is time within that track.
    let receipt = session.play_tracks(account, album, Start::default()).await?;
    if receipt.outcome != Outcome::Confirmed {
        println!("not confirmed: {:?}", receipt.outcome);
    }
    // Later: which track is the receiver's current entry? (Whether it is playing is a separate
    // question: read `state.player`.)
    let state = session.state().borrow().clone();
    match state.media.and_then(|m| receipt.index_of(&m.item_id)) {
        Some(index) => println!("current: {}", album[index].title),
        None => println!("the receiver's current entry is not from this list"),
    }
    Ok(())
}
```

- **The receipt maps entries to your list.** `LoadReceipt::entry_ids` has one id per track, in
  the order you gave them; the receiver reports the entry it is playing in `Media::item_id`. A
  track listed twice has two entries, so map by entry, not by track id.
- **A refused or unanswered load still returns the receipt**, with that outcome: the queue
  exists at the queue service either way. An `Err` means the load was never written to the
  receiver.
- **`Confirmed` means** result 0, the start entry reported as current in this queue, and after
  that a playing report.
- **Dropping the future returns nothing**, but the queue may exist and a load already sent may
  still play. Read the state before loading again.
- **At a track boundary the player counters lag.** The receiver reports the new entry first,
  then for about two seconds `buffering` and `playing` reports that still carry the previous
  track's position and duration. Take the entry from `media`, and treat `player`'s position as
  of uncertain ownership for those two seconds. A changed duration is a hint that the counters
  have caught up, not proof: one measured boundary showed the new duration and then the old
  counters again, and two neighbouring tracks of equal length give no sign at all.
- **At the end of the list** the receiver reported `paused` near the end of the last track,
  the last entry still current, and nothing more in the 30 seconds watched. `next` on the last
  entry was accepted and changed nothing.
- **Measured on one receiver, with lists of three and five tracks**; the released function has
  run against the simulator only (section 15).
- **At most `MAX_TRACKS` (100) tracks.** A longer list is refused whole, never shortened.
- **Not offered:** editing a loaded queue (the official apps' edit requests were not captured
  whole). To change the list, load a new one. What a track that cannot be played does to a list
  is unknown.

Adding to the queue, shuffle, repeat and choosing the audio quality are not implemented.

## 10. Leaving, and losing the connection

`session.detach().await` leaves politely: it closes the connection and normally returns within about
three seconds (the bound is qualified below). **Playback continues**, and other controllers stay attached. Dropping the
`Session` also leaves, in the background and without that time bound. `session.close().await`
leaves the same way through `&self`: use it for a session shared in an `Arc` while commands are
in flight. When it returns, the state shows `Closed`, every command in flight has settled as under
`detach`, and the close handshake has finished or been abandoned; the session's task releases the
socket immediately afterwards (`close` does not wait for that; `detach` does). A later command
returns `Error::Closed`, unless it refuses its arguments first (`InvalidArgument`).

Both `detach` and `close` wait up to three seconds, then abort the task and wait for its cleanup.
That last wait has no bound of its own: the runtime running the session's task must be making
progress, and you must not hold a `state().borrow()` guard across the `.await`.

The library never ends the receiver's session for everyone, and has no command to stop playback
other than `pause()`.

A session can also end without you asking. `State::connection` then becomes
`Connection::Closed(reason)`:

| `CloseReason` | Cause |
| --- | --- |
| `Detached` | You called `detach()` or `close()`, or dropped the session. |
| `SessionEnded` | The receiver announced that the session is over for everyone. Another controller ending the session was observed to cause this; a timeout on the receiver is a possible cause that was not verified. |
| `PingTimeout` | The receiver stopped answering keepalive pings (15 s by default). It probably lost power or network. |
| `Transport` | The connection broke, or the receiver closed it. |

When that happens:

- commands that were already sent settle, normally as `Ok(Outcome::Unconfirmed)`;
- commands not yet sent, and every later command, return `Err(Error::Closed)` (a `pause`, or
  with `load_spacing` a `play_track` or `play_tracks`, that was already out of time settles
  `Ok(Outcome::Unconfirmed)`; a later command that refuses its arguments returns
  `Err(Error::InvalidArgument)` first);
- the last state stays readable. `Closed` is published before the connection has finished
  closing: a `state()` receiver that has not yet seen it gets `Ok(())` from its next `changed()`,
  and an error only from the call after that, once its terminal duties have run and the watch sender has dropped.

**There is no automatic reconnect.** If you want one, attach again, and wait between attempts:

```rust
use std::net::SocketAddr;
use std::time::Duration;
use tidalcon::{CloseReason, Connection, Error, Pin, Session};

/// Re-attaches whenever the connection is lost. Returns when the receiver ends the session.
/// To stop it, drop the future: the session then detaches in the background.
async fn stay_attached(addr: SocketAddr, pin: Pin, user_id: &str) -> Result<(), Error> {
    loop {
        match Session::attach(addr, pin, user_id).await {
            Ok(session) => {
                let mut state = session.state();
                while state.changed().await.is_ok() { /* update the user interface */ }
                let lost = Connection::Closed(CloseReason::Transport);
                let silent = Connection::Closed(CloseReason::PingTimeout);
                let connection = state.borrow().connection.clone();
                if connection != lost && connection != silent {
                    return Ok(()); // ended on purpose: do not reconnect
                }
            }
            // Never retry these: the user has to act.
            Err(e @ (Error::PinMismatch | Error::InvalidArgument)) => return Err(e),
            Err(Error::SessionEnded) => return Ok(()),
            Err(_) => {}
        }
        tokio::time::sleep(Duration::from_secs(5)).await;
    }
}
```

## 11. Sharing a receiver with the official apps

Your program and the TIDAL apps can be attached to the same receiver at the same time. This was
measured on 2026-11-11 with one receiver, the Android app (2.212.0) and the Windows app:

- **Attaching does not disturb anyone.** Other controllers are not told that you joined, and
  the protocol offers no list of who is attached.
- **Controllers see each other's changes.** A pause from the Android app reached this
  library's mirror; a `play_track` from this library appeared in both apps. One exception:
  shuffle and repeat changes made in another controller are not reflected in this library's
  `QueueRef`.
- **The Android app joins without taking over.** When the receiver was selected in the Android
  app, it showed the track this library had started and left it playing.
- **When the app starts other music, nobody tells you.** Measured 2026-11-28: the app loaded a
  playlist while this library's queue was playing. The session stayed open and this library kept
  receiving reports of the app's queue, track and player state. No message said that the queue
  had been replaced or by whom: `State::queue` naming a queue that is not in your `LoadReceipt`
  is how you tell. Compare the queue id before treating playback as yours.
  When the app merely joined, the receiver re-sent its current device, queue and media reports
  to this library, unchanged.
- **The Windows app takes over when the receiver is selected in it.** It loaded its own queue,
  replacing what was playing (two times out of two). Once connected, it followed tracks started
  by this library.
- **Results are private, state is public.** Only the controller that sent a command gets its
  result code; everyone gets the resulting state.

One unexplained event: once, with both apps and this library attached, the receiver dropped
every controller connection at the moment a pause took effect. It did not happen again. Write
your application so that a closed session is an ordinary event
([section 10](#10-leaving-and-losing-the-connection)).

### Acting only if the receiver is still where you saw it

Another controller can replace the queue between the moment you decide on a command and the
moment the receiver reads it. A guarded command checks first:

```rust,no_run
use tidalcon::{Account, Cancel, Error, Guard, Guarded, Session, Start, Track};

async fn swap_queue(session: &Session, account: &Account, next_up: &[Track], mine: &str) -> Result<(), Error> {
    // Create the new queue ahead of time. The receiver is not told.
    let prepared = session.prepare_tracks(account, next_up).await?;
    // Load it, but only while the receiver still reports my queue.
    let guard = Guard { queue_id: mine.to_owned(), item_id: None };
    let cancel = Cancel::default();
    match session.load_prepared(account, &prepared, Start::default(), Some(&guard), &cancel).await {
        Ok(receipt) => println!("a load was written: {:?}", receipt.outcome),
        Err(Error::GuardFailed) => println!("the receiver is not reporting my queue; not sent"),
        Err(Error::NoBarrier) => println!("no echo to the ping this time; not sent"),
        Err(e) => return Err(e),
    }
    // The same for a pause or a seek.
    let _ = session.send_if(&guard, Guarded::Pause, &cancel).await;
    Ok(())
}
```

- **An error means the command was not sent.** `Ok`, with any outcome, means a write was begun
  and the command may have arrived. (A ping may have been sent either way; it changes nothing.)
- **How the check works.** The session sends a ping, waits for its echo, and by then has read
  everything the receiver reported before it. It compares the guard with that state and writes
  at once. It checks the latest queue and entry reports the receiver sent before the pong; the
  receiver can move afterwards. How often that happens has not been measured.
- **`Guard::item_id`** narrows the check to one entry: use it for a seek, which is meant for a
  particular track.
- **`Cancel`** takes a command back until the moment of the write. Keep a clone, call
  `cancel()` when the command is no longer wanted, and still await the call: it returns
  `Err(Cancelled)` when its turn comes, unless a failed guard, a missing echo or a closed
  connection answers first. Cancelling does not end the wait early. Dropping the call instead
  also takes it back, but tells you nothing. `Cancelled` with your flag still clear means the
  session gave the command up because its time ran out before its turn. (A set flag proves
  nothing: another holder may have set it afterwards.)
- **A receiver that never echoes pings** gives `Err(NoBarrier)` after the command timeout,
  every time. If you see that, load without a guard (`None`). `send_if` has no unguarded form:
  use `seek`. `pause` cannot reach such a receiver at all. None is known.
- **A failed attempt uses nothing up.** The same `PreparedQueue` can be loaded again, with a
  newer token if you have one.
- **`Options::load_spacing`** keeps loads apart: a load issued too soon after another waits
  inside the session while everything else carries on. It is zero unless you set it.

Guarded loads have run against one real receiver ([section 15](#15-what-is-verified-and-what-is-not));
`send_if` and load spacing against the simulator only.

## 12. Error reference

Every fallible function returns `tidalcon::Error`. The messages are fixed text with no ids,
tokens, URLs or payloads, so they are safe to log and to show. The enum is `#[non_exhaustive]`:
always include a wildcard arm when matching.

| Error | Returned by | Cause | What to do |
| --- | --- | --- | --- |
| `Discovery` | `discover` | mDNS could not start or stopped working | Check that the machine has a network interface that allows multicast. |
| `Ambiguous` | `discover`, `select` | One receiver id is advertised at two different host names or ports | Usually transient; try again. |
| `Tls` | `enroll`, `attach` | The TCP connection or TLS handshake failed, or took longer than 10 s | The receiver is off, asleep, or at another address, or something else answered there. Discover again. |
| `PinMismatch` | `attach` | The certificate is not the enrolled one | Stop and ask the user ([section 5](#5-trusting-a-receiver)). |
| `WebSocket` | `attach` | The WebSocket upgrade or the first write failed | Try again later. |
| `AdmissionTimeout` | `attach` | The receiver did not answer the admission request | Try again later. |
| `SessionError` | `attach` | The receiver refused the admission | Check the user id. |
| `SessionEnded` | `attach` | The receiver ended the session during admission | Attach again. |
| `Closed` | `attach`, all commands | The connection closed during admission, or the session had already ended | Attach again. |
| `InvalidArgument` | `Pin::from_str`, `discover`, `attach`, `seek`, `set_volume`, `play_track`, `prepare_tracks`, `load_prepared`, `send_if` | An argument was refused before anything was sent | Fix the argument; each function documents its rules. |
| `Cloud { status }` | `play_track`, `play_tracks`, `prepare_tracks` | TIDAL's queue service failed | `Some(401)`: the token is expired or invalid. `None`: no connection, a timeout, an unreadable reply, or a request that could not be built (nothing was sent). |
| `GuardFailed` | `load_prepared`, `send_if` | The receiver was not reporting the guard's queue or entry, or had reported no queue | Read the state. The command was not sent. |
| `NoBarrier` | `load_prepared`, `send_if` | The receiver did not echo the ping within the command timeout | Try again; if it never echoes, load unguarded. The command was not sent. |
| `Cancelled` | `load_prepared`, `send_if` | The `Cancel` flag was set when the command's turn came, or the session gave it up because its time ran out first (a flag still clear means the latter) | Nothing, or try again if it is still wanted. The command was not sent. |

Two things are *not* reported as errors:

- **Problems the receiver reports after admission.** The protocol has error notifications (a
  track that fails to load, for instance). This library ignores them; you see only the
  resulting state. `Error::Cloud` is about this library's own requests to TIDAL.
- **A command that did not work.** That is an `Outcome`, not an error
  ([section 8](#8-controlling-playback)).

The controller side of the library does not panic on anything a receiver or TIDAL sends. The
async functions do panic if called outside a Tokio runtime.

## 13. Testing with the simulator

With the `sim` feature, `tidalcon::sim::SimReceiver` is a receiver that runs inside your test
process. It listens on `127.0.0.1` with real TLS and a real WebSocket, so your code goes through
exactly the same paths as with hardware.

```toml
[dev-dependencies]
tidalcon = { path = "../tidalcon/crates/tidalcon", features = ["sim"] }
serde_json = "1"   # the simulator's state reports are serde_json values
tokio = { version = "1", features = ["macros", "rt"] }
```

A first test. (It is shown as a program so that this guide's examples can be compiled and run;
in your project, make it a `#[tokio::test]`.)

```rust
use tidalcon::sim::{SimConfig, SimReceiver};
use tidalcon::{Outcome, PlayerState, Session};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), tidalcon::Error> {
    let sim = SimReceiver::start(SimConfig::default()).await;
    let session = Session::attach(sim.addr(), sim.pin(), "12345").await?;

    assert_eq!(session.play().await?, Outcome::Confirmed);
    let state = session.state().borrow().clone();
    assert_eq!(state.player.unwrap().state, PlayerState::Playing);

    session.detach().await;
    Ok(())
}
```

By default the simulator starts with a track loaded and paused, and answers every command
with a simplified, scripted reply. The `play` and `pause` replies copy the message order
observed from a real receiver.

It is not a player. The position never advances by itself, and `next()` and `previous()` only
invent a new queue item with the same track. To test code that follows the position, send
player reports yourself with `sim.broadcast(...)`.

### Making a command go wrong

`sim.fault(...)` changes how the *next* command is answered:

| `Fault` | The simulator | A command such as `play()` returns |
| --- | --- | --- |
| `NoResult` | reports the state, sends no result | `Unconfirmed`, at the command timeout |
| `NoState` | sends result 0, reports no state | `Acknowledged`, at the command timeout (volume/mute: at once) |
| `ResultCode(code)` | sends only that result code | `Rejected(code)` for a nonzero code |
| `LateResult(delay)` | reports the state, sends result 0 after `delay` | `Confirmed` if in time, else `Unconfirmed` |
| `ResultBeforeState` | sends result 0 first, then the state | `Confirmed` (volume/mute: `Acknowledged`) |
| `MalformedJson` | sends broken JSON, then the normal reply | `Confirmed` |
| `UnknownCommand` | sends an unknown message, then the normal reply | `Confirmed` |
| `HeldResult` | sends nothing until `sim.release()`, then result 0 only | `Acknowledged` once released and timed out; `Unconfirmed` if not released in time |
| `SlowStart(delay)` | for a load: the track as buffering and result 0 at once, playing after `delay`. Any other command: the normal reply | `play_track()`: `Confirmed` if `delay` is within the start limit, else `Acknowledged` at that limit |

`SlowStart` is a receiver in standby. If the track is paused or replaced before the delay is over, it
never reports playing.

Use a short command timeout so that the timeout cases do not take 15 seconds:

```rust
use std::time::Duration;
use tidalcon::sim::{Fault, SimConfig, SimReceiver};
use tidalcon::{Options, Outcome, Session};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), tidalcon::Error> {
    let sim = SimReceiver::start(SimConfig::default()).await;
    let options = Options { command_timeout: Duration::from_millis(200), ..Options::default() };
    let session = Session::attach_with(sim.addr(), sim.pin(), "12345", options).await?;

    sim.fault(Fault::ResultCode(1002));
    assert_eq!(session.pause().await?, Outcome::Rejected(1002));

    sim.fault(Fault::NoResult);
    assert_eq!(session.play().await?, Outcome::Unconfirmed);

    session.detach().await;
    Ok(())
}
```

### Breaking the connection

```rust
use tidalcon::sim::{SimConfig, SimReceiver};
use tidalcon::{CloseReason, Connection, Error, Session};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Error> {
    let sim = SimReceiver::start(SimConfig::default()).await;
    let session = Session::attach(sim.addr(), sim.pin(), "12345").await?;
    let mut state = session.state();

    sim.drop_connections();   // like pulling the receiver's power cord
    let closed = state.wait_for(|s| s.connection != Connection::Attached).await.unwrap().clone();
    assert_eq!(closed.connection, Connection::Closed(CloseReason::Transport));
    assert!(matches!(session.pause().await, Err(Error::Closed)));
    Ok(())
}
```

| To get | Call |
| --- | --- |
| `CloseReason::Transport` | `sim.drop_connections()` or `sim.send_close()` |
| `CloseReason::SessionEnded` | `sim.end_session()` |
| `CloseReason::PingTimeout` | `sim.ignore_pings(true)`, with short `ping_interval` and `ping_timeout` options |
| `Error::PinMismatch` | attach with any pin other than `sim.pin()` |
| `Error::WebSocket` | `sim.answer_upgrades(false)` before attaching |
| `Error::AdmissionTimeout` | `sim.answer_admission(false)` before attaching, with a short `admission_timeout` |

### Other tools

- `sim.broadcast(json)` sends any state report to every attached controller, as if another
  controller had changed something.
- `sim.received()` returns every message the simulator was sent, for asserting on exactly what
  your code caused. It includes user ids and access tokens verbatim; do not print it.
- `SimConfig` sets the initial state: `SimConfig { joined: false, snapshot: vec![], ..SimConfig::default() }`
  is a receiver with nothing loaded.
- To test `play_track`, also run a local mock HTTP server and put its address in
  `Options::queue_url`. This crate's own tests do that with the `wiremock` crate; see
  `crates/tidalcon/tests/play_track.rs`.

The simulator follows this repository's protocol document. A passing test shows that your code
agrees with that document. It does not show that your code works with every real receiver.

## 14. Security, privacy and logging

- **The local network is the trust boundary.** A receiver admits a controller that presents a
  TIDAL user id; no password or token is involved in joining. The pin protects *you* from talking to the
  wrong device. It does not stop other devices on the network from controlling the receiver.
- **What is sent where:**

  | Data | Sent to | When |
  | --- | --- | --- |
  | nothing | the receiver | `enroll` (TLS handshake only) |
  | user id | the receiver, after the pin check | `attach` |
  | access token | TIDAL's queue service, and the receiver | `play_track`, `play_tracks`, `prepare_tracks` (to the queue service); `play_track`, `play_tracks`, `load_prepared` (to the receiver) |
  | refresh token | nobody | never |

- **This crate's own output is redacted.** `Debug` and `Display` of its types and errors leave
  out user ids, session ids and access tokens.
- **One dependency is not.** `tungstenite` logs complete WebSocket frames at `TRACE` and close
  frames at `DEBUG` through the `log` crate. Those frames contain the user id and, for
  every load (`play_track`, `play_tracks`, `load_prepared`), the access token. **Do not enable `TRACE` or `DEBUG` for the `tungstenite` and
  `tokio_tungstenite` log targets** in a build that handles real sessions.
- **Receiver text is untrusted.** Names, titles and model strings come from the network. Escape
  them before writing to a terminal or embedding them in HTML.
- **TLS.** Connections to receivers use TLS 1.2 or 1.3 with the pinned certificate. Requests to
  TIDAL use normal certificate validation against the platform's trust store. The crypto
  provider is passed to rustls explicitly; no process-wide default is installed.

## 15. What is verified and what is not

This library was built from measurements of real devices, not from an official specification.
It implements only what was measured.

**Verified live** (one WiiM streamer, 2026-11-11):

- discovery, enrollment, attaching and detaching;
- state mirroring, including changes made from the official apps;
- `pause`;
- `play_track` with a third-party access token, confirmed both by this library's outcome and
  independently by the device's own status interface;
- running alongside the official Android and Windows apps ([section 11](#11-sharing-a-receiver-with-the-official-apps)).

**Measured live with an instrumented build** (the same receiver, 2026-11-28, volume 0; protocol
reference, section 24): queues of three and five tracks created with the requests `play_tracks`
sends, a start index, a start position, `next`, `previous`, `seek`, `pause`, and the receiver
advancing with no controller attached. Also the Ping echo that `pause` relies on, and a pause sent
behind it (protocol reference, section 25). The released `play_tracks` function itself has only run
against the simulator.

**One live pass of this library** (the same receiver, 2026-11-28, volume 0, one fresh connection
per command; protocol reference, section 25): `set_volume` and `set_mute` `Acknowledged` without
waiting; `play` on a paused receiver `Confirmed`; `play_track` onto a receiver playing another item
`Confirmed`; `pause` behind the pong barrier `Confirmed`; `pause` when already paused
`Acknowledged` after the full timeout. The earlier eight volume and mute commands (section 25)
were sent by an instrumented scratch build, not by this library as released.

**A second receiver, in standby and awake** (a Denon AVR-X1800H, 2026-12-22; version 0.3.1 of this
library, driven through Perigee; protocol reference, section 26): attaching, `prepare_tracks`, eight
guarded `load_prepared` calls and `pause`. Discovery there was the application's own.

**Tested only against the simulator:** a start that takes longer than the command timeout (the
slowest one measured was within it), `play_tracks` as released, `send_if`, load spacing, every
failure path (including
any nonzero result code reaching this library), two barrier pings back to back, and the aws-lc-rs
crypto provider. The messages these commands
send follow captures of the official apps controlling the same receiver model
(`fixtures/observed/`). What is untested is this library sending them to a real device.

**Not verified:**

- any other receiver model;
- a receiver left in standby for longer than 15 minutes, or one whose network is off in standby;
- whether playback started by `play_track` continues after the access token expires;
- what `joined() == false` means exactly (the interpretation in section 6 is inferred).

**Not implemented:**

- queue editing; lists longer than 100 tracks; shuffle and repeat;
- choosing the audio quality for `play_track`;
- reporting the receiver's own error notifications;
- automatic reconnect;
- ending the receiver's session for all controllers;
- a list of attached controllers (the protocol showed none);
- IPv6-only receivers on link-local addresses.

## 16. Troubleshooting

**`discover` returns nothing.**
The receiver and your machine must be on the same network segment: mDNS does not cross routers
or most guest and IoT network isolation. A local firewall must allow UDP port 5353. Virtual
machines and containers often do not receive multicast at all. Try a longer timeout. If you
know the address, skip discovery.

**`attach` fails with `Tls`.**
The connection or the TLS handshake failed, or took longer than 10 seconds. The receiver may be
off or asleep, or its address may have changed (something else may even be answering there):
run discovery again and use the new `addr` with the same stored pin.

**`attach` fails with `PinMismatch`.**
The device presents a different certificate than at enrollment. See
[section 5](#5-trusting-a-receiver). Do not re-enroll automatically.

**`attach` succeeds but the state stays empty.**
The state may arrive just after `attach` returns: wait for it (section 7). If `joined()` is `false`
or nothing is loaded on the receiver, `media` and `queue` may stay `None`: an idle receiver
reports its volume and perhaps an `Idle` player, and nothing else. The research saw the same on
the first attach after a receiver restart: `joined() == false`, a new session, and no player or
media report (protocol reference, section 23).

**A command returns `Unconfirmed`.**
No result arrived within the timeout, or the connection closed before the command settled. Look at the state to see whether the command
took effect. If the session has closed, attach again.

**A command returns `Rejected(1002)`.**
The receiver cannot do that in its current state, for example `pause()` with nothing loaded.

**`play()` returns `Acknowledged`, and only after the full timeout.**
The receiver accepted the command but never reported a playing state. An idle receiver does
this: in the research, a play command sent to an `Idle` player returned result 0 and changed
nothing, from the official Windows app as well (protocol reference, section 9.1). Start
something with `play_track`.

**`play_track` returns `Rejected(1003)`.**
Check the state before treating it as a failure. In the research, a load sent by the official
Android app received code 1003 while the receiver went on to play the requested queue
(protocol reference, section 13.2).

**`play_track` fails with `Cloud { status: Some(401) }`.**
The access token has expired or is not valid for the queue service. Refresh it in your
application and try again.

**`play_track` returns `Acknowledged`.**
The receiver accepted the request but did not report the track playing within the timeout: 15
seconds, or 30 if it kept reporting the track as buffering.
Check the state after a few seconds; the receiver does not explain why a track fails to start.

**`play_track` takes 10 seconds or more to return, and then plays.**
The receiver was in standby. See
[Starting a receiver that is in standby](#starting-a-receiver-that-is-in-standby).

**The session closes with `PingTimeout`.**
The receiver stopped answering. It usually lost power or its network connection.

**Position seems frozen while paused, or jumps in half-second steps.**
That is how receivers report it. See "The position is not a clock" in section 7.
