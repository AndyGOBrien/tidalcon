# TIDAL Connect controller protocol: engineering reference

| | |
| --- | --- |
| Version | 2.0, 2026-10-04; Milestone 2 synthesis, run D review corrections incorporated |
| Basis | Milestone 1 baseline plus Milestone 2 stages 2–3; Android/Windows static analysis; local harness tests separately classified |
| Tested peers | WiiM Amp Pro (Linkplay 5.2.830031); TIDAL Android 2.212.0 (10016); TIDAL Windows 2.43.2 / TIDALPlayer 3.1.5.0 |
| Demonstrated | WiiM shared sessions, recovered official controls/cloud shapes, bounded resume/restart/relay recovery, state ordering and Windows controller refresh |
| Not demonstrated | Independent OAuth→queue→load; receiver renewal; complete feature parity; named presence/non-destructive protocol leave; Denon admission; gated lifecycle cases |

> **About this copy.** This reference was written in a separate research project and copied here
> unchanged, except for this note and its links. It cites that project's reports, evidence files
> and probe by name (for example "Stage2", "E9", "Run H report"); those files are not part of this
> repository, so the links to them were removed. The message fixtures are in
> [`fixtures/`](../fixtures/README.md). The header's "Not demonstrated" row predates this
> library: starting a single track with a third-party token has since been demonstrated with
> `Session::play_track` (see [guide.md](guide.md), section 15). Section 23 also records
> the research probe being admitted by the Denon receiver and pausing loaded playback there, and
> section 26 this library starting tracks on it. The rest of that row still holds.

This document describes the TIDAL Connect *controller* protocol: how a program finds
Connect receivers on a LAN, connects to one, joins its playback session and controls
it. It is written so that the protocol can be implemented in any language or
framework. Where the evidence stops, the document says so and describes the
experiment that would close the gap. The receiver role (making a device that plays
TIDAL Connect) is described only where a controller depends on receiver behavior.

The research history is in milestone-1-results.md,
experiments.md and windows-baseline.md.
The working reference implementation is probe/controller.py.

## Contents

1. [Conventions](#1-conventions)
2. [Protocol at a glance](#2-protocol-at-a-glance)
3. [Architecture and identities](#3-architecture-and-identities)
4. [Discovery](#4-discovery)
5. [Transport security](#5-transport-security)
6. [WebSocket layer](#6-websocket-layer)
7. [Message model](#7-message-model)
8. [Session admission](#8-session-admission)
9. [Playback control](#9-playback-control)
10. [Notification reference](#10-notification-reference)
11. [State model and synchronization](#11-state-model-and-synchronization)
12. [Multiple controllers](#12-multiple-controllers)
13. [Starting playback](#13-starting-playback)
14. [Errors, timeouts and recovery](#14-errors-timeouts-and-recovery)
15. [Security and privacy](#15-security-and-privacy)
16. [Implementation guide](#16-implementation-guide)
17. [Open questions and next experiments](#17-open-questions-and-next-experiments)
18. [Appendices](#18-appendices)
23. [Run H close-out observations](#23-run-h-close-out-observations-2026-10-05)
24. [Controller-created multi-track queues](#24-controller-created-multi-track-queues-2026-11-28)
25. [Ping payloads, a pause behind a pong, and a takeover](#25-ping-payloads-a-pause-behind-a-pong-and-a-takeover-by-the-official-app-2026-11-28)
26. [Starting a track on a receiver in standby](#26-starting-a-track-on-a-receiver-in-standby-2026-12-22)

## 1. Conventions

### 1.1 Evidence labels

Every protocol claim carries one of these labels. Implementation advice carries none;
it is this document's recommendation, not TIDAL behavior.

| Label | Meaning |
| --- | --- |
| **[O]** Observed | Measured live in Milestones 1–2 against the explicitly named peers. The source is a probe run, a decrypted official-client capture, or a packet capture (see [Appendix D](#d-evidence-index)). |
| **[I]** Inferred | Reasoned from observations. The reasoning is stated; treat it as a hypothesis that has survived the available evidence, not as fact. |
| **[S]** Static lead | Found in official Android 2.212.0 or Windows 2.43.2 binaries (source named per claim) (names, constants, data models). Establishes that a name or concept exists in the client, not its wire format or live behavior. |
| **[E]** External | Public standards or documentation, or knowledge from outside this project. Not measured here. |
| **[U]** Unknown | Not measured. Do not assume. |

A single observation on one receiver model and firmware is still **[O]**, but it is
not a guarantee for other receivers, firmware versions or client versions.

### 1.2 Placeholders

Sanitized examples use placeholders. Real values are private and stay outside the
repository. Every entry in the "Observed form" column is [O].

| Placeholder | Meaning | Observed form |
| --- | --- | --- |
| `<ACCOUNT_ID>` | TIDAL numeric user ID as a decimal string | Decimal string; exact account length withheld |
| `<SESSION_ID>` | Receiver playback session ID | Decimal string; opaque identifier |
| `<QUEUE_ID>` | Cloud queue ID | Lowercase UUID |
| `<ITEM_ID>` | Queue item ID | Lowercase UUID |
| `<TRACK_ID>` | TIDAL media (track) ID | Decimal string; opaque identifier |
| `<SOURCE_ID>` | Playback context ID (for example a playlist) | Lowercase UUID |
| `<RECEIVER_ID>` | Receiver device ID from mDNS TXT `id` | 32 lowercase hex characters |
| `<FRIENDLY_NAME>`, `<MODEL_NAME>`, `<HOSTNAME>` | Receiver naming from mDNS | Text |
| `<IPV4>`, `<PORT>` | Receiver address and Connect port | |

### 1.3 Terms

- **Controller**: a program that commands a receiver (the official apps, the probe,
  your implementation). TIDAL documentation calls it a sender in places; this document
  uses controller throughout.
- **Receiver**: a device running TIDAL's Connect software that plays audio itself
  (here a WiiM amplifier).
- **Session**: the receiver-side playback session that controllers join. It has a
  `sessionId` and outlived individual controllers and queues [O].
- **Queue**: an ordered list of items identified by `queueId` [O], held by TIDAL's
  cloud queue service [I]. A session can switch between queues [O].
- **Item**: one entry in a queue (`itemId`). The same track in two queues had two
  different item IDs [O].
- **Media**: the content an item plays (`mediaId`), a TIDAL track ID for music [I].

Requirement keywords (MUST, SHOULD, MAY) appear only in implementation guidance.
They express this document's recommendations for a robust controller.

## 2. Protocol at a glance

1. **Discovery [O].** Receivers advertise DNS-SD service `_tidalconnect._tcp.local.`
   over mDNS. TXT records carry a device `id`, friendly name `fn`, model name `mn`,
   protocol version `ve=1` and a capability field `ca`. Static analysis indicates `ca`
   is a hexadecimal bitmask [S][I]. Discovery needs no account or app.
2. **Transport [O].** The controller opens TCP to the advertised port and negotiates
   TLS 1.3. The receiver presents a certificate issued by TIDAL's private CA
   ("TIDAL TS CA") with no hostname in it, so standard hostname verification cannot
   succeed. No client certificate is required.
3. **WebSocket [O].** The controller sends a plain RFC 6455 upgrade to `GET /`. There is no
   authentication header, subprotocol or extension. Both sides report WebSocket++ in
   their headers.
4. **Messages [O].** Each WebSocket text message carries one JSON object with a
   `command` field. Control requests carry an integer `requestId`; `startSession` does
   not. Receiver messages are named `notify*`.
5. **Admission [O].** The controller sends `startSession` with `appId: "tidal"`,
   `appName: "TIDAL"` and `sessionCredential` set to the account's numeric user ID, as a
   decimal string. No OAuth token is involved. The receiver answers
   `notifySessionStarted` with `joined` and `sessionId`, then a snapshot of the queue,
   volume, current media and player state.
6. **Control [O].** `{"command": "pause", "requestId": N}` and
   `{"command": "play", "requestId": N}`. The receiver emits fresh player state and
   `notifyRequestResult` with the same `requestId` and `resultCode: 0`.
7. **State [O].** Player state is pushed: about every 500 ms while playing; otherwise in
   short bursts at transitions, often with duplicates, and with no periodic updates.
   Every observed notification carried a complete sub-state, not a delta.
8. **Keepalive [O].** The official Android client pings every 5 s; the receiver pongs.
9. **Sharing [O].** Several controllers can be attached to one session at once. All of
   them receive state notifications; only the requester receives its
   `notifyRequestResult`.
10. **Media path [O]/[I].** Audio does not pass through the controller. The receiver
    fetches the queue and audio from TIDAL's cloud. Playback continued with the
    official app force-stopped [O]. Across a 147 s gap in all observed controller
    traffic, playback progress advanced by the same amount; that no controller was
    attached during the gap is inferred [I] (14.3).

```mermaid
sequenceDiagram
    participant C as Controller
    participant M as mDNS (LAN)
    participant R as Receiver
    C->>M: PTR? _tidalconnect._tcp.local
    M-->>C: PTR/SRV/TXT/A (id, fn, mn, ve, ca, port)
    C->>R: TCP + TLS 1.3 (verify pin or CA, no hostname check)
    C->>R: GET / (WebSocket upgrade)
    R-->>C: 101 Switching Protocols
    loop every 5 s
        C->>R: ping (4 bytes)
        R-->>C: pong (same 4 bytes)
    end
    C->>R: startSession(appId, appName, sessionCredential)
    R-->>C: notifySessionStarted(joined, sessionId)
    R-->>C: notifyQueueChanged / notifyDeviceStatusChanged / notifyMediaChanged / notifyPlayerStatusChanged
    C->>R: pause(requestId=1)
    R-->>C: notifyPlayerStatusChanged(PAUSED) ×2
    R-->>C: notifyRequestResult(requestId=1, resultCode=0)
```

## 3. Architecture and identities

### 3.1 Components and data paths

```mermaid
flowchart LR
    subgraph LAN
        C1[Controller A<br/>official app]
        C2[Controller B<br/>your implementation]
        R[Receiver<br/>Connect software]
    end
    subgraph TIDAL cloud
        Q[Cloud queue service<br/>connectqueue.tidal.com]
        A[OAuth server<br/>auth.tidal.com]
        API[Content API<br/>api.tidal.com]
        CDN[Media CDN]
    end
    C1 <-- "TLS WebSocket JSON" --> R
    C2 <-- "TLS WebSocket JSON" --> R
    C1 -- "create/edit queue (official clients) [I][S]" --> Q
    R -- "fetch queue window [I]" --> Q
    R -- "token refresh [I][S]" --> A
    R -- "playback info [I]" --> API
    R -- "audio [I]" --> CDN
```

- **Controller to receiver.** LAN only: mDNS discovery plus one TLS WebSocket per
  controller [O]. The WiiM accepted at least three simultaneous controller connections:
  the probe, Android and Windows [O].
- **Receiver to cloud.** Playback does not depend on the official app. In run 3, the
  official Android app was force-stopped and the probe resumed playback with only
  `play`; the WiiM's independent vendor status reported playing [O]. Across a 147 s
  gap in observed controller traffic, progress advanced by the same amount, which
  suggests playback continues with no controller attached [I] (14.3). The M1 probe never supplied a media URL, token or queue [O]. The receiver therefore obtains the queue
  and audio itself [I]. Which endpoints it calls was not captured: receiver-to-cloud
  traffic was not observed [U].
- **Controller to cloud.** Windows queue creation/edit requests and both official
  loadCloudQueue messages are now captured **[O]**; Android runtime HTTP bodies
  remain unknown with static construction leads **[S/U]**. Receiver-cloud requests
  remain unobserved. See [section13](#13-starting-playback) and its sources.

### 3.2 Software heritage

This explains the protocol's shape and gives useful search terms. It is background,
not a compatibility claim.

- The Android client's Connect stack is Sony's **"sonycast"** SDK:
  `com.sony.sonycast.sdk` Java classes, with `VERSION_INFO = "2023.04.05"`, over a
  native `libDeviceComm.so` (C++ namespace `sonycast::DevComm`) [S]. The native layer
  uses WebSocket++ on asio with OpenSSL, and the json11 JSON library [S]. A native
  string mentions "360RACast" [S], plausibly Sony 360 Reality Audio casting [I].
- The SDK's class names mirror the Google Cast sender SDK: `ScSessionManager`,
  `ScRemoteMediaClient`, `ScMediaRouteProvider`, `ScPendingResult` [S]. Google Cast
  semantics are a reasonable *first guess* for unmeasured behavior [I], but must be
  verified.
- The receiver's upgrade response carries `Server: WebSocket++/0.8.1` [O]. Its JSON is
  formatted like json11 output (sorted keys, `", "` and `": "` separators) [O], which
  suggests related software on both ends [I].
- The Windows client presented a different TLS fingerprint (no SNI, different cipher
  order) [O]. Its Electron/Node implementation and observable LAN/HTTP boundaries are **[S/O]** in Stage2 E21; unobserved internals remain unknown.

### 3.3 Identity model

| Identity | Wire representation | Created by | Lifetime | Evidence |
| --- | --- | --- | --- | --- |
| Account | `sessionCredential` = TIDAL numeric user ID, decimal string | TIDAL | Permanent | [O] equal to Android's stored user ID and Perigee's login `user_id` |
| Application | `appId: "tidal"`, `appName: "TIDAL"` | Constant | Constant | [O] identical in Android and probe; [S] SDK `ScContext.mAppId` / `mAppName` set by the host app |
| Controller instance | **None observed.** Android and the probe sent no client certificate, identifying header, device ID or name. | n/a | Connection | [O] for the measured exchanges |
| Receiver | TXT `id` (32 hex); service instance `<MODEL_NAME>-<RECEIVER_ID>`; TLS certificate | Receiver | Persistent [I] | [O] |
| Session | `sessionId`, Decimal string; opaque identifier | Receiver | Survives controller disconnects and queue changes; ends after an unmeasured condition | [O] |
| Queue | `queueInfo.queueId`, UUID | Cloud, via the loading controller [I] | Until another queue is loaded | [O] |
| Item | `mediaInfo.itemId`, UUID | Cloud queue [I] | Per queue entry | [O] |
| Media | `mediaInfo.mediaId`, decimal string; `mediaType: 0` | TIDAL catalog | Permanent | [O] shape; [I] equals the catalog track ID; [S] `MEDIA_TYPE_MUSIC_TRACK = 0`, `MEDIA_TYPE_VIDEO = 1` |
| Context | `mediaInfo.properties.source_id` (UUID) and `source_type` (for example `"playlist"`) | Loading controller [I] | Per load | [O] present on one Android-created queue only |

The observed `sessionId` values do not correspond to the current Unix time in seconds
(they exceed it by more than 10^9) [O]. Any other encoding is unknown [U]. Treat every
ID as an opaque string and compare it as a string. Numeric-looking IDs (`sessionId`, `mediaId`, `sessionCredential`) arrive as
JSON strings [O]; do not convert them to numbers.

No controller identity or presence information appeared in the measured exchanges or
in the reviewed official-client screens [O]. Whether other flows expose presence
remains unknown [U].

## 4. Discovery

### 4.1 DNS-SD records

Receivers advertise one service instance per device [O]:

```text
PTR   _tidalconnect._tcp.local.                   -> <MODEL_NAME>-<RECEIVER_ID>._tidalconnect._tcp.local.
SRV   <MODEL_NAME>-<RECEIVER_ID>._tidalconnect._tcp.local.  -> priority 0, weight 0, port <PORT>, target <HOSTNAME>.local.
TXT   <MODEL_NAME>-<RECEIVER_ID>._tidalconnect._tcp.local.  -> "mn=<MODEL_NAME>" "ca=<hex>" "id=<RECEIVER_ID>" "ve=1" "fn=<FRIENDLY_NAME>"
A     <HOSTNAME>.local.                            -> <IPV4>
AAAA  <HOSTNAME>.local.                            -> <IPV6>
```

- The instance name was `<mn>-<id>` on both receivers [O]. Do not parse identity from
  the instance name; use TXT `id`.
- Ports: WiiM 2019, Denon 3100 [O]. Always use the SRV port.
- SRV priority and weight were 0 and 0 [O].
- TTLs [O]: SRV, A and AAAA records used 120 s, as RFC 6762 §10 recommends [E]. PTR and
  TXT records appeared with both 4500 s (the RFC's recommendation) and 120 s; which
  responder or message type used which value was not separated. Honor TTLs and goodbye
  packets (TTL 0).
- TXT key order differs between receivers (WiiM: `mn ca id ve fn`; Denon:
  `mn ca id fn ve`) [O]. Parse TXT into a key/value map.

### 4.2 TXT keys

| Key | Meaning | WiiM Amp Pro | Denon AVR-X1800H | Evidence |
| --- | --- | --- | --- | --- |
| `id` | Device ID, 32 lowercase hex characters. Use it as the receiver's identity. | present | present | [O]; [S] `ScDevice.mDeviceId` |
| `fn` | Friendly name (user-assigned room or device name) | 11 characters | 16 characters | [O]; [S] `mFriendlyName` |
| `mn` | Model name | `Wiim Sound` | `Denon AVR-X1800H` | [O]; [S] `mModelName` |
| `ve` | Protocol version | `1` | `1` | [O]; [S] `mProtocolVersion` |
| `ca` | Capability bitmask, parsed as hexadecimal | `0` | `1` | [O] values; [S] meaning; [I] base 16 |

Capability bits [S] (constants in `ScDevice`; the discovery provider defines
`HEXADECIMAL = 16`, which suggests `ca` is parsed in base 16 [I]):

| Bit | Value | Capability |
| --- | --- | --- |
| 0 | `0x1` | MPEG-H Audio (Sony 360 Reality Audio) |
| 1 | `0x2` | MQA |
| 2 | `0x4` | Dolby Atmos |

The WiiM advertises `ca=0` and the Denon `ca=1` [O]. Two readings of the Denon value
remain open [U]. Either `ca` describes what the receiver accepts as TIDAL Connect
streams, so the Denon takes MPEG-H (360 Reality Audio) but not TIDAL's Dolby Atmos
streams, although the AVR-X1800H decodes Dolby Atmos from other sources [E]; or the
bit assignments differ from the static constants. Do not gate Atmos or any other
feature on `ca` bits without verification.

The official Android app stores its last selected device as JSON in shared preference
`sc_device` with fields `mCapability` (int), `mDeviceId`, `mFriendlyName`,
`mIpAddress`, `mModelName`, `mPort` (int), `mProtocolVersion` and
`mServiceType = "_tidalconnect._tcp."` [O]. For the WiiM this mapped
`ve` → `mProtocolVersion = "1"` and `ca` → `mCapability = 0`, confirming the TXT
mapping [O].

### 4.3 Query behavior

- Windows TIDAL sends standard multicast PTR queries (QM, class IN) for
  `_tidalconnect._tcp.local` and, alongside them, `_googlecast._tcp.local` [O].
- Android uses the platform `NsdManager` through the SDK's `MediaRouteProvider` [S].
  The SDK defines `WAIT_TO_SERVICE_FOUND = 30000` ms [S]; its exact use is unknown,
  plausibly a grace period before removing an unseen route [I].
- Discovery requires no TIDAL login, app or network authentication [O]. A one-shot
  browse (`avahi-browse -rtp _tidalconnect._tcp`) found both receivers within its
  12-second bound [O].
- Avahi reported each service on both IPv4 and IPv6 [O]. The probe connected over IPv4
  only. IPv6 transport is untested [U].

### 4.4 Selecting a receiver

- Select by TXT `id`, not by address or name. Addresses change; friendly names are
  user-editable and not unique.
- Deduplicate on `(id, SRV target, port, address)`. One device normally appears once
  per address family and interface, so several addresses for one `id` are expected.
  Order them (IPv4 first; it is the only family tested) and try each in turn.
- Treat the selection as ambiguous only when endpoints for the same `id` disagree on
  SRV target or port, which suggests two devices claiming one ID or a stale record.
  Refuse to guess in that case. The probe sidesteps the question: it keeps IPv4
  endpoints only, requires exactly one, and otherwise exits with code 2.
- Re-resolve at each connection instead of caching the address indefinitely.
- Advertisement says nothing about which operations a receiver supports beyond `ca`
  and `ve` [O].

### 4.5 Network pitfalls

- mDNS is link-local multicast. A VM or container behind NAT does not receive answers
  [O]: WinBoat's Windows guest sent queries but saw no answer in 45 s. Workarounds are
  an mDNS reflector, a scoped replay of the receiver's live advertisement
  (tools/mdns_guest.py, used for the Windows baseline), or
  manual address entry.
- TCP to the Connect port worked from the NATed guest [O]. Only discovery needed help.

## 5. Transport security

### 5.1 TLS parameters

| Client | SNI | ALPN | Versions offered | Negotiated | Cipher suite |
| --- | --- | --- | --- | --- | --- |
| Android 2.212.0 | Receiver IP literal | none | TLS 1.3, 1.2 | TLS 1.3 | `TLS_AES_256_GCM_SHA384` |
| Windows 2.43.2 | none | none | TLS 1.3, 1.2 | TLS 1.3 | `TLS_AES_128_GCM_SHA256` |
| Probe (Python `ssl`, OpenSSL) | not captured | not captured | library default | accepted | not captured |

All rows are [O]. In both captured handshakes the receiver selected the client's
first-preference TLS 1.3 suite [O]. One WiiM TLS1.2 admission/close succeeded **[O]** in E24; no broader suite/domain claim. Evidence.

- **SNI.** RFC 6066 forbids IP literals in SNI [E]; the receiver tolerated one and also
  accepted none [O]. When connecting by IP address, omit SNI.
- **Client authentication.** The probe presented no client certificate and was
  accepted [O]. The receiver certificate's EKU includes client authentication [O], but
  no controller certificate was required.

### 5.2 Receiver certificate (WiiM Amp Pro)

| Field | Value [O] |
| --- | --- |
| Version | X.509 v3 |
| Issuer | `C=no, O=TIDAL, CN=TIDAL TS CA` |
| Subject | `C=no, O=Linkplay, OU=A98` (vendor and code; no CN) |
| Subject alternative names | none |
| Validity | 2020–2030 (years only) |
| Key | RSA 2048, exponent 65537 |
| Signature | `sha512WithRSAEncryption` |
| Basic constraints | `CA:FALSE` |
| Key usage | digitalSignature, keyEncipherment (critical) |
| Extended key usage | serverAuth, clientAuth |
| CRL distribution point | `http://crl-sub.tidalhi.fi/crl/<uuid>.crl` |

Consequences:

- **Hostname verification cannot succeed.** There is no CN or SAN to match. Disable
  hostname/IP matching and authenticate the receiver another way (5.3).
- **Public trust stores cannot verify it.** "TIDAL TS CA" is a private CA.
- **The subject cannot identify a unit.** It contains only a vendor and a code, with no
  device-unique attribute [O]. Whether certificates or keys are shared across units is
  unknown [U]: devices can share a subject and still have distinct keys. A leaf pin
  authenticates possession of the enrolled certificate's key and nothing more about
  physical identity. Comparing certificates from several units would settle it (Q9).
- **Official clients may check revocation [S]/[I].** The SDK exposes `RegisterCertificate`,
  `VerifyCertificate`, `RegisterCRL` and `AddCRL`. `ScSessionManager` holds a PEM
  `X509 CRL`, and the app embeds a CRL URL with the same host and path as the
  certificate's distribution point (but `https`). No "TIDAL TS CA"
  certificate was found in the app's dex files or native library [S]. The official
  chain-validation policy is unknown [U].
- **[O]** E18 returned one presented certificate from each receiver. Both reported issuer TIDAL TS CA, no SAN, serverAuth EKU and system verify code21. The WiiM leaf matched prior pins; Denon leaf differed. Denon validity years2021–2031. No Denon upgrade/admission. Same-vendor per-unit sharing and official enforcement remain **[U]**. E18.

### 5.3 Trust strategies for implementations

Choose one before sending anything that identifies the account. The probe sends
`sessionCredential` only after verifying its pin.

1. **Trust on first use, pinned leaf (probe default).** On a trusted LAN, connect once,
   record SHA-256 of the DER leaf certificate with the receiver's TXT `id`, and require
   an exact match on later connections. On mismatch, stop and require explicit user
   re-enrollment. A firmware update may change the certificate [U].
2. **Chain validation to TIDAL TS CA.** This requires a CA certificate that you have
   authenticated independently, for example extracted from an official client build or
   matched against a fingerprint obtained through a channel you trust. Validate the
   chain with hostname checking disabled, require EKU serverAuth, and optionally check
   the CRL. Certificates a receiver presents are only chain-building material. Trusting
   a CA taken from a receiver's own handshake is first-use trust at the CA level, and
   gives no more assurance than option 1. Not done in this project: no CA certificate
   has been located [U].
3. **Accept any certificate.** This sends the account ID to anything answering on that
   address. Use only in throwaway lab settings.

Whatever you choose, keep the TLS library's handshake verification. Only override
chain and hostname validation. Pinning is meaningful only because the handshake proves
possession of the pinned key: in TLS 1.3 through the `CertificateVerify` signature, and
in TLS 1.2 through the `ServerKeyExchange` signature (ECDHE) or RSA key transport [E].
See [16.4](#164-platform-notes) for per-platform recipes. The legacy probe checks its pin after WebSocket upgrade, before admission. The recovery owner verifies it before HTTP upgrade; loopback rejection tests confirm no HTTP/admission on mismatch. See reconnecting.py and local tests; this is implementation behavior, not an official policy observation. The reference flow checks after TLS and before upgrade. Checking inside
the TLS handshake callback is stricter still.

## 6. WebSocket layer

### 6.1 Upgrade

Official Android request, header values sanitized [O]:

```http
GET / HTTP/1.1
Connection: Upgrade
Host: <IPV4>:<PORT>
Sec-WebSocket-Key: <base64 of 16 random bytes>
Sec-WebSocket-Version: 13
Upgrade: websocket
User-Agent: WebSocket++/0.8.2
```

Receiver response [O]:

```http
HTTP/1.1 101 Switching Protocols
Connection: Upgrade
Sec-WebSocket-Accept: <base64>
Server: WebSocket++/0.8.1
Upgrade: websocket
```

- Path `/` [O]. Other paths are untested [U].
- No `Origin`, `Sec-WebSocket-Protocol`, `Sec-WebSocket-Extensions`, `Authorization` or
  `Cookie` header [O].
- The probe used its WebSocket library's default upgrade headers (not captured), with
  compression disabled, and was accepted [O]. Those defaults differ from WebSocket++'s,
  so the receiver does not appear to require the official `User-Agent` [I].
- Do not offer `permessage-deflate`. The receiver negotiated no extension, and the
  probe disabled compression [O]. Whether an offered-but-declined extension causes
  problems is untested [U].

### 6.2 Framing

All [O], from decrypted Android traffic:

- Each application message is exactly one **text frame** (opcode `0x1`) with FIN set.
  No fragmentation and no RSV bits were seen.
- Controller frames are masked and receiver frames unmasked, as RFC 6455 requires [E].
- Inbound message sizes ranged from 67 bytes (`notifyRequestResult`) to 1030 bytes
  (`notifyMediaChanged`). The probe allowed 2 MiB without incident.
- The official client logs "Illegal protocol: opcode is not TEXT" for non-text data
  frames [S]. Never send binary frames.

### 6.3 Keepalive

| Property | Value |
| --- | --- |
| Who pings | Controller → receiver [O] |
| Interval | 5.0 s (median 5.001 s, Android) [O] |
| Payload | 4 bytes; the pong echoes them [O] |
| Pong latency | about 10–80 ms [O] |
| First ping | Immediately after the 101 response, before `startSession` [O] |
| Receiver pings | None seen in captures of about 150 s and 180 s [O] |
| Official pong timeout | The SDK has an `OnPongTimeout` handler [S]; value unknown [U] |
| Idle connection without pings | Unknown [U] |

The probe used its library keepalive (a ping every 5 s, each allowed 15 s for its
pong) and held connections for several minutes [O]. Measured from the last pong,
a dead connection is therefore detected after about 20 s.

### 6.4 Closing

- The probe closed with a normal WebSocket close and no `endSession`. The session and
  playback continued, and the next probe rejoined the same session [O].
- Receiver-initiated close codes and reasons were never seen [U].

## 7. Message model

### 7.1 Envelope

Every message is a JSON object whose `command` string names it [O].

| Class | Direction | Naming | Correlation |
| --- | --- | --- | --- |
| Request | Controller → receiver | verb (`play`, `pause`, ...) | integer `requestId` [O] |
| Admission | Controller → receiver | `startSession` | no `requestId` [O]; answered by `notifySessionStarted` |
| Notification | Receiver → controller | `notify*` | none, except `notifyRequestResult.requestId` [O] |
| Receiver-initiated request | Receiver → controller | `requestQueueItems` [S] | `queueRequestId` [S]; for local queues only [I] |

Ignore unknown fields. Log unknown commands with redaction and do not fail on them.

### 7.2 Request IDs

- `requestId` is a JSON integer chosen by the controller and echoed in
  `notifyRequestResult` [O].
- Android used 8 and 9 on one long-lived connection; lower values were presumably used
  before the capture began. Each probe connection started again at 1 [O]. Results were
  never misrouted between connections, which is consistent with per-connection scope
  [I]. The SDK has a `CreateRequestId` routine [S].
- Results reach only the requesting connection [O]: an observer attached during
  Windows and Android commands received their state changes but no
  `notifyRequestResult`.
- Recommendation: process-unique IDs across connection generations; deliberate reuse is an explicit experiment option only. Report unmatched results; never silently match an old result to a new pending request. Recovery owner.

### 7.3 Serialization

- Official messages in both directions use json11 style: keys sorted, separators
  `", "` and `": "`, for example `{"command": "pause", "requestId": 8}` [O].
- Key order is not significant. The probe sent `startSession` keys in a different
  order (`command, appId, appName, sessionCredential`) and was admitted [O].
- Compact serialization admitted successfully in one E24 WiiM trial **[O]**;
  general parsing tolerance remains **[U]**. E24.
- Receiver progress/duration and sampled request/result IDs are integral **[O]**;
  Windows seek position can be fractional. Volume level is numeric. Preserve
  observed types without inferring a complete accepted domain. [Fixtures](../fixtures/observed/wiim-official-messages.json).
- Text is UTF-8 [O].

### 7.4 Message catalog

All observed command shapes below are from WiiM5.2.830031; Android2.212.0 and
Windows2.43.2.0 reference scope differs by row. [Observed fixtures](../fixtures/observed/wiim-official-messages.json),
Stage2, Stage3 and the
matrix give attempts, sources and qualifications.

| Family | Status and scope | Details |
| --- | --- | --- |
| startSession; notifySessionStarted | **[O]** official/probe, both joined values sampled | §8 |
| play/pause/seek/next/previous | **[O]** both official clients; probe subset | §9 |
| stop | **[S/O]** Windows static schema, probe Stop0/IDLE; official UI unknown | §9.2 |
| setVolume/setMute | **[O]** official captures; effect and vendor-mute caveats | §9.3 |
| selectQueueItem/setRepeatMode/setShuffle/refreshQueue | **[O]** official; per-client gaps retained | §9.4 |
| loadCloudQueue | **[O]** both official clients; no independent bootstrap | §13 |
| resumeSession/endSession and lifecycle notifications | **[S/O]** static plus scoped live probe/official end cases | §8.5 |
| notifyQueueChanged/notifyQueueItemsChanged/notifyMediaChanged/notifyPlayerStatusChanged/notifyDeviceStatusChanged/notifyRequestResult | **[O]** receiver snapshots/events | §10 |
| updateServerInfo | **[S]** schema; no captured E7 use | §13 |
| loadLocalQueue/loadMedia/requestQueueItems/respondQueueItems | **[S]** partial schemas; conditional prerequisites unknown | §13.4 |
| notifyPlaybackError/notifyQueueServerError/notifyContentServerError | **[S/U]** names known, live family triggers incomplete/gated | §14 |

## 8. Session admission

### 8.1 `startSession`

```json
{"appId": "tidal", "appName": "TIDAL", "command": "startSession", "sessionCredential": "<ACCOUNT_ID>"}
```

| Field | Type | Value | Evidence |
| --- | --- | --- | --- |
| `command` | string | `"startSession"` | [O] |
| `appId` | string | `"tidal"` | [O] |
| `appName` | string | `"TIDAL"` | [O] |
| `sessionCredential` | string | Account's numeric TIDAL user ID in decimal | [O] |

- The official Android admission contained exactly these four fields [O]. The probe
  built the message itself in eight fresh processes, and every one was answered.
  Runs 4, 5 and 8 used no captured material at all; they took the user ID from an
  existing Perigee login's metadata [O].
- **No OAuth token, cookie or secret is sent** [O]. Any authenticated TIDAL client can
  read the user ID [E]: for example, TIDAL's OAuth token responses and session
  endpoints return it. Milestone 1 read it from an existing Perigee login's metadata
  [O].
- Untested by design [U]: another account's ID, malformed or missing fields, other
  `appId`/`appName` values, and leading zeros. Wrong-account and brute-force requests
  were deliberately not sent.

### 8.2 `notifySessionStarted`

```json
{"command": "notifySessionStarted", "joined": true, "sessionId": "<SESSION_ID>"}
```

| Field | Type | Meaning | Evidence |
| --- | --- | --- | --- |
| `joined` | boolean | `true`: attached to an existing session. `false`: see below. | [O] values; [I] meaning |
| `sessionId` | string (decimal digits) | Session identity | [O] |

The response arrived 5–50 ms after `startSession` [O].

**What `joined: false` means [I], strongly supported.** Run 6 received `joined: false` with session
ID *S2*, followed by two `notifyDeviceStatusChanged` and nothing else before the probe
disconnected by design. Android reselected the receiver about 3.4 minutes later
(16:21:22 UTC). Run 7 (16:22:01 UTC) then received `joined: true` for the **same S2**,
IDLE with no queue, and run 8 later joined S2 again. The prior session (*S1*, runs
1–5) had disappeared during about 22 minutes of pause and a Windows local-playback
test.

The interpretation consistent with all of this: `joined: false` means "no session
existed, so this `startSession` created one". The new session persists after its
creator disconnects. It is not a rejection. Confirm with a controlled test
([17](#17-open-questions-and-next-experiments), Q3).

Implementation guidance:

- Receiving `notifySessionStarted` means the receiver answered the admission; it does
  not by itself confirm attachment to existing playback. Until Q3 is settled, treat
  `joined: false` as "no existing session was joined" and nothing more: report it,
  issue no transport command automatically, and wait for state. Do not assume a player
  state: run 6 received no player status before it disconnected, and run 7, joining
  the same session later, saw IDLE. The probe takes the most conservative course and
  exits with code 4.
- Treat a missing `notifySessionStarted` within your admission timeout (the probe used
  15 s) as an admission failure. Close and report it.
- [S] The SDK's session status holds `mJoined`, `mSessionId`, `mState` and `mError`.
  Its states are STARTING, STARTED, START_FAILED, RESUMING, RESUMED, RESUME_FAILED,
  SUSPENDED, ENDING, ENDED, CLOSED and IDLE. A native key named `suspended` exists, so
  some session messages may carry it [U].

### 8.3 Initial snapshot

Immediately after `notifySessionStarted`, in the same burst (within about 7 ms), the
receiver sends its current state [O]. The order varied:

| Case | Sequence | Seen in |
| --- | --- | --- |
| Active queue | SessionStarted → QueueChanged → DeviceStatusChanged → MediaChanged → PlayerStatusChanged | Probe runs 1–5; Android reconnect |
| Active queue, alternate order | SessionStarted → QueueChanged → MediaChanged → PlayerStatusChanged → DeviceStatusChanged | Probe run 8 |
| IDLE session | SessionStarted → DeviceStatusChanged → PlayerStatusChanged (IDLE, 0, 0) | Probe run 7 |
| `joined: false` | SessionStarted → DeviceStatusChanged → DeviceStatusChanged (then the probe disconnected) | Probe run 6 |

All rows are [O]. A second `notifyPlayerStatusChanged` with progress about 500 ms
later sometimes followed the snapshot one within 0.1 ms [O].

Rules:

- Do not depend on order. Apply each message to its own part of the state.
- Keep admission and snapshot readiness separate. Admission succeeds when
  `notifySessionStarted` arrives. There is no end-of-snapshot marker, and which parts
  arrive depends on the session: an IDLE session sends no queue or media, and run 6
  received only device status before disconnecting [O]. Track which sub-states are
  known. A short quiet period works as a readiness signal: for example 250 ms without
  new snapshot messages, capped at 2 s (observed bursts finished within about 7 ms).
  After that, show the remaining parts as unknown rather than inventing defaults.
  Enable transport controls once admission has succeeded and a player state is known.
- Do not request state. No query command was observed or needed: state is pushed [O].

### 8.4 Session lifetime

**[O]** E4 five-minute paused retention:300.126s, same session/queue/item/position.
E17 completed a300.077s known-controller-detached interval with the same session
and queue and a natural item change. Neither establishes absence of unknown
controllers or audible continuity. E4 ten/twenty-minute variants are inconclusive
because official-client detachment cannot be proved. A separate1200.193s trial
with a2.726s midpoint attachment ended joined:false; it does not isolate a reset
timer. Detachment and lifecycle evidence.

**[O/I/U]** In E3, A joined:false and B joined:true with the same non-null session
1.750s later; A received a player/device snapshot rebroadcast at B admission.
This supports new-session creation in that case, not an unconditional meaning
for every joined:false. E3.
General expiry, reboot/address-change behavior and cross-account rules remain unknown.

### 8.5 `resumeSession` and `endSession`

**[S/O]** Windows static construction recovered `resumeSession` with `sessionId` only (besides command), without requestId. [Lifecycle fixtures](../fixtures/observed/wiim-lifecycle-messages.json). Two valid probe
trials returned notifySessionResumed/snapshots; two invalid trials returned
notifySessionError1102. Both used a loaded session with a successful Pause control.
The earlier empty-session Pause1002 case sent no resume. Runtime official resume
was not captured. E15 cases,
fixed-tooling repeat.

**[O]** Android disconnect emitted endSession(sessionId,stopCasting); the two-probe Stage2 experiment
used the live Android-created session, with both joined:true0.7s apart. Session
end was shared, so endSession is not a demonstrated harmless per-controller leave.
End evidence. **[U]** A distinct protocol
non-destructive leave/ownership-transfer method remains unresolved. Recommendation:
leave by terminally closing the socket; never send endSession implicitly.

## 9. Playback control

### 9.1 `play` and `pause`

```json
{"command": "pause", "requestId": 1}
{"command": "play", "requestId": 2}
```

Both carry only `command` and `requestId` [O]. Official Android sent exactly these
forms [O].

**Responses [O].** The receiver emits the new player state and a result:

```json
{"command": "notifyPlayerStatusChanged", "duration": 366000, "playerState": "PAUSED", "progress": 255791}
{"command": "notifyPlayerStatusChanged", "duration": 366000, "playerState": "PAUSED", "progress": 255791}
{"command": "notifyRequestResult", "requestId": 1, "resultCode": 0}
```

Observed orderings:

| Command | Ordering | Instances |
| --- | --- | --- |
| `pause` | PAUSED → PAUSED (duplicate, within about 2 ms) → result | 7 of 7 (6 probe, 1 Android) |
| `play` | PLAYING → PLAYING → DeviceStatus → result → PLAYING (progress advancing) | 1 (probe run 3) |
| `play` | PLAYING → result → DeviceStatus → PLAYING | 2 (probe runs 4, 5) |
| `play` | PLAYING → result → PLAYING → PLAYING → DeviceStatus | 1 (Android) |

So **state usually arrives before the result**, duplicates are normal, and `play`
brings a `notifyDeviceStatusChanged` [O].

**Latency [O]** (send until result plus fresh matching state, probe clock):

| Command | Samples (ms) |
| --- | --- |
| `pause` | 8.3, 8.4, 11.5, 11.8, 14.7, 47.2 |
| `play` | 115.2, 115.9, 1220.4 (resume after about 4.5 minutes paused) |

These are individual lab observations, not service-level guarantees.

**Completion algorithm (recommended).** It works with any ordering:

1. Acquire the connection's writer (writes are serialized), then check that the
   connection is still accepting commands.
2. Record the current notification sequence number *s0* and register a pending entry
   for `requestId`, with no yield between these steps and the start of the send.
3. Send the request. A failed or stalled send means the outcome is unknown: retire
   the connection and report the command as unconfirmed.
4. Complete when both hold: a `notifyRequestResult` with the same `requestId` has
   arrived, and a `notifyPlayerStatusChanged` with sequence number greater than *s0*
   and the desired `playerState` has arrived. Either may arrive first. Latch the state
   condition when it is first met: a later change, such as another controller resuming
   before your result arrives, must not undo it.
5. If `resultCode != 0`, report rejection with the code. Do not wait for state.
6. On timeout (the probe used 15 s), report "unconfirmed" with the last known state.
   **Do not resend automatically.** Inspect state and let the user decide.

Confirmation means the receiver accepted the request and the desired state was
observed after sending began. A notification already in flight when the send started
can satisfy the state condition. When other controllers are active, your command may
not be the only cause of that state.

**[O/U]** E9 sampled Pause while paused, repeated Play while playing, and
controls sent against last-observed IDLE/BUFFERING. Stop produced IDLE; both
probe Play and one official Windows Play while IDLE returned0 without changing
IDLE. ACK0 alone does not mean playback started. BUFFERING/Play then cleanup
Pause retained an old-item counter (10.1.1), whereas BUFFERING/Pause yielded
PAUSED0. These short windows do not establish a universal state table or receiver
state at command arrival. E9,
official IDLE case.

### 9.2 `stop`, `seek`, `next`, `previous`

**[O]** Both official clients sent `seek(position,requestId)`, `next(requestId)`
and `previous(requestId)`; seek is milliseconds, with a fractional Windows sample.
Do not substitute `progress` for `position`. **[S/O]** Static Windows Stop is
`stop(requestId)`; one probe Stop0 from PAUSED produced IDLE. Official Stop UI
support remains **[U]**, not unsupported merely because sampled screens lacked it.
E5, [official fixtures](../fixtures/observed/wiim-official-messages.json),
E9.

### 9.3 Volume and mute

**[O]** Recovered commands are `setVolume(level,requestId)` and
`setMute(mute,requestId)`. Windows level.04/result0 matched vendor4; historical
.14 matched14. Connect mute true/false was captured in Windows; vendor mute stayed0,
while the app also changed level0/.14. No audible-mute conclusion. One malformed
cleanup using `volume` instead of `level` returned0 without intended effect.
Recommendation: distinguish ACK from fresh state and external effect. Range endpoints
and uniform vendor mapping remain **[U]**. D features,
Stage3 volume analysis. A WiiM sends no device report after a controller's
`setVolume`/`setMute` (§25).

### 9.4 Queue navigation and modes

**[O]** `selectQueueItem(mediaInfo,requestId)` (Windows also carries policy; itemId is nested inside mediaInfo), `setShuffle(shuffle,requestId)`,
`setRepeatMode(repeatMode,requestId)` and `refreshQueue(queueId,requestId)` were
captured. Both clients explicitly set ALL/shuffle; Android ONE/OFF were captured
in Stage2, Windows explicit ONE/OFF remain untested. Windows cloud-load
queueInfo.repeatMode was lowercase `off`, while receiver snapshots were `OFF`;
preserve case by field/context. [Fixtures](../fixtures/observed/wiim-official-messages.json),
matrix.

**[O]** Windows cloud PATCH reorder204, PUT add200, DELETE remove204 were followed
by refreshQueue0 and receiver REFRESH_REQUESTED. D's conditional move/inverse204
restored the exact47-item disposable queue order. Android queue edits are untested;
independent interactive probe queue editing is unimplemented. **[I]** Cloud service
stores the queue; the receiver owns active playback state and queue selection.
E8, E14.

## 10. Notification reference

All examples are sanitized.

### 10.1 `notifyPlayerStatusChanged`

```json
{"command": "notifyPlayerStatusChanged", "duration": 366000, "playerState": "PLAYING", "progress": 209398}
```

| Field | Type | Meaning |
| --- | --- | --- |
| `playerState` | string | `IDLE`, `BUFFERING`, `PLAYING`, `PAUSED` observed [O]. The SDK also has UNKNOWN [S]. `STOPPED` was never observed [U]. |
| `progress` | integer, ms | Position in the current item at send time [O] |
| `duration` | integer, ms | Duration of the current item. 0 when IDLE. Whole seconds in all samples [O]. |

Cadence and behavior [O]:

- **While PLAYING:** about two updates per second (interval median 504 ms, mean
  520 ms, 5th–95th percentile 497–556 ms; n = 1129). The most common `progress` step
  was 511 ms. Over 10–80 s streaks `progress` tracked wall-clock time (median ratio
  1.0002).
- **While PAUSED or IDLE:** no periodic updates. The PAUSED transition arrives twice;
  then nothing until the next change. One pause lasted 110 s with no messages.
- **Resume:** the first PLAYING repeats the paused `progress`; advancing updates follow.
- **Track change** (natural progression, run 4):

  | t (ms) | Message |
  | ---: | --- |
  | 25451 | PLAYING progress=365250 duration=366000 (old track) |
  | 25903 | `notifyMediaChanged` (new item, `duration` 182000 in metadata) |
  | 25904 | BUFFERING progress=365250 duration=366000 (**stale**) |
  | 25906 | PLAYING progress=365250 duration=366000 (**stale**) |
  | 26421 | PLAYING progress=511 duration=182000 |

  Player status lagged the media change by about 500 ms [O]; see 10.1.1.
- **Queue load:** IDLE (0, 0) → PAUSED (0, *d*) → BUFFERING → BUFFERING → PLAYING (0)
  → PLAYING (511) ...; see [11.4](#114-observed-transition-sequences).

#### 10.1.1 Position display (implementation advice)

**[O/I]** In E14's natural188000ms→188000ms transition the first lower,
new-item-attributed progress arrived513.203ms after media change. Status has no
item identity, so association is inferred; duration equality cannot validate it.
E14.

**[O]** A separate E9 sequence was PLAYING37059/270000 → official Next → IDLE0/0 →
new media → BUFFERING0/432000 → probe Play ACK0 → probe Pause → PAUSED37570/270000.
The same new item still had PAUSED(37570/270000), 45.614005s later. **[I]** That counter
and duration belong to the preceding item; importantly, they returned *after* an
initial zero/new-duration status. In the contrasting BUFFERING/Pause case,
PLAYING21084/173000 → PLAYING21595/173000 → IDLE0/0 → new media → BUFFERING0/270000 →
PAUSED0/270000. E9 sequences.

**Recommendation:** separate raw state from position-display certainty. On media
change reset certainty. A lower counter, zero, matching duration or a first snapshot
is a heuristic, not item-binding proof; do not permanently restore trust on that
single sample. Watch subsequent progression and state/duration consistency, and
withdraw the displayed position when a stale counter returns. No complete detector
is established, especially for equal-duration tracks or paused playback.

A bounded UI timer (for example2s) may replace a hidden position with an explicitly
*approximate* one; it cannot certify freshness. It must fire even without further
notifications. The observed513.203ms natural delay is not a convergence bound:
stale progress persisted while paused in the BUFFERING/Play case. If a UI elects
to extrapolate a plausible position while PLAYING, use elapsed monotonic time and
re-anchor on each observation while retaining the uncertainty marker. These are
implementation recommendations, not receiver guarantees.

### 10.2 `notifyQueueChanged`

```json
{"command": "notifyQueueChanged", "queueInfo": {"maxAfterSize": 10, "maxBeforeSize": 10, "queueId": "<QUEUE_ID>", "repeatMode": "OFF", "shuffled": false}}
```

| Field | Type | Observed |
| --- | --- | --- |
| `queueInfo.queueId` | string (UUID) | Changes when a controller loads new content [O] |
| `queueInfo.repeatMode` | string | `"OFF"` only [O]; see 9.4 |
| `queueInfo.shuffled` | boolean | `false` only [O] |
| `queueInfo.maxBeforeSize` | integer | 10 [O] |
| `queueInfo.maxAfterSize` | integer | 10 [O] |

- No item list is included [O]. To show a full queue, a controller needs the cloud
  queue service and the account's credentials [I]. For "now playing", use
  `notifyMediaChanged`.
- `maxBeforeSize`/`maxAfterSize` together with the SDK's `QueueItemsRequest`
  (`beforeSize`, `afterSize`, `itemId`, `queueId`, `requestQueueId`) [S] suggest the
  receiver works with a window of up to N items around the current one [I].
- The SDK's `QueueInfo` model also has `PlaybackPolicy {canNext, canPrevious}` [S].
  It was not present on the wire [O].
- Sent in every snapshot with an active queue, and when a controller loads a queue [O].

### 10.3 `notifyMediaChanged`

```json
{
  "command": "notifyMediaChanged",
  "mediaInfo": {
    "customData": "{\"audioMode\": \"STEREO\", \"audioQuality\": \"LOSSLESS\", \"bitDepth\": 16, \"codecs\": \"flac\", \"sampleRate\": 44100, \"trackRadioSupported\": true}",
    "itemId": "<ITEM_ID>",
    "mediaId": "<TRACK_ID>",
    "mediaType": 0,
    "metadata": {
      "albumTitle": "<album>",
      "artists": ["<artist>"],
      "duration": 366000,
      "images": {
        "high": {"height": 1280, "url": "https://resources.tidal.com/images/<a>/<b>/<c>/<d>/<e>/1280x1280.jpg", "width": 1280},
        "low": {"height": 320, "url": "https://resources.tidal.com/images/<a>/<b>/<c>/<d>/<e>/320x320.jpg", "width": 320},
        "medium": {"height": 640, "url": "https://resources.tidal.com/images/<a>/<b>/<c>/<d>/<e>/640x640.jpg", "width": 640}
      },
      "title": "<title>"
    },
    "properties": {"active": "false", "original_order": "3", "source_id": "<SOURCE_ID>", "source_type": "playlist"}
  }
}
```

| Field | Type | Notes |
| --- | --- | --- |
| `itemId` | string (UUID) | Queue item; a new value for the same track in another queue [O] |
| `mediaId` | string (digits) | TIDAL track ID [I] |
| `mediaType` | integer | `0` observed [O]; [S] 0 = music track, 1 = video |
| `metadata.title`, `albumTitle` | string | [O] |
| `metadata.artists` | array of strings | One or two entries seen [O] |
| `metadata.duration` | integer, ms | [O] |
| `metadata.images` | object keyed `low`, `medium`, `high` | Each has `url` (always) and `width`/`height` (absent on some items) [O]. Sizes 320, 640 and 1280 px. URLs are public `resources.tidal.com` paths (an image UUID with `-` replaced by `/`) and carried no query string [O]. |
| `customData` | string containing JSON | Optional; three variants (below) [O] |
| `properties` | object of string values | Optional; present only on the first Android-created queue [O] |

`customData` variants [O]:

| Variant | Example content | When seen |
| --- | --- | --- |
| Absent | – | First `notifyMediaChanged` after a Windows load |
| Load parameters, compact JSON | `{"enableTrackRadio":true,"enableAudioNormalization":true,"countryCode":"<CC>"}` | First `notifyMediaChanged` after an Android load |
| Stream information, json11 style | `{"audioMode": "STEREO", "audioQuality": "LOSSLESS", "bitDepth": 16, "codecs": "flac", "sampleRate": 44100, "trackRadioSupported": true}` | About 50–225 ms later, and in every snapshot |

The load-parameter variant is formatted differently from everything the receiver
generates. The likely explanation is that the loading controller supplies it and the
receiver relays it verbatim, then replaces it with its own stream report once
playback starts [I]. Stream reports seen: `LOSSLESS`/`flac`/16-bit/44100 Hz, and once
`LOW`/`mp4a.40.5` (HE-AAC) with `bitDepth: 0` and `sampleRate: 0` on one track [O].
Why that track played as LOW was not investigated [U].

The SDK's `MediaInfo` model also has `PlaybackPolicy {canNext, canPrevious}` and
`srcUrl` (a URI) [S]. Neither appeared on the wire [O].

A load produces **two** `notifyMediaChanged` messages for the same item: the first
without stream information, the second with it [O]. A repeated `itemId` is an update
of the current item, not a new track. Every observed message carried the complete
media description, so replace `mediaInfo` as a whole (recommended policy). Whether
omitting an optional field (`customData`, `properties`) means removal is untested [U];
whole replacement treats it as removal.

### 10.4 `notifyQueueItemsChanged`

```json
{"command": "notifyQueueItemsChanged", "queueInfo": {"maxAfterSize": 10, "maxBeforeSize": 10, "queueId": "<QUEUE_ID>", "repeatMode": "OFF", "shuffled": false}, "reason": "REFRESH_REQUESTED"}
```

- Seen twice, both during an Android playlist load, about 40 ms and 440 ms after the
  new queue appeared [O]. Not seen for Windows loads [O].
- `reason` values: `REFRESH_REQUESTED` [O]; `ITEM_DELETED`, `REPEAT_MODE_CHANGED` and
  `SHUFFLE_CHANGED` [S].
- Meaning [I]: the queue contents or ordering changed, so controllers showing the
  queue should refetch their item window.

### 10.5 `notifyDeviceStatusChanged`

```json
{"command": "notifyDeviceStatusChanged", "volume": {"level": 0.14, "mute": false}}
```

- `volume.level`: float. Observed only as 0.14, while the WiiM vendor API reported
  14 of 100 [O]; a 0.0–1.0 scale is inferred [I].
- `volume.mute`: boolean [O].
- Sent in every snapshot, after `play` transitions, when another controller joins,
  during loads, and twice after a `joined: false` admission [O]. The volume did not
  change during testing [O]. Volume-change notifications are expected but unobserved
  [U].

### 10.6 `notifyRequestResult`

```json
{"command": "notifyRequestResult", "requestId": 1, "resultCode": 0}
```

- Only `resultCode: 0` was observed, nine times for the probe and twice for Android
  [O].
- The native vocabulary includes `requestedCommand` and `errorCode` [S]. Failure
  results may name the failed command and carry an SDK error code [I]; see
  [14.1](#141-error-codes).
- Delivered only to the requesting connection [O].

### 10.7 Static-only notifications

Historical heading retained for incoming links. SessionResumed/Ended/Error are
now **[O]** in scoped E15 trials (§8.5); session-error1102 and ended.suspended were
captured. Remaining playback/cloud error and local-queue families are **[S/U]**.
The table's semantic names remain static leads unless §8.5 supplies an observation.
Stage2, Stage3 E15.

| Notification | Probable meaning [I] | Related SDK model [S] |
| --- | --- | --- |
| `notifySessionResumed` | Answer to `resumeSession` | Session status |
| `notifySessionEnded` | Session ended (another controller's `endSession`, or a timeout) | `suspended` key exists |
| `notifySessionError` | Session-level failure | `ScErrorCode` |
| `notifyPlaybackError` | Receiver could not play an item | `Error{part = PLAYBACK, errorCode, subCode, description}` |
| `notifyQueueServerError` | Receiver could not reach or use the queue service | `ErrorPart.ACCESS_QUEUE_SERVER` |
| `notifyContentServerError` | Receiver could not reach or use the content service | `ErrorPart.ACCESS_CONTENT_SERVER` |
| `requestQueueItems` | Receiver asks the controller for items (local queue) | `QueueItemsRequest` |

Recommendation: handle names with extensible payloads; retain unrecognized fields privately. On `notifySessionEnded`,
invalidate the session and its pending requests, and do not rejoin automatically:
`startSession` would create a new session (14.3). Surface the error notifications to
the user without treating them as transport failures. Log `requestQueueItems`
(redacted) unless you implement local queues.

## 11. State model and synchronization

### 11.1 Authority

The receiver reports active session/queue/current-item/player/volume state **[O]**; cloud queue creation/editing is separately observed in E6/E8. Receiver execution authority and cloud queue storage ownership are **[I]**. Authority evidence. A controller keeps a mirror and changes it only from notifications, never
from its own command (the receiver may reject or reorder).

### 11.2 Mirror structure

```text
ConnectState {
  receiver: { id, friendlyName, modelName, protocolVersion, capability, address, port }
  connection: { phase, connectedAt, lastPongAt }
  session: { id, joined }                            // notifySessionStarted
  queue:   { queueId, repeatMode, shuffled,
             maxBeforeSize, maxAfterSize } | null    // notifyQueueChanged / notifyQueueItemsChanged
  media:   { itemId, mediaId, mediaType, title, artists, albumTitle,
             durationMs, images, customData(parsed), properties } | null   // notifyMediaChanged
  player:  { state, progressMs, durationMs, receivedAt, seq }              // notifyPlayerStatusChanged
  position: { trusted, approximate, baseline, gen }  // timing-to-media association (10.1.1); starts {false, false, none, 0}
  device:  { volumeLevel, muted }                                          // notifyDeviceStatusChanged
  sessionEnded: boolean                              // set once by notifySessionEnded; never cleared
  seq: integer                                       // increments on every inbound message
}
```

Update rules:

- Each notification replaces its whole sub-state [O: messages are complete, not deltas].
- When `queueId` changes, clear `media` until the next `notifyMediaChanged` and expect
  IDLE [O].
- When `notifyMediaChanged` repeats the same `itemId`, it updates the current item
  rather than starting a new one. Replace the media sub-state as a whole (10.3).
- Parse `customData` defensively. It is a string; it may be absent, compact JSON or
  json11-style JSON, and future variants may not be JSON at all.
- Messages on one connection arrive in order (TCP) and carry no timestamps or
  revisions [O]. Cross-connection staleness cannot be detected, so after any reconnect,
  discard the mirror and rebuild it from the new snapshot.

### 11.3 Player state machine (observed transitions)

```mermaid
stateDiagram-v2
    [*] --> IDLE
    IDLE --> PAUSED: queue loaded (progress 0)
    PAUSED --> BUFFERING: load continues
    BUFFERING --> PLAYING
    PLAYING --> PAUSED: pause (any controller)
    PAUSED --> PLAYING: play (any controller)
    PLAYING --> BUFFERING: next track
    PLAYING --> IDLE: queue replaced
    PAUSED --> IDLE: queue replaced
```

All transitions shown are [O]. Others (end of queue, errors, STOPPED) are [U].

### 11.4 Observed transition sequences

**Load into an IDLE session** (Windows selected an idle receiver; run 7). Times in these three tables are ms after the probe sent `startSession`.

| t | Message |
| ---: | --- |
| 16791 | `notifyDeviceStatusChanged` + PLAYER IDLE (0, 0): Windows joined (snapshot rebroadcast, 11.5) |
| 17072 | `notifyQueueChanged` (new `queueId`) |
| 17314 | `notifyMediaChanged` (no `customData`) |
| 17314 | PAUSED (0, *d*), then BUFFERING (0, *d*) |
| 17540 | `notifyMediaChanged` (stream `customData`) |
| 18657 | `notifyDeviceStatusChanged` |
| 18826 | BUFFERING |
| 18980 | PLAYING (0) |
| 19792 | PLAYING (511) and periodic updates |

**Replacing a paused queue** (Android started a playlist; run 7):

| t | Message |
| ---: | --- |
| 216924 | `notifyQueueChanged` (new `queueId`) |
| 216924 | PLAYER IDLE (0, 0) |
| 216965 | `notifyQueueItemsChanged` (`REFRESH_REQUESTED`) |
| 217023 | `notifyMediaChanged` (load-parameter `customData`), then PAUSED (0) and BUFFERING |
| 217076 | `notifyMediaChanged` (stream `customData`) |
| 217182 | `notifyDeviceStatusChanged` |
| 217365 | `notifyQueueItemsChanged` (`REFRESH_REQUESTED`) |
| 218567 | BUFFERING |
| 218723 | PLAYING (0) |

**Takeover while playing** (restarted Windows selected the playing receiver; run 7):

| t | Message |
| ---: | --- |
| 299315 | Snapshot of the **existing** queue, item and player (Windows joined) |
| 299316 | `notifyDeviceStatusChanged` |
| 299551 | `notifyQueueChanged` (**new** `queueId`), PLAYER IDLE (0, 0) |
| 299600 | `notifyMediaChanged` (no `customData`), PAUSED (0), BUFFERING |
| 299651 | `notifyMediaChanged` (stream `customData`) |
| 301577 | PLAYING (0) |

In every observed load, the first item started at position 0 [O].

### 11.5 Snapshot rebroadcast

When another controller joins, already-attached controllers receive a fresh snapshot.
For an active queue that is `notifyQueueChanged`, `notifyMediaChanged`, player status
and device status; for an IDLE session it is device status and player status
[O, three instances in run 7, correlated with Android and Windows joins]. Causation
is inferred from timing [I]. One similar burst in run 4 had no recorded trigger [O].
Treat snapshots as idempotent; they are not new events.

## 12. Multiple controllers

- Several controllers (up to three tested) can be attached at once. All receive the
  same notifications [O].
- Commands are not echoed to other controllers; they see only the resulting state [O].
- `notifyRequestResult` goes only to the requester [O].
- **Attach versus takeover is the controller's choice [I].** Android rejoined after a
  Wi-Fi drop with `startSession` only, and playback continued unchanged [O]. Windows,
  when restarted and pointed at a playing receiver, joined and about 240 ms later
  loaded its own queue: a new `queueId` and position 0 [O]. Nothing in the protocol
  forced that replacement [I]. To attach transparently, send only `startSession` and
  issue no load.
- Official clients render other clients' queues imperfectly. Android showed stale and
  then blank metadata and a stale play icon for a Windows-created queue, while its
  transport controls still worked [O]. Render from `notifyMediaChanged`, which always
  carried complete metadata [O].
- No presence, controller-list or ownership information appeared in the measured
  exchanges [O]; whether other flows carry it is unknown [U]. As far as observed, the
  one run-B conflict applied Play then Pause although Pause was invoked first
  (host pre-send skew0.105ms): PLAYING×3→PAUSED×2 before cleanup **[O]**.
  Both applied serially in receiver order; last-applied state won in that case,
  and order differed from invocation order. Run C was inconclusive: no PLAYING,
  PAUSED1625→IDLE0/duration0→same-item media→PAUSED1625→media. Competing explanations
  are interrupted start and expired delegated credential **[I/U]**. D's later
  same-queue post-expiry Next+Play worked on a different item, without isolating cache
  or active credentials. Sampled mirrors at0.8s cannot characterize the conflict.
  Raw sequences and ACK-timestamp caveat.
- **[U]** Named controller presence and non-destructive protocol leave remain unmet
  requirements. Process departure/socket closure evidence is not a roster API.
  E13.

## 13. Starting playback

### 13.1 What is known

**[O]** Official Android and Windows loadCloudQueue messages and Windows runtime
cloud request bodies were recovered. These establish reference behavior, not
independent authorization/bootstrap. Android Java HTTP observation disturbed UI
state twice; no unchanged third attempt. Android runtime bodies remain **[U]**;
Retrofit/DTO construction is **[S]**. E6.

**[O]** Windows POST `https://connectqueue.tidal.com/v1/queues` returned200;
body keys were items/properties/repeat_mode/shuffled; items carried media_id/type/
properties. Queue edits use PATCH/PUT/DELETE as §9.4. The controller then sends
loadCloudQueue with requestId, queueInfo, currentMediaInfo, position, autoplay,
contentServerInfo and queueServerInfo. Nested authInfo is significant; the old
flat hypothetical schema is superseded by [observed fixtures](../fixtures/observed/wiim-official-messages.json).
Unknown values in fixtures are intentionally not usable templates.

### 13.2 Credential delegation and renewal

**[O]** Android content/queue header-auth values matched. Credential paths include
contentServerInfo.authInfo.headerAuth, nested oauthServerInfo.authInfo.oauthParameters
accessToken/refreshToken, queueServerInfo.authInfo.headerAuth and an unreviewed
contentServerInfo.queryParameters value. Android accessToken is in bucket>=64,
refreshToken in bucket<16. No values/prefixes/exact lengths are published.
**[U]** Presence of refreshToken does not prove usable receiver refresh authority.
Credential inventory.

**[O]** E7 captured an accepted Windows delegation at00:34Z with decoded
access-expiry minute01:10Z and matching queue; Next0 at01:11:00 produced a new
item47.125ms later, followed by BUFFERING→PLAYING. Windows refresh200 at01:11:01
was proactive in the observed HTTP stream (no preceding4xx) and its new credential
was used in later Windows HTTP. Correlation uses responseReceived UTC, not the
later body retrieval. The00:43–01:16Z Connect observer captured0 outbound frames
and0 updateServerInfo. **[O]** The volume sequence at00:57:53–00:58:04Z consists
of21 notifyDeviceStatusChanged events with20 magnitude0.02 steps. The user reports
physical knob control, not TIDAL, on2026-10-05. **[I]** That specific event cannot
carry Connect credentials, resolving its updateServerInfo confound. This is a
known physical-control example, not a unique fingerprint. **[I/U]** Original
delegation still active at01:11Z remains inferred without receiver credential
observation; other unseen controllers cannot generally be excluded. Receiver
fetch/cache, autonomous refresh and later credential use remain unknown. Q15 is
Blocked on refresh/use correlation; continuity is not renewal proof. Expiry
claims are not signature validation. E7,
user notes.

**[O/I/U]** Android load1003 took full effect by queue/item and PLAYING within1991ms;
the result arrived31.021ms after immediate refreshQueue. Supersession is a competing
explanation for DEVICE_CANCELED; credential replacement cannot be inferred.
Review.

### 13.3 Independent startup boundary

**[U]** No probe-owned OAuth→queue-create→load or long-lived receiver renewal flow
has passed. Captured Windows credentials enabled bounded laboratory queue edits;
that is not independent authentication. Account-valued session admission proves
neither cloud access nor quality entitlement. Official login/session stores and
runtime instrumentation remain research dependencies. Recommendation: separate
account authorization, cloud queue access and receiver credential delegation in
the Rust API; expose renewal as unresolved until correlated use is measured.
See ADR and results.

### 13.4 Local queues

**[S]** Android/Windows expose loadLocalQueue/loadMedia and requestQueueItems/
respondQueueItems shapes. Conditional load requirements and a usable direct-media
source remain **[U]**; no speculative live sends. Implementing a synthetic exchange
does not establish receiver support. E12 static recovery,
D static follow-up.

## 14. Errors, timeouts and recovery

### 14.1 Error codes

The SDK's `ScErrorCode` table [S]. Which codes travel on the wire (in `resultCode` or
`errorCode`) and which are client-local is unknown. The grouping below is inferred
from the number ranges [I].

| Code | Name | Probable origin [I] |
| ---: | --- | --- |
| 0 | SUCCESS | Wire (observed as `resultCode`) [O] |
| 11 | TIMEOUT | Client |
| 12 | CANCELED | Client |
| 13 | INTERRUPTED | Client |
| 101 | NETWORK_ERROR | Client |
| 102 | DEVICE_DISCONNECTED | Client |
| 103 | DEVICE_AUTHENTICATION_FAILURE | Client (certificate or CRL check) |
| 104 | SEND_BUFFER_FULL | Client |
| 105 | CONNECTION_REJECTED | Client |
| 1001 | INVALID_REQUEST | Receiver |
| 1002 | ILLEGAL_STATE | Receiver |
| 1003 | DEVICE_CANCELED | Receiver |
| 1004 | REPLACED | Receiver (superseded by another controller or load?) |
| 1011 | SERVER_CONNECTION_ERROR | Receiver ↔ cloud |
| 1012 | SERVER_RESPONSE_ERROR | Receiver ↔ cloud |
| 1096 | PARAMETER_ERROR | Receiver |
| 1097 | PROTOCOL_ERROR | Receiver |
| 1098 | INTERNAL_ERROR | Receiver |
| 1099 | UNKNOWN_ERROR | Receiver |
| 1101 | NO_SESSION | Receiver |
| 1102 | INVALID_SESSION_ID | Receiver |
| 1301 | MEDIA_ERROR | Receiver |

Recommendation: preserve nonzero results and reconcile fresh state; never assume
no effect. **[O]** Empty-session Pause1002, load1003 with full eventual state effect,
and invalid resume1102 were sampled; malformed seek unexpectedly returned0.
The other names remain **[S/U]**, not exercised error families.
Stage2, E9/E11a/E15 report.

### 14.2 Timeouts

Recommended starting values, not protocol constants:

| Operation | Value | Basis |
| --- | --- | --- |
| mDNS browse | 12 s | Probe bound; both receivers found [O] |
| TCP + TLS + upgrade | 10 s, one deadline for all three | Probe `open_timeout` [O] |
| Admission (`notifySessionStarted`) | 15 s | Probe waited 15 s for the response [O]; observed 5–50 ms [O]. Recommended: let the same deadline also cover writer-lock acquisition and the send. |
| Snapshot readiness | 250 ms quiet period, capped at 2 s | Recommendation; observed bursts finished within about 7 ms [O] |
| Command confirmation | 15 s | Probe waited 15 s after sending [O]; observed 8 ms–1.22 s [O]. Recommended: let the same deadline also cover writer-lock acquisition and the send. |
| Playing after a load | 30 s from the load while the loaded item is reported BUFFERING; otherwise as command confirmation | Awake 0.1–2.2 s [O] (§24, §26); from standby 12.4–13.0 s [O] (§26). 30 s is this library's choice. |
| Keepalive | ping every 5 s; dead when a ping has waited 15 s for its pong | Official interval [O]; probe timeout [O] |

When a connect, admission or blocked send expires, close the transport. When command
confirmation expires, retire the pending request and report it unconfirmed; keep the
connection while keepalive is healthy. A command that may have been transmitted is
never replayed.

### 14.3 Recovery

This policy is a recommendation, implemented in reconnecting.py.
Local TLS tests cover its invariants. **[O]** Fixed-tooling E1 bidirectional
application-layer relay rejoined the same session after ping timeout; the host
kernel still ACKed receiver TCP, so this is not real packet loss. Kernel-scoped
E1 requires a user-run privileged step; E2/E16 remain gated. Run C,
step0. §16.3 is historical illustrative pseudocode;
the tested owner supersedes it where generation/ID handling differs.

- On a socket error, close, ping timeout or failed send, retire the connection
  completely before replacing it. Stop accepting new sends, so callbacks and commands
  from the retired connection cannot mutate the active mirror. Continue reading through bounded close, recording late frames privately as dropped; do not confuse an empty unread log with absence. Settle every pending admission
  or command as unconfirmed. Close the transport gracefully, aborting after 3 s. Then
  cancel the reader and keepalive tasks and join them under a deadline. Open a
  replacement only after the old transport has closed. Request IDs are process-unique across generations by default; restarting the sequence per connection is an explicit experiment option. Emit unmatched_result for results with no pending entry, including duplicates. Same-generation intentional reuse remains ambiguous.
- A user's decision to leave, `notifySessionEnded` and a certificate mismatch are
  terminal. Record the reason with the owner before closing, so no phase of the
  recovery loop reconnects afterwards.
- Then reconnect with backoff, for example 1, 2, 4 ... up to 30 s. Reset the backoff
  only after a connection has stayed healthy for about a minute, so that repeated
  short-lived admissions cannot loop quickly. Re-resolve mDNS by `id`, verify the pin,
  send `startSession`, and rebuild a fresh mirror from the snapshot.
- After the new snapshot settles, compare the admission with the previous connection's
  session (the reference owner keeps it). `joined: true` with the same `sessionId`:
  rejoined. A different `queueId` or `itemId` then is a normal change, since another
  controller may have loaded content during the outage. `joined: true` with a
  different `sessionId`: the previous session is gone. `joined: false`: no existing
  session was joined; the previous session is probably gone and a new one probably
  created [I]. Report that attachment to the previous playback was not confirmed.
- After `notifySessionEnded` [O], do not rejoin automatically: `startSession` would
  create a new session [I]. Surface the end and wait for the user.
- `notifyPlaybackError`, `notifyQueueServerError`, `notifyContentServerError` and
  `notifySessionError` [S] describe receiver or cloud problems, not transport
  failures. Surface them; do not reconnect because of them.
- Never replay state-changing commands after reconnecting. Their outcome is unknown;
  read state first.
- Official Android after a 4-second Wi-Fi loss fell back to local-device UI and did not
  reconnect on its own within the observed interval. Manual reselection performed
  `GET /` → `startSession` → `joined: true` with playback intact [O]. Automatic
  reconnection is therefore an implementation choice, not an observed official
  behavior.
- Playback appears to continue with no controller attached [I]. After the Android
  Wi-Fi drop, its old connection received nothing more, although it had been receiving
  updates every 500 ms, and no other controller was running in the lab at that time.
  When Android reconnected 147.5 s later, the current track's progress had advanced
  147.4 s [O]. Whether the receiver still counted the silent connection as attached is
  unverified [U]. E17 later sampled a300s known-client-detached interval with a natural item change [O] (E17); external-controller absence still cannot be proved. For Q20,
  when the receiver drops a half-open connection remains unknown [U].

## 15. Security and privacy

### 15.1 Trust model as observed

- Admission rests on LAN reachability plus knowledge of the account's numeric user ID
  **[O]** in tested same-account flows. Treat the identifier as control-authorizing private data. Other LAN hosts/accounts and account-to-queue checks remain **[U]**; no enumeration or cross-account inference. Identity evidence.
- Do not test other accounts' IDs without their owners' consent. Do not enumerate IDs.
- The controller authenticates the receiver only through TLS (section 5). The
  tested controllers sent no separate LAN bearer token/client certificate **[O]**. Additional receiver-side account checks remain **[U]**; same-account success cannot exclude them.
- TIDAL describes Connect integration as limited to device partners [E]
  ([developer documentation](https://developer.tidal.com/documentation/connect)).
  Independent controllers rely on observed behavior that may change without notice.

### 15.2 Data classification

| Data | Sensitivity | Handling |
| --- | --- | --- |
| `sessionCredential` (user ID) | High: grants control | Owner-only config; never in logs or stdout |
| OAuth fields (in observed load messages [O]) | Critical | Never log; keep in memory or an OS keystore |
| `sessionId`, `queueId`, `itemId` | Medium: session correlation | Private logs only |
| Receiver `id`, friendly name, address, certificate pin | Medium: household inventory | Private config |
| Track metadata, image URLs | Low to medium: listening history | Private logs; image URLs carried no tokens [O] |
| `requestId`, `playerState`, `progress`, `duration`, `resultCode` | Low | Safe to summarize |

The probe's pattern works well. It keeps raw messages in an owner-only directory
outside the repository and prints only an allowlisted summary (`summary()` in
controller.py). It reports exceptions by class name only,
because exception text can contain credential-bearing URLs.

## 16. Implementation guide

### 16.1 Components

```text
+------------------+    +-------------------+    +--------------------+
| Discovery        |--->| Connector         |--->| Session            |
| mDNS browse,     |    | TCP, TLS + pin,   |    | startSession,      |
| TXT parse,       |    | WS upgrade,       |    | snapshot, joined   |
| select by id     |    | keepalive         |    +---------+----------+
+------------------+    +---------+---------+              |
                                  |                        v
                        +---------v---------+    +--------------------+
                        | Codec             |<-->| Dispatcher         |
                        | JSON <-> messages |    | seq++, route by    |
                        +-------------------+    | command            |
                                                 +----+----------+----+
                                                      |          |
                                      +---------------v--+   +---v---------------+
                                      | State mirror     |   | Request tracker   |
                                      | (section 11)     |   | requestId ->      |
                                      +--------+---------+   | pending, timeouts |
                                               |             +---------+---------+
                                               v                       |
                                      +------------------+             |
                                      | Public API/events|<------------+
                                      | attach, play,    |
                                      | pause, observe   |
                                      +------------------+
```

Concurrency: run one reader task per connection that never blocks on user input; the
legacy console loop had that limitation; the reconnecting owner now supervises receive/keepalive independently (locally tested). Serialize writes, and route all state changes through the dispatcher.

### 16.2 Connection lifecycle

This lifecycle is a recommendation. The recovery owner passes local TLS tests; the live relay/restart observations have the scope in §14.3. Reboot/address-change recovery remains untested. `Joined` and `NotJoined` are both attached to a session; they
differ only in whether a pre-existing session was joined (8.2). Terminal transitions
record a stop reason with the owner, so nothing reconnects afterwards.

```mermaid
stateDiagram-v2
    [*] --> Resolving
    Resolving --> Connecting: endpoints found for id
    Resolving --> Backoff: none found or ambiguous, report it
    Connecting --> Verifying: TCP and TLS within the connection deadline
    Connecting --> Backoff: network error or deadline
    Verifying --> Upgrading: pin or CA ok
    Verifying --> Stopped: certificate mismatch, credential never sent, ask the user
    Upgrading --> Admitting: WebSocket open, send startSession
    Upgrading --> Backoff: upgrade failed or deadline
    Admitting --> Joined: notifySessionStarted joined=true
    Admitting --> NotJoined: notifySessionStarted joined=false
    Admitting --> Retiring: admission deadline or transport failure
    Admitting --> Stopped: notifySessionEnded or user leaves
    Joined --> Retiring: error, close, ping timeout, failed send
    NotJoined --> Retiring: error, close, ping timeout, failed send
    Joined --> Stopped: notifySessionEnded or user leaves
    NotJoined --> Stopped: notifySessionEnded or user leaves
    Retiring --> Backoff: pending settled as unconfirmed, tasks joined, transport closed
    Backoff --> Resolving: backoff elapsed
```

### 16.3 Reference pseudocode

Recommendation, not a statement about official implementation. The executable
reference is reconnecting.py, exercised by
focused TLS tests. The original M1 per-connection
ID/reset/early-reader-exit sketch is superseded to retain late-frame evidence.

```text
owner retains terminal_reason, process_unique_id_source, previous_snapshot
while not terminal_reason:
    resolve receiver by enrolled identity; verify pin before HTTP/admission
    create generation; start reader and keepalive under owner supervision
    admit; collect snapshot until quiet or bounded deadline
    compare non-null session/queue/item identities with previous_snapshot
    enable sends only for this attached generation

    send(command):
        allocate unique ID (or explicitly requested experimental reuse)
        register pending before write; capture generation and notification sequence
        bound lock acquisition + send + result/fresh-state confirmation
        result and fresh desired-state event may arrive in either order
        timeout => unconfirmed; never replay
        send-phase failure => retire generation

    receive(frame, generation):
        record private frame, dropped = generation is retired
        if retired: continue consuming through bounded close; never dispatch
        if result has no pending entry: emit unmatched_result
        otherwise apply complete sub-state to this generation's mirror
        terminal session end => set owner terminal_reason before retirement

    keepalive: TimeoutError => ping-timeout
               other exception => socket-close + error_class
    retire(reason): fence sends/dispatch, settle pending unconfirmed
        graceful close up to deadline; then abort if required
        explicit abort sends no close frame; report sent/received separately
        drain retired socket through close window, cancel/join bounded tasks
    if terminal/cancel/pin mismatch: exit
    backoff 1,2,4,8,16,30; reset only after healthy 60s; rebuild fresh state
```

Same-generation deliberate ID reuse can remain ambiguous even with correct
fencing. Cross-generation IDs reduce accidental collisions but cannot prove a
receiver's correlation semantics. Auth errors are surfaced, not treated as a
reason to reconnect or replay a load. Renewal is a separate unresolved boundary.

### 16.4 Platform notes

All approaches below keep the TLS library's handshake signature verification and
replace only chain and hostname validation. Check the pin before sending
`startSession`. CA validation needs an independently authenticated CA certificate
(5.3, option 2). Each entry names a common library; verify its current API.

| Stack | TLS pin or CA validation | WebSocket |
| --- | --- | --- |
| Python | `ssl.SSLContext(PROTOCOL_TLS_CLIENT)` with `check_hostname=False` and `verify_mode=CERT_NONE`; then `sha256(getpeercert(binary_form=True))`. This is the probe's approach. For CA validation: `load_verify_locations(cafile)`, `verify_mode=CERT_REQUIRED`, `check_hostname=False`. | `websockets` with `compression=None`, `ping_interval=5`, `ping_timeout=15` |
| Rust | rustls custom `ServerCertVerifier`: compare SHA-256 of `end_entity`, and delegate `verify_tls12_signature`/`verify_tls13_signature` to the provider's verification helpers (do not return "valid" blindly) | `tokio-tungstenite` with a rustls connector; no compression by default |
| Go | `tls.Config{InsecureSkipVerify: true, VerifyPeerCertificate: pin check}`; for CA validation use `x509.Verify` with a private root pool and no `DNSName` | `nhooyr.io/websocket` (now `github.com/coder/websocket`) with compression disabled, or gorilla |
| Node.js | `tls.connect({rejectUnauthorized: false})`, then check `getPeerCertificate().raw` before sending, or `checkServerIdentity` with a CA bundle | `ws` with `perMessageDeflate: false` |
| JVM / Android | Custom `X509TrustManager` checking SHA-256 of `chain[0]`; `HostnameVerifier` returning true only for that connection | OkHttp WebSocket (check whether your version offers `permessage-deflate`, and disable it) |
| Apple | `URLSessionDelegate` server-trust challenge: compare the leaf hash from `SecTrustCopyCertificateChain` | `URLSessionWebSocketTask` (ping manually every 5 s) |
| C++ | OpenSSL `SSL_CTX_set_verify` callback checking depth 0, or WebSocket++/Boost.Beast with the same | WebSocket++ (what the official client uses) or Boost.Beast |

### 16.5 Testing

**Unit tests (no hardware):**

- WebSocket reassembly over partial reads, extended lengths, masking and fragments
  (tools/test_decode_tls.py shows the cases).
- Snapshot application in every order listed in 8.3.
- Command completion with state-before-result, result-before-state, duplicates,
  `resultCode != 0` with no state change, a matching state later overwritten by
  another controller, and timeout without retry.
- Partial snapshots (device status only, as after `joined: false`) and the readiness
  deadline.
- Connection retirement: a late result or notification from a retired connection
  must not touch the new connection's state or requests.
- The stale-duration window during track change (10.1).
- Redaction: unknown fields never reach summaries
  (probe/test_privacy.py).
- `customData` parsing for all three variants plus garbage.

**Simulated receiver.** A small TLS WebSocket server makes integration tests
repeatable. To be realistic it should:

- Use a self-signed certificate with no SAN, so pinning code is exercised.
- Answer `startSession` with `notifySessionStarted` (configurable `joined`), then the
  snapshot in a configurable order.
- While PLAYING, emit updates about every 500 ms, with progress derived from elapsed
  monotonic time since the last resume (the measured long-run ratio was about 1.0).
  Quantize to the observed ~511 ms steps only if you want to mimic them; a fixed
  511 ms step every 500 ms would drift about 2% fast.
- On `pause`: two PAUSED notifications, then the result. On `play`: PLAYING, then
  device status and the result in configurable order.
- Broadcast notifications to all connections, send results only to the requester,
  and rebroadcast the snapshot when a new controller joins.
- Script track-change, queue-load and takeover sequences exactly as in 11.4.
- Inject faults: no result, late result, nonzero `resultCode`, dropped connection,
  missing pongs, unknown commands and malformed JSON.

A simulator proves only consistency with this document. Interoperability needs the
live test below.

**Live test (from the Milestone 1 procedure):** start playback from an official
client at low volume. Attach and require `joined: true` and the existing
`queueId`/`itemId`. Pause from your controller and confirm in the official app.
Resume from the official app and require a fresh PLAYING notification. Repeat from a
fresh process. Leave without `endSession`. Space actions at least 1.5 s apart, and
never repeat a failing command blindly. See reproduce.md.

### 16.6 Conformance checklist

A controller conforming to this document:

- [ ] Discovers `_tidalconnect._tcp.local.` and selects receivers by TXT `id`, refusing
      ambiguity.
- [ ] Connects to the SRV port with TLS ≥ 1.2, no hostname check, no ALPN, no
      IP-literal SNI.
- [ ] Authenticates the receiver (pin or CA) **before** sending `sessionCredential`.
- [ ] Upgrades on `/` without subprotocol or compression; sends application data only
      as text messages (the WebSocket library handles control frames and
      fragmentation).
- [ ] Pings every 5 s and treats a ping unanswered for 15 s as disconnection.
- [ ] Sends `startSession` with exactly `appId`, `appName`, `command` and
      `sessionCredential` (a string).
- [ ] Distinguishes `joined: true` (attached to an existing session) from
      `joined: false` (no existing session joined; meaning pending Q3), and assumes no
      playback state in the latter case.
- [ ] Builds state from snapshot messages in any order; treats IDs as opaque strings.
- [ ] Assigns process-unique `requestId`s across generations and registers pending entries before sending.
- [ ] Confirms commands by result plus fresh state, in either order; never
      auto-retries.
- [ ] Tolerates duplicates, stale `duration` after a media change, and two
      `notifyMediaChanged` per load.
- [ ] Ignores unknown fields and commands and logs them redacted.
- [ ] On reconnect, retires the old connection (tasks, pending requests, late results),
      waits for its transport to close before opening a replacement, rebuilds state
      from scratch and backs off; does not rejoin automatically after
      `notifySessionEnded`.
- [ ] Treats cancellation separately from failure: cleanup always runs, nothing is
      retried, and a send interrupted mid-frame retires the connection.
- [ ] Leaves by recording a terminal stop reason (so nothing reconnects) and closing
      the socket; does not send `endSession` without explicit intent.
- [ ] Keeps credentials, IDs and raw messages out of standard output and repositories.

### 16.7 Suggested proof-of-concept path

| Stage | Goal | Spec status |
| --- | --- | --- |
| A. Remote | Discover, attach, mirror state, play/pause | Specified from observation |
| A2. Recovery | Reconnect without replay | Local tests + live relay variant; real packet loss/reboot/address change blocked |
| B. Transport | Seek, next/previous, volume/mute, repeat/shuffle, select item | Observed fixtures; implement with per-client matrix limits |
| C. Start content | Create cloud queue, `loadCloudQueue`, delegate credentials, renew via `updateServerInfo` | Official load/cloud shapes observed; independent auth and receiver renewal unresolved |
| D. Robustness | `resumeSession`, session expiry, conflicts, receiver reboot, Denon parity | Measure (17) |
| E. Test peer | Simulated receiver from 16.5, fed by sanitized fixtures (Appendix B) | Specified here |

## 17. Open questions and next experiments

### 17.1 Priority list

This table preserves the original research questions. Their final dispositions,
labels and sources are in results §7;
unknown wording below is the original experiment motivation, not current status.

| # | Question | Why it matters | Experiment |
| --- | --- | --- | --- |
| Q1 | Exact `loadCloudQueue` shape, queue-creation API and delegated credentials | Required to start playback independently | E6 |
| Q2 | Shapes of `seek`, `next`, `previous`, `stop`, `setVolume`/mute, `setRepeatMode`, `setShuffle`, `selectQueueItem` | Feature parity | E5 |
| Q3 | Does `joined: false` always mean "new session created"? | Correct join and recovery logic | E3 |
| Q4 | Session expiry rules (pause or idle timeout, last controller leaving) | Reconnect behavior | E4 |
| Q5 | `resumeSession` and `endSession` semantics; `notifySessionEnded` payload | Lifecycle | E15 |
| Q6 | Error payloads (`resultCode != 0`, `notify*Error`) | Error handling | E11 |
| Q7 | Cross-account admission | Security model | Only with a second consenting account |
| Q8 | Denon (`ca=1`, port 3100) parity | Second receiver | Repeat the Milestone 1 sequence on the Denon |
| Q9 | Receiver certificate chain and CA; per-unit or shared certificates | Trust model | `openssl s_client -showcerts` to each receiver; compare two units of the same vendor |
| Q10 | Official verification policy (CRL, CA) | Trust model | Static analysis of the certificate and CRL registration call sites |
| Q11 | Windows client implementation | Second reference | Inspect the installer preserved in the private run, or capture with a TLS key log |
| Q12 | `SCAST` logcat output (`ScLog` is enabled at level 4 in release builds [S]) | Free protocol tracing | `adb logcat -s SCAST` during official actions |
| Q13 | IPv6 transport, TLS 1.2, compact JSON, idle without pings | Robustness edges | One-variable probe variants |
| Q14 | Recovery after network loss, receiver restart or receiver address change | Recovery policy (16.2) is untested | E1, E2, E16 |
| Q15 | Credential renewal (`updateServerInfo`) and long sessions | Endurance | E7 |
| Q16 | Queue editing and refresh; local queues and direct media loads | Full proof of concept | E8, E12 |
| Q17 | Repeated, state-dependent and conflicting commands | Robustness | E9, E10 |
| Q18 | Controller presence or ownership anywhere in the protocol | A stated project requirement (MILESTONES.md) | E13 |
| Q19 | Player/item association at track changes with equal durations | Correct position display (10.1) | E14 |
| Q20 | Does playback continue with no controller attached? | Lifecycle and recovery expectations | E17 |

### 17.2 Capturing unmeasured commands

The Milestone 1 tooling already captures official-client plaintext:

1. Launch Android TIDAL normally. Do not spawn under Frida: spawn crashed in the linker.
2. Attach the observer: `tools/capture_tls.py --device <serial> --pid <pid> --output <private dir> --seconds <window>`.
   The default window is 120 s; set it to cover the whole experiment.
3. Perform exactly one official UI action per capture window, logging the UTC time of
   each action.
4. Decode: `tools/decode_tls.py <private dir> <private decoded.jsonl>`.
5. Extract the outbound command and the inbound responses; record field names, types
   and orderings; mark them [O] and add sanitized fixtures.

Commands from other controllers are never visible to the probe; only their effects
are (12). Command shapes must therefore come from the official client's own
plaintext.

### 17.3 Experiment designs

Every experiment starts from the Milestone 1 baseline: official-client playback on the
test receiver at low volume, with the observer probe attached unless stated
otherwise. Each changes one variable, records UTC times for every action, keeps raw
captures private, and ends in the documented idle state (paused, original volume, no
extra sessions). Experiments marked **approval** touch shared equipment or the
network. Following the Milestone 1 rules, they need the user's explicit approval
first.

- **E1 Controller network loss.** The controller under test must implement the
  recovery policy in 14.3; the Milestone 1 probe does not. Two variants, each blocking
  only the controller host's traffic to the receiver. *Short outage*: block for 10 s, shorter than the ping
  deadline. The connection may legitimately survive, so record whether it does.
  *Sustained outage*: keep the block until an outstanding ping has gone 15 s without
  its pong (at most 60 s), then restore. Pass: the probe retires the connection,
  reconnects with backoff, and receives `joined: true` with the same `sessionId` and
  `queueId`; no command is replayed. Capture: probe raw log with timestamps for the
  ping, the timeout, the retirement and the reconnection; receiver vendor status.
  E1 tests recovery only. It cannot show when the receiver dropped the old connection,
  and neither can E17, which tests playback across a verified no-controller interval
  (Q20). Cleanup: restore networking.
- **E2 Receiver restart (approval).** Action: power-cycle the receiver once while a
  queue plays. Capture: probe raw log; both official clients' UIs. Record whether the
  old session survives, what the first admission after restart returns, and whether
  playback resumes. Cleanup: restart playback from an official client if wanted, then
  pause.
- **E3 Meaning of `joined: false`.** Absence of a session cannot be checked without
  admitting, and admission may itself create one. So no admission-based precheck:
  start from a state believed to have no session (immediately after the E2 restart
  with no controller attached, or reuse an E4 trial's single terminal check as probe
  A). Close the official apps and stop any automatic reconnects so that no other
  controller attaches. Action: probe A sends `startSession` and stays attached; probe
  B sends `startSession` about 1 s later. *Supporting*: both admissions complete, A
  receives `joined: false`, and B receives `joined: true` with A's `sessionId`.
  *Contrary*: both admissions complete, A received `joined: false`, B receives
  `joined: false` or a different `sessionId`, and there is independent evidence that
  A's session was still live at B's admission. Examples: A receives the snapshot
  rebroadcast that B's join triggers, or a third admission rejoins A's `sessionId`.
  *Inconclusive*: A receives `joined: true` (a session already existed); any
  admission or transport failure; A's connection lost before B; a receiver restart in
  between; and any possible session expiry or termination between the admissions,
  including a contrary-looking result without the liveness evidence. The result
  supports or contradicts this case only, not universal semantics. Cleanup: close
  both.
- **E4 Session expiry.** Independent trials from the same paused starting state.
  Disconnect every controller, wait one chosen duration (for example 5, 10 or 20 min)
  with no attachment in between, then check once and compare `sessionId` with the
  pre-trial value. Use one duration per trial, because each check attaches and may
  reset timers or create a session. Separately test whether a short attachment
  restarts a lifetime timer. Cleanup: pause.
- **E5 Command shapes.** Observer attached to the Android app (17.2). Perform one UI
  action per capture window: seek, next, previous, stop (if the app offers it), volume
  change, mute, repeat mode, shuffle, select a queue item, disconnect from the
  receiver. Capture: decrypted
  official plaintext plus the probe's raw log. Pass: each outbound command and its
  responses recorded with field types and ordering. Cleanup: restore the original
  position, volume and modes.
- **E6 Cloud load and credentials.** Observer attached. Action: start a track, and in a
  separate window a playlist, from Android. Capture: decrypted Connect plaintext; for
  queue-service calls, an app-wide HTTPS capture, because those calls probably bypass
  `libDeviceComm.so` [I]. Pass: the load command's fields, the queue-service endpoints and
  bodies, and exactly which credentials go to the receiver. Treat all of these as
  secrets. Cleanup: pause.
- **E7 Credential renewal.** Precondition: E6 has established which credentials go to
  the receiver and their expiry (from the token response's lifetime, kept privately).
  Action: keep one session playing past that expiry, then force a fresh fetch within
  the existing queue: let playback advance naturally to the next item, or send `next`
  from the probe once E5 has recovered its shape. Do not start new content: a new load
  could deliver fresh credentials and confound the result. Capture: the
  Connect observer (for `updateServerInfo`), started with `--seconds` covering the
  expiry plus a margin (its default is 120 s), with private notes of the actual issue
  and expiry times; an app-wide HTTPS capture of the app's own token refreshes; the
  probe's raw log; and, with approval, a network-edge capture of the receiver's own
  TLS connections (destination host or SNI and timing only; contents stay encrypted).
  Interpretation: a receiver connection to the OAuth host near expiry, followed by a
  successful forced operation, supports receiver-side renewal [I]. An
  `updateServerInfo` followed by a successful forced operation supports
  controller-pushed renewal. Metadata alone cannot show that a refresh succeeded or
  which credential a later request used, so both readings stay inferences. Closing
  Q15 needs correlated evidence of a refresh and of the refreshed credential's later
  use, or an equivalent control; without it, mark Q15 blocked. Without the
  receiver-side capture, the receiver-renewal branch is inconclusive, and playback
  continuity alone establishes nothing. Cleanup: pause; delete the capture.
- **E8 Queue editing and refresh.** Action: add, remove or reorder one item in the
  official app's queue view per window. Capture: the Connect observer, an app-wide
  HTTPS capture of the queue-service calls (needed to reproduce the edit), and the
  probe's raw log. Pass: the queue-service request and response, any controller-side
  Connect command (for example `refreshQueue`), and the receiver's
  `notifyQueueItemsChanged` reason (`ITEM_DELETED` and so on). Cleanup: restore the
  queue.
- **E9 State-dependent commands.** One trial each for `pause` while paused, `play` while
  playing, each command while IDLE, and each command during the roughly 1.5 s
  BUFFERING phase of a queue load (BUFFERING at a track change lasted only about
  2 ms). Capture: probe raw log. Pass: `resultCode` and
  notifications recorded for each. Cleanup: restore state.
- **E10 Conflicting commands.** Two probes attached. Action: probe A sends `pause` and
  probe B sends `play` within 10 ms. Capture: both raw logs. Pass: final state, both
  results and the notification order recorded. Cleanup: pause.
- **E11 Error families.** One family per trial, each with its own trigger, verifying
  from the probe's or observer's log that the request reached the receiver. (a)
  *Request errors*: a safe request with a wrongly typed parameter on a disposable
  session; record `resultCode`, `requestedCommand` and `errorCode`. (b) *Queue-service
  errors* (approval): block only the receiver's access to the queue service, then
  start content from an official client; expect `notifyQueueServerError`. (c)
  *Content-service errors* (approval): after a load succeeds, block only the
  receiver's access to the content API and let playback advance to the next item;
  expect `notifyContentServerError`. (d) *Playback errors* (approval), staged: first
  recover the SDK's playback-error mapping statically (the `notifyPlaybackError`
  handler and `Error` fields); then induce a fault after content retrieval, for
  example by blocking only the receiver's access to the media host identified in E7's
  receiver-side capture, and compare against a valid-media control; report blocked
  if no controllable trigger exists. (e) *Session errors*: E15's
  invalid `resumeSession` is the most likely controlled trigger; record any
  `notifySessionError`. Families without a confirmed trigger stay inconclusive.
  Cleanup: remove any block; pause.
- **E12 Local queues and direct media.** Two separate questions, each in two stages.
  First recover the schema: find official uses of `loadLocalQueue` and `loadMedia`
  through E5/E6-style captures, or through static analysis of their serialization
  code. Only with a recovered schema, run an interoperability trial on a disposable
  session (for local queues, the probe answers `requestQueueItems`). A receiver's
  answer to a guessed message does not close the gap. Without a recovered schema,
  report the question as blocked. Cleanup: pause.
- **E13 Presence and ownership.** Two official clients and the probe attached. Action:
  let one official client control playback while inspecting the other's
  device/output screens and all probe-received messages. Pass: any message or screen
  naming another controller is recorded; absence is recorded as absence in these
  flows only. Cleanup: none.
- **E14 Equal-duration track change.** Precondition: a queue with consecutive tracks of
  identical whole-second duration. Action: natural transition. Capture: probe raw log.
  Pass: the stale-status window measured, and the position heuristic in 10.1 confirmed
  or refuted. Cleanup: pause.
- **E15 Session resume and end.** Schema first: capture the official app's
  disconnect, app-restart and reconnect flows with the observer (17.2), and look for
  `resumeSession` or `endSession`. Then, on a disposable session only, with no other
  listeners relying on playback: send a recovered `resumeSession` with a valid and
  with an invalid session ID, and finally `endSession`. Capture: probe raw logs from
  two attached probes. Pass: responses, `notifySessionResumed`/`notifySessionEnded`
  payloads, and what the second probe and playback experience. Cleanup: restart
  playback from an official client if wanted; pause.
- **E16 Receiver address change (approval).** Action: force the receiver to a new
  address once (for example a DHCP reservation change and renewal) while a probe is
  attached. Capture: probe raw log and discovery output. Pass: whether rediscovery by
  TXT `id` finds the new address, whether the old connection fails within the ping
  deadline, and whether the session survives. Cleanup: restore the original address
  configuration.
- **E17 Playback with no controller attached.** Attach one probe to a playing session.
  Make the official clients leave first and stop their automatic reconnects. An app
  exit ends its connection with a TCP FIN or RST rather than a WebSocket close
  handshake. The probe, as the last controller, then closes with a completed close
  handshake: its close frame is answered by the receiver, so closure is observed by
  both peers. Then, for a
  measured interval (for example 5 min), attach nothing and observe playback through
  the vendor's read-only status interface and audibly. Finally attach once and compare
  `sessionId`, item and progress. Pass: playback state across a verified
  no-controller interval. Cleanup: pause.

## 18. Appendices

### A. Annotated transcripts

**A.1 Probe attach, pause, official resume** (probe run 1; ms relative to
`startSession`; sanitized) [O]:

```text
     0.0  →  {"command": "startSession", "appId": "tidal", "appName": "TIDAL", "sessionCredential": "<ACCOUNT_ID>"}
     5.5  ←  {"command": "notifySessionStarted", "joined": true, "sessionId": "<SESSION_ID>"}
     5.6  ←  {"command": "notifyQueueChanged", "queueInfo": {... "queueId": "<QUEUE_ID>" ...}}
     5.7  ←  {"command": "notifyDeviceStatusChanged", "volume": {"level": 0.14, "mute": false}}
     8.0  ←  {"command": "notifyMediaChanged", "mediaInfo": {...}}
     8.0  ←  {"command": "notifyPlayerStatusChanged", "duration": 366000, "playerState": "PLAYING", "progress": 209398}
     8.1  ←  {... "PLAYING", "progress": 209908}
          ←  ... about every 500 ms ...
 45987.1  →  {"command": "pause", "requestId": 1}
 45995.3  ←  {... "playerState": "PAUSED", "progress": 255791}
 45995.4  ←  {... "playerState": "PAUSED", "progress": 255791}
 45995.4  ←  {"command": "notifyRequestResult", "requestId": 1, "resultCode": 0}
          (110 s of silence while paused, apart from WebSocket keepalive)
155920.7  ←  {... "playerState": "PLAYING", "progress": 255791}       ← official Android resumed
155920.7  ←  {"command": "notifyDeviceStatusChanged", "volume": {"level": 0.14, "mute": false}}
155920.8  ←  {... "PLAYING", "progress": 255791}
          ←  ... periodic PLAYING updates ...
```

**A.2 Official Android reconnect after a Wi-Fi drop** (decrypted official traffic;
ms relative to the upgrade) [O]:

```text
   0.0  →  GET / HTTP/1.1 (upgrade; headers in section 6.1)
  55.1  ←  HTTP/1.1 101 Switching Protocols
  55.3  →  [ping, 4 bytes]
  55.4  →  {"appId": "tidal", "appName": "TIDAL", "command": "startSession", "sessionCredential": "<ACCOUNT_ID>"}
  66.1  ←  [pong, 4 bytes]
  66.5  ←  {"command": "notifySessionStarted", "joined": true, "sessionId": "<SESSION_ID>"}   (same session as before)
  66.7  ←  notifyQueueChanged (same queue) → 67.6 notifyDeviceStatusChanged → 72.5 notifyMediaChanged → 72.8 notifyPlayerStatusChanged PLAYING
        →  [ping every ~5.0 s] ... no commands sent by Android after reconnect
```

### B. Fixtures

[Reviewed observed excerpts](../fixtures/observed/wiim-official-messages.json)
carry private source paths, line numbers and hashes. Identity aliases are stable
within the file; credentials and unreviewed values are removed. This is a schema
fixture, not a complete event transcript. **[O]**

Synthetic TLS messages
and [fixture index](../fixtures/README.md) are separate. Scripted
faults/reply ordering test implementation consistency only. Do not send aliases
or synthetic IDs to a receiver. Framing/recovery/harness regression results and
private rerun commands are in reproduction.

### C. Static vocabulary (Android TIDAL 2.212.0)

Source: `base.apk` (dex) and `split_config.arm64_v8a.apk` →
`lib/arm64-v8a/libDeviceComm.so`, collected 2026-10-02. SHA-256: `base.apk`
`4c63a864e802f5dc48619b5172f72133804e3f402637fa9f838447b82f970b1f`; arm64 split
`258d9d3ac2131f493ae7346e4cd023e737a4a578d660172da9b09184468308f2`;
`libDeviceComm.so` `2d51e2a6bc295a5e6c28018fdd5abc7291521b9251cd82ee68a84df83569e8ab`.
Everything here is [S]: presence of a name, not its live use.

- **Commands:** `startSession`, `resumeSession`, `endSession`, `play`, `pause`,
  `stop`, `seek`, `next`, `previous`, `loadCloudQueue`, `loadLocalQueue`, `loadMedia`,
  `selectQueueItem`, `setRepeatMode`, `setShuffle`, `setVolume`, `refreshQueue`,
  `updateServerInfo`, `respondQueueItems`.
- **Receiver messages:** `notifySessionStarted`, `notifySessionResumed`,
  `notifySessionEnded`, `notifySessionError`, `notifyRequestResult`,
  `notifyPlayerStatusChanged`, `notifyMediaChanged`, `notifyQueueChanged`,
  `notifyQueueItemsChanged`, `notifyDeviceStatusChanged`, `notifyPlaybackError`,
  `notifyQueueServerError`, `notifyContentServerError`, `requestQueueItems`.
- **Keys in native strings:** `requestId`, `resultCode`, `requestedCommand`,
  `errorCode`, `sessionId`, `sessionCredential`, `suspended`, `queueInfo`,
  `maxBeforeSize`, `maxAfterSize`, `beforeSize`, `afterSize`, `queueRequestId`,
  `repeatMode`, `mediaInfo`, `currentMediaInfo`, `mediaType`, `customData`,
  `albumTitle`, `title`, `properties`, `playerState`, `progress`, `canPrevious`,
  `serverUrl`, `httpHeaderFields`, `headerAuth`, `queryParameters`, `formParameters`,
  `oauthParameters`, `accessToken`, `refreshToken`, `oauthServerInfo`,
  `queueServerInfo`, `contentServerInfo`, `stopCasting`.
  Several observed keys (`joined`, `queueId`, `itemId`, `volume`, `level`, `mute`) do
  not occur as standalone native strings, so absence from this list proves nothing.
- **Native classes:** `sonycast::DevComm::{MediaInfo, Metadata, Image, QueueInfo,
  PlaybackPolicy, QueueItemsRequest, RequestResult, SessionStatus, VolumeInfo,
  ServerInfoBase, ServerInfo, OAuthServerInfo, OAuthParameters, Jsonable, Validatable}`;
  `sonycast::{DevCommBinder, IWebsocketClient, WebsocketClientTls,
  WebsocketClientPlain}`.
- **Native routines:** `SessionControl`, `LoadQueue`, `LoadMedia`, `PlaybackControl`,
  `VolumeControl`, `SelectQueueItem`, `SetRepeatMode`, `SetShuffle`, `RefreshQueue`,
  `UpdateServerInfo`, `RespondLocalQueueItems`, `HandleRequestQueueItems`,
  `CreateRequestId`, `SendRequest`, `PingSenderLooper`, `OnPong`, `OnPongTimeout`,
  `OnTlsInit`, `RegisterCertificate`, `VerifyCertificate`, `RegisterCRL`, `AddCRL`.
- **Java enums:** `LoadQueueType {CLOUD, LOCAL}`;
  `PlaybackControlType {PLAY, PAUSE, STOP, SEEK, NEXT, PREVIOUS}`;
  `SessionControlType {START, RESUME, END}`; `VolumeControlType {SET_VOLUME, SET_MUTE}`;
  `ScQueueInfo.RepeatMode {NONE, ONE_TRACK_REPEAT, ALL_REPEAT}`;
  `ScRemoteMediaClient.PlayerState {PLAYER_STATE_IDLE, _BUFFERING, _PLAYING, _PAUSED,
  _UNKNOWN}`; `Error.ErrorPart {ACCESS_CONTENT_SERVER, ACCESS_QUEUE_SERVER, PLAYBACK}`;
  `Listener.Reason {ITEM_DELETED, REFRESH_REQUESTED, REPEAT_MODE_CHANGED,
  SHUFFLE_CHANGED}`; `Image.ResolutionType {LOW, MEDIUM, HIGH}`;
  `ScSession.State {IDLE, STARTING, STARTED, START_FAILED, RESUMING, RESUMED,
  RESUME_FAILED, SUSPENDED, ENDING, ENDED, CLOSED}`.
- **Java models:** `ScDevice {capability, deviceId, friendlyName, ipAddress, modelName,
  port, protocolVersion, serviceType}`; `ScMediaInfo {itemId, mediaId, mediaType,
  metadata, customData, playbackPolicy, srcUrl}`; `Metadata {title, artists,
  albumTitle, duration, images}`; `Image {uri, width, height}`; `ScQueueInfo {id,
  repeatMode, shuffled, maxBeforeSize, maxAfterSize, playbackPolicy}`;
  `ScQueueItemsRequest {queueId, itemId, beforeSize, afterSize, requestQueueId}`;
  `ScServerInfoBase {url, headerAuth, headerFields}`; `ScServerInfo
  {additionalQueryParameters, oauthServerInfo}`; `ScOAuthServerInfo {formParameters,
  oauthParameters}`; `OAuthParameters {accessToken, refreshToken}`;
  `ScRemoteMediaClient {active, media, queue, playerStatus, progressMs, volume, mute}`;
  `ScRemoteMediaClient.Error {errorCode, subCode, part, description}`;
  `ScRequestResult {requestId, resultCode}`; `ScSession.Status {sessionId, joined,
  state, error}`; `ScContext {appId, appName}`.
- **Constants:** `ScErrorCode` (14.1); capabilities MPEG-H = 1, MQA = 2, Dolby
  Atmos = 4; `MEDIA_TYPE_MUSIC_TRACK = 0`, `MEDIA_TYPE_VIDEO = 1`;
  `WAIT_TO_SERVICE_FOUND = 30000`; `HEXADECIMAL = 16`; SDK `VERSION_INFO =
  "2023.04.05"`, native library `DeviceComm`, log tag `SCAST` (enabled, level 4).
- **Service URLs in dex:** `https://connectqueue.tidal.com/v1/`,
  `https://connectqueue.tidal.com/v1/queues`, `https://auth.tidal.com/v1/oauth2/token/`,
  `https://api.tidal.com/v1/`, `https://crl-sub.tidalhi.fi/crl/<uuid>.crl`,
  `https://sonos.tidal.com/v1/sonos/cloudqueue/`.
- **Log strings:** "OnReceivePacket: Illegal protocol: opcode is not TEXT", "Failed
  to set TLS SNI hostname", "Falied to register 360RACast CRL." (sic).

### D. Evidence index

Milestone2 superseding evidence (all WiiM live unless stated):

| Sections | Sources and tested scope |
| --- | --- |
| 3–5 discovery/identity/trust | Stage2, E18; WiiM5.2.830031, Denon HEOS3.139.173 handshake only |
| 7–9,13 official schemas | [Observed fixtures](../fixtures/observed/wiim-official-messages.json), E6; Android2.212.0/Windows2.43.2.0 |
| 8,12 lifecycle/authority | Stage2, Stage3, run C; exact trials/counts in matrix |
| 10–11 state/item association | E14, E9; D probe with Windows triggers |
| 12 conflict | Raw-derived B/C sequences; C inconclusive |
| 13 renewal | E7; Windows controller refresh observed, receiver renewal unknown |
| 14,16 recovery implementation | Recovery owner, focused tests; local proof + scoped live C relay/restart cases |

The following Milestone1 index remains the source for unchanged baseline [O]/[S]
claims, including framing, static vocabulary, initial snapshots and measured cadence.
A recommendation is never silently promoted to an observed protocol guarantee.

| Topic | Repository evidence | Private evidence (run `20261002T152450Z-direct-takeover` unless noted) |
| --- | --- | --- |
| Run outcomes, latencies, state transitions | probe-runs.json | `probe-run-1` … `probe-run-8-windows-queue/raw.jsonl` |
| Two-client baseline, queue replacement | official-baseline.json, windows-baseline.md | `probe-run-7-official-baseline/raw.jsonl`, `windows-official-baseline.pcap` |
| Official plaintext (upgrade, commands, ping/pong) | experiments.md | `tls-live`, `tls-reconnect`, `decoded-live-final.jsonl`, `decoded-reconnect-final.jsonl` |
| Discovery and TXT records | lab.md, reproduce.md | `discovery.txt`, `probe-run-*/discovery.json`; Android pcaps for TTLs |
| TLS parameters | n/a | Android pcap `20261002T152005Z-android-connect-capture`; `windows-official-baseline.pcap` |
| Receiver certificate | n/a | `receiver-cert.der` |
| Stored device record | n/a | `android-preferences.tar` (`sc_device`) |
| Static vocabulary | n/a | Run `20261002T144813Z-lab-baseline`: `apk/base.apk`, `apk/libDeviceComm.so`, `apk/libDeviceComm.strings` |
| Credential provenance | experiments.md | `credential-provenance.json`, `perigee-metadata-provenance.json` |

The analysis in this document that goes beyond the Milestone 1 report (snapshot
orderings, cadence statistics, TLS parameters, certificate fields, `customData`
variants and all [S] material) was derived on 2026-10-02 from the private evidence
listed above. Only structure and allowlisted values were extracted; no private
identifiers are reproduced here.

### E. Tested versions

| Component | Version |
| --- | --- |
| Receiver | WiiM Amp Pro, Linkplay.5.2.830031, release 20260921; mDNS `mn=Wiim Sound`, `ve=1`, `ca=0`, port 2019 |
| Second receiver | Denon AVR-X1800H, HEOS3.139.173; `ve=1`, `ca=1`, port3100; H partial admission/control, further tests blocked by volume safety (§23) |
| Android controller | Pixel 6 Pro, Android 14 (UQ1A.240205.002); TIDAL 2.212.0 (10016); sonycast SDK 2023.04.05 |
| Windows controller | Windows11Pro build26200 (M1 WinBoat inventory); TIDAL executable2.43.2.0 rechecked M2; TIDALPlayer3.1.5.0 only M1 |
| Probe | Python 3, websockets 13.1, Avahi |
| Observation | Frida 17.20.0 hooks on `libDeviceComm.so` `SSL_read`/`SSL_write` (`_ex` variants included) |

## 23. Run H close-out observations (2026-10-05)

The dated baseline above remains scoped to its original trials. Current additions
use Android2.212.0, Windows2.43.2.0, WiiM5.2.830031 and DenonHEOS3.139.173.
Run H report and
allowlisted evidence identify private
sources and attempt counts.

- **[O]** Denon first probe admission joined:false; two later admissions joined:true.
  Initial Pause1002/IDLE contrasts with loaded Pause0→PAUSED. One official Android
  load1003 followed immediate refresh0 and full BUFFERING→PLAYING state effect.
  No complete bidirectional or Windows Denon parity claim.
- **[O/U]** HEOS0/muted in standby coexisted with AVR master42.5/unmuted. Official
  load later reported Connect0.42/unmuted and HEOS42/play. HEOS-only preflight
  cannot establish silence in this case. Exact cause and audibility unknown;
  further tests blocked on safety. Recommendation: reconcile both volume/mute
  interfaces and official selection behavior before any later silent test.
- **[O]** One WiiM vendor restart during playback caused port loss and old socket1006;
  first admission51.902s later joined:false with a different session; second joined:true
  with that new session. **[U]** No player/media snapshot appeared on first admission;
  no pre-admission vendor sample proves whether autonomous playback resumed.
  Android absence was recorded; Windows process-zero was not verified after logoff.
- **[O/I/U]** E7's October4 volume actor is user-attributed physical knob control,
  resolving the event-specific credential-update concern. Original active receiver
  credential remains inferred; other unseen controllers are not generally excluded.
  Q15 remains blocked on refresh/use correlation.
- **[U]** E1 kernel and cross-account Q7 receiver results remain pending user steps.
  Local scoped-rule/login tests are tooling evidence only. Controller presence
  stays UNMET/open; Perigee may represent shared receiver state only.

Run I user clarification: reported Denon use overlaps run H. Its42/unmuted sample
may reflect user listening, stored input/power-on level, or official-load behavior;
exact times/volume/input are pending. Causation remains **[U]**. No further Denon
playback until answers and a safe procedure are agreed. Run I.

## 24. Controller-created multi-track queues (2026-11-28)

Scope: one WiiM receiver (the model of §5.2; firmware not read on the day), queues created by
this project's own controller with a third-party access token, ten runs at volume 0, no listener,
every result the receiver's own report. Captured before any coalescing, through an allowlist of
named fields. Queue and entry ids are private; `Q`, `E1`… stand for them. An earlier measurement
of an official-app queue does not carry over to these, and these do not carry over to other
receivers or firmware.

**[O] The queue service accepts a list.** POST `/queues` with the body of §13.1 and three, then
five, items (each as the single item this project already sent, `original_order` `"0"`, `"1"`, …)
returned an id. GET `/queues/{id}/items` returned the items in the order sent with `total` equal
to the count. With `limit=2` the five came back as pages of 2, 2 and 1 at `offset` 0, 2 and 4.
A track sent twice got two distinct item ids. The probe compared `media_id` after normalizing
it, so whether the service returns it as a string or a number was not recorded; nor were the
items' other fields.

**[O] The receiver plays through the list by itself.** After one `loadCloudQueue` naming `E1`,
it played `E1`, `E2`, `E3` with no further command. At each boundary (six observed):

| t (ms) | Message |
| ---: | --- |
| 0 | `notifyMediaChanged` (next item id and track; `customData` present, contents not recorded) |
| 0 | BUFFERING, progress and duration still the **previous** item's |
| 1060–1280 | PLAYING, same stale progress and duration |
| +650–760 | PLAYING progress=557, duration of the new item |

One boundary of the six had 3 ms of BUFFERING instead of about 1.1 s. There is no IDLE between
items on a natural advance. This agrees with §10.1 (an app-created queue).

**[O] End of the list.** One PAUSED about 150–420 ms short of the last item's duration, the last
item still current. Nothing further for 30 s: no IDLE, no session end. The same for a one-item
queue earlier that day.

**[O] `next` and `previous`** each returned result 0, then IDLE (0, 0), `notifyMediaChanged` for
the neighbouring item (first without `customData`, then with), BUFFERING, and PLAYING from
0 about 2.2 s after the command. `next` on the last item returned result 0 and changed nothing.
`previous` was only sent about 5 s into an item, and never on the first item.

**[O] Start item and start position.** A load whose `currentMediaInfo` named `E2` played `E2`
from 0; `E1` was never reported. A load with `position` 15000 reported PAUSED, BUFFERING and
PLAYING all at 15000, then advanced. `seek` to 15000 sent 1.5 s after a confirmed load returned
result 0, then BUFFERING and PLAYING at 15000 within 0.6 s.

**[O] No controller needed.** Detached 5 s into `E1`; on reattaching 46 s later the snapshot
showed the same queue, `E2`, PLAYING at 11 s.

**[O] Duplicates.** In the five-item queue with one track twice, the receiver reported the first
occurrence's item id for the first and the second's for the second.

**[O] Modes.** Every `notifyQueueChanged` after these loads read `repeatMode` `OFF`,
`shuffled` false.

**[O] Load onto a loaded receiver.** `notifyQueueChanged` and IDLE (0, 0) within 20 ms of the
load, then the item, PAUSED, BUFFERING, the result code, and PLAYING about 2 s after the load.
Loading a queue the receiver already holds works the same way.

**[O] `pause`.** Five pauses of playing items: PAUSED (twice) 10–15 ms after the command, the
result code with or just after them.

**[O] A new session.** One attach returned `joined: false` followed only by device status: no
player, queue or media report in 3 s. The next attach returned `joined: true` and IDLE (0, 0).

**[U]** Editing a loaded queue from this controller (§9.4 records only the method and status of
the official edits, not their path or body, so none was sent). A track that cannot be played.
Lists longer than five. `previous` on the first item or late in an item. Deleting a queue: no
request is documented, so the two queues this run created remain on the account.

## 25. Ping payloads, a pause behind a pong, and a takeover by the official app (2026-11-28)

Scope as §24: the same WiiM, this project's controller, volume 0 throughout, no listener, every
result the receiver's own report, aliases for private ids. Six further runs.

**[O] The pong echoes an 8-byte ping payload.** Ten pings, each with a distinct nonzero 8-byte
payload, at least 1.5 s apart, on a session that was attached and paused: every pong carried
exactly the payload sent, 8 bytes, 5–11 ms after the ping was written. The 4-byte keepalive
pings in between were answered separately with 4-byte pongs (§6.3). Not measured: two pings
written back to back (whether both are answered, RFC 6455 §5.5.3), payloads of other lengths,
and any other receiver.

**[O] A pause written behind a pong.** While an item played: ping written at t=0; its pong at
9 ms; `pause` written at once; PAUSED twice at 57 ms (48 ms after the pause), the result code
0 in the same read. No player report arrived between the pong and the pause's own reports.

**[O] The official Android app joining.** With this controller's three-item queue playing, the
receiver was selected in the Android app (version not read on the day). This controller was
sent, once, `notifyDeviceStatusChanged`, `notifyQueueChanged` and `notifyMediaChanged`, all
with the values they already had; playback went on. The app showed this controller's item and
position. Nothing in the three messages says a controller joined, or which.

**[O] Then the app's transport button.** About 30 s later the app's play/pause button was
pressed while it showed a play symbol. At the boundary between the first and second item this
controller read: BUFFERING, `notifyMediaChanged` for the second item, then PAUSED twice 0.6 s
and 1.2 s later, and nothing more. This is the pattern of a `pause` (§24); the press and the
boundary fell within the same second, so which came first is not known. No message names the
controller that paused.

**[O] The app starting other music (the takeover).** With the app still attached, this
controller loaded its queue again and it played. Then a playlist's Play button was pressed in
the app. This controller read, in order:

| t (ms) | Message |
| ---: | --- |
| 0 | `notifyQueueChanged`, a queue id that is not this controller's, `repeatMode` `OFF`, `shuffled` false |
| 0 | IDLE (0, 0) |
| 55 | `notifyMediaChanged`, an item of that queue, another track; `customData` present |
| 56 | PAUSED, then BUFFERING (0, the new item's duration) |
| 107 | `notifyMediaChanged` again, same item |
| 116 | `notifyDeviceStatusChanged`, level 0, unmuted (unchanged) |
| 192, 294 | `notifyQueueItemsChanged`, reason `REFRESH_REQUESTED`, twice |
| 2190 | PLAYING at 0, then the usual progress reports |

That is the sequence §24 recorded for this controller's own loads onto a loaded receiver, plus
the two `notifyQueueItemsChanged`; §11.4 records the same shape for a Windows takeover. There was **no** session end, no error, no closed connection, and
no message addressed to the displaced controller: it stays attached and goes on receiving the
other controller's reports for the 45 s watched. No dedicated takeover message was seen; the
queue id (and the item) are what changed. The app did
not change the volume, which stayed 0. Afterwards the app's pause was read as PAUSED on a fresh
attach.

**[O] No device report after `setVolume`/`setMute`.** Eight commands from this controller,
`setVolume` and `setMute`, with the receiver paused and playing: each got `notifyRequestResult`
code 0 7–47 ms after the write, and none was followed by `notifyDeviceStatusChanged` within 15 s.
The change did apply: a later attach's snapshot showed it. The receiver does report a change made
on the device itself. These eight were sent by an instrumented scratch build of the revision before
the volume/mute settle change, not by the library as released. In these trials, no state report
confirmed any of the eight commands.

**[O] A live pass of this library** (the build that settles volume and mute at the result,
driven through a command-line client, one fresh connection per command, volume 0):

| Command | Receiver before | Outcome |
| --- | --- | --- |
| `set_volume` ×1, `set_mute` ×2 | — | `Acknowledged`, returned without waiting (each run's total equal to the client's fixed ~5.4 s per-command overhead) |
| `play` | paused | `Confirmed` |
| `play_track` | playing another item | `Confirmed`; status 4 s later showed the new track playing |
| `pause`, behind the pong barrier | playing | `Confirmed` |
| `pause` | already paused | `Acknowledged`, after the full 15 s `command_timeout` |

Still exercised against the simulator only: `play_tracks` as released, any nonzero result code
reaching this crate, and two barrier pings written back to back.

**[U]** In this series: a takeover by an app that was not already attached when it loaded (§11.4
has one by the Windows app, seen from the Android side). Whether the app, on joining, would have resumed a paused foreign queue.

## 26. Starting a track on a receiver in standby (2026-12-22)

Scope: one Denon AVR-X1800H (HEOS 3.139.175) that keeps its network on in standby; version 0.3.1 of
this library driven by an application; one-track queues of a silent track; every time read by the
controller. Eight guarded loads in five runs, each run starting in standby; standby was set through
the receiver's own control port and lasted about 1 to 15 minutes.

**[O] Standby does not change the connection.** The receiver answered discovery, presented the
certificate already pinned and admitted the controller about 0.15 s after the connect began, in
standby as awake. Twelve connects made while it powered up took the same time; none failed.
Attaching alone did not wake it: it was still in standby afterwards.

**[O] The first load wakes it.** Times from the load:

| Standby before | BUFFERING on the loaded item | PLAYING |
| --- | ---: | ---: |
| about 2 min | 0.37 s | 12.97 s |
| about 1 min | 0.05 s | 12.45 s |
| about 1 min | 0.05 s | 12.45 s |
| about 1 min, load repeated at 5.1 s | 0.05 s | 12.44 s |
| 15 min | 0.24 s | 12.75 s |
| none (awake), twice | 0.05 s, 0.11 s | 0.12 s, 1.38 s |

The order was that of §24: `notifyQueueChanged` and IDLE, the item, PAUSED in some runs,
BUFFERING. Then nothing changed until PLAYING. The load's result code was 0; when it came was not
recorded.

**[O] A repeated load gains nothing.** In the fourth run a second one-track queue was created and
loaded 5.1 s after the first. The receiver went through IDLE, PAUSED and BUFFERING again for the new
queue, and PLAYING came 7.3 s after the second load, 12.44 s after the first: when it would have come
anyway. The first load ended `Acknowledged` at its 15 s deadline, and the account was left with two
queues.

**[O] Volume.** In standby the device status read level 0. A report of the level in use followed
PLAYING by 0.03–0.08 s. A level of 0 read from a receiver in standby is not the level it will play at
(compare §23).

**What this library does with it.** A load whose item is reported BUFFERING when the command deadline
(15 s) runs out is waited for, to 30 s from the load at most. It is never sent again, and the
controller never attaches again by itself: admission did not fail, so there is nothing to repair, and
a second load restarts what the first began. A receiver that reports nothing, or anything other than
BUFFERING on that item, still settles at the command deadline.

**[U]** A longer standby. Any other receiver in standby, and whether it reports BUFFERING. A receiver
that needs more than 15 s, which has run against the simulator only. A `pause` sent while it wakes.
