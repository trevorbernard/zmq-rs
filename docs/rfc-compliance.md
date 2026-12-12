# RFC compliance

This port targets compatibility with libzmq (the reference implementation)
and conformance with the ZeroMQ RFCs at <https://rfc.zeromq.org/>. Where libzmq
and an RFC disagree, **libzmq's observable behaviour wins**, and the RFC decides
what we send only where libzmq handles the RFC's form as it handles its own
([ADR 0001](adr/0001-libzmq-behaviour-wins.md)).

This document explains how each RFC is met. Whether a libzmq behaviour is
matched, missing, or differs here, and whether that is to change, is recorded
in [libzmq-compatibility.md](libzmq-compatibility.md) and nowhere else.

Each section lists the normative requirements, the libzmq behaviour we must
match, and the resulting design decision. libzmq paths refer to `src/` in the
libzmq repository.

## Scope

| RFC | Name | Status | In scope |
|---|---|---|---|
| 13 | ZMTP 1.0 | deprecated | yes, downgrade only |
| 15 | ZMTP 2.0 | deprecated | yes, downgrade only |
| 23 | ZMTP 3.0 | stable | yes |
| 37 | ZMTP 3.1 | draft | yes (what we send) |
| 24 | ZMTP-PLAIN | stable | yes |
| 25 / 26 | ZMTP-CURVE / CurveZMQ | stable | yes |
| 27 | ZAP | stable | yes |
| 32 | Z85 | stable | yes |
| 38 | ZMTP-GSSAPI | draft | not planned |
| 28 | REQREP | stable | yes |
| 29 | PUBSUB | stable | yes |
| 30 | PIPELINE | stable | yes |
| 31 | EXPAIR | stable | yes |
| 41 | CLIENTSERVER | draft | yes |
| 48 | RADIODISH | draft | yes |
| 49 | SCATTERGATHER | draft | yes |
| 51 | P2P | draft | yes |
| 52 | CHANNEL | draft | yes |
| 45 | ZWS 2.0 | draft | not planned |
| 39 | ZWS 1.0 | stable | no (libzmq never implemented it) |

Protocols built on top of ZeroMQ (MDP, ZRE, FILEMQ, ...) are out of scope.

## Wire protocol: ZMTP (RFC 13, 15, 23, 37)

### Greeting and version negotiation

- The greeting is 64 octets: `FF | 8 padding | 7F | major | minor | mechanism[20] | as-server | 31 zero filler`.
  - Padding MUST NOT be interpreted.
  - The mechanism is ASCII `A-Z0-9-_`, NUL-padded. An exact mismatch MUST close the connection.
- A peer MUST accept any version at or above its own, and MAY downgrade for a lower peer.
- If we read the peer's full greeting, we MUST send our full greeting.
- **Detection** (RFC 37, matching libzmq `zmtp_engine.cpp`):
  1. Send the pseudo-signature `FF | u64 BE (identity_len + 1) | 7F`. This is also a valid ZMTP 1.0 frame header.
  2. Read 1 octet. If it is not `FF`, the peer speaks **V1** and that octet is its identity length.
  3. Otherwise read through octet 9. If `[9] & 1 == 0`, the peer is **V1** with a long length.
  4. Otherwise send major `03` and read `[10]`. A value below 3 means **V2**: send our socket-type byte, for a 12-octet greeting. A value of 3 or more means **V3**: send the rest of the 64 octets.
  5. Within V3, minor `0` is 3.0, and minor `>= 1` (or an unknown future minor) is treated as 3.1.
- libzmq deviations:
  - libzmq maps revision `2` to 3.1; we follow the RFC and treat it as V2.
  - libzmq never looks at a V1 or V2 peer's socket-type byte, and neither do we: a peer of any type is let in.
  - libzmq always sends `as-server = 0` and never reads it. We send the RFC value and never require it from the peer.

**Design:** an incremental, sans-IO greeting parser yields

```rust
enum Version { V1, V2, V3_0, V3_1 }
```

(`zmtp::Version`), which selects a codec. The codec owns both frame
encoding and the wire form of subscriptions.

### Downgrade security

- RFC 37: if the local mechanism is not NULL and a V1 or V2 peer is detected, the connection MUST be closed, because the older versions have no security handshake. Implementations MUST guard against downgrade attacks.
- libzmq additionally refuses old peers when a ZAP domain is set on a NULL socket.

**Design:** the handshake state machine has no transition from a legacy
version to a non-NULL mechanism, so a downgraded connection can only ever run
NULL. Old peers are also refused when NULL has ZAP configured. A NULL socket
without ZAP always accepts them, as libzmq's does: no option switches
downgrade off.

### Framing

- **V3:** `flags | size(1 or 8, BE) | body`. Flag bits: 0 = MORE, 1 = LONG, 2 = COMMAND; bits 7–3 MUST be 0. Commands SHALL NOT set MORE. A long size is at most 2^63-1.
- **V2:** the same layout with no COMMAND bit.
- **V1:** `length | flags | body`, where the length covers the flags octet too.
  - Lengths 1..254 take 1 octet; longer lengths are `FF` followed by a u64.
  - A length of 0 is invalid.
- Messages SHALL be delivered atomically.
- libzmq deviation: its V2/V3 decoder ignores reserved bits and accepts MORE on commands.

**Design:**
- Decode leniently, as libzmq does. Encode strictly.
- Always reject a size of 2^63 or more, enforce `max_message_size`, a frame's limit as libzmq's `ZMQ_MAXMSGSIZE` is, and `max_multipart_size`, a whole message's, before allocating, and reject a V1 length of 0.
- `zmtp::Frame` and `zmtp::Command` are distinct types.

### Commands and metadata

- A command is `u8 name_len (1..255) | name | data`.
- A property is `u8 name_len (1..255) | name [A-Za-z0-9-_.+] | u32 BE value_len (< 2^31) | value`.
  - Names are case-insensitive; the `X-` prefix is reserved for applications.
- Socket-Type SHOULD be sent and the pairing SHOULD be validated. On a mismatch the peer SHOULD send ERROR and disconnect.
- libzmq deviations:
  - It compares property names case-sensitively.
  - It accepts a missing Socket-Type.
  - It closes on a type mismatch without sending ERROR.
- ERROR is `u8 len + reason (0..255)`. It is fatal: do not reconnect with the same credentials.

**Design:**
- `PropertyName` is a validated newtype with case-insensitive `Eq` and `Hash`. User metadata must start with `X-`.
- A missing Socket-Type is accepted, for libzmq interop.
- On a mismatch we send ERROR and then close.
- `Command` is a typed enum: `Ready`, `Error`, `Ping`, `Pong`, `Subscribe`, `Cancel`, `Join`, `Leave`, and `Other` for any other command, such as a security mechanism's. Other commands are ignored after the handshake.

**Message metadata** (`zmq_msg_gets`): each message received over a connection carries that connection's `MessageMetadata`, read with `Message::property`, as libzmq and JeroMQ attach theirs. Unlike libzmq, setting `SocketOptions::message_properties` to `MessageProperties::Off` turns this off: sharing the metadata with every message costs 8 B messages about 9% of their throughput over tcp on Linux, and 18% on an M1 Pro.
- Built once when the handshake completes, in libzmq's order, the first of a name kept: `Peer-Address` (the peer's IP over TCP; on Linux `localhost:uid:gid:pid` over IPC, as libzmq with glibc) and with it `__fd`, the connection's descriptor behind libzmq's deprecated `ZMQ_SRCFD` (`Message::source_fd`), then what ZAP returned (`User-Id` and its metadata), then the peer's READY properties (`Socket-Type`, `Identity`, `X-` properties). A connection with none of these attaches nothing, and `inproc` has no connection, so its messages carry none.
- Names are matched case-sensitively, as libzmq's map matches them, though the RFC makes them case-insensitive. `Identity`, if absent, is looked up as `Routing-Id`, as libzmq does for its deprecated name; not the other way round.
- Sending a message takes its metadata off, as libzmq's `zmq_send` does, so a message passed on, as by a proxy, does not carry its first connection's.
- libzmq's private `__fd` property is not provided; zmq-rs has no `ZMQ_SRCFD`.

**Application metadata** (`ZMQ_METADATA`, a draft option): `Socket::add_metadata(name, value)`, with the `draft` feature, adds an `X-` property that every mechanism announces after `Socket-Type` and `Identity`, in its READY or INITIATE.
- As libzmq: the name must start with `X-`, exactly so, and be at most 255 octets; the value must not be empty; a name added twice keeps its first value; a socket's binds and connects announce what it had when they were made.
- libzmq takes one `name:value` string and splits it at the first colon; ours takes the two apart.
- Unlike libzmq, which accepts any octets, the name must use RFC 37's characters, and two names differing only in case count as one, as the RFC has them.
- They are announced sorted by name, octet by octet, as libzmq's are.
- REQ and REP sockets' messages keep their connection's properties once the envelope is taken off, as libzmq's do.

**Hello, disconnect and hiccup messages** (`ZMQ_HELLO_MSG`, `ZMQ_DISCONNECT_MSG`, `ZMQ_HICCUP_MSG`, draft options), with the `draft` feature, on the socket types libzmq honours them on. Each is one frame; empty, the default, turns it off.
- `set_hello_message` (DEALER, ROUTER, CLIENT, SERVER, PEER): sent to each peer first, ahead of anything queued, on every connection and so again after a reconnection. Over `inproc` each side's is written when it connects or is paired, a connector's even before the name is bound.
- `set_disconnect_message` (ROUTER, SERVER, PEER): received from a peer the socket accepted, after everything that peer sent, once its connection ends, if its handshake had completed. Over `inproc` the binder receives it when a connector disconnects or closes; the connector never does.
- `set_hiccup_message` (DEALER, CLIENT, PEER): received from a peer the socket connected to each time that connection breaks after a completed handshake. Never over `inproc`.
- The typed API has the setters only on those socket types, where libzmq accepts and ignores the options on the others.

### Valid socket pairs (RFC 23/37, plus libzmq)

| Socket type | Valid peers |
|---|---|
| REQ | REP, ROUTER |
| REP | REQ, DEALER |
| DEALER | REP, DEALER, ROUTER |
| ROUTER | REQ, DEALER, ROUTER |
| PUB, XPUB | SUB, XSUB |
| SUB, XSUB | PUB, XPUB |
| PUSH | PULL |
| PULL | PUSH |
| PAIR | PAIR |
| CLIENT | SERVER |
| SERVER | CLIENT |
| RADIO | DISH |
| DISH | RADIO |
| SCATTER | GATHER |
| GATHER | SCATTER |
| PEER | PEER |
| CHANNEL | CHANNEL |

**Design:** a `const fn` table on socket types, checked when READY
arrives. As in libzmq, that is the only check: `inproc` has no handshake,
so any two socket types are paired over it (a DEALER can feed a PULL).

### NULL handshake

- RFC 37: the client sends READY and waits, and the server replies with READY.
- RFC 23 and libzmq: both sides send READY immediately.

**Design:** send READY eagerly, as RFC 23 and libzmq do, so we interoperate
with both. Messages flow only after READY has been both sent and received.

### Identity

- The Identity property is 0..255 octets. It is meaningful only from REQ, DEALER or ROUTER towards a ROUTER.
- RFC 37: the first octet SHALL NOT be `00`, which is reserved.
- libzmq accepts a leading `00` from peers, and as its own `ZMQ_ROUTING_ID`. For an empty identity, ROUTER auto-assigns `00 + u32`.

**Design:**
- `RoutingId` is non-empty and at most 255 octets. `Identity`, what a socket announces, is at most 255 octets of any value, as libzmq's, and empty for none.
- Peer identities with a leading `00` are accepted.
- Auto-assigned ids are a distinct internal variant.

### Heartbeats (RFC 37)

- PING is `u16 BE TTL (deciseconds) | context (0..16 octets)`, and PONG echoes the context.
- Any inbound traffic counts as a sign of life.
- Do not copy these libzmq bugs, all still present on libzmq `master`:
  - `uint16_t ttl *= 100` overflows: a TTL of 65.6 s or more wraps, so the connection is dropped after as little as 64 ms. Reported as [zeromq/libzmq#4226](https://github.com/zeromq/libzmq/issues/4226).
  - A PING too short for its TTL causes an out-of-bounds read, and 16 octets from past the frame's end come back in the PONG. A fix is proposed in [zeromq/libzmq#4944](https://github.com/zeromq/libzmq/pull/4944).
  - Malformed commands are silently ignored: `process_command_message`'s result is discarded. Not reported.

**Design:** reject a PING body shorter than 2 octets. Hold the TTL as a
`Duration`. Any decoded frame resets the liveness deadlines. `Heartbeat`
sets the interval, timeout and TTL we announce; an expired deadline is a
connection error, so a connecting session reconnects.

The announced TTL is a `Ttl`, whole deciseconds. `Ttl::try_from` a
`Duration` drops what is left over, so a 99 ms TTL announces none, and
fails above the field's maximum (6553.5 s), as libzmq truncates
`ZMQ_HEARTBEAT_TTL` and refuses one too long with `EINVAL`.

### Subscriptions on the wire

| Version | Wire form |
|---|---|
| V1 | none (filtering is on the subscriber side). A PUB facing a V1 peer injects a subscribe-all, as libzmq does. |
| V2, V3.0 | data frame prefixed `01` (subscribe) or `00` (unsubscribe) |
| V3.1 | `SUBSCRIBE` and `CANCEL` commands |

**Design:** `zmtp::Subscription` is `Subscribe(Frame)` or `Cancel(Frame)`,
with both wire forms. Inside the process, subscriptions travel in the
message form, as in libzmq: a SUB or XSUB socket sends `01`/`00`-prefixed
messages, and its engine turns them into commands for ZMTP 3.1 peers. A PUB
or XPUB engine turns incoming commands back into that form. Only those
socket types convert, so another socket's message that happens to start
with `01` is left alone. `inproc` needs no conversion at all.

## Security (RFC 24, 25, 26, 27, 32)

### PLAIN (RFC 24)

- Exchange: `HELLO(u8 len username, u8 len password)` → `WELCOME` → `INITIATE(metadata)` → `READY(metadata)`.
- Username and password are each 0..255 octets.
- PLAIN SHOULD NOT be used without transport security.
- libzmq always sends a ZAP request for PLAIN, and the handshake fails if there is no handler.

- **libzmq bug:** `src/plain_common.hpp` declares the ERROR prefix as the C literal `"\x05ERROR"`. A `\x` escape consumes every following hex digit, so `\x05E` is the single octet `0x5E` and libzmq's PLAIN server sends ERROR as `^RROR reason-length reason`. Its PLAIN client likewise expects `^RROR` and treats an RFC-correct ERROR as an unexpected command. This is still present on libzmq `master`; reported as [zeromq/libzmq#4943](https://github.com/zeromq/libzmq/issues/4943).

**Design:**
- A `Credential` newtype checks the 255-octet limit when it is constructed; the password is zeroized and never printed.
- The server returns a `ZapRequest` and waits for a `ZapReply`, so authentication can be synchronous or asynchronous.
- Our PLAIN client also accepts libzmq's `^RROR` form. No valid command starts with `0x5E`, so this cannot misread anything else.
- We send the RFC form. A libzmq client then closes with "unexpected command" rather than "authentication failed"; the connection fails either way.

### CURVE (RFC 25, 26)

| Command | Size (octets) | Notes |
|---|---|---|
| HELLO | exactly 200 | version 1.0, 72 zero octets of padding (not checked on receipt) |
| WELCOME | 168 | |
| INITIATE | >= 257 | |
| READY | >= 30 | |
| MESSAGE | >= 33 | |

Short-nonce prefixes are `CurveZMQHELLO---`, `CurveZMQINITIATE`,
`CurveZMQREADY---`, `CurveZMQMESSAGEC` and `CurveZMQMESSAGES`. Long-nonce
prefixes are `WELCOME-`, `COOKIE--` and `VOUCH---`.

- Short nonces SHALL strictly increase per direction.
  - libzmq checks `nonce > last`, so gaps are allowed, and starts at 1.
  - Sending fails at `u64::MAX` rather than wrapping.
- Any malformed command SHALL disconnect. The server never sends ERROR for a bad MESSAGE, and the client never sends ERROR at all.
- libzmq deviations we must match:
  - MESSAGE goes on the wire as a single-part **data frame**, not the command frame RFC 25 describes: libzmq's mechanism replaces the message, flags included, before framing. A COMMAND-flagged MESSAGE sent to libzmq is taken for a command and its contents are never delivered. We send data frames and accept both forms.
  - The MESSAGE flags octet carries MORE (`0x01`) **and COMMAND (`0x02`)**, although the RFC requires bits 7–1 to be zero.
  - Post-handshake commands are boxed as MESSAGE with COMMAND set.
  - On receipt, mask the flags with `0x03`.
  - The server keeps per-connection state instead of being stateless; this is indistinguishable on the wire.
- **Crypto:** `dryoc`'s libsodium-compatible `crypto_box` (curve25519xsalsa20poly1305). The server's cookie is sealed by the same box keyed with a random key, which is libsodium's `crypto_secretbox`. dryoc's Salsa20 uses AVX2 or AVX-512 where the CPU has them.
  - NaCl puts the tag before the ciphertext; the detached APIs are used and the layout is `tag || ct`, verified against libzmq on the wire (see below).

**Design:**
- `Keypair` can only be generated or derived from its secret key, so a mismatched pair cannot be constructed. `SecretKey` is zeroized, not `Clone`, and its `Debug` prints nothing of it.
- Transient keys exist only inside the mechanism.

**Done in `zmtp` (sans-IO):**
- `CurveClient`, `CurveServer` and `PendingCurveAuthentication` mirror PLAIN's state machines. ZAP sees `ZapCredentials::Curve(PublicKey)`, the client's long-term key, after the vouch has proven the client holds its secret.
- `CurveCodec` boxes and unboxes frames after the handshake: the client sends from nonce 3 and the server from nonce 2, each refuses a nonce not above the peer's last, and sending stops at `u64::MAX`.
- Checks beyond libzmq: the vouch must name our long-term key as well as C' (RFC 26; libzmq checks only C').
- Verified on the wire against libzmq 4.3.5 in both roles, with multipart messages and 100 KB frames, using the key pairs from libzmq's `zmq_curve(7)`; public keys derived from those secrets match the published ones.

**Done on connections and sockets:**
- `Security::curve_client(keypair, server_key)` and `Security::curve_server(keypair)`.
- With no ZAP handler bound, a CURVE server accepts any client that knows its public key, as libzmq does, and the connection records no authentication. With one, the handler is sent `ZapCredentials::Curve(client_key)`. See ZAP below.
- After the handshake every frame is boxed, including PING, PONG, SUBSCRIBE and CANCEL, as libzmq boxes them.
- Security applies to TCP and IPC. Over `inproc` no mechanism runs, as in libzmq.

### ZAP (RFC 27)

- Request frames: `"" | "1.0" | request_id | domain | address | identity | mechanism | credentials...`.
- Reply frames: `"" | "1.0" | request_id | status | text | user_id | metadata`.
- Status codes: 200 OK, 300 temporary failure, 400 authentication failure, 500 internal error.
- User-Id and metadata are meaningful only with 200.
- The handler binds `inproc://zeromq.zap.01`. That endpoint is internal to the process and never appears on the wire.
- libzmq behaviour to match:
  - ERROR reason strings are `"400"` or `"500"`. A 300 closes the connection silently.
  - NULL uses ZAP only when a domain is set.
  - CURVE without a handler accepts the connection (encryption only, the "Stonehouse" pattern) unless `ZAP_ENFORCE_DOMAIN` is set.
  - The request's identity frame is the server socket's own identity (`ZapRequest::identity`), not the connecting peer's as RFC 27 can be read to say (libzmq [#4161](https://github.com/zeromq/libzmq/issues/4161)).

**Design:**
- The handler is a REP or ROUTER socket bound at `inproc://zeromq.zap.01` in the server's context, as with libzmq, so one written for libzmq's socket needs no more than the socket calls changed. A server connection looks for it when it has a client to ask about, makes itself a pipe pair to it as libzmq's session does, and sends the request; the I/O thread goes on with other connections until the reply comes.
- The handler may read and write the frames itself. `ZapRequest::try_from(&message)` parses what a REP or a ROUTER receives, and `request.reply(ZapReply)`, `accept(user_id)` and `deny()` make the reply for the same socket. `ZapReply::Ok { user_id, metadata }` is the only variant that carries those fields.
- A reply is checked as libzmq checks it, in its order: seven frames, an empty first, version `1.0`, the request's id, a status of 200, 300, 400 or 500, metadata that parses. Each failure ends the handshake and is its own `InvalidZapReply`, as each is its own `ZMQ_PROTOCOL_ERROR_ZAP_*`.
- When a server asks is libzmq's rule for each mechanism, set by `zap_domain` and `zap_enforce_domain`: NULL with a domain only; PLAIN always; CURVE whenever a handler is bound, except with enforcing set and no domain. With no handler bound, a NULL or CURVE client is accepted, or refused if the domain is enforced, and a PLAIN client is refused. Verified case by case against libzmq (`tests/interop/tests/zap_handler.rs`).
- A handler that has gone, or never answers, leaves the client to the handshake timeout, unless the client leaves first, which the server sees at once.
- For NULL the socket asks before sending READY (`ZapCredentials::Null`, the peer's address). Success sends READY and records the user id; 400 and 500 send ERROR, and 300 closes silently. ZMTP 1.0 and 2.0 peers are refused at the greeting, as libzmq refuses them whenever a NULL socket has a domain or the mechanism is not NULL.
- **A single function maps `ZapStatus` to READY, a silent close, or ERROR, and every mechanism goes through it.** libzmq commit ba63f037 fixed a GSSAPI bug where READY was sent despite a rejection; this design rules that bug out.
- The sans-IO handshake has a `WaitingForZap` state.

### Z85 (RFC 32)

- Binary length must be a multiple of 4 and string length a multiple of 5. Each group of 4 octets is a big-endian u32.
- libzmq refuses to decode the empty string, though it encodes no octets to it; so does `z85::decode`.
- Test vector: `86 4F D2 6F B5 59 F7 5B` ↔ `HelloWorld`.

**Design:** `PublicKey::from_z85` accepts exactly 40 characters. The generic
encoder takes input whose length is checked, and never pads.

## Socket patterns

Rules shared by every pattern:

- One queue per peer, created on connect (whether or not the connection is up yet). On disconnect, what was queued towards the peer is discarded, but what it sent before leaving is still delivered, as libzmq does. RFC 28 says that too SHALL be discarded; libzmq disables its tests for it, and discarding would lose, for example, a request a client sent just before exiting.
- HWM is configurable.
- Messages are never modified.
- HWM is checked per **message**, not per frame.
- A `Message` must contain at least one frame, and an empty frame is valid. ROUTER and REP traffic relies on empty delimiter frames.
- Receive timeouts (`ZMQ_RCVTIMEO`) are per call, not a socket option: every blocking `recv` has a `recv_timeout(Duration)` beside it returning `None` on timeout, as does `Monitor::recv_timeout`. libzmq's `-1`, `0` and `N` map to `recv`, `try_recv` and `recv_timeout`. `recv` fails only with `Terminated`, and each call site shows how long it may block. Async code races `recv_async` against its executor's timer.
- Send timeouts (`ZMQ_SNDTIMEO`) are per call too: every blocking `send` has a `send_timeout` beside it (`send_all_timeout` for `XPUB_NODROP`) returning what that socket's `try_send` returns, so `try_send` is `send_timeout` with a zero timeout. On timeout the message is handed back: `Err(message)`, or `Full(message)` for ROUTER, SERVER and PEER, which still report an unknown peer at once. REQ's `request_timeout` covers waiting for room.

### REQREP (RFC 28)

- **REQ**
  - Sends an empty delimiter frame, round-robins requests, and keeps strict lockstep.
  - Accepts replies only from the peer it last sent to; others are discarded.
  - With no peers it blocks or errors, and never drops.
  - libzmq also drops the connection when a reply has no delimiter, over `tcp` and `ipc`.
- **REP**
  - Strips the whole envelope (every identity frame plus the delimiter), stores it, and restores it on reply.
  - Never blocks on send.
  - Requests without a delimiter are dropped.
- **DEALER**: round-robin, fair-queue, never drops. libzmq also allows DEALER↔DEALER.
- **ROUTER**
  - Prefixes received messages with the identity frame.
  - In libzmq, by default, an unknown or full peer means a silent drop and never a block. `mandatory` returns an error instead.
  - A duplicate identity is ignored, unless `handover` is set.
  - Here, sending to an unknown routing id always fails, handing the message back (`ZMQ_ROUTER_MANDATORY`). `try_send` also fails when the peer is full; `send` waits for room. Ignoring `try_send`'s error is libzmq's default.
  - `connect_with_routing_id` is libzmq's `CONNECT_ROUTING_ID` set before a `zmq_connect`: the peer connected to has the routing id given, at once, whatever identity it announces. A routing id already in use fails with `Error::RoutingIdInUse`, where libzmq aborts.
  - `set_notify`, with the `draft` feature, is libzmq's draft `ROUTER_NOTIFY`: an empty message from a peer's routing id once its handshake completes, when it disconnects, or both, over TCP and IPC. A connection that never completed its handshake is not announced, and a disconnection follows everything the peer sent.
  - `set_handover` and `set_probe` (also on DEALER) are libzmq's `ROUTER_HANDOVER` and `PROBE_ROUTER`. A probe goes to every new peer, connected or accepted; on reconnection it is not re-sent, as in libzmq, whose pipe also survives.
- libzmq extensions: `REQ_RELAXED`, `REQ_CORRELATE` (a 4-octet request id before the delimiter), `PROBE_ROUTER`, `CONNECT_ROUTING_ID`.

**Design changes from the initial sketch:**
- `Request<'_>` (REP) owns the full envelope as a stack of frames. It is opaque, with an optional read accessor, so multi-hop proxies work.
- ROUTER's `Message` keeps the delimiter visible, and the user handles it. ROUTER also exposes a raw frame path for proxies.
- REQ: `correlate` is a socket option, not a mode that switches on implicitly when a future is dropped.
  - A dropped `request_async` future leaves the socket in relaxed mode: the next request is allowed, and the late reply is filtered out by pipe and, when `correlate` is on, by request id.
  - `request_timeout` is the exception: it turns `correlate` on for good, since calling it asks for abandonment, where dropping a future may be accidental. A ROUTER application serving the REQ then sees the request id frame; REP peers do not notice.
- Dropping a REP `Request` without replying is allowed by the RFC, but the REQ peer then stalls. This is documented on `Request`.
- Over `tcp` and `ipc`, a connection that sends a REQ what is not framed as a reply (a delimiter, after a request id if any, then a body) is closed and not retried, as libzmq's REQ session closes it. Over `inproc` such a reply is dropped and the wait continues, as in libzmq.
- Two deliberate differences from libzmq's REQ:
  - If the asked peer's connection closes before replying, `request` fails with `RequestError::PeerGone`; libzmq waits forever.
  - After `request_timeout` gives up (`RequestError::TimedOut`), the socket takes a new request at once. libzmq's REQ is stuck after `ZMQ_RCVTIMEO` (EFSM) unless `ZMQ_REQ_RELAXED` is set.

### PUBSUB (RFC 29)

- **PUB and XPUB** never block; a full queue means a silent drop. Matching is a binary prefix match on the first frame.
- **XPUB**
  - Delivers subscription requests to the application. It MAY de-duplicate them, and it SHALL generate unsubscribes when a subscriber disconnects.
  - libzmq also delivers non-subscription messages sent by XSUB peers.
- **XSUB**
  - Forwards to all publishers.
  - Delivers every message it receives, as libzmq's XSUB does: only SUB filters by topic. Its subscriptions tell publishers what to send.
  - SHOULD unsubscribe on close, and resends its subscriptions on reconnect.
- libzmq extensions: `XPUB_NODROP` (errors instead of dropping, opt-in), `VERBOSE`/`VERBOSER`, `MANUAL`, `WELCOME_MSG`, `INVERT_MATCHING`, `ONLY_FIRST_SUBSCRIBE`, `CONFLATE`.

**Design changes:**
- `Socket<XPub>` receives `XPubEvent::{Subscribe(Frame), Cancel(Frame), Message(Message)}` rather than libzmq's `01`/`00`-prefixed messages.
- `Socket<XSub>` has `subscribe`, `unsubscribe`, `send` and `recv`, and `forward(XPubEvent)` for proxies, so an XPUB's events pass straight upstream.
- `send` never blocks and returns how many subscribers got the message. `try_send_all`, `send_all` and `send_all_async` are `XPUB_NODROP`: all matching subscribers must have room. PUB has them too.

**Done (XPUB and XSUB):**
- XPUB reports a topic's first subscription and last cancel across all peers, as libzmq does without `XPUB_VERBOSE`. A peer that disconnects cancels its topics. Anything else a peer sends is delivered as `XPubEvent::Message`.
- A cancel for a topic the peer does not hold is reported, whether or not another peer holds it, as libzmq reports it (`rm_result == not_found`; its code marks this with a TODO).
- One difference from libzmq:
  - A ZMTP 1.0 subscriber's implicit subscription is reported as `Subscribe("")`. libzmq reports nothing on arrival, yet still sends the cancel when the peer leaves.
- XSUB `send`: every frame starting with `01` or `00` subscribes or unsubscribes, as libzmq's does, so the topics stay counted and one message can hold several subscriptions. A cancel the publishers are not to hear of, its topic being held another time or not at all, is left out of what is sent; libzmq leaves it out too, but frame by frame, so that dropping the last frame leaves the message unfinished and the next one joined to it. Ours sends what is left as a whole message.
- XSUB, like SUB, never drops a subscription at the HWM: it goes to peers past it, where libzmq's `dist_t` drops it. An XSUB's other messages are dropped for a peer at the HWM, as libzmq's are.
- `set_verbosity(Verbosity::Subscriptions)` is `XPUB_VERBOSE`, and `Verbosity::Everything` is `XPUB_VERBOSER`. As in libzmq, a peer that leaves under `Everything` cancels each of its topics even if others remain.
- `ManualXPub` is `XPUB_MANUAL`. Each subscription or cancel arrives as a `SubscriptionRequest` tied to the peer that sent it. It has no effect until `accept`, or until `subscribe`/`unsubscribe` set something else for that peer. `SubscriptionRequest::send` is `XPUB_MANUAL_LAST_VALUE`: to that peer alone. Every request is reported, whatever the verbosity; a departed peer's requested topics come as cancels with nobody to act on.
- `set_welcome` is `XPUB_WELCOME_MSG`, sent to each new peer.
- `set_invert_matching` on PUB, XPUB and SUB is `INVERT_MATCHING`. XSUB has none, as it filters nothing and libzmq's option does not apply to it.
- An XSUB to XPUB `Proxy` drops for a full subscriber, as libzmq's does by default; `Proxy::no_drop` is libzmq's proxy with `XPUB_NODROP` on its XPUB, holding back the publishers instead.
- Over tcp and ipc an XPUB rarely refuses at its HWM: the I/O thread frees room in the pipe as soon as it writes, and the kernel's buffers take the rest. libzmq's writer learns of reads only in batches, so its queue reaches the HWM sooner.
- `topics_count` on PUB, XPUB, SUB and XSUB, with the `draft` feature, is libzmq's draft `TOPICS_COUNT`: distinct topics, however many times or by however many peers each is subscribed. A publisher's applies what its subscribers have sent first, where libzmq needs another call on the socket to do so. Under `ManualXPub` it counts the topics accepted or set, as libzmq's does.
- `set_only_first_subscribe` on PUB, XPUB and XSUB, with the `draft` feature, is libzmq's draft `ONLY_FIRST_SUBSCRIBE`. By default a PUB or XPUB reads a subscription from any frame of a message a peer sends, as an XSUB does of what it sends; with the option the later frames are read only when the first is a subscription, which is what libzmq's does, whatever its manual says. An XPUB reports each subscription as its own event, and the frames between them as messages: a libzmq application gets a subscription that is reported as the last frame of the message the frames before it began.

**Done (PUB and SUB):**
- `Socket<Pub>::send` returns how many subscribers the message was queued for, so a full queue or a topic nobody wants is visible without being an error.
- A SUB counts its subscriptions: every `subscribe` goes upstream, as in libzmq, while `unsubscribe` sends CANCEL only for the last one. A publisher keeps one subscription per topic and peer, as libzmq's XPUB does.
- `Socket<XSub>::set_verbose_unsubscribe`, with the `draft` feature, is libzmq's draft `XSUB_VERBOSE_UNSUBSCRIBE`: every unsubscription goes upstream, even of a topic subscribed more than once or not at all. An XPUB reports the ones for topics the peer does not hold, as above.
- A SUB filters what arrives too. That covers publishers that send everything, and messages queued before an `unsubscribe`.
- A SUB's subscriptions go to a peer as soon as `connect` returns. A subscription is never dropped at the HWM: it goes to peers past it. An XSUB's other messages are dropped for a peer at the HWM, as libzmq's are.
- A session replays the topics it has carried to each new connection after a reconnect, which is the effect of libzmq's hiccup. Cancelled topics are not replayed.

**`CONFLATE`** (PUSH, PULL, PUB, SUB, DEALER): each queue holds only the latest message and the HWM no longer applies. libzmq conflates both directions, which can lose all but the last of a SUB's subscriptions; here the subscription direction never conflates.

**`IMMEDIATE`** (`SocketOptions::immediate`): a TCP or IPC connection is a peer only while its handshake has completed, so messages are not queued for peers that are not there, and what was queued on a connection that breaks is discarded. As in libzmq, `inproc` ignores it. A connection accepted later reaches the socket only when the socket is next used, so an idle SUB subscribes on it then; `inproc` connections already waiting for a name join in the bind, as libzmq attaches them there, and keep what they queued even if their socket was dropped first. Their pipes then hold both sides' HWMs, as for a connect to a bound name, where before the bind they held only the connecting side's. PEER's `connect_peer` fails with `Error::Immediate` on a socket that has it set, as libzmq's fails with `EFAULT`: there is no peer to name until the connection is up.

**`LINGER`**: `SocketOptions::linger` is `None` by default, the socket type's own default as libzmq has it: forever, but zero for SUB, XSUB and DISH, so that subscriptions and joins queued to a peer that never comes do not hold up the context. `Some` overrides it for any type.

**`fork`**: as in libzmq, a forked child may only close the sockets and contexts it inherited, which waits for nothing there, the I/O threads being the parent's; it then makes a context of its own.

**`unbind` and `disconnect`** (`zmq_unbind`, `zmq_disconnect`): each undoes a bind or connect, closing its listener or ending its retries, and drops the peers that came through it. As in libzmq, what those peers sent is discarded and what was queued to them is delivered within the linger. Differences:
- `unbind` returns once the I/O thread has closed the listener, so the address can be bound again at once; libzmq closes it in the background.
- `unbind` of an `inproc` name frees the name and leaves the connections made to it, as libzmq's does.
- A TCP `connect` to a host name only checks that it looks like one, and resolves it on the I/O thread for each connection attempt, as libzmq does: `connect` neither waits on DNS nor fails on it, a name that does not resolve yet is retried like a refused connection, and a reconnect follows the name to a new address. `bind` takes `*`, an address or an interface name such as `tcp://eth0:5555`, as libzmq does, the interface's IPv4 address if it has one; it also takes a host name, as libzmq's does, resolved at once, and one that does not resolve is `Error::NoSuchDevice` (libzmq's `ENODEV`).
- `connect` takes libzmq's `tcp://source;host:port`: the connection is made from `source`, `*`, an address or an interface name with a port (`*` for any), bound with `SO_REUSEADDR` before connecting as libzmq does. As in libzmq, a source is never a host name, so nothing is looked up for it. libzmq resolves the source only when it connects, so its `connect` accepts one it cannot resolve, such as a host name, and then never connects; ours resolves it at once, and that is `InvalidEndpoint`.
- TCP sockets are given, before they connect or listen, as libzmq's `tcp_open_socket` gives them: `SocketOptions::type_of_service` (`ZMQ_TOS`), also set on each accepted connection; `SocketOptions::bind_to_device` (`ZMQ_BINDTODEVICE`, Linux and Android only); and, with the `draft` feature, `Socket::set_busy_poll` (`ZMQ_BUSY_POLL`, Linux only). As in libzmq, a device the socket cannot be bound to fails a bind, and each attempt of a connect, which keeps retrying. Failing to set the type of service or busy polling is ignored, where libzmq aborts. `ZMQ_TOS` cannot be read back: it is a field of the options. libzmq's draft `ZMQ_PRIORITY` (`SO_PRIORITY`) is not provided.
- `SocketOptions::socks_proxy` (`ZMQ_SOCKS_PROXY`) makes TCP connections through a SOCKS5 proxy (RFC 1928), as libzmq's `socks_connecter_t` does. `SocksProxy::new` takes libzmq's `host:port`, or `source;host:port` to reach the proxy from a source address; `with_credentials`, with the `draft` feature, is libzmq's draft `ZMQ_SOCKS_USERNAME` and `ZMQ_SOCKS_PASSWORD` (RFC 1929).
  - As in libzmq: the proxy is asked to CONNECT to the endpoint's address, or its host name unresolved, of at most 255 octets; one method is offered, a user name and password if a user name is set and none otherwise, and a proxy choosing the former unasked is sent empty ones; anything the proxy refuses closes the connection, which is tried again; the endpoint's own source address is dropped; `ipc`, `inproc` and binds do not go through it.
  - The proxy's address is checked when the `SocksProxy` is made, where libzmq takes any string and fails to connect. The monitor's `Connected` comes once the proxy has connected us, as libzmq's does.
- `disconnect` takes the endpoint as written to `connect`, or any string resolving to the same address; `unbind` takes it as bound or as written, but a wildcard port or `ipc://*` only as bound. Neither matching is `UnknownEndpoint` (libzmq's `ENOENT`).

**IPC bind**: libzmq unlinks whatever is at the path before binding, which deletes a regular file there or takes the name from a socket another process is listening on. Here a bind removes only a stale socket file, one nobody is listening on, as a crashed process leaves behind; a live socket or any other file is `AddrInUse`. This is a deliberate safety exception to matching libzmq.

**TCP options**: every TCP connection, connecting or accepted, has Nagle off, as libzmq's `tune_tcp_socket`. `SocketOptions::tcp_keepalive` turns on keepalive probes with an optional idle time, interval and count (`ZMQ_TCP_KEEPALIVE`, `_IDLE`, `_INTVL`, `_CNT`); `None` leaves the system's setting, as libzmq's default of `-1`. There is no way to force probes off where a system turns them on by default.

### PIPELINE (RFC 30) and EXPAIR (RFC 31)

- **PUSH** round-robins to available peers. With none available it blocks or errors, and never drops.
- **PULL** fair-queues.
- **PAIR** has at most one peer; libzmq terminates any second pipe. With no peer it blocks or errors.

**Done (PAIR):**
- The oldest peer is the one. Any other is turned away by closing its connection, as libzmq terminates the pipe. Messages a turned-away peer already sent are lost with it, as in libzmq; a libzmq PAIR keeps reconnecting and gets in once the slot is free.
- The slot frees only when the peer's session ends for good. A connecting session that is reconnecting keeps it, as libzmq's pipe does.
- Messages a departed peer had already delivered are still received, as libzmq's PAIR delivers them. Difference from libzmq: its PAIR holds the departed peer's pipe until the application has read them, and turns away a peer that arrives meanwhile, whose messages are lost; ours frees the slot when the session ends, so the newcomer is let in and its messages follow the first peer's.
- `send` and `recv` wait while there is no peer or no room; `try_send` hands the message back.

### Thread-safe types (RFC 41, 48, 49, 51, 52)

These are libzmq's draft socket types, behind the `draft` Cargo feature
(off by default, like libzmq's `--enable-drafts`), since their RFCs are
drafts and their API may change. `zmtp` knows their names regardless.

A libzmq built without drafts still creates these sockets, but aborts on
their first handshake (`mechanism.cpp`: the socket-type name table only
lists them in a drafts build). The flake therefore uses
`zeromq.override { enableDrafts = true; }`; the draft interop tests check
`zmq_has("draft")` and skip themselves on a libzmq without them. GitHub CI
uses the same dev shell with `ZMQ_INTEROP_STRICT` set, so a skip there is a
failure.

- Single-part only. Received multipart messages MUST be discarded, and the peer MAY be disconnected.
- **SERVER and PEER**
  - The routing id is a local, non-zero u32 assigned by us, never by the peer. libzmq starts it at a random value and increments.
  - Unknown id → `UnknownPeer` (libzmq's `EHOSTUNREACH`). Full queue → block, or `Full` for a non-blocking send (`EAGAIN`).
  - `connect_peer` returns the id synchronously.
- **CLIENT and SCATTER** round-robin and never drop. **GATHER** fair-queues.

**Done (CLIENT and SERVER):**
- `Socket<Client>` and `Socket<Server>` send and receive `Frame`s, not `Message`s, so sending a multipart message does not compile. Received multipart messages are dropped.
- SERVER gives each peer a `ClientId`: non-zero, from a counter that starts at a random value, as libzmq does. `send(id, frame)` waits while that client is full and fails with `UnknownPeer` for an unknown or departed one; `try_send` reports `Full` or `UnknownPeer` and hands the frame back. `disconnect_client(id)` closes a client's connection.
- Verified against libzmq's CLIENT and SERVER both ways, a libzmq SERVER replying included, through its draft routing-id API looked up at run time.

**Done (RADIO and DISH):**
- `Socket<Radio>::send(&group, body)` reaches every DISH peer that joined the group, matched exactly, and never blocks: a full dish misses the message, as in libzmq. It returns how many dishes it was queued for.
- `try_send_all`, `send_all`, `send_all_timeout` and `send_all_async` send only once every dish in the group has room, as libzmq's RADIO does with `ZMQ_XPUB_NODROP`; a group nobody joined is waited for by no one.
- `Socket<Dish>` joins and leaves groups (`false` for a second join, or leaving one not joined, as libzmq refuses them), and receives `(Group, Frame)`. It filters what arrives, so messages queued before a leave are dropped. A join is never dropped: it goes to peers past the HWM.
- On the wire, messages are `group (MORE) | body` and membership changes are JOIN and LEAVE commands, whatever the ZMTP 3.x version, as libzmq's DISH sends them. Inside the process, DISH writes `zmtp::Membership` in a `0x01`/`0x00` message form, as SUB does subscriptions; engines convert, and a session replays its groups after reconnecting.
- The interop tests drive libzmq's RADIO and DISH through its draft API (`zmq_join`, `zmq_msg_set_group`, `zmq_msg_group`), looked up at run time: a libzmq without drafts exports them only under C++-mangled names.
- UDP, RADIO/DISH's other transport, is not there yet.

**Done (SCATTER and GATHER):**
- `Socket<Scatter>` load-balances single frames to its GATHER peers and waits while none has room, as PUSH does; `Socket<Gather>` fair-queues them, as PULL does, and drops multipart messages. Sending a multipart message does not compile.
- Verified against libzmq's SCATTER and GATHER in both directions.

**Done (PEER and CHANNEL):**
- `Socket<Peer>` routes as SERVER does, by the `PeerId` it gives every peer, connected or accepted. `connect_peer(endpoint)` returns the new peer's id at once, as libzmq's `zmq_connect_peer` does, so messages to it queue before the connection is up. `send`, `try_send` (`SendError`), `recv` and `disconnect_peer` mirror SERVER's.
- `Socket<Channel>` is PAIR in single frames: the first peer is the one, and multipart messages received are dropped.
- Verified against libzmq's PEER both ways and its CHANNEL.
- **CHANNEL** has a single peer.
- **RADIO**
  - Silently drops when full, and never blocks.
  - Never delivers JOIN or LEAVE to the application.
- **DISH**
  - Filters by exact match. Joining the same group twice or leaving an unjoined group is an error.
  - Replays its joins on reconnect.
- Group: 0..255 octets with no NUL octets.
  - libzmq **aborts the process** on a remote group over 255 octets; we disconnect the peer instead.
- **RADIO/DISH wire format:**
  - Over TCP, IPC or WS: two frames, `group (MORE) | body`.
  - JOIN and LEAVE are commands: `\x04JOIN` or `\x05LEAVE`, followed by the group.
  - Over UDP: a datagram `u8 group_len | group | body`, at most 8192 octets. RADIO only connects and DISH only binds.

**Design:**
- SERVER's `ClientId` and PEER's `PeerId` each hold a `NonZeroU32` (separate types from the ROUTER identity).
- `Group::new` is fallible.

## ZWS (RFC 45), not planned

WebSockets are not planned unless someone asks for them: there is too little call for them. Nor are STREAM sockets, libzmq's raw TCP socket type, which no RFC covers. What follows is what an implementation would have to do.

- libzmq implements only 2.0.
- Subprotocols: `ZWS2.0/NULL`, `ZWS2.0`, `ZWS2.0/PLAIN`, and `ZWS2.0/CURVE` (a libzmq extension).
- Each WS binary message carries one frame, prefixed by a flag octet (`01` = more, `02` = command).
- Text frames and fragmented messages are rejected.
- Plain `ZWS2.0` carries no READY, so the socket-type check is skipped.
