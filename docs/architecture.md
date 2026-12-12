# Architecture

zmq-rs follows libzmq's runtime design: sockets live in the user's threads,
and connections are served by a small pool of I/O threads that the sockets
talk to through lock-free pipes. The wire protocol (`zmtp`) and the pipes
(`zmq-pipe`) know nothing about threads or sockets; `zmq-core` puts them
together.

```
user thread                              I/O thread (one of N, each a mio event loop)
───────────                              ─────────────────────────────────────────────
Socket ──Writer<Message>──▶ pipe ──▶ Session ── Engine ── TcpStream
       ◀──Reader<Message>── pipe ◀──    │       Greeting → Handshake → Codec
                                        └─ owns the pipes
Context ─ IoCommand ─▶ mailbox + mio::Waker
```

## Crates

| Crate | Role | I/O |
|---|---|---|
| `zmtp` | Greeting, handshakes (NULL, PLAIN, CURVE), ZAP, Z85, commands, frame codecs: state machines over bytes | none |
| `zmq-pipe` | SPSC `Writer`/`Reader` with high-water marks and wakers | none |
| `zmq-core` | Context, I/O threads, sessions, engines, transports, routing | mio |
| `zmq` | Typed sockets for applications | via `zmq-core` |

Only `zmq` has a stable API. The other three are its internals: `zmq`
requires exactly the versions it was built with, all four are released
together, and what applications need of them `zmq` re-exports.
| `tests/interop` | Tests and benchmarks against the reference libzmq | libzmq |

## Pieces in `zmq-core`

Files are under `crates/zmq-core/src/`.

| Piece | File | Role | libzmq |
|---|---|---|---|
| `Context` | `context.rs` | Shared handle to N I/O threads; dropping the last clone stops and joins them. Counts its open sockets against `ZMQ_MAX_SOCKETS` (`SocketSlot`), and holds the defaults of sockets made later (`ZMQ_IPV6`, `ZMQ_BLOCKY`) | `ctx_t` |
| `IoThread` | `io_thread.rs` | A `std` thread running `mio::Poll`, reached through a command channel plus a `mio::Waker`. Named and kept to CPUs as `ThreadOptions` say | `io_thread_t`, `mailbox_t`, `thread_ctx_t` |
| `IoCommand` | `io_thread.rs` | The thread's command type (`Connect`, `Listen`, `Shutdown`, `Stop`) | `command_t` |
| `Listener` | `context.rs` | A bound port; accepted connections arrive through an accept queue of `Connection`s | `tcp_listener_t` |
| `Accepting`, `Accepted` | `accept_queue.rs` | The two ends of an accept queue: where connections wait for their socket to take them, and are forgotten if they leave first | none: libzmq attaches a pipe when its socket next runs |
| `IpcListener` | `context.rs` | A bound `ipc://` path (Unix domain socket), served like a TCP listener; removes its socket file when it closes | `ipc_listener_t` |
| `Stream` | `transport.rs` | A connection's byte stream, TCP or Unix domain socket; engines and sessions are the same for both | `tcp_connecter_t`, `ipc_connecter_t` |
| `TcpTuning` | `transport.rs` | What a TCP socket is given before it connects or listens: type of service, priority, device, buffers, busy polling, and whether a host is resolved to IPv6; and once connected, how long data may go unacknowledged (`ConnectionConfig::tcp`) | `tcp_open_socket`, `tune_tcp_maxrt` |
| `resolve_tcp`, `interface_addr` | `transport.rs` | The address of a host or an interface, of the family `ZMQ_IPV6` calls for: IPv4, or IPv6 with an IPv4 address mapped into it. The `zmq` crate resolves a bind with them at once, and a session each attempt to connect | `ip_resolver_t` |
| `SocksClient` | `socks.rs` | A SOCKS5 negotiation, sans-IO; the engine runs it on a new connection before its greeting when the socket has a proxy (`ConnectionConfig::socks_proxy`) | `socks_connecter_t` |
| `InprocListener` | `context.rs` | A bound `inproc` name in the context's registry; paired connections arrive the same way | `ctx_t::endpoints`, `pend_connection` |
| `Session` | `io_thread.rs` | One per peer: owns both pipe ends and outlives individual connections, reconnecting on its `Reconnect` schedule and lingering after close | `session_base_t` |
| `Reconnect` | `reconnect.rs` | When to try connecting again after a connection fails or ends | `get_new_reconnect_ivl` |
| `Engine` | `engine.rs` | One connection over a `Stream`: greeting, handshake, then codecs, with partial-write buffering | `zmtp_engine_t` |
| `Output` | `output.rs` | What an engine has yet to write; large payloads go from their own buffers | `encoder_base_t` |
| `TokenWaker` | `io_thread.rs` | A pipe waker that queues its session or listener id once and wakes the event loop | `activate_read`, `activate_write` |
| `Security` | `security.rs` | A connection's mechanism, with its keys or credentials | `mechanism_t` |
| `ZapHandler` | `context.rs` | Where a connection finds its context's ZAP handler, the socket bound at `inproc://zeromq.zap.01`, and gets a pipe pair to it | `session_base_t::zap_connect` |
| `Monitor`, `Event` | `monitor.rs` | Typed events about a socket's listeners and connections | `zmq_socket_monitor` |

Routing, one module per pattern, all built on `peers.rs` (the peers a socket talks to):

| Module | Patterns | libzmq |
|---|---|---|
| `load_balancer.rs`, `fair_queue.rs` | Sends to the next peer with room; receives round robin | `lb_t`, `fq_t` |
| `reqrep.rs` | REQ, REP envelopes | `req_t`, `rep_t` |
| `router_table.rs` | ROUTER, by routing id | `router_t` |
| `pubsub.rs` | PUB, SUB, XPUB, XSUB | `xpub_t`, `xsub_t` |
| `pair.rs` | PAIR | `pair_t` |
| `server_table.rs` | SERVER, by numeric id | `server_t` |
| `radiodish.rs` | RADIO, DISH | `radio_t`, `dish_t` |

`test_support.rs` builds fake connections for unit-testing routing without
threads. The typed sockets applications use are in `crates/zmq/src/socket.rs`.

## Event flow

An I/O thread wakes for three reasons, all handled in one loop:

1. **Socket readiness** from mio, for a session's TCP stream.
2. **Pipe wakeups**: when a socket sends into an empty pipe, or reads from a
   full one, the pipe's waker queues the session id and wakes the loop.
3. **Commands** from other threads, such as a new connection or shutdown.

Each due session is driven until it can make no more progress: flush output,
take messages from the socket while less than 64 KiB is unsent, then read and
deliver input.

mio is edge-triggered, so reads and writes always continue until the OS says
`WouldBlock`. The exception is backpressure: when the receive pipe is full
the engine stops reading early and keeps the refused message. The pipe's
waker resumes it once the socket catches up, since the TCP stream will not
signal again for data it has already reported.

## Lifetimes

- A connection's pipes exist as soon as `connect` returns, so messages sent
  before the handshake are queued and delivered once it completes.
- A connecting session outlives its TCP connections. After a connection
  error (I/O error, peer closed, refused) it reconnects on its `Reconnect`
  schedule, keeping its pipes and any messages queued in them. As in libzmq
  (`session_base_t::engine_error`), a protocol error such as a failed
  handshake or an incompatible peer ends the session instead, closing its
  pipes. Accepted sessions never reconnect.
- A SUB or XSUB session remembers the topics it has carried, and the next
  connection sends them before anything else in the pipe. The new peer
  starts with no subscriptions, so this is how it learns them.
- `Reconnect::Fixed` waits the interval plus random jitter below it, and
  `Reconnect::Backoff` doubles from `initial` up to `max` with no jitter, resetting once a
  connection is made, before its handshake; both follow libzmq's
  `get_new_reconnect_ivl`.
- `ReconnectStop` (`Socket::set_reconnect_stop`, with the `draft` feature)
  is libzmq's draft `ZMQ_RECONNECT_STOP`: a session gives up, as one that
  failed on a protocol error does, when a TCP connection attempt is
  refused, or when a connection breaks or times out before its handshake
  completes. `ZMQ_RECONNECT_STOP_AFTER_DISCONNECT` has no flag, as
  `disconnect` always ends the session. Nothing follows the last event:
  the `Closed` of a refused attempt, as in libzmq, or the `Disconnected`
  of a failed handshake.
- Dropping a connection's sender starts its linger: queued messages keep
  being delivered, across reconnects, until the queue is written or the
  `Linger` deadline passes. `Linger::For(Duration::ZERO)` discards them at
  once. A lingering session with nothing left queued and no established
  connection ends at once, as libzmq's does. Dropping only the receiver
  discards incoming messages but keeps the connection sending.
- `Context::shutdown(timeout)` first marks the context terminated and wakes
  every socket waiting on it, as libzmq's `zmq_ctx_shutdown`: each socket
  holds a waker slot in the context, and every send, receive and poll
  checks the flag first and fails with `Terminated` (`ETERM`). It then
  closes listeners and every session, lets each deliver its queue within
  its linger and the timeout, then joins the I/O threads. Connections still
  delivering or still disconnected at the deadline are reported as
  abandoned. Unlike `zmq_ctx_term`, it does not wait for the sockets to be
  dropped.
- Dropping the last `Context` clone, which every socket holds, shuts down
  with no deadline: as libzmq's `zmq_ctx_term`, it blocks until each
  connection has delivered its queue or its linger has run out, so with the
  default `Linger::Forever` a queue towards an unreachable peer blocks it
  for good.
- `bind` binds immediately, so errors such as an address in use are reported
  to the caller, then hands the listener to an I/O thread.
- An accepted connection reaches the `Listener` only once its handshake has
  succeeded, as in libzmq (`session_base_t::engine_ready`); peers that fail
  never appear. Accepted sessions stay on the listener's I/O thread for now.
- Dropping the `Listener` closes the port: the accept queue's
  `Accepting::poll_closed` wakes the I/O thread when its other end goes
  away.
- A connection that waits in an accept queue is forgotten there if its
  peer leaves before the socket takes it, so a socket that is never called
  does not keep every peer it has had. Whoever queues a connection looks
  for those, each time the queue has doubled since the last look. One
  whose peer sent something stays until the socket has read it, as libzmq
  delivers what a peer sent before it left; a PUB, PUSH, RADIO or SCATTER
  hands its application nothing a peer sends, and forgets it regardless.

## Sockets

A socket lives in the user's thread and owns a `Peers` set: the connections
it made with `connect`, plus those its listeners accepted. Routing
strategies work over that set, as in libzmq:

- `LoadBalancer` (`lb_t`) sends each message to the next peer with room,
  round robin, and waits while none has room.
- `FairQueue` (`fq_t`) takes the next message round robin from peers that
  have one waiting, reports which peer sent it, and drops a peer once its
  session is gone and everything it delivered has been read.
- `RouterTable` (`router_t`) maps routing ids to peers. A peer's routing id
  is the identity from its handshake; anonymous peers get `0x00` and a
  32-bit counter that starts at a random value; a peer reusing an identity
  already in use is ignored, or with handover takes it over and the holder
  is disconnected. A connect can give its peer a routing id instead
  (`ZMQ_CONNECT_ROUTING_ID`), routable before the handshake. With
  `ZMQ_ROUTER_NOTIFY`, the engine queues an empty message from the peer
  once its handshake completes, and the session one when an established
  connection fails. Sending hands the message back for an unknown routing
  id (`ZMQ_ROUTER_MANDATORY` is the only behaviour): `try_send` also
  hands it back when the peer is full, and `send` waits for room.

- `Requester` (`req_t`) sends each request, behind an empty delimiter, to
  the next peer with room and accepts a reply only from that peer,
  discarding what other peers send. With correlation on, a 4-octet request
  id leads the envelope and replies with another id are dropped.
- `Replier` (`rep_t`) fair-queues requests, keeps every frame up to the
  delimiter as the envelope, and sends the reply back behind it.
- `Publisher` (`xpub_t`, `dist_t`) keeps each peer's topics, read from
  subscription messages as it sends, and queues a message for every peer
  subscribed to a prefix of its first frame that has room. It never
  blocks. A ZMTP 1.0 peer, which sends no subscriptions, is subscribed to
  everything. For XPUB it also counts the peers subscribed to each topic
  and queues `XPubEvent`s: a topic's first subscription and last cancel
  (including one caused by a peer leaving), or more with a `Verbosity`, and
  any other message a peer sent. In manual mode (`ManualXPub`) it applies
  nothing itself: each event carries the peer it came from, and the
  application applies subscriptions to that peer. `poll_send_all` waits
  until every matching peer has room (`ZMQ_XPUB_NODROP`), and matching can
  be inverted.
- `Subscriber` (`xsub_t`) counts its topics, sends them to each new peer
  and every change to all peers, and drops arriving messages that match no
  topic. `Topics` does the prefix matching for both. XSUB uses it too,
  with `send_upstream` for messages to every publisher.
- `Pair` (`pair_t`) keeps the oldest peer and closes every other. When the
  peer's session ends, what it delivered moves to a leftover queue that is
  received first, and the next peer to arrive takes its place.

`Peers` can greet each new peer with a message before anything else: an
empty one for `ZMQ_PROBE_ROUTER`, or XPUB's welcome message. As in libzmq,
an accepted peer is greeted when the socket next takes peers in.

Per-socket-type options are methods on that type, so an option a type
lacks is a compile error: `set_conflate` exists only on the
`Conflatable` types (PUSH, PULL, PUB, SUB, DEALER), `set_probe` on ROUTER
and DEALER. Conflation is a one-slot pipe (`pipe_conflated`) in the
directions that carry messages; unlike libzmq, the subscription direction
never conflates, so no subscription is lost. Options that shape
connections, such as conflation, apply to binds and connects made after
they are set.

### `ZMQ_IMMEDIATE`

With `SocketOptions::immediate`, a TCP or IPC connecting session has no
pipes until a handshake completes. It then makes a fresh pipe pair and
hands the socket's end over an accept queue, as a listener does. When the
connection breaks, the session drops those pipes, so the socket loses the
peer and what was queued on it, and makes new ones for the next
connection. Its subscription replay starts afresh, since the socket greets
the new pipes as a new peer. Like an accepted peer, a new connection
reaches the socket only when the socket next takes peers in, which is what
libzmq does too. `inproc` and PEER's `connect_peer` ignore the option.

In the `zmq` crate, REQ/REP lockstep is a borrow: `Socket<Req>::request`
takes `&mut self` until the reply arrives, and `Socket<Rep>::recv` returns a
`Request<'_>` that borrows the socket until `reply(self, ..)` consumes it.
`Socket<Req>::send` and `try_recv` are `request`'s two halves, for a loop
that polls the REQ among other sockets: the socket then keeps the
`Outstanding` request itself (`ReqRouting`), and a later send or request
replaces it, as libzmq's `ZMQ_REQ_RELAXED` has it. A request sent
discards whatever its peers had sent before it, as libzmq's does.

Each peer has a stable `PeerKey`. Keys only grow and removals keep order,
so a peer is found by binary search. A connection learns its peer from the
handshake: the engine publishes the `Established` result before delivering
any message from that handshake, so ROUTER never sees a message it cannot
attribute.

A socket waits on many pipes at once by polling each with the same waker,
so blocking calls, `async` methods and `try_` methods share one code path.
In the `zmq` crate, `Socket<T>` only has the methods its type allows:
`Socket<Push>` has `send`, `Socket<Pull>` has `recv`, and calling the other
is a compile error.

A socket has no file descriptor, as libzmq's has in its mailbox's
signaler, until `Socket::fd` asks for one (`events.rs`). It is then an
eventfd, or a pipe where there is none (`wake_fd.rs`), written by a waker
that stands in the same slots as a blocked thread's or a task's.
`Socket::events` and the `try_` methods register it whenever they find the
socket not ready, having emptied the descriptor first, which makes it edge
triggered as `ZMQ_FD` is. A pipe wakes only a reader that waits, so the
descriptor is written when a socket turns readable and not for each
message, and a socket never asked for one pays nothing. A REQ's send
registers it for the reply, which nothing could wait for before the
request. A `Monitor` has one the same way, and its `try_recv` is the look
that empties it. `zmq::poll` parks
the thread unless an item is a file descriptor; then it waits in `poll(2)`,
on a wake descriptor of the thread's beside the items'.

## Security

`ConnectionConfig::security` (and `SocketOptions::security`) selects NULL,
a PLAIN client with its credentials, a PLAIN server, a CURVE client with
its key pair and the server's public key, or a CURVE server with its key
pair. The engine runs the matching `zmtp` state machine after the
greeting.

Who may connect is the ZAP handler's to say (RFC 27): a REP or ROUTER
socket the application binds at `inproc://zeromq.zap.01`, one for a
context. A server connection that has a client to ask about looks the
name up (`ZapHandler::connect`), gets a pipe pair of its own to the
handler, without limit either way, and sends the request. Then it waits
for the reply on that pipe, which wakes the session. While it waits it
reads its client only to learn that it has gone. A handler that has
gone or never answers leaves the connection to its handshake timeout.
`zap_domain` and `zap_enforce_domain` say when a mechanism asks, and what
becomes of a client with no handler bound, by libzmq's rules; the
engine's `start_mechanism` and `handshake_step` hold them.

A failed authentication is a protocol error: the session ends without
reconnecting, as in libzmq. The authenticated user id and metadata reach
the socket through `Connection::peer().authenticated`.

`ConnectionConfig::metadata` holds the application's `X-` properties
(`Socket::add_metadata`, with the `draft` feature; libzmq's draft
`ZMQ_METADATA`). The engine hands them to whichever mechanism it starts,
and `zmtp`'s `local_metadata` announces them after `Socket-Type` and
`Identity`, in READY or INITIATE.

`ConnectionConfig`'s `hello_message`, `disconnect_message` and
`hiccup_message` are libzmq's draft `ZMQ_HELLO_MSG`, `ZMQ_DISCONNECT_MSG`
and `ZMQ_HICCUP_MSG`. The engine writes the hello first once a handshake
completes; when an established connection fails, the session queues the
disconnect message to the socket if it was accepted, the hiccup message
if it was connected. `inproc` has no session: `connect_inproc` and `pair`
write the hellos, and the binder's `Inbound` yields the disconnect message
last, once the connector's end is gone.

Once a CURVE handshake completes, the engine keeps its `CurveCodec`, and
every frame in or out goes through it: messages, and the PING, PONG,
SUBSCRIBE and CANCEL commands too. A frame that fails to open, or whose
nonce does not increase, is a protocol error and ends the session.

## Heartbeats and deadlines

An engine keeps deadlines rather than timers: the handshake deadline
(`handshake_timeout`, 30 s by default, starting once TCP connects), the next
PING, the PING timeout, and the TTL from the peer's last PING. Each drive
checks them, sends a PING if one is due, and reports the earliest; the
session sets an event-loop timer for it only when it is earlier than the
one already pending. As in libzmq, any frame from the peer clears the PING
timeout and TTL, and a PING carrying a TTL sets one. An expired deadline is
a connection error, so a connecting session reconnects. PINGs are sent only
to ZMTP 3.x peers.

## Monitoring

`Socket::monitor` is libzmq's `zmq_socket_monitor` with typed events: each
`Monitor` yields `Event { endpoint, kind }`. Every connection a socket
makes or accepts shares its `ConnectionConfig::monitor` sink, so sessions
and listeners on the I/O threads report straight to the socket's
monitors; binding reports from the socket's thread.
The `zmq` crate's `Monitor` wraps `zmq-core`'s (`crates/zmq/src/monitor.rs`)
so that it is polled with sockets: `readable` keeps the event it finds
for the next receive, as a socket's does, and reports a stopped monitor
too.

- `Listening`, `BindFailed`, `Accepted`, `AcceptFailed` and a listener's
  `Closed` come from listeners, and carry the bound endpoint, as do the events of the
  connections they accept.
- `Connected` (connections we make), `HandshakeSucceeded`,
  `HandshakeFailed` and `Disconnected` come from sessions as their engine
  progresses. As in libzmq, a connection that was up reports
  `Disconnected` when it ends, after `HandshakeFailed` if its handshake
  never finished. A connection attempt that never connected reports
  `Closed`, as libzmq does for the attempt's socket, and then
  `ConnectRetried { interval }` if it is to be tried again. A `tcp`
  attempt that fails before it has a socket, as on a host name that does
  not resolve, reports only the latter.
- `HandshakeFailure` is `Authentication { status }` (300, 400 or 500, from
  the ZAP handler, or from the server's ERROR for a client), `Protocol`
  with the typed error, or `NoDetail` for a broken connection or timeout.
- Any number of monitors hear every event. Each holds up to 1000 unread
  events, then drops new ones, as libzmq's monitor socket does at its
  default HWM. A sink with no monitors costs one uncontended lock per
  event.
- `Socket::monitor_of` takes an `EventMask`, as libzmq's
  `zmq_socket_monitor` takes its events: the sink keeps each monitor's
  mask and queues an event only to those that asked for its kind.
- An event has libzmq's one endpoint and its version 2 events' `local`
  and `remote` (`monitor.rs`'s `Ends`). A session learns its own address
  from `Stream::ends` when it connects, and an accepted one both ends
  when it is accepted: it is named by the address it was accepted at,
  which for a listener on every interface is not the bound endpoint.
- `ConnectDelayed` comes from `Stream::connect`, which says whether the
  connect is still under way: always for `tcp`, never for `ipc`.
  `CloseFailed` comes from `IpcCleanup::remove`, which fails only for an
  `ipc://*` bind.
- Not reported: anything for `inproc`, which has no listeners, streams
  or handshakes.

## Proxy

`zmq::Proxy` is libzmq's `zmq_proxy_steerable`. It borrows a frontend and
a backend socket and forwards between them in both directions, in libzmq's
raw message form: a ROUTER's messages carry the routing id as their first
frame, and an XPUB's events become `0x01`/`0x00`-prefixed messages, which
an XSUB sends upstream as subscriptions. That raw form makes the classic
shapes work: ROUTER/DEALER is a shared queue, XSUB/XPUB a forwarder, and
PULL/PUSH a streamer.

- Which sockets can be ends (`ProxyEnd`: not REQ or REP, as libzmq's
  proxy never returns a reply to a REP that is one end of two) and which
  can capture (`Capture`: PUB, DEALER, PUSH and PAIR, as libzmq requires)
  are traits, so a wrong choice does not compile.
- `Proxy::single` has one socket as both ends, as `zmq_proxy` given a
  socket twice: what it receives it is sent back, in one direction only.
  `ProxyAlone` is every `ProxyEnd` and REP, which so echoes each request.
- Each direction holds at most one message in flight. While the receiving
  side has no room, that direction stops reading and the other carries on;
  nothing is lost. libzmq blocks in `send`, holding up both directions.
- The proxy moves up to 256 messages per direction, then yields, so
  neither direction starves the other or the control.
- A capture copy the capture socket has no room for is dropped; a slow tap
  never holds up the proxy.
- `ProxyControl` replaces libzmq's control socket: a cloneable handle that
  pauses, resumes and terminates the proxy, waking it at once, and reads
  `ProxyStatistics` (libzmq's eight STATISTICS counters, counting each
  message part).
- `run` blocks the thread; `run_async` is the same as a future, for any
  executor.

## `inproc`

An `inproc` connection is a pair of pipes and nothing else: no I/O thread,
no engine, no encoding, so a message's frames move between sockets
without being copied. Each context keeps a registry of bound names and of
connections waiting for a name.

- Binding a name that a live listener holds fails with `AddrInUse`.
  Dropping the listener (its socket) frees the name.
- Connecting to a bound name pairs at once. Connecting to an unbound name
  creates the pipes anyway, so messages queue, and parks the far end until
  the name is bound. A parked connection whose socket is dropped is
  forgotten.
- Pairing fills both `PeerSlot`s with what a handshake would have
  established (ZMTP 3.1, the other side's socket type and identity). Any
  two socket types are paired, as in libzmq, where only a handshake
  checks them.
- As in libzmq, each direction's HWM is the sender's send HWM plus the
  receiver's receive HWM, unlimited if either is. A connection made
  before the bind only knows its own side, so it uses its own HWMs.
- `inproc` connections never reconnect, and security and heartbeats do
  not apply.

## `ipc`

An `ipc://` connection is a Unix domain socket and otherwise exactly a TCP
connection: the same sessions, engines, reconnection, security and
heartbeats run over a `Stream` that is either kind. Unix only.

- Binding a path that holds a socket file nobody listens on replaces it,
  as a crashed process leaves it. A live socket or any other kind of file
  is `AddrInUse`. libzmq unlinks whatever is there.
- `ipc://*` binds `socket` in a new temporary directory and reports the
  path.
- When the listener closes, its socket file is removed, along with the
  directory a wildcard made, but only if the file is still the one it
  created (same device and inode). libzmq removes only wildcard files.
- ZAP sees an empty address for IPC peers, as in libzmq.
- On Linux and Android, `ipc://@name` names a socket in the abstract
  namespace (`sun_path` is a NUL byte, then `name`), as in libzmq's
  `src/ipc_address.cpp`. It binds through `IpcAbstractListener` and
  reports `Endpoint::IpcAbstract`.
  - There is no file: no stale-file probe and no cleanup. A live name is
    `AddrInUse` from the kernel, and the name is free once its listener
    closes.
  - `ipc://@` alone is `InvalidEndpoint`, as libzmq's `EINVAL`.
  - A name over 106 octets is `Error::NameTooLong`, as libzmq's
    `ENAMETOOLONG`: with its `@`, it must leave `sun_path` an octet to
    spare, as a path must. A bind and a connect both say so.
  - `ipc://@*` is the literal name `*`, not a wildcard, as in libzmq.
  - Elsewhere, `ipc://@name` is an ordinary relative path starting with
    `@`, as in libzmq.

### To check on Linux



- [x] Run the stale-file mutation: drop the `is_socket()` check in
  `transport::ipc::bind_ipc`. On Linux, `connect()` to a regular file
  fails with `ECONNREFUSED`, so `an_ordinary_file_is_never_replaced`
  should fail. On macOS this mutant survives because `connect()` fails
  differently there.
- [x] Run the whole suite 20 times and `nix flake check` on Linux. The ipc
  tests use `std::env::temp_dir()`, so check that their paths fit within
  Linux's 108-octet `sun_path`.

## Compared with libzmq

The runtime shape is the same: sockets in user threads, one session and
engine per peer on an I/O thread, two SPSC pipes between them. What
differs is what a pipe carries, how a sleeping thread is woken, and how
things are torn down. Solid arrows below carry messages; dashed arrows
carry wakeups. Shaded steps happen only when the other side was asleep.

![Threads and wakeup paths in libzmq and zmq-rs](diagrams/threads.svg)

libzmq wakes a thread by posting a `command_t` into its `mailbox_t`, whose
signaler fd the poller (or `ZMQ_FD`) watches. Here a wakeup is a
`std::task::Waker`: `TokenWaker` queues a session id and wakes `mio`, and
a socket is unparked or its task woken. Sockets have no mailbox.

### Sending

libzmq writes each frame into the pipe separately and flushes on the last,
so the pipe provides multipart atomicity. Here a whole `Message` is one
pipe item, so the type provides it. `lb_t._more`, `fq_t._more`,
router's `current_out` and `pipe_t::rollback` have no counterpart, and a
peer leaving mid-message cannot leave half a message behind. The cost is
that a multipart message is built in full before it is sent.

![libzmq send path](diagrams/send-libzmq.svg)

![zmq-rs send path](diagrams/send-zmq-rs.svg)

### Receiving

![libzmq receive path](diagrams/recv-libzmq.svg)

![zmq-rs receive path](diagrams/recv-zmq-rs.svg)

Step 10 is the edge-triggered case from [Event flow](#event-flow): a
stalled engine is resumed by the pipe's writer waker, not by the stream.

### High-water marks

Both wake a blocked writer at the low-water mark, half the HWM. libzmq's
reader reports progress with an `activate_write` command, which the writer
sees only once its thread runs `process_commands`; that is why
`socket_base_t::send` calls it first. Here the reader stores its count in
a shared atomic and wakes the writer's waker.

![libzmq HWM feedback](diagrams/hwm-libzmq.svg)

![zmq-rs HWM feedback](diagrams/hwm-zmq-rs.svg)

### Routing

![ROUTER send outcomes](diagrams/router.svg)

![PUB fan-out](diagrams/pub.svg)

![Load balancing and fair queuing](diagrams/lb-fq.svg)

### Summary

| Concern | libzmq | zmq-rs |
|---|---|---|
| Pipe item | `msg_t` per frame, `MORE` flag, flush on last | Whole `Message` |
| Pipe | `ypipe_t` over chunked `yqueue_t`; CAS marks a sleeping reader | `mpsc` plus a `waiting` flag and `AtomicWaker` |
| Wakeups | `command_t` into a `mailbox_t`, signaler fd | `Waker`: `TokenWaker`, thread unpark, task waker |
| HWM feedback | `activate_write` command every LWM messages | Shared atomic read count, waker at LWM |
| Blocking | Poll the mailbox fd in `process_commands` | One `poll_*` path for `try_`, blocking and `async` |
| Frames | 64-octet `msg_t`, ≤33 octets inline, else refcounted | `Frame`: inline when small, else `Bytes` |
| Socket API | One `socket_base_t`; bad options are `EINVAL` | `Socket<T>`; bad operations and options do not compile |
| Protocol | Engine owns mechanism, encoder, decoder | `zmtp`: sans-IO state machines |
| Event loop | Own poller over epoll, kqueue, poll, select | `mio`, edge-triggered |
| Teardown | `own_t` tree, `term`/`term_ack`, reaper thread; `zmq_ctx_term` blocks | `Arc`, `Drop`, closed flags; dropping the last `Context` blocks likewise |
| Reconnect | `tcp_connecter_t` child of the session | `Session` with `Origin::Connect` and `Reconnect` |
| ROUTER, unknown id | Dropped unless `ZMQ_ROUTER_MANDATORY` | Always handed back |
| PUB matching | `mtrie_t` plus `dist_t` array partitions | `PrefixMap` keyed rolling hash plus `PeerIndex` |
| Output batching | Encoder fills 8 KiB (`out_batch_size`) | Takes messages while under 64 KiB unsent |

## Status

| Slice | Contents | State |
|---|---|---|
| 1 | Context, I/O threads, TCP connect, NULL handshake, sessions, engines | done |
| 2 | Bind/listen, accepting peers | done |
| 3 | Reconnection with backoff (sessions outlive connections), linger, shutdown | done |
| 4a | `Peers`, load balancing and fair queuing; PUSH/PULL as typed sockets in `zmq` | done |
| 4b | DEALER and ROUTER: identity routing and envelopes | done |
| 4c | REQ and REP | done |
| 5a | PLAIN on connections, authenticated through ZAP | done |
| 5b | Heartbeats (ZMTP 3.1 PING/PONG) and the handshake deadline | done |
| 5c | `inproc` | done |
| 6a | PUB and SUB; subscriptions on the wire and replayed after reconnecting | done |
| 6b | XPUB and XSUB | done |
| 6c | PAIR | done |
| 7 | `ipc://` | done |
| 8a | CURVE in `zmtp`: Z85, keys, handshake, MESSAGE boxing | done |
| 8b | CURVE on connections and sockets | done |
| 9 | Built-in proxy, with capture and steering | done |
| 10 | Socket monitoring | done |
| 11a | CLIENT and SERVER (`draft` feature) | done |
| 11b | RADIO and DISH (`draft` feature) | done |
| 11c | SCATTER and GATHER (`draft` feature) | done |
| 11d | PEER and CHANNEL (`draft` feature) | done |
| 12 | ZAP for NULL connections | done |
| 13 | Socket options: ROUTER mandatory, handover and probe; `IMMEDIATE`; `CONFLATE`; XPUB verbose, manual, welcome, nodrop and invert matching | done |
| 14 | Benchmarks against libzmq: throughput and latency over tcp, ipc and inproc ([benchmarks.md](benchmarks.md)) | done |
| 15 | Timeouts: `recv_timeout` on every receiving socket and `Monitor`, REQ `request_timeout`, `send_timeout` on every blocking send | done |
