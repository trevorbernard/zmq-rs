# libzmq compatibility

What libzmq v4.3.5 (the Reference) offers, and what zmq-rs does about each
piece. This is the only list of Gaps, Divergences, Exceptions and
Exclusions: other documents explain a behaviour and link here for its
status. The terms are defined in [`GLOSSARY.md`](../GLOSSARY.md), and the
rule that decides between a Divergence and an Exception in
[ADR 0001](adr/0001-libzmq-behaviour-wins.md).

| Status | Meaning |
|---|---|
| Same | zmq-rs has it and no difference is known |
| Gap | libzmq has it, zmq-rs does not, and it is to be added |
| Divergence | both have it and it behaves differently; to be closed |
| Exception | a Divergence kept on purpose |
| Exclusion | a Gap not planned unless someone asks |
| N/A | meaningless in Rust, or not observable |

**How far to trust this.** It was compiled on 2026-11-22 by reading both
sources, zmq-rs at `8736dba` and libzmq at `v4.3.5`. Nothing in it was
established by running a test. A row marked Same is therefore Unverified
unless [Evidence](#evidence) says otherwise, and each Divergence is to be
confirmed by a failing test before it is closed.

## Exclusions

Not planned unless someone asks for them.

| Exclusion | Covers |
|---|---|
| STREAM sockets | `ZMQ_STREAM`, `ZMQ_STREAM_NOTIFY`, and `ZMQ_ROUTER_RAW`, the same raw TCP mode on a ROUTER |
| WebSockets | `ws://`, `wss://`, the `ZMQ_WSS_*` options |
| TIPC | `tipc://` |
| VMCI | `vmci://`, the `ZMQ_VMCI_*` options |
| GSSAPI | the mechanism and the `ZMQ_GSSAPI_*` options |
| Accept filters | `ZMQ_TCP_ACCEPT_FILTER`, `ZMQ_IPC_FILTER_PID`, `_UID`, `_GID`, which libzmq deprecated for ZAP |
| PGM and NORM | `pgm://`, `epgm://`, `norm://`, `ZMQ_RATE`, `ZMQ_RECOVERY_IVL`, `ZMQ_MULTICAST_MAXTPDU`, the `ZMQ_NORM_*` options; optional in libzmq's own build |
| Windows | the platform, with `ipc` on it and `ZMQ_LOOPBACK_FASTPATH` |
| VSOCK | `vsock://`, added to libzmq after the Reference |
| Timers | `zmq_timers_*`, a draft timer queue that touches no socket; `poll_timeout` with deadlines the application keeps does the same |

## Divergences to close

Each breaks an application that works on libzmq, or changes what a peer
sees, with no safety gain.

Three are open. The first two are found and held as they are by
`tests/interop/tests/protocol_errors.rs`, the third by
`tests/interop/tests/high_water_mark.rs`:

| libzmq | zmq-rs |
|---|---|
| Takes a handshake command sent as a message frame, without the command flag | Refuses it as a message sent before the handshake is done; its monitor is told `UnexpectedCommand` |
| Takes metadata in which a property has no name | Refuses the command. Its monitor is told nothing on a NULL socket or a server, and `InvalidMetadata` on a client |
| A pipe that is full takes nothing more when its mark is raised, until its reader next says how far it has got; what it takes as messages are then read follows marks its `inproc` peer worked out anew. Where the receiver raised it, the reader may next say so at a count the queue never reaches, and the pipe, emptied, takes nothing again | The pipe has the room the raised mark gives at once, and counts what was read up to the last multiple of the new low-water mark |

The others were closed, each from a test that libzmq passed and zmq-rs
failed; two turned out not to be what was listed, and stand as
Exceptions.

## Exceptions

Divergences that stand.

**Safety: libzmq's behaviour is a crash, a memory bug or a loss of data.**

| libzmq | zmq-rs |
|---|---|
| An `ipc` bind unlinks whatever is at the path, a live socket or a regular file included | Removes only a stale socket file; anything else is `AddrInUse` |
| Subscriptions and joins are dropped at the HWM, and conflated under `ZMQ_CONFLATE` | Never dropped, never conflated |
| An XSUB that leaves a cancel out of the end of a message it sends leaves the message unfinished, and the next is joined to it | Sends the frames that are left as a whole message |
| A PAIR holds a departed peer's place until the application has read what it sent, and turns away a peer that arrives meanwhile, whose messages are lost | Frees the place when the departed peer's session ends, so the newcomer is let in; both deliver the departed peer's messages (`tests/interop/tests/pair.rs`) |
| With `ZMQ_RECONNECT_STOP_AFTER_DISCONNECT`, once any endpoint is disconnected, no `ipc` endpoint that refuses is retried again, the ones still connected to included. Without it, a disconnected endpoint is retried until its socket is next called | No such flag: the disconnected endpoint alone stops being retried, at once (`tests/interop/tests/reconnect.rs`) |
| A bound socket that is never called keeps every peer that connected and left, about 13 KB each over `inproc`, and `zmq_socket` fails once their descriptors run out (libzmq#4286, #1256, #4189) | Forgets a peer that left before the socket took it in, unless it sent something the socket has yet to read |
| Aborts on a `ZMQ_CONNECT_ROUTING_ID` already in use | `Error::RoutingIdInUse` |
| Aborts when the id its ROUTER generates for a peer is one that another peer announced | Gives the peer the next generated id that none has (`tests/interop/tests/router.rs`) |
| Aborts on a peer's group name over 255 octets | Disconnects the peer |
| Aborts if `ZMQ_TOS`, `ZMQ_PRIORITY` or `ZMQ_BUSY_POLL` cannot be set | Ignores the failure |
| Aborts if an I/O thread cannot be kept to the CPUs of `ZMQ_THREAD_AFFINITY_CPU_ADD`, as for one the machine does not have | The thread keeps the CPUs it had |
| Aborts on a PLAIN server with `ZMQ_ZAP_ENFORCE_DOMAIN` and no ZAP domain, at its first client | Asks the ZAP handler, as without enforcing (`tests/interop/tests/zap_handler.rs`) |
| Aborts on a socket bound at `inproc://zeromq.zap.01` that is not a REP, a ROUTER or a SERVER | The client gets no answer and waits out the handshake timeout: it is not let in for want of a handler |
| Aborts when a socket is closed while it waits to try again a SOCKS proxy that did not connect it | Closes |
| A PING shorter than its TTL is read out of bounds | Refused |
| `zmq_curve_public` takes a secret key of any length: from fewer than 40 characters it derives a key with what its buffer held, and it writes more past the buffer | `KeyError::Length` (`tests/interop/tests/utilities.rs`) |
| A heartbeat TTL of 65.6 s or more overflows | Held without overflow |
| CURVE's vouch is checked against the client's short-term key only | Also against the server's long-term key |
| PLAIN's ERROR is sent as `^RROR` (libzmq#4943), and its client knows no other: the RFC's ERROR is `UNEXPECTED_COMMAND` to its monitor, whatever it holds | Sent as the RFC has it; both forms accepted, and reported alike (`tests/interop/tests/protocol_errors.rs`). The one Exception that is neither a hazard nor an API shape: copying the bug would fail every other implementation |

**API shape: the same Capability, typed.**

| libzmq | zmq-rs |
|---|---|
| `ZMQ_RCVTIMEO`, `ZMQ_SNDTIMEO` | `recv_timeout`, `send_timeout` per call |
| `ZMQ_SNDMORE`, `ZMQ_RCVMORE`, `zmq_msg_more` | A `Message` is the whole multipart message |
| An XPUB hands over a subscription read from a message of several frames as the last frame of the message the frames before it began | `XPubEvent::Message` of those frames, then the `Subscribe` or `Cancel` |
| `ZMQ_ROUTER_MANDATORY` off drops silently | A send to an unknown routing id always reports it; ignoring the error is libzmq's default |
| A REP's reply to a requester that has gone succeeds, and is dropped | `ReplyError::PeerGone`, to ignore likewise |
| A REQ's `zmq_recv` waits for the reply, and fails with `EFSM` when nothing was asked | `try_recv` once a poll of `readable` says the reply is in, or `request`, which sends and waits; with nothing asked `try_recv` finds nothing |
| `ZMQ_XPUB_NODROP` | `send_all` and its variants, per call |
| XPUB receives `01`/`00`-prefixed messages | `XPubEvent` |
| `ZMQ_XPUB_MANUAL`, `ZMQ_XPUB_MANUAL_LAST_VALUE` | `ManualXPub`, `SubscriptionRequest` |
| `zmq_ctx_term` blocks until every socket is closed; `zmq_ctx_shutdown` only unblocks | The context ends when its last handle and socket are dropped; `Context::shutdown(timeout)` does both with a deadline |
| `zmq_proxy_steerable` takes a control socket | `ProxyControl` handle, with the same four commands |
| `zmq_proxy` takes one socket as both ends | `Proxy::single` |
| `ZMQ_USE_FD` names a descriptor for the next bind to use, whose endpoint says which transport | `bind_tcp_listener` and `bind_unix_listener` take the listener, and the socket owns it |
| `zmq_proxy` takes a REQ or a REP as one end of two; from a REP it forwards the request and never returns the reply (`tests/interop/tests/proxy.rs`) | Does not compile: a REP can only be both ends |
| `zmq_socket_monitor` gives an `inproc` endpoint | `Monitor` handle, polled with sockets by `Monitor::readable` and waited on by `Monitor::fd`; its `try_recv` is the look that `ZMQ_EVENTS` is |
| `zmq_poller_*` registers sockets with a poller, and waiting on none without a timeout fails with `EFAULT` | `zmq::poll` over a `Vec` of items made for each wait; an empty `Vec` panics, and an empty array does not compile |
| A file descriptor that has failed or hung up has `ZMQ_POLLERR` in its `revents` | Reported ready, so that the next read or write meets the error |
| `ZMQ_FD` is a number read with `zmq_getsockopt`, good until the socket is closed | `Socket::fd` gives a `SocketFd`, open for as long as it is held |
| An option is accepted and ignored on a socket type that has no use for it | No such setter |
| Draft sockets refuse `ZMQ_SNDMORE` at run time | They send and receive a `Frame`, so multipart does not compile |
| `EFSM`, `ENOTSUP`, `ENOTSOCK` | Do not compile |
| `EINTR` from a blocking call | A signal does not interrupt one; `recv_timeout`, or `Context::shutdown` from another thread |

**Behaviour.**

| libzmq | zmq-rs | Why it stands |
|---|---|---|
| A REQ waits forever if its peer closes before replying | `RequestError::PeerGone`, from `request` and from `try_recv`, which a poll is woken for | The typed `request` has no state to be stuck in |
| A REQ is stuck (`EFSM`) after a receive times out, unless `ZMQ_REQ_RELAXED` | Takes a new request; `request_timeout` turns on correlation for good | As above; a ROUTER serving it then sees the request id frame |
| `zmq_unbind` closes the listener in the background | Returns once it is closed | A stronger guarantee |
| A closed socket keeps its place among `ZMQ_MAX_SOCKETS` until it is reaped, after its linger; a monitor takes a place too | The place is free once the socket is dropped; a `Monitor` is no socket and takes none (`tests/interop/tests/ctx_options.rs`) | A socket that could be made on libzmq can be made |
| A queue's writer learns of what its reader took in batches, so over `tcp` and `ipc` a send can be refused before the HWM is reached | It learns at once: a send is refused only when the queue is full | Fewer refusals; nothing that was sent on libzmq is refused |
| The socket file of an `ipc` path is left when its listener closes; only that of an `ipc://*` bind is removed | Removed, if it is still the file the listener made (`tests/interop/tests/ipc.rs`) | Nothing can connect to the file libzmq leaves, and its next bind removes it |
| A source address or SOCKS proxy that cannot be resolved, or a host that is empty, is accepted by a connect and never connects | `InvalidEndpoint` at once | Never worked in libzmq |
| Closes on a socket-type mismatch | Sends ERROR, then closes | RFC 37. Verified that the monitor of a libzmq NULL socket or CURVE client is told nothing of either (`tests/interop/tests/protocol_errors.rs`); a libzmq PLAIN client's is told `UNEXPECTED_COMMAND`, by the Exception above |
| Application metadata names are any octets | RFC 37's characters, compared without case | Never valid on the wire |
| A ZMTP 1.0 subscriber is reported only when it leaves, as a cancel | Reported as `Subscribe("")` on arrival too | libzmq's cancel has no subscription to match |
| A socket's `ZMQ_FD` descriptor also turns readable for commands that change none of its events | Readable when an event may have changed, at a shutdown, and when first made | `ZMQ_FD` documents a descriptor readable with no event to show as something to ignore; what it does promise holds for both (`tests/interop/tests/socket_fd.rs`) |
| `ZMQ_TOPICS_COUNT` on a publisher is stale until the socket is next used | Current | Not observable as a difference |
| The least loaded I/O thread takes a new connection | The next in turn | Not observable |
| Greeting revision 2 is read as ZMTP 3.1 | As ZMTP 2.0 | No peer sends it |
| A ZMTP 1.0 or 2.0 greeting announces XPUB and XSUB as 9 and 10 | As PUB and SUB, 1 and 2 | RFC 15; libzmq does not read the octet (Verified, `tests/interop/tests/legacy_socket_type.rs`) |
| `as-server` is always sent as 0 | The RFC's value | libzmq never reads it |
| Message metadata is always attached | `MessageProperties::Off` omits it | Off by default |

## Socket types

| libzmq | zmq-rs | Status |
|---|---|---|
| PAIR, PUB, SUB, REQ, REP, DEALER, ROUTER, PULL, PUSH, XPUB, XSUB | `Socket<T>` for each | Same; Verified for every pair, as either type, with either side binding (`tests/interop/tests/pairs.rs`) |
| STREAM | | Exclusion |
| SERVER, CLIENT, RADIO, DISH, GATHER, SCATTER, PEER, CHANNEL (draft) | `Socket<T>`, with the `draft` feature | Same; Verified as above |
| DGRAM (draft) | | Gap |
| Draft sockets are used from several threads at once | Each needs `&mut`, so a `Mutex` | Gap |

## Transports and endpoints

| libzmq | zmq-rs | Status |
|---|---|---|
| `tcp://`: address, `*`, interface name, host name, wildcard port, `source;host:port` | The same | Same; Verified for an address and a wildcard port, every pair (`pairs.rs`), and for where a bind to an address, `*`, an interface or a host name is reported (`tests/interop/tests/ipv6.rs`) |
| `tcp://` with `ZMQ_IPV6`: `*` binds `::` for both families, a name or an interface is its IPv6 address if it has one, an IPv4 address is the same mapped into IPv6 (`::ffff:a.b.c.d`), and so is an IPv4 peer's | `SocketOptions::ipv6`: the same | Same; Verified: where a bind is reported, who reaches whom, and the peer's address, with the option on either side and without (`tests/interop/tests/ipv6.rs`) |
| An IPv6 address without `ZMQ_IPV6`: a bind fails with `ENODEV`, and a connect is accepted and never made, unless through a SOCKS proxy | The same: `Error::NoSuchDevice`, and a connect that is retried for good | Same; Verified (`tests/interop/tests/ipv6.rs`, `options.rs`). An IPv4 address written as mapped (`[::ffff:127.0.0.1]`) is that IPv4 address without the option, which is glibc's doing in libzmq and so Verified on Linux alone |
| With `ZMQ_IPV6` on a system that has no IPv6, an endpoint is resolved again without it | The same | Same |
| `ipc://`: path, `ipc://*`, abstract `@name` on Linux | The same | Same; Verified, every pair (`pairs.rs`) |
| `inproc://`, connect before bind, between any two socket types | The same | Same; Verified for mismatched types (`inproc_connect::multiple_threads`, ported) |
| `udp://` for RADIO, DISH and DGRAM: unicast, multicast, broadcast | | Gap |
| `pgm://`, `epgm://`, `norm://`, `ws://`, `wss://`, `tipc://`, `vmci://` | | Exclusion |
| `ZMQ_USE_FD`: a bind uses a listener the application made | `Socket::bind_tcp_listener`, `bind_unix_listener` | Exception (API shape); Verified for where it says it is bound, that peers reach it, that unbinding closes it and that an IPC listener's file is left (`tests/interop/tests/use_fd.rs`, and libzmq's `use_fd`, ported) |

Platforms: CI runs the tests on Linux and, since 2026-11-23, on macOS.
Windows is an Exclusion. The others libzmq supports have not been judged.

## Socket options

Draft options are marked (d). Options that only an Exclusion uses are in
[Exclusions](#exclusions).

| libzmq | zmq-rs | Status |
|---|---|---|
| `ZMQ_AFFINITY` | `SocketOptions::affinity`, `Socket::set_affinity` | Same; Verified on Linux for the thread that serves a connection, made or accepted, and anywhere for an affinity to no thread the context has (`tests/interop/tests/ctx_options.rs`) |
| `ZMQ_ROUTING_ID` (`ZMQ_IDENTITY`) | `SocketOptions::identity`, `set_identity` | Same; Verified for a leading zero octet (`tests/interop/tests/router.rs`). An empty one, libzmq's `EINVAL`, is accepted as none |
| `ZMQ_SUBSCRIBE`, `ZMQ_UNSUBSCRIBE` | `subscribe`, `unsubscribe` | Same |
| `ZMQ_SNDBUF`, `ZMQ_RCVBUF` | `send_buffer`, `recv_buffer`, `set_send_buffer`, `set_recv_buffer` | Same; Verified on Linux for a listener and both ends of a connection (`tests/interop/tests/tcp_options.rs`) |
| `ZMQ_RCVMORE` | | Exception (API shape) |
| `ZMQ_FD` | `Socket::fd` and `Monitor::fd`, made when first asked for | Same; Verified (`poll_fd` in `crates/zmq/tests/libzmq/poller.rs`; a REQ's, which its reply makes readable, in `tests/interop/tests/req_poll.rs`); Exception (API shape) |
| `ZMQ_EVENTS` | `Socket::events` | Same; `ZMQ_POLLIN` follows libzmq's step for step, and a PUB's and a RADIO's events are libzmq's (`tests/interop/tests/socket_fd.rs`), as a REQ's are its relaxed REQ's (`tests/interop/tests/req_poll.rs`) |
| `ZMQ_TYPE` | The type parameter | N/A |
| `ZMQ_LINGER` | `SocketOptions::linger`, `set_linger` | Same |
| `ZMQ_RECONNECT_IVL` | `Reconnect::Fixed`, `Reconnect::Never` | Same; Verified for 0 (`tests/interop/tests/reconnect.rs`) |
| `ZMQ_RECONNECT_IVL_MAX` | `Reconnect::Backoff` | Same; Verified (`tests/interop/tests/reconnect.rs`) |
| `ZMQ_BACKLOG` | `SocketOptions::backlog`, `set_backlog` | Same; Verified (`tests/interop/tests/backlog.rs`) |
| `ZMQ_MAXMSGSIZE` | `max_message_size` | Same; Verified (`tests/interop/tests/max_message_size.rs`) |
| No limit on a message's frames together, so one of endless `MORE` frames is held without bound (GHSA-h9gj-c9m7-qxqm) | `max_multipart_size`, off by default | zmq-rs only |
| `ZMQ_SNDHWM`, `ZMQ_RCVHWM` | `send_hwm`, `recv_hwm` and their setters | Same; Verified over `inproc` for how many messages a pipe takes, that a full one has room again once half its mark is read and not before, and a mark lowered on a live pipe (`tests/interop/tests/high_water_mark.rs`); Divergence for a mark raised on a full pipe, see [Divergences to close](#divergences-to-close); Unverified for a mark changed on a live `tcp` connection |
| `ZMQ_MULTICAST_HOPS`, `ZMQ_MULTICAST_LOOP` (d) | | Gap, with UDP |
| `ZMQ_RCVTIMEO`, `ZMQ_SNDTIMEO` | Per call | Exception (API shape) |
| `ZMQ_IPV6`, `ZMQ_IPV4ONLY` | `ipv6`, `set_ipv6`; `ZMQ_IPV4ONLY` is its inverse | Same; Verified, as for `tcp://` above, and for binds made after it is set (`tests/interop/tests/ipv6.rs`) |
| `ZMQ_LAST_ENDPOINT` | The `Endpoint` that `bind` returns; `Socket::last_endpoint` after a bind or a connect | Same; Verified after a connect, which leaves the endpoint as it was written over TCP (an address, a name, a source), IPC and `inproc`, and after a connect that did nothing (`tests/interop/tests/more_sockets.rs`) |
| `ZMQ_ROUTER_MANDATORY` | Always on | Exception (API shape) |
| `ZMQ_TCP_KEEPALIVE`, `_CNT`, `_IDLE`, `_INTVL` | `TcpKeepalive` | Same; Verified on Linux that probes are on with it and left alone without (`tests/interop/tests/option_reset.rs`). N/A: forcing probes off (`0`), as a socket either library makes has them off until asked |
| `ZMQ_IMMEDIATE` | `SocketOptions::immediate`, `set_immediate` | Same; Verified (`tests/interop/tests/options.rs`), and for `connect_peer`'s refusal (`tests/interop/tests/peerchannel.rs`) |
| `ZMQ_XPUB_VERBOSE`, `ZMQ_XPUB_VERBOSER` | `Verbosity` | Same; Verified (`tests/interop/tests/options.rs`) |
| `ZMQ_PLAIN_SERVER`, `_USERNAME`, `_PASSWORD` | `Security::PlainServer`, `Security::PlainClient` | Same; Verified with either as the server, either binding, every transport (`tests/interop/tests/mechanisms.rs`) |
| `ZMQ_CURVE_SERVER`, `_PUBLICKEY`, `_SECRETKEY`, `_SERVERKEY` | `Security::curve_server`, `curve_client`, `Keypair` | Same; Verified as PLAIN is (`mechanisms.rs`) |
| `ZMQ_ZAP_DOMAIN`, `ZMQ_ZAP_ENFORCE_DOMAIN` (d) | `SocketOptions::zap_domain`, `zap_enforce_domain`, `set_zap_domain`, `set_zap_enforce_domain`; a `ZapDomain` holds at most 255 octets, as the option does | Same; Verified for when each mechanism asks, and what becomes of a client with no handler bound (`tests/interop/tests/zap_handler.rs`) |
| `ZMQ_PROBE_ROUTER` | `set_probe` on DEALER, ROUTER and REQ | Same; Verified on REQ for what a ROUTER is sent first and that a REP takes it for no request (`tests/interop/tests/more_sockets.rs`) |
| `ZMQ_REQ_CORRELATE` | `set_correlation` | Same; Verified for what is sent and which reply is taken (`tests/interop/tests/options.rs`) |
| `ZMQ_REQ_RELAXED` | Always | Exception; Verified against libzmq's REQ with it set, for when the socket is readable and writable, which reply it takes, and that a send refused for want of room abandons the request before it (`tests/interop/tests/req_poll.rs`) |
| `ZMQ_CONFLATE` | `set_conflate` | Same; Verified on a PULL (`tests/interop/tests/options.rs`). Exception: subscriptions |
| `ZMQ_ROUTER_HANDOVER` | `set_handover` | Same; Verified (`tests/interop/tests/options.rs`, `tests/interop/tests/router.rs`) |
| `ZMQ_TOS` | `type_of_service` | Same |
| `ZMQ_CONNECT_ROUTING_ID` (`ZMQ_CONNECT_RID`) | `connect_with_routing_id` | Same; Verified (`tests/interop/tests/options.rs`) |
| `ZMQ_HANDSHAKE_IVL` | `handshake_timeout` | Same |
| `ZMQ_SOCKS_PROXY`, `ZMQ_SOCKS_USERNAME` (d), `ZMQ_SOCKS_PASSWORD` (d) | `SocksProxy` | Same; Verified without a user name: a proxy is sent the same octets for an address, a name and an IPv6 address (`tests/interop/tests/options.rs`), and one that does not connect us is tried again, backing off, with nothing said to be connected (`tests/interop/tests/socks.rs`) |
| `ZMQ_XPUB_NODROP` | `send_all` on PUB, XPUB and RADIO | Exception (API shape); Verified on RADIO that a send a dish has no room for is refused (`tests/interop/tests/more_sockets.rs`) |
| `ZMQ_XPUB_MANUAL`, `ZMQ_XPUB_MANUAL_LAST_VALUE` (d) | `ManualXPub` | Exception (API shape) |
| `ZMQ_XPUB_WELCOME_MSG` | `set_welcome` on XPUB and PUB | Same; Verified on PUB (`tests/interop/tests/more_sockets.rs`) |
| `ZMQ_INVERT_MATCHING` | `set_invert_matching` | Same; Verified (`tests/interop/tests/options.rs`) |
| `ZMQ_HEARTBEAT_IVL`, `ZMQ_HEARTBEAT_TIMEOUT` | `Heartbeat` | Same; Verified for 0 (`tests/interop/tests/heartbeat.rs`), and for which older peers are sent a PING: a ZMTP 3.0 one, whose application is handed it as a message, and no ZMTP 1.0 or 2.0 one (`tests/interop/tests/legacy_peers.rs`) |
| `ZMQ_HEARTBEAT_TTL` | `Heartbeat::ttl`, a `Ttl` | Same; Verified (`tests/interop/tests/heartbeat.rs`) |
| `ZMQ_CONNECT_TIMEOUT` | `connect_timeout`, `set_connect_timeout` | Same; Verified on Linux, where a connect can be left unanswered, and that a connect to a SOCKS proxy is not timed (`tests/interop/tests/tcp_options.rs`) |
| `ZMQ_TCP_MAXRT` | `tcp_max_retransmit`, `set_tcp_max_retransmit`: Linux's `TCP_USER_TIMEOUT`, set once connected | Same |
| `ZMQ_THREAD_SAFE` | | N/A |
| `ZMQ_USE_FD` | `bind_tcp_listener`, `bind_unix_listener`, which take the listener itself | Exception (API shape) |
| `ZMQ_BINDTODEVICE` | `bind_to_device` | Same |
| `ZMQ_METADATA` (d) | `add_metadata` | Same; Verified for the order announced (`tests/interop/tests/metadata.rs`) |
| `ZMQ_ROUTER_NOTIFY` (d) | `set_notify` | Same; Verified (`tests/interop/tests/options.rs`) |
| `ZMQ_IN_BATCH_SIZE` (d), `ZMQ_OUT_BATCH_SIZE` (d) | zmq-rs sizes its own reads and writes | N/A: they size libzmq's decoder buffer and encoder batch, so how much one system call moves, which neither the application nor a peer can observe |
| `ZMQ_ONLY_FIRST_SUBSCRIBE` (d) | `set_only_first_subscribe` on PUB, XPUB, XSUB | Same; Verified, with it and without (`tests/interop/tests/xpubsub.rs`) |
| `ZMQ_RECONNECT_STOP` (d) | `set_reconnect_stop` | Same; Verified, and that a ZMTP 2.0 peer that leaves counts as a failed handshake (`tests/interop/tests/reconnect.rs`), but for `ZMQ_RECONNECT_STOP_AFTER_DISCONNECT`, an Exception |
| `ZMQ_HELLO_MSG` (d), `ZMQ_DISCONNECT_MSG` (d), `ZMQ_HICCUP_MSG` (d) | `set_hello_message`, `set_disconnect_message`, `set_hiccup_message` | Same; Verified on DEALER and ROUTER (`tests/interop/tests/options.rs`) |
| `ZMQ_PRIORITY` (d) | `set_priority` | Same, but for the abort, an Exception |
| `ZMQ_BUSY_POLL` (d) | `set_busy_poll` | Same |
| `ZMQ_XSUB_VERBOSE_UNSUBSCRIBE` (d) | `set_verbose_unsubscribe` | Same; Verified for what is sent (`tests/interop/tests/options.rs`) |
| `ZMQ_TOPICS_COUNT` (d) | `topics_count` | Same |
| Setting an option back to its default (`-1`, `0`, no string) | `None` to `set_max_message_size`, `set_heartbeat`, `set_tcp_keepalive`, `set_bind_to_device`, `set_socks_proxy` | Same; Verified, the device on Linux as far as a bind that is made again (`tests/interop/tests/option_reset.rs`) |
| `zmq_getsockopt` of a value the application set, `ZMQ_MECHANISM` among them | The application has the value: `Security` names the mechanism | N/A |

## Context options

| libzmq | zmq-rs | Status |
|---|---|---|
| `ZMQ_IO_THREADS` | `Context::with_io_threads`, `ContextOptions::io_threads` | Same; Verified for 0 (`tests/interop/tests/context.rs`) |
| `ZMQ_MAX_SOCKETS`, `ZMQ_SOCKET_LIMIT` | `Context::set_max_sockets`, `max_sockets`, `ContextOptions::max_sockets`: one more is `Error::TooManySockets`; `Context::SOCKET_LIMIT` | Same, fixed like libzmq's when the first socket is made; Verified (`tests/interop/tests/ctx_options.rs`); a closed socket's place is free sooner, a Divergence that stands |
| `ZMQ_THREAD_PRIORITY`, `ZMQ_THREAD_SCHED_POLICY` | | Gap: `pthread_setschedparam` is not among the safe calls `rustix` has |
| `ZMQ_THREAD_AFFINITY_CPU_ADD`, `_REMOVE` | `ContextOptions::thread_affinity`, the set of CPUs | Same on Linux, and ignored elsewhere; Verified (`tests/interop/tests/ctx_options.rs`); Exception for a set the system refuses |
| `ZMQ_THREAD_NAME_PREFIX`, `zmq_ctx_set_ext`, `zmq_ctx_get_ext` (d) | `ContextOptions::thread_name_prefix`; I/O threads are named as libzmq's, `ZMQbg/IO/N` | Same; Verified on Linux (`tests/interop/tests/ctx_options.rs`) |
| `ZMQ_IPV6` | `Context::set_ipv6`, `Context::ipv6`: the default of sockets made afterwards | Same; Verified (`tests/interop/tests/ipv6.rs`) |
| `ZMQ_BLOCKY` | `Context::set_blocky`, `blocky`, `ContextOptions::blocky` | Same; Verified (`tests/interop/tests/ctx_options.rs`) |
| `ZMQ_MAX_MSGSZ`, `ZMQ_MSG_T_SIZE`, `ZMQ_ZERO_COPY_RECV` (d) | | N/A |

## Functions

| libzmq | zmq-rs | Status |
|---|---|---|
| `zmq_ctx_new`, `zmq_init` | `Context::new`, `with_io_threads`, `with_options` | Same |
| `zmq_ctx_term`, `zmq_ctx_destroy`, `zmq_term`, `zmq_ctx_shutdown` | Drop, `Context::shutdown` | Exception (API shape) |
| `zmq_socket` | `Context::socket`, `socket_with` | Same; Verified that none is made once the context is shut down (`terminated::a_socket_cannot_be_made_after_a_shutdown`, from libzmq's `test_ctx_destroy`; `tests/interop/tests/context.rs`) |
| `zmq_close` | Drop | Same |
| `zmq_bind`, `zmq_connect`, `zmq_unbind`, `zmq_disconnect` | `bind`, `connect`, `unbind`, `disconnect` | Same; Verified for an `inproc` unbind (`tests/interop/tests/context.rs`), for a `tcp` unbind, which closes the connections its listener accepted, and a disconnect (`tests/interop/tests/options.rs`), for a second connect to an endpoint, which a DEALER, SUB, PUB or REQ ignores unless it is `inproc` (`tests/interop/tests/connect_twice.rs`), and for why an endpoint is refused: `EINVAL` is `Error::InvalidEndpoint`, `ENODEV` `NoSuchDevice`, `ENAMETOOLONG` `NameTooLong`, `EPROTONOSUPPORT` `UnsupportedTransport`, `ENOCOMPATPROTO` `IncompatibleTransport` (`tests/interop/tests/endpoint_errors.rs`) |
| `zmq_send`, `zmq_recv`, `zmq_msg_send`, `zmq_msg_recv`, `zmq_send_const` | `send`, `recv`, their `try_`, `_timeout` and `_async` forms | Same |
| `zmq_sendiov`, `zmq_recviov` | | N/A |
| `zmq_msg_init*`, `_close`, `_move`, `_copy`, `_data`, `_size` | `Frame`, `Message` | Same |
| `zmq_msg_gets` | `Message::property` | Same; Gap for a draft socket's `Frame` and an XPUB's subscription events |
| `zmq_msg_get (ZMQ_SRCFD)`, and the private property `__fd` it reads | `Message::source_fd`, `Message::property("__fd")` | Same; Verified over TCP, over IPC on Linux, and over `inproc`, which has none (`tests/interop/tests/metadata.rs`) |
| `zmq_msg_routing_id`, `zmq_msg_group` and their setters (d) | `ClientId`, `PeerId`, `Group` | Same |
| `zmq_poll` over sockets | `zmq::poll`, `poll_timeout`, over an array or a `Vec` of items | Same, and a `Monitor` with them (`Monitor::readable`); Verified for a REQ, whose request is sent and whose reply is taken in two calls (`tests/interop/tests/req_poll.rs`) |
| `zmq_poll` over file descriptors | `PollItem::fd_readable`, `fd_writable`, `fd_priority`, with sockets in one `poll` | Same; Verified for a readable one (`crates/zmq/tests/libzmq/zmq_poll_fd.rs`) and for `ZMQ_POLLPRI`, which urgent data alone raises, and on macOS nothing does, for either (`tests/interop/tests/poll_fd.rs`); Exception (API shape) for `ZMQ_POLLERR` |
| `zmq_ppoll` | | Gap: a `poll` that takes a signal mask is not among the safe calls `rustix` has |
| `zmq_poller_*` (d), with `zmq_poller_fd` and `_add_fd` | `zmq::poll`, `poll_timeout` over a `Vec`, file descriptors among its items; `Socket::fd` for `zmq_poller_fd` | Exception (API shape). `zmq_poller_fd`, which libzmq has only for a poller that holds a thread-safe socket (`EINVAL` otherwise), those having no `ZMQ_FD`, is each socket's own `Socket::fd`; Verified for a CLIENT, whose descriptor tells what libzmq's poller's does, `Socket::events` standing for `zmq_poller_wait` (`tests/interop/tests/poller_fd.rs`) |
| `zmq_timers_*` (d) | | Exclusion |
| `zmq_proxy`, `zmq_device` | `Proxy::new`, and `Proxy::single` for one socket as both ends | Same; Verified for a REP as both ends (`tests/interop/tests/proxy.rs`, and libzmq's `proxy_single_socket`, ported); Exception (API shape) for a REQ or a REP as one end of two |
| `zmq_proxy_steerable` | `ProxyControl` | Exception (API shape) |
| `zmq_socket_monitor`, `zmq_socket_monitor_versioned` (d) | `Socket::monitor`, and `Socket::monitor_of` with a mask | Exception (API shape); see [Monitor events](#monitor-events) |
| `zmq_socket_monitor_pipes_stats` (d) | `Socket::monitor_pipes_stats`, with the `draft` feature | Same; Verified for when it is refused, a connection not yet made, and what is counted each way, with and without a high-water mark (`tests/interop/tests/pipes_stats.rs`, and libzmq's `monitor`, ported); Gap: an `inproc` connection reports nothing, where libzmq reports it with no addresses (held by the same test); Exception (API shape): a `PipesStatsError` |
| `zmq_socket_get_peer_state` (d) | `Socket<Router>::peer_has_room`, with the `draft` feature | Same for whether the peer has room, which is all libzmq reports; Verified, with that a peer is not known until the socket next sends or receives (`tests/interop/tests/router.rs`, and libzmq's `router_mandatory`, ported); Exception (API shape): an `Option<bool>`, and only a ROUTER has the method |
| `zmq_z85_encode`, `zmq_z85_decode` | `z85::encode`, `z85::decode` | Same; Verified, the refused empty text included (`tests/interop/tests/utilities.rs`) |
| `zmq_curve_keypair`, `zmq_curve_public` | `Keypair::generate`, `Keypair::from_secret`; a secret key as Z85 is `SecretKey::expose_z85` | Same; Verified, each deriving the public key of the other's secret (`tests/interop/tests/utilities.rs`); Exception for a key of the wrong length |
| `zmq_join`, `zmq_leave`, `zmq_connect_peer` (d) | `join`, `leave`, `connect_peer` | Same |
| `zmq_has` | `has`: `ipc` on Unix, `curve`, and `draft` with the feature | Same; Verified (`tests/interop/tests/utilities.rs`, and libzmq's `capabilities`, ported) |
| `zmq_version` | `version`, this crate's: each reports its own | Same; Verified by libzmq's `ancillaries`, ported |
| `zmq_errno`, `zmq_strerror`, `zmq_atomic_counter_*`, `zmq_stopwatch_*`, `zmq_sleep`, `zmq_threadstart`, `zmq_threadclose` | | N/A |
| The ZAP handler at `inproc://zeromq.zap.01`, consulted by every socket of the context | A REP or ROUTER bound there, which reads and writes RFC 27's frames, or `ZapRequest` and `ZapReply` made from them | Same; Verified for the request's frames, a reply's effect and a SERVER bound there, which never answers (`tests/interop/tests/zap_handler.rs`), and for a handler that answers wrongly or not at all by libzmq's `security_zap`, ported |
| A peer's address, in a ZAP request and as `Peer-Address` | `ZapRequest::address`, `Message::property("Peer-Address")` | Same; Verified over TCP (its IP) and, on Linux, over IPC, where both give `localhost:uid:gid:pid`: the name glibc gives any Unix socket, then the peer's `SO_PEERCRED` (`tests/interop/tests/ipc.rs`, `metadata.rs`). Unverified off Linux, where zmq-rs gives an IPC peer no address and libzmq's depends on the system's `getnameinfo` and `LOCAL_PEERCRED`, and against a libzmq built with musl, whose `getnameinfo` names no Unix socket |

## Monitor events

| libzmq | zmq-rs | Status |
|---|---|---|
| `CONNECTED`, `LISTENING`, `ACCEPTED`, `DISCONNECTED` | `Connected`, `Listening`, `Accepted`, `Disconnected` | Same; Verified for which come, in which order, when a peer connects, a listener unbinds and the peer leaves, over `tcp` and `ipc` (`tests/interop/tests/monitor_events.rs`) |
| `CONNECT_RETRIED` | `ConnectRetried` | Same |
| `BIND_FAILED`, `ACCEPT_FAILED` | `BindFailed`, `AcceptFailed` | Same |
| `CLOSED` | `Closed`, for a listener and for a failed connection attempt | Same; Verified for an attempt (`tests/interop/tests/reconnect.rs`) and for a listener (`tests/interop/tests/monitor_events.rs`) |
| `CONNECT_DELAYED` | `ConnectDelayed`, before `Connected` or `Closed` for every `tcp` attempt and for no `ipc` one | Same; Verified (`tests/interop/tests/monitor_events.rs`, `reconnect.rs`, `tcp_options.rs`) |
| `CLOSE_FAILED` | `CloseFailed`, in place of `Closed`, for an `ipc://*` listener whose file or directory could not be removed | Same; Verified on Linux for a file that is gone, and for a named path, which reports `Closed` (`tests/interop/tests/monitor_events.rs`). libzmq built without `mkdtemp`, as nixpkgs builds it for macOS, never removes the file of an `ipc://*` bind and never reports this; zmq-rs does there as on Linux |
| `MONITOR_STOPPED` | `MonitorStopped`, as `recv`'s error | Same |
| `HANDSHAKE_SUCCEEDED`, `HANDSHAKE_FAILED_NO_DETAIL`, `_PROTOCOL`, `_AUTH` | `HandshakeSucceeded`, `HandshakeFailed` | Same; Verified for which of them, or none, follows each of some ninety mistakes a NULL, PLAIN or CURVE peer can make, among them a CURVE message spoilt after the handshake, which is a failed handshake to libzmq (`tests/interop/tests/protocol_errors.rs`), and for a ZMTP 1.0 or 2.0 peer, whose handshake never succeeds and has failed when it leaves, with libzmq 2.2 and 3.2 as the peers (`tests/interop/tests/legacy_peers.rs`) |
| The `ZMQ_PROTOCOL_ERROR_*` codes | `ProtocolError::code`, a `ProtocolCode`, whose `number` is libzmq's | Same; Verified for the ZMTP codes in the same test, and for four ZAP ones by libzmq's own (`crates/zmq/tests/libzmq/security_zap.rs`). Unverified, as read from libzmq's source: `KEY_EXCHANGE`, a CURVE client's `INVALID_METADATA`, `ZAP_UNSPECIFIED`, `ZAP_INVALID_METADATA`. N/A: `ZMTP_UNSPECIFIED`, for a state libzmq's source says no peer can cause, and `WS_UNSPECIFIED` |
| The mask of events asked for | `Socket::monitor_of` with an `EventMask`; `Socket::monitor` asks for every event | Same; Verified (`tests/interop/tests/monitor_events.rs`) |
| An event's endpoint: what was connected to, as written; a listener's; and for an accepted connection the address it was accepted at | `Event::endpoint` | Same; Verified, for a listener on every interface too (`tests/interop/tests/monitor_events.rs`) |
| An event's local and remote address (d) | `Event::local`, `Event::remote`, on every event | Same; Verified (`tests/interop/tests/monitor_events.rs`) |
| `PIPES_STATS` (d) | `EventKind::PipesStats`, asked for with `EventMask::PIPES_STATS`, which `Socket::monitor` includes as libzmq's `ZMQ_EVENT_ALL_V2` does | Same; Verified with `zmq_socket_monitor_pipes_stats`, above |
| An event's file descriptor or errno | An `io::ErrorKind` for the two failures | N/A |

## Evidence

A row is Verified when a test shows it: against libzmq itself for what a
peer sees, in both bind directions; by libzmq's own test, ported with its
assertion unchanged, for what only the application sees. A row that is
Verified says so and names its test; no other row has been judged against
that bar. A Divergence is taken off its list once it is closed. What is
known to fall short of the bar:

- **No test against libzmq** for:
  - `TOPICS_COUNT` and the HWM of a typed socket, which only the
    application sees: libzmq's own tests of them are ported
  - a SOCKS proxy that asks for a user name and password
  - an option on any socket type but the one named in its row
- **libzmq's tests, as ported** (`crates/zmq/tests/libzmq/`), read
  against the Reference's on 2026-11-22, `unbind_wildcard` and
  `ctx_options` on 2026-12-12. Of 88, 51 have every case and
  assert what libzmq's assert. The others, by what keeps them from it:
  - **Cases left out**, for a Gap, an Exclusion or the API's shape:
    `poller` (7 of 49), `monitor` (6 of 10), `use_fd`,
    `system` (1 of 2), `ancillaries` (1 of 2),
    `radio_dish` (10 of 16), `ctx_options` (6 of 10), `router_notify`,
    `connect_rid`,
    `router_mandatory`, `security_curve`, `pair_tcp`,
    `client_server`, `channel`, `scatter_gather`, `spec_dealer`,
    `spec_pushpull`, `pubsub`, `xpub_manual_last_value` and
    `proxy_single_socket`; and the options
    read back in `sockopt_hwm`, `socks` and `diffserv`.
  - **An Exception asserted** in place of libzmq's outcome:
    `router_mandatory`, `bind_src_address`, `reqrep_ipc`,
    `xpub_manual_last_value`, `hwm_pubsub`, `reconnect_options`,
    `invalid_rep`,
    `proxy_terminate` and `poller`.
  - **An assertion looser than libzmq's**, which is yet to be tightened
    or explained: which events a server's monitor reports, and how many,
    in `security_curve`; how often a client retries
    in `monitor`; the upper bound in
    `proxy_hwm`; `poller`'s case of waiting on nothing; and
    `pair_tcp_cap_net_admin`, which passes without the capability where
    libzmq's fails.
- **Not settled by reading the sources**:
  - whether libzmq's draft sockets talk to a ZMTP 1.0 or 2.0 peer: ours
    refuse one, having no RFC 15 socket-type number to announce
  - whether libzmq's proxy stalls both directions when one end is full
  - link-local addresses with a zone (`fe80::1%eth0`)
  - what becomes of a connection that is never retried: `Reconnect::Never`
    closes its pipes, where libzmq's connecter stays, idle, after a first
    attempt fails
- **ZAP, where zmq-rs is known to differ** and no row above says so:
  - a NULL socket that enforces its domain and finds no handler reports
    `HANDSHAKE_FAILED_NO_DETAIL` twice for a client on libzmq, which
    looks for the handler again when the client's READY arrives; once
    here
  - `Identity` and `Socket-Type` in the metadata of a ZAP reply: libzmq
    takes the first for the peer's routing id and fails the handshake
    on a second that does not match; here both are metadata and no more
