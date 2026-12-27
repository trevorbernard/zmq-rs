//! One stream connection, TCP or IPC: greeting, security handshake, then
//! framed messages.
//!
//! The engine runs on an I/O thread and moves messages between the stream
//! and the session's pipes. mio is edge-triggered, so every read and
//! write continues until the OS reports `WouldBlock`; when a full receive
//! pipe stops reading early, the pipe's waker brings the engine back.

use std::io::{self, Read};
use std::mem;

use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use zmq_pipe::{Reader, ReaderGone, TrySendError, Writer};
use zmtp::{
    Command, CommandError, CurveClient, CurveClientStep, CurveCodec, CurveError, CurveServer,
    CurveServerStep, DecodeError, Decoder, DecoderConfig, Encoder, Established, Frame, Greeting,
    GreetingConfig, GreetingError, Group, HandshakeError, Incoming, InvalidZapReply, LegacyPeers,
    Membership, Message, MessageMetadata, NullHandshake, NullZapConfig, PeerGreeting,
    PendingCurveAuthentication, PendingNullAuthentication, PendingPlainAuthentication, Ping,
    PingContext, PlainClient, PlainClientStep, PlainServer, PlainServerStep, ReadInto, Role,
    ServerConfig, SocketType, Subscription, Ttl, Version, ZapFailure, ZapReply, ZapRequest,
};

use crate::context::PeerSlot;
use crate::monitor::{ProtocolCode, ProtocolDetail, ProtocolError};
use crate::output::Output;
use crate::socks::{SocksClient, SocksError};
use crate::transport::Stream;
use crate::{Connection, ConnectionConfig, HandshakeFailure, MessageProperties, Security, Topics};

/// The shortest PING interval, so one below a millisecond cannot spin.
const MIN_PING_INTERVAL: Duration = Duration::from_millis(1);

/// Stop taking messages from the socket while this much output is unsent.
/// A drive that starts below it takes [`MIN_MESSAGES_PER_DRIVE`] all the
/// same.
const MAX_PENDING_OUTPUT: usize = 64 * 1024;

/// How much of a client is read while a ZAP handler has yet to answer
/// about it. It is read to learn that the client has gone, and one that
/// waits for its answer sends no more than the rest of its handshake.
const UNANSWERED_INPUT: usize = 8 * 1024;

/// So a stream of large messages writes more than one per event-loop pass:
/// one 64 KiB message a drive ran tcp at 36k msg/s where two reach 42k.
/// Raising the limit to fit two instead cost a quarter of the throughput
/// of sixteen connections of small messages on one I/O thread.
const MIN_MESSAGES_PER_DRIVE: usize = 2;

/// Aligned to a cache line (128 octets, as `zmq-pipe` pads): where its
/// fields fell across lines moved `multipart/2` by 15% on the M1 as
/// `ConnectionConfig` grew.
#[repr(align(128))]
pub(crate) struct Engine {
    stream: Stream,
    config: ConnectionConfig,
    connected: bool,
    state: State,
    out: Output,
    /// The last look at the socket's pipe found it empty or closed.
    outbound_empty: bool,
    /// The context of the peer's last PING, its PONG waiting for output to
    /// drain: a peer that pings without reading is owed one answer, not one
    /// for each, as libzmq keeps a single PONG to send.
    pong_owed: Option<PingContext>,
    /// A write failed. The engine stops writing but reads on until
    /// input fails too, as libzmq's does, so that what the peer sent
    /// before it left is not lost.
    write_failed: bool,
    deadlines: Deadlines,
    /// Boxes and unboxes every frame once a CURVE handshake is done.
    curve: Option<CurveCodec>,
    /// A peer was refused for want of a ZAP handler and the monitors are
    /// yet to hear of it.
    unreported_refusal: bool,
    /// The peer speaks ZMTP 1.0 or 2.0, which have no security handshake.
    legacy_peer: bool,
}

/// When the engine must act or give up, all `None` while not applicable.
#[derive(Debug, Default)]
struct Deadlines {
    /// A TCP connect must complete by then (`ZMQ_CONNECT_TIMEOUT`).
    connect: Option<Instant>,
    /// The greeting and handshake must finish by then.
    handshake: Option<Instant>,
    /// The next PING is due.
    next_ping: Option<Instant>,
    /// Traffic must arrive by then, after we sent a PING.
    ping_timeout: Option<Instant>,
    /// Traffic must arrive by then, per the TTL in the peer's last PING.
    ttl: Option<Instant>,
}

impl Deadlines {
    fn earliest(&self) -> Option<Instant> {
        [
            self.connect,
            self.handshake,
            self.next_ping,
            self.ping_timeout,
            self.ttl,
        ]
        .into_iter()
        .flatten()
        .min()
    }

    /// Whether the peer has failed one of its deadlines at `now`.
    fn expired(&self, now: Instant) -> bool {
        [self.handshake, self.ping_timeout, self.ttl]
            .into_iter()
            .flatten()
            .any(|deadline| deadline <= now)
    }

    /// Any frame from the peer shows it is alive.
    fn heard_from_peer(&mut self) {
        self.ping_timeout = None;
        self.ttl = None;
    }
}

enum State {
    /// Asking a SOCKS5 proxy for the connection, our greeting unsent.
    Proxy {
        socks: SocksClient,
        greeting: Greeting,
    },
    Greeting(Greeting),
    Handshake {
        mechanism: Mechanism,
        decoder: Decoder,
    },
    Active {
        decoder: Decoder,
        encoder: Encoder,
        /// A message waiting for room in the receive pipe: one it refused
        /// when full, or a ZMTP 1.0 subscriber's implicit subscription.
        pending: Option<Message>,
        /// What `zmq_msg_gets` reads on every message from this peer, until
        /// attached to the first: the socket's [`Inbound`] gives it to the
        /// rest. Empty if the connection has none, so that is known too;
        /// `None` from the start unless the socket attaches message
        /// properties.
        ///
        /// [`Inbound`]: crate::Inbound
        metadata: Option<MessageMetadata>,
    },
    /// Only seen after an error, which ends the engine.
    Failed,
}

/// The security handshake in progress.
enum Mechanism {
    Null(NullHandshake),
    PlainClient(PlainClient),
    PlainServer(PlainServer),
    CurveClient(Box<CurveClient>),
    CurveServer(Box<CurveServer>),
    /// A server waiting for the ZAP handler's reply to its request.
    Authenticating {
        pending: Pending,
        /// The pipes to the handler, this connection's own. `None` when a
        /// handler was required and none is bound: nothing will answer.
        handler: Option<Box<Connection>>,
        /// What the reply must repeat.
        request_id: Frame,
    },
}

/// A server handshake waiting for ZAP, by mechanism.
enum Pending {
    Null(PendingNullAuthentication),
    Plain(PendingPlainAuthentication),
    Curve(Box<PendingCurveAuthentication>),
}

/// Where a handshake step leads.
enum Step {
    Continue(Mechanism),
    /// Done, with the codec every later frame goes through for CURVE.
    Established(Established, Option<CurveCodec>),
}

/// Where a read from a SOCKS5 proxy leads.
enum ProxyStep {
    /// Nothing to read yet.
    Blocked,
    /// It has more to say.
    Continue,
    /// It has connected us to the peer.
    Connected,
}

/// Why an engine stopped. The connection is closed.
#[derive(Debug)]
pub(crate) enum EngineError {
    Io(io::Error),
    PeerClosed,
    Greeting(GreetingError),
    Handshake(HandshakeError),
    Decode(#[expect(dead_code, reason = "shown when the error is debugged")] DecodeError),
    /// The handshake took too long, or the peer went quiet past a heartbeat
    /// deadline.
    Timeout,
    /// A CURVE frame did not open, or arrived out of order.
    Curve(CurveError),
    /// A SOCKS5 proxy did not connect us.
    Proxy(#[expect(dead_code, reason = "shown when the error is debugged")] SocksError),
    /// The ZAP handler was to be asked about the peer and none is bound.
    NoZapHandler,
    /// The ZAP handler's reply is not one.
    Zap(InvalidZapReply),
    /// A REQ was sent something that is not framed as a reply.
    NotAReply,
}

/// Whether `message` is framed as libzmq's `req_session_t` requires of
/// what a REQ receives: an empty delimiter, after a request id of four
/// octets if there is one, and at least one frame after it.
fn is_reply(message: &Message) -> bool {
    let mut frames = message.iter();
    let Some(first) = frames.next() else {
        return false;
    };
    let delimiter = if first.len() == 4 {
        frames.next()
    } else {
        Some(first)
    };
    delimiter.is_some_and(|frame| frame.is_empty()) && frames.next().is_some()
}

/// libzmq's code for a handshake that `err` ended on a socket of
/// `security`, or `None` where libzmq closes the connection without
/// telling its monitors why: its NULL mechanism and its servers say
/// nothing of metadata they cannot take, and none of them of an ERROR
/// that holds no ZAP status or of a peer too old for the mechanism.
fn handshake_code(err: &HandshakeError, security: &Security) -> Option<ProtocolCode> {
    use ProtocolCode as Code;
    let server = matches!(
        security,
        Security::PlainServer | Security::CurveServer { .. }
    );
    let client = matches!(
        security,
        Security::PlainClient(_) | Security::CurveClient { .. }
    );
    let curve = matches!(
        security,
        Security::CurveClient { .. } | Security::CurveServer { .. }
    );
    match err {
        HandshakeError::UnexpectedCommand(_) | HandshakeError::UnexpectedMessage => {
            Some(Code::UnexpectedCommand)
        }
        // Only libzmq's servers look at a command's shape before its name.
        HandshakeError::MalformedCommand(CommandError::MissingName) if server => {
            Some(Code::MalformedCommand)
        }
        HandshakeError::MalformedCommand(CommandError::MissingName) => {
            Some(Code::UnexpectedCommand)
        }
        HandshakeError::MalformedCommand(CommandError::Malformed { command }) => {
            Some(match *command {
                "HELLO" => Code::MalformedHello,
                // libzmq's CURVE client checks WELCOME's size as it opens it.
                "WELCOME" if curve => Code::Cryptographic,
                "WELCOME" => Code::MalformedWelcome,
                "INITIATE" => Code::MalformedInitiate,
                "READY" => Code::MalformedReady,
                "ERROR" => Code::MalformedError,
                _ => Code::MalformedCommand,
            })
        }
        HandshakeError::MalformedCommand(_)
        | HandshakeError::IncompatiblePeer { .. }
        | HandshakeError::UnknownSocketType(_)
        | HandshakeError::InvalidPeerIdentity => client.then_some(Code::InvalidMetadata),
        HandshakeError::KeyExchange => Some(Code::KeyExchange),
        HandshakeError::Cryptographic => Some(Code::Cryptographic),
        HandshakeError::PeerError(_)
        | HandshakeError::Authentication(_)
        | HandshakeError::LegacyPeer => None,
    }
}

fn zap_code(reply: &InvalidZapReply) -> ProtocolCode {
    match reply {
        InvalidZapReply::Malformed => ProtocolCode::ZapMalformedReply,
        InvalidZapReply::BadVersion => ProtocolCode::ZapBadVersion,
        InvalidZapReply::BadRequestId => ProtocolCode::ZapBadRequestId,
        InvalidZapReply::InvalidStatusCode => ProtocolCode::ZapInvalidStatusCode,
        InvalidZapReply::InvalidMetadata(_) => ProtocolCode::ZapInvalidMetadata,
        // The first frame is not the delimiter, and whatever a later
        // version of `zmtp` adds.
        _ => ProtocolCode::ZapUnspecified,
    }
}

fn protocol(detail: ProtocolDetail, code: ProtocolCode) -> HandshakeFailure {
    HandshakeFailure::Protocol(ProtocolError::new(detail, code))
}

impl EngineError {
    /// What a monitor is told when this ends a handshake on a socket of
    /// `security`, as libzmq tells it: authentication with a ZAP status,
    /// a protocol error, no detail for a broken connection or a timeout,
    /// or nothing at all.
    pub(crate) fn handshake_failure(&self, security: &Security) -> Option<HandshakeFailure> {
        // A client learns why from the server's ERROR, whose reason is the
        // ZAP status when authentication refused it.
        if let Self::Handshake(HandshakeError::PeerError(reason)) = self
            && let Some(status) = zap_status(reason.as_bytes())
        {
            return Some(HandshakeFailure::Authentication { status });
        }
        Some(match self {
            Self::Handshake(HandshakeError::Authentication(failure)) => {
                HandshakeFailure::Authentication {
                    status: match failure {
                        ZapFailure::Temporary => 300,
                        ZapFailure::Denied => 400,
                        ZapFailure::Internal => 500,
                    },
                }
            }
            Self::Handshake(err) => protocol(
                ProtocolDetail::Handshake(err.clone()),
                handshake_code(err, security)?,
            ),
            Self::Greeting(err @ GreetingError::MechanismMismatch { .. }) => protocol(
                ProtocolDetail::Greeting(err.clone()),
                ProtocolCode::MechanismMismatch,
            ),
            Self::Zap(err) => protocol(ProtocolDetail::Zap(err.clone()), zap_code(err)),
            // libzmq closes on these without telling its monitors why.
            Self::Greeting(_) | Self::Decode(_) | Self::Curve(_) => return None,
            Self::Io(_)
            | Self::PeerClosed
            | Self::Timeout
            | Self::Proxy(_)
            | Self::NotAReply
            | Self::NoZapHandler => HandshakeFailure::NoDetail,
        })
    }

    /// The protocol error a CURVE peer made after its handshake, which
    /// libzmq reports as a failed handshake all the same.
    pub(crate) fn after_handshake(&self) -> Option<HandshakeFailure> {
        let Self::Curve(err) = self else {
            return None;
        };
        let code = match err {
            CurveError::NoCommandName => ProtocolCode::MalformedCommand,
            CurveError::NotMessage => ProtocolCode::UnexpectedCommand,
            CurveError::Malformed => ProtocolCode::MalformedMessage,
            CurveError::StaleNonce => ProtocolCode::InvalidSequence,
            CurveError::Cryptographic => ProtocolCode::Cryptographic,
            // Ours to send, not the peer's mistake.
            CurveError::NonceExhausted | CurveError::MessageTooLarge => return None,
        };
        Some(protocol(ProtocolDetail::Curve(*err), code))
    }

    /// Whether the peer's host refused the connection: nothing listens
    /// there.
    pub(crate) fn is_refusal(&self) -> bool {
        matches!(self, Self::Io(err) if err.kind() == io::ErrorKind::ConnectionRefused)
    }

    /// Whether the connection broke, rather than the peer misbehaving.
    /// libzmq reconnects after the former but not the latter. A proxy that
    /// did not connect us counts as the former, as libzmq tries it again.
    pub(crate) fn is_connection_error(&self) -> bool {
        matches!(
            self,
            Self::Io(_) | Self::PeerClosed | Self::Timeout | Self::Proxy(_)
        )
    }
}

/// The ZAP status an ERROR reason carries, if it is one (RFC 27).
fn zap_status(reason: &[u8]) -> Option<u16> {
    match reason {
        b"300" => Some(300),
        b"400" => Some(400),
        b"500" => Some(500),
        _ => None,
    }
}

/// The session's pipe ends, lent to the engine while it runs.
pub(crate) struct Pipes<'a> {
    /// Towards the socket.
    pub(crate) inbound: &'a mut Writer<Message>,
    /// From the socket.
    pub(crate) outbound: &'a mut Reader<Message>,
    /// Where the handshake's outcome goes, for the socket to read.
    pub(crate) peer: &'a PeerSlot,
    /// The topics a SUB or XSUB has subscribed to over this session's
    /// connections, replayed to each new one as libzmq does on a hiccup.
    pub(crate) subscriptions: &'a mut Topics,
}

impl Engine {
    /// An engine for `stream`, which `socks`, if given, first asks a
    /// SOCKS5 proxy to connect to the peer.
    pub(crate) fn new(
        stream: Stream,
        config: ConnectionConfig,
        socks: Option<SocksClient>,
    ) -> Self {
        let mechanism = match &config.security {
            // libzmq refuses ZMTP 1.0 and 2.0 peers whenever ZAP is in use,
            // which for NULL is whenever there is a domain, handler or none.
            Security::Null => zmtp::Mechanism::Null {
                legacy_peers: if config.zap_domain.is_empty() {
                    LegacyPeers::Allow
                } else {
                    LegacyPeers::Refuse
                },
            },
            Security::PlainClient(_) => zmtp::Mechanism::Plain(Role::Client),
            Security::PlainServer => zmtp::Mechanism::Plain(Role::Server),
            Security::CurveClient { .. } => zmtp::Mechanism::Curve(Role::Client),
            Security::CurveServer { .. } => zmtp::Mechanism::Curve(Role::Server),
        };
        let mut greeting = Greeting::new(GreetingConfig {
            socket_type: config.socket_type,
            identity: config.identity.clone(),
            mechanism,
        });
        // As libzmq, whose SOCKS connecter has no such timer: only a
        // connect to the endpoint itself is timed.
        let connect = if socks.is_none() && matches!(stream, Stream::Tcp(_)) {
            config
                .connect_timeout
                .filter(|timeout| !timeout.is_zero())
                .and_then(|timeout| Instant::now().checked_add(timeout))
        } else {
            None
        };
        let mut out = Output::default();
        let state = match socks {
            Some(socks) => {
                socks.greet(&mut out.buf);
                State::Proxy { socks, greeting }
            }
            None => {
                greeting.write_output(&mut out.buf);
                State::Greeting(greeting)
            }
        };
        Self {
            stream,
            config,
            connected: false,
            state,
            out,
            outbound_empty: false,
            pong_owed: None,
            write_failed: false,
            deadlines: Deadlines {
                connect,
                ..Deadlines::default()
            },
            curve: None,
            unreported_refusal: false,
            legacy_peer: false,
        }
    }

    /// Whether the stream has connected, for connections we make; accepted
    /// streams count once the engine first runs. Through a proxy, only
    /// once the proxy has connected us, as libzmq reports it.
    pub(crate) fn is_connected(&self) -> bool {
        self.connected && !matches!(self.state, State::Proxy { .. })
    }

    pub(crate) fn stream(&mut self) -> &mut Stream {
        &mut self.stream
    }

    /// When the engine next needs driving even without I/O: a PING is due,
    /// or a deadline expires.
    pub(crate) fn next_deadline(&self) -> Option<Instant> {
        self.deadlines.earliest()
    }

    /// Sends a PING if one is due, and starts waiting for traffic.
    fn maybe_ping(&mut self, now: Instant) -> Result<(), EngineError> {
        let (Some(heartbeat), Some(due)) = (self.config.heartbeat, self.deadlines.next_ping) else {
            return Ok(());
        };
        if due > now {
            return Ok(());
        }
        let State::Active { encoder, .. } = &self.state else {
            return Ok(());
        };
        let encoder = *encoder;
        let ping = Command::Ping(Ping {
            ttl: heartbeat.ttl,
            context: PingContext::default(),
        });
        let mut body = Vec::new();
        ping.encode(&mut body);
        if self.write_command(encoder, &body)? {
            // An interval or timeout too long for an `Instant` to reach
            // never comes.
            self.deadlines.next_ping = now.checked_add(heartbeat.interval.max(MIN_PING_INTERVAL));
            // A timeout of zero never gives up, as libzmq's.
            self.deadlines.ping_timeout = self.deadlines.ping_timeout.or_else(|| {
                now.checked_add(heartbeat.timeout)
                    .filter(|_| !heartbeat.timeout.is_zero())
            });
        }
        Ok(())
    }

    /// Writes `message`, boxed if CURVE is in use. Without CURVE, a large
    /// frame is sent from its own buffer, not copied.
    #[inline]
    fn write_message(&mut self, encoder: Encoder, message: Message) -> Result<(), EngineError> {
        if let Some(codec) = &mut self.curve {
            return codec
                .encode_message(&message, encoder, &mut self.out.buf)
                .map_err(EngineError::Curve);
        }
        self.out.encode(encoder, message);
        Ok(())
    }

    /// Writes a command, boxed if CURVE is in use. Returns false for ZMTP
    /// 1.0 and 2.0 peers, which have no commands.
    fn write_command(&mut self, encoder: Encoder, body: &[u8]) -> Result<bool, EngineError> {
        match &mut self.curve {
            Some(codec) => codec
                .encode_command(body, encoder, &mut self.out.buf)
                .map(|()| true)
                .map_err(EngineError::Curve),
            None => Ok(encoder.encode_command(body, &mut self.out.buf).is_ok()),
        }
    }

    /// Whether a peer was refused for want of a ZAP handler since this
    /// was last asked: libzmq reports it at once, though a NULL
    /// connection then stays until its handshake times out.
    pub(crate) fn take_refusal(&mut self) -> bool {
        mem::take(&mut self.unreported_refusal)
    }

    /// Whether the handshake has completed and messages are flowing.
    pub(crate) fn is_established(&self) -> bool {
        matches!(self.state, State::Active { .. })
    }

    /// Whether a security handshake has completed, which is what libzmq
    /// tells its monitors of: never with a ZMTP 1.0 or 2.0 peer, which has
    /// none, however long its messages flow.
    pub(crate) fn has_handshaken(&self) -> bool {
        self.is_established() && !self.legacy_peer
    }

    /// Whether everything the socket queued has been written to the stream:
    /// the pipe was empty at the last look and no output is pending.
    pub(crate) fn caught_up(&self) -> bool {
        self.outbound_empty && self.flushed()
    }

    /// Whether everything taken from the socket has been written to the
    /// stream.
    pub(crate) fn flushed(&self) -> bool {
        self.is_established() && self.out.is_empty()
    }

    /// Does one round of work: writing, taking messages from the socket,
    /// reading, and handing messages to the socket. Returns whether it got
    /// anything done, in which case there may be more: the caller drives it
    /// again after its other sessions, as libzmq's engines return to the
    /// poller after each batch. Draining one connection at a time held the
    /// I/O thread on one socket's messages while that socket's thread made
    /// more, so their allocator contended for the same arena lock.
    pub(crate) fn drive(
        &mut self,
        pipes: &mut Pipes<'_>,
        cx: &mut Context<'_>,
    ) -> Result<bool, EngineError> {
        if !self.connected && !self.finish_connect()? {
            if self
                .deadlines
                .connect
                .is_some_and(|at| at <= Instant::now())
            {
                return Err(EngineError::Io(io::ErrorKind::TimedOut.into()));
            }
            return Ok(false);
        }
        let now = Instant::now();
        if self.deadlines.expired(now) {
            return Err(EngineError::Timeout);
        }
        let sent = if self.write_failed {
            false
        } else {
            match self.send(pipes, cx, now) {
                Ok(sent) => sent,
                Err(EngineError::Io(_)) if self.is_established() => {
                    self.write_failed = true;
                    false
                }
                Err(err) => return Err(err),
            }
        };
        let received = self.receive(pipes, cx);
        pipes.inbound.flush();
        if self.write_failed {
            // What reading queued: answers to commands.
            self.out = Output::default();
        }
        Ok(received? || sent)
    }

    /// Writes pending output, heartbeats and the socket's messages.
    fn send(
        &mut self,
        pipes: &mut Pipes<'_>,
        cx: &mut Context<'_>,
        now: Instant,
    ) -> Result<bool, EngineError> {
        self.maybe_ping(now)?;
        let mut wrote = self.flush()?;
        self.maybe_pong()?;
        let pulled = self.pull_outbound(pipes, cx)?;
        if pulled {
            wrote |= self.flush()?;
        }
        Ok(wrote || pulled)
    }

    /// Answers the peer's last PING once output is no longer backed up.
    fn maybe_pong(&mut self) -> Result<(), EngineError> {
        let State::Active { encoder, .. } = &self.state else {
            return Ok(());
        };
        let encoder = *encoder;
        if self.out.len() < MAX_PENDING_OUTPUT
            && let Some(context) = self.pong_owed.take()
        {
            self.pong(encoder, context)?;
        }
        Ok(())
    }

    fn pong(&mut self, encoder: Encoder, context: PingContext) -> Result<(), EngineError> {
        let mut pong = Vec::new();
        Command::Pong(context).encode(&mut pong);
        self.write_command(encoder, &pong)?;
        Ok(())
    }

    /// Whether the non-blocking connect has completed.
    fn finish_connect(&mut self) -> Result<bool, EngineError> {
        match self.stream.finish_connect() {
            Ok(true) => {
                self.connected = true;
                self.deadlines.connect = None;
                self.stream.tune_connected(&self.config.tcp);
                // As libzmq, the handshake clock starts once connected, and
                // a zero timeout means none.
                self.deadlines.handshake = self
                    .config
                    .handshake_timeout
                    .filter(|timeout| !timeout.is_zero())
                    .and_then(|timeout| Instant::now().checked_add(timeout));
                Ok(true)
            }
            Ok(false) => Ok(false),
            Err(err) => Err(EngineError::Io(err)),
        }
    }

    /// Writes pending output until done or the OS would block.
    fn flush(&mut self) -> Result<bool, EngineError> {
        self.out.write_to(&mut self.stream).map_err(EngineError::Io)
    }

    /// Encodes messages from the socket while output is not backed up.
    fn pull_outbound(
        &mut self,
        pipes: &mut Pipes<'_>,
        cx: &mut Context<'_>,
    ) -> Result<bool, EngineError> {
        let State::Active { encoder, .. } = &self.state else {
            return Ok(false);
        };
        let encoder = *encoder;
        let mut progressed = false;
        let mut taken = 0;
        // Only a drive with room to start with: output the stream is not
        // taking must not grow by two messages a drive.
        let room = self.out.len() < MAX_PENDING_OUTPUT;
        while self.out.len() < MAX_PENDING_OUTPUT || (room && taken < MIN_MESSAGES_PER_DRIVE) {
            match pipes.outbound.poll_recv(cx) {
                Poll::Ready(Some(message)) => {
                    if let Some(subscription) = self.outgoing_subscription(&message) {
                        remember(pipes.subscriptions, &subscription);
                        self.encode_subscription(encoder, &subscription)?;
                    } else if let Some(change) = self.outgoing_membership(&message) {
                        remember_membership(pipes.subscriptions, &change);
                        self.encode_membership(encoder, &change)?;
                    } else {
                        self.write_message(encoder, message)?;
                    }
                    self.outbound_empty = false;
                    progressed = true;
                    taken += 1;
                }
                // Empty, or closed and drained: the session decides when a
                // closed connection is finished.
                Poll::Ready(None) | Poll::Pending => {
                    self.outbound_empty = true;
                    break;
                }
            }
        }
        Ok(progressed)
    }

    /// Reads and handles input for the current state.
    fn receive(
        &mut self,
        pipes: &mut Pipes<'_>,
        cx: &mut Context<'_>,
    ) -> Result<bool, EngineError> {
        match mem::replace(&mut self.state, State::Failed) {
            State::Proxy {
                mut socks,
                mut greeting,
            } => {
                let result = self.receive_proxy(&mut socks);
                // Kept on an error too: the peer was never reached, which
                // `is_connected` goes on saying.
                self.state = if matches!(result, Ok(ProxyStep::Connected)) {
                    greeting.write_output(&mut self.out.buf);
                    State::Greeting(greeting)
                } else {
                    State::Proxy { socks, greeting }
                };
                result.map(|step| !matches!(step, ProxyStep::Blocked))
            }
            State::Greeting(greeting) => self.receive_greeting(greeting),
            State::Handshake { mechanism, decoder } => {
                self.receive_handshake(mechanism, decoder, pipes, cx)
            }
            State::Active {
                mut decoder,
                encoder,
                mut pending,
                mut metadata,
            } => {
                let result = self.receive_active(
                    &mut decoder,
                    encoder,
                    &mut pending,
                    &mut metadata,
                    pipes,
                    cx,
                );
                self.state = State::Active {
                    decoder,
                    encoder,
                    pending,
                    metadata,
                };
                result
            }
            State::Failed => Ok(false),
        }
    }

    /// Reads the proxy's next reply, and no further: once it has connected
    /// us, what follows is the peer's.
    fn receive_proxy(&mut self, socks: &mut SocksClient) -> Result<ProxyStep, EngineError> {
        let mut buf = [0u8; 64];
        let wanted = socks.wanted().min(buf.len());
        let n = match self.stream.read(&mut buf[..wanted]) {
            Ok(0) => return Err(EngineError::PeerClosed),
            Ok(n) => n,
            Err(err) if err.kind() == io::ErrorKind::WouldBlock => return Ok(ProxyStep::Blocked),
            Err(err) if err.kind() == io::ErrorKind::Interrupted => return Ok(ProxyStep::Continue),
            Err(err) => return Err(EngineError::Io(err)),
        };
        let connected = socks
            .feed(&buf[..n], &mut self.out.buf)
            .map_err(EngineError::Proxy)?;
        Ok(if connected {
            ProxyStep::Connected
        } else {
            ProxyStep::Continue
        })
    }

    fn receive_greeting(&mut self, mut greeting: Greeting) -> Result<bool, EngineError> {
        let mut buf = [0u8; 64];
        let n = match self.stream.read(&mut buf) {
            Ok(0) => return Err(EngineError::PeerClosed),
            Ok(n) => n,
            Err(err) if err.kind() == io::ErrorKind::WouldBlock => {
                self.state = State::Greeting(greeting);
                return Ok(false);
            }
            Err(err) if err.kind() == io::ErrorKind::Interrupted => {
                self.state = State::Greeting(greeting);
                return Ok(true);
            }
            Err(err) => return Err(EngineError::Io(err)),
        };
        let feed = greeting.feed(&buf[..n]).map_err(EngineError::Greeting)?;
        greeting.write_output(&mut self.out.buf);
        let Some(peer) = feed.peer else {
            self.state = State::Greeting(greeting);
            return Ok(true);
        };
        self.legacy_peer = matches!(peer.version(), Version::V1 | Version::V2);
        let mechanism = self.start_mechanism(&peer)?;
        let mut decoder = Decoder::new(
            peer.version(),
            DecoderConfig {
                max_message_size: self.config.max_message_size,
                max_multipart_size: self.config.max_multipart_size,
            },
        );
        // An unversioned ZMTP 1.0 peer's greeting octets were the start of
        // its identity frame.
        if let PeerGreeting::Zmtp1Unversioned { replay } = &peer {
            decoder.extend_from_slice(replay);
        }
        decoder.extend_from_slice(&buf[feed.consumed..n]);
        self.state = State::Handshake { mechanism, decoder };
        Ok(true)
    }

    /// Starts the configured mechanism once the greeting is done.
    fn start_mechanism(&mut self, peer: &PeerGreeting) -> Result<Mechanism, EngineError> {
        let config = &self.config;
        let server = || ServerConfig {
            socket_type: config.socket_type,
            identity: config.identity.clone(),
            metadata: config.metadata.clone(),
            domain: config.zap_domain.clone().into(),
            peer_address: self.stream.zap_address(),
        };
        let mechanism = match &config.security {
            // A NULL socket asks the ZAP handler only with a domain, and
            // with no handler bound goes on without asking, unless the
            // domain is enforced.
            Security::Null if !config.zap_domain.is_empty() => {
                let handler = config.zap_handler.connect();
                if handler.is_none() && !config.zap_enforce_domain {
                    NullHandshake::start(
                        config.socket_type,
                        &config.identity,
                        &config.metadata,
                        peer,
                        &mut self.out.buf,
                    )
                    .map(Mechanism::Null)
                } else {
                    let zap = NullZapConfig {
                        domain: config.zap_domain.clone().into(),
                        peer_address: self.stream.zap_address(),
                    };
                    // READY waits for the handler; nothing is read
                    // meanwhile. With none to ask, libzmq reports the
                    // failure and sends nothing more, so that the peer
                    // waits out its handshake timeout, and ours: so do we.
                    self.unreported_refusal = handler.is_none();
                    NullHandshake::start_authenticated(
                        config.socket_type,
                        &config.identity,
                        &config.metadata,
                        zap,
                        peer,
                    )
                    .map(|(pending, request)| match handler {
                        Some(handler) => ask(handler, &request, Pending::Null(pending)),
                        None => Mechanism::Authenticating {
                            pending: Pending::Null(pending),
                            handler: None,
                            request_id: request.request_id,
                        },
                    })
                }
            }
            Security::Null => NullHandshake::start(
                config.socket_type,
                &config.identity,
                &config.metadata,
                peer,
                &mut self.out.buf,
            )
            .map(Mechanism::Null),
            Security::PlainClient(credentials) => PlainClient::start(
                config.socket_type,
                config.identity.clone(),
                config.metadata.clone(),
                credentials,
                peer,
                &mut self.out.buf,
            )
            .map(Mechanism::PlainClient),
            Security::PlainServer => PlainServer::start(server(), peer).map(Mechanism::PlainServer),
            Security::CurveClient {
                keypair,
                server_key,
            } => CurveClient::start(
                config.socket_type,
                config.identity.clone(),
                config.metadata.clone(),
                keypair,
                *server_key,
                peer,
                &mut self.out.buf,
            )
            .map(|client| Mechanism::CurveClient(Box::new(client))),
            Security::CurveServer { keypair } => CurveServer::start(server(), keypair, peer)
                .map(|server| Mechanism::CurveServer(Box::new(server))),
        };
        mechanism.map_err(EngineError::Handshake)
    }

    /// Advances the handshake: takes the ZAP handler's reply, or handles
    /// the next command. Publishes the peer once established.
    fn receive_handshake(
        &mut self,
        mechanism: Mechanism,
        mut decoder: Decoder,
        pipes: &Pipes<'_>,
        cx: &mut Context<'_>,
    ) -> Result<bool, EngineError> {
        let step = match mechanism {
            Mechanism::Authenticating {
                pending,
                mut handler,
                request_id,
            } => {
                let reply = handler.as_mut().map(|handler| handler.rx.poll_recv(cx));
                let Some(Poll::Ready(Some(reply))) = reply else {
                    // No reply yet. One never comes from a handler that
                    // has gone, or when none was bound: the connection is
                    // left to its handshake timeout, as libzmq leaves it,
                    // unless the client goes first. That is learnt by
                    // reading, though nothing read is looked at before
                    // the reply, and no more is read than a client that
                    // waits for its answer sends.
                    let read = if decoder.buffered() < UNANSWERED_INPUT {
                        self.fill(&mut decoder)
                    } else {
                        Ok(false)
                    };
                    self.state = State::Handshake {
                        mechanism: Mechanism::Authenticating {
                            pending,
                            handler,
                            request_id,
                        },
                        decoder,
                    };
                    return read;
                };
                let answer = ZapReply::parse(&reply, &request_id).map_err(EngineError::Zap)?;
                match pending {
                    Pending::Null(pending) => {
                        let handshake = pending.reply(answer, &mut self.out.buf);
                        Step::Continue(Mechanism::Null(self.handshake_result(handshake)?))
                    }
                    Pending::Plain(pending) => {
                        let server = pending.reply(answer, &mut self.out.buf);
                        Step::Continue(Mechanism::PlainServer(self.handshake_result(server)?))
                    }
                    Pending::Curve(pending) => {
                        let result = pending.reply(answer, &mut self.out.buf);
                        let (established, codec) = self.handshake_result(result)?;
                        Step::Established(established, Some(codec))
                    }
                }
            }
            mechanism => match decoder.decode().map_err(EngineError::Decode)? {
                Some(item) => self.handshake_step(mechanism, item)?,
                None => {
                    let read = self.fill(&mut decoder);
                    self.state = State::Handshake { mechanism, decoder };
                    return read;
                }
            },
        };
        match step {
            Step::Continue(mechanism) => {
                self.state = State::Handshake { mechanism, decoder };
            }
            Step::Established(established, codec) => {
                let version = established.version;
                let mut metadata = (self.config.message_properties == MessageProperties::Attach)
                    .then(|| connection_metadata(&self.stream, &established));
                self.curve = codec.map(|mut codec| {
                    codec.set_max_multipart_size(self.config.max_multipart_size);
                    codec
                });
                self.deadlines.handshake = None;
                // ZMTP 1.0 and 2.0 have no commands, so no heartbeats.
                if matches!(version, Version::V3_0 | Version::V3_1) {
                    // An interval of zero is libzmq's default: no PINGs.
                    self.deadlines.next_ping = self
                        .config
                        .heartbeat
                        .filter(|heartbeat| !heartbeat.interval.is_zero())
                        .and_then(|heartbeat| Instant::now().checked_add(heartbeat.interval));
                }
                // A ZMTP 1.0 subscriber filters for itself and never says
                // what it wants, so, as libzmq's engine does, it is
                // subscribed to everything by a subscription of its own,
                // which wakes the socket like any other.
                let implicit = established
                    .implicit_subscription
                    .then(|| Subscription::Subscribe(zmtp::Frame::new()).to_message());
                // A ROUTER told of connections hears of this one first, as
                // libzmq's engine pushes an empty message after the
                // handshake.
                let first = if implicit.is_none() && self.config.router_notify.connect {
                    let mut notification = Message::new(zmtp::Frame::new());
                    announce(
                        &mut notification,
                        &mut metadata,
                        self.config.conflate_inbound,
                    );
                    Some(notification)
                } else {
                    implicit
                };
                // Published before any message from this peer can be
                // delivered, so a ROUTER always knows who sent it.
                pipes.peer.set(established);
                let encoder = Encoder::new(version);
                // A SUB's topics, or a DISH's groups.
                let dish = self.config.socket_type == SocketType::Dish;
                for topic in pipes.subscriptions.iter() {
                    let topic = zmtp::Frame::copy_from_slice(topic);
                    if dish {
                        let group = Group::new(topic).expect("remembered only valid groups");
                        self.encode_membership(encoder, &Membership::Join(group))?;
                    } else {
                        self.encode_subscription(encoder, &Subscription::Subscribe(topic))?;
                    }
                }
                // Ahead of anything the socket queued, on each connection,
                // as libzmq's hello session pulls it first.
                if !self.config.hello_message.is_empty() {
                    let hello = Message::new(self.config.hello_message.clone());
                    self.write_message(encoder, hello)?;
                }
                self.state = State::Active {
                    decoder,
                    encoder,
                    pending: first,
                    metadata,
                };
            }
        }
        Ok(true)
    }

    /// Hands one decoded item to the mechanism.
    fn handshake_step(
        &mut self,
        mechanism: Mechanism,
        item: Incoming,
    ) -> Result<Step, EngineError> {
        Ok(match mechanism {
            Mechanism::Null(handshake) => {
                let result = handshake.receive(item, &mut self.out.buf);
                Step::Established(self.handshake_result(result)?, None)
            }
            Mechanism::PlainClient(client) => {
                let result = client.receive(item, &mut self.out.buf);
                match self.handshake_result(result)? {
                    PlainClientStep::Continue(client) => {
                        Step::Continue(Mechanism::PlainClient(client))
                    }
                    PlainClientStep::Established(established) => {
                        Step::Established(established, None)
                    }
                }
            }
            Mechanism::PlainServer(server) => {
                let result = server.receive(item, &mut self.out.buf);
                match self.handshake_result(result)? {
                    PlainServerStep::Authenticate(pending, request) => {
                        // PLAIN is nothing without a handler to check the
                        // password, so with none bound the client is
                        // refused.
                        let handler = self
                            .config
                            .zap_handler
                            .connect()
                            .ok_or(EngineError::NoZapHandler)?;
                        Step::Continue(ask(handler, &request, Pending::Plain(pending)))
                    }
                    PlainServerStep::Established(established) => {
                        Step::Established(established, None)
                    }
                }
            }
            Mechanism::CurveClient(client) => {
                let result = client.receive(item, &mut self.out.buf);
                match self.handshake_result(result)? {
                    CurveClientStep::Continue(client) => {
                        Step::Continue(Mechanism::CurveClient(Box::new(client)))
                    }
                    CurveClientStep::Established(established, codec) => {
                        Step::Established(established, Some(codec))
                    }
                }
            }
            Mechanism::CurveServer(server) => {
                let result = server.receive(item, &mut self.out.buf);
                match self.handshake_result(result)? {
                    CurveServerStep::Continue(server) => {
                        Step::Continue(Mechanism::CurveServer(Box::new(server)))
                    }
                    CurveServerStep::Authenticate(pending, request) => {
                        let config = &self.config;
                        // Enforcing with no domain asks nobody, as libzmq:
                        // encryption without authentication.
                        let handler = if config.zap_enforce_domain && config.zap_domain.is_empty() {
                            None
                        } else {
                            let handler = config.zap_handler.connect();
                            if handler.is_none() && config.zap_enforce_domain {
                                return Err(EngineError::NoZapHandler);
                            }
                            handler
                        };
                        match handler {
                            Some(handler) => Step::Continue(ask(
                                handler,
                                &request,
                                Pending::Curve(Box::new(pending)),
                            )),
                            // Nobody to ask: any client that knows our key
                            // is welcome, and nobody vouched for it.
                            None => {
                                let accept = ZapReply::Ok {
                                    user_id: zmtp::Frame::new(),
                                    metadata: zmtp::Metadata::new(),
                                };
                                let result = pending.reply(accept, &mut self.out.buf);
                                let (mut established, codec) = self.handshake_result(result)?;
                                established.authenticated = None;
                                Step::Established(established, Some(codec))
                            }
                        }
                    }
                }
            }
            // Handled before decoding; nothing is read while waiting.
            mechanism @ Mechanism::Authenticating { .. } => Step::Continue(mechanism),
        })
    }

    /// Passes a successful handshake step through. On failure, tries to
    /// deliver any ERROR written to the output before reporting it.
    fn handshake_result<T>(&mut self, result: Result<T, HandshakeError>) -> Result<T, EngineError> {
        result.map_err(|err| {
            let _ = self.flush();
            EngineError::Handshake(err)
        })
    }

    /// Hands decoded messages to the socket until input runs out or the
    /// receive pipe is full.
    fn receive_active(
        &mut self,
        decoder: &mut Decoder,
        encoder: Encoder,
        pending: &mut Option<Message>,
        metadata: &mut Option<MessageMetadata>,
        pipes: &mut Pipes<'_>,
        cx: &mut Context<'_>,
    ) -> Result<bool, EngineError> {
        let mut progressed = false;
        if let Some(message) = pending.take() {
            if let Some(refused) = deliver(pipes.inbound, message, cx) {
                *pending = Some(refused);
                return Ok(false);
            }
            progressed = true;
        }
        loop {
            let mut item = decoder.decode().map_err(EngineError::Decode)?;
            if item.is_some() {
                self.deadlines.heard_from_peer();
            }
            if let Some(codec) = &mut self.curve
                && let Some(boxed) = item.take()
            {
                match codec.decode(boxed).map_err(EngineError::Curve)? {
                    Some(unboxed) => item = Some(unboxed),
                    // Part of a multipart message: keep reading.
                    None => {
                        progressed = true;
                        continue;
                    }
                }
            }
            match item {
                Some(Incoming::Message(mut message)) => {
                    // libzmq's REQ session drops a connection that sends
                    // anything else, and it is not tried again.
                    if self.config.socket_type == SocketType::Req && !is_reply(&message) {
                        return Err(EngineError::NotAReply);
                    }
                    announce(&mut message, metadata, self.config.conflate_inbound);
                    if let Some(refused) = deliver(pipes.inbound, message, cx) {
                        *pending = Some(refused);
                        return Ok(progressed);
                    }
                    progressed = true;
                }
                Some(Incoming::Command(body)) => {
                    if let Some(mut message) = self.handle_command(&body, encoder)? {
                        announce(&mut message, metadata, self.config.conflate_inbound);
                        if let Some(refused) = deliver(pipes.inbound, message, cx) {
                            *pending = Some(refused);
                            return Ok(true);
                        }
                    }
                    progressed = true;
                }
                None => {
                    // The socket is woken once for what one read held, as
                    // libzmq flushes its pipe after each: woken for every
                    // message, a socket faster than this thread slept and
                    // woke between any two.
                    pipes.inbound.flush();
                    if !self.fill(decoder)? {
                        return Ok(progressed);
                    }
                    progressed = true;
                }
            }
        }
    }

    /// Answers heartbeats. Returns a subscription for a PUB or XPUB socket
    /// to read, in the message form; other commands are ignored.
    fn handle_command(
        &mut self,
        body: &[u8],
        encoder: Encoder,
    ) -> Result<Option<Message>, EngineError> {
        let command = Command::parse(body)
            .map_err(|err| EngineError::Handshake(HandshakeError::MalformedCommand(err)))?;
        if let Command::Subscribe(_) | Command::Cancel(_) = command {
            let publishes = matches!(self.config.socket_type, SocketType::Pub | SocketType::XPub);
            return Ok(Subscription::from_command(command)
                .filter(|_| publishes)
                .map(|subscription| subscription.to_message()));
        }
        if let Command::Join(_) | Command::Leave(_) = command {
            let radio = self.config.socket_type == SocketType::Radio;
            return Ok(Membership::from_command(command)
                .filter(|_| radio)
                .map(|change| change.to_message()));
        }
        if let Command::Ping(ping) = command {
            if ping.ttl != Ttl::ZERO {
                self.deadlines
                    .ttl
                    .get_or_insert(Instant::now() + ping.ttl.to_duration());
            }
            if self.out.len() < MAX_PENDING_OUTPUT {
                self.pong(encoder, ping.context)?;
            } else {
                self.pong_owed = Some(ping.context);
            }
        }
        Ok(None)
    }

    /// The subscription `message` carries, if this is a SUB or XSUB socket
    /// and it is one.
    fn outgoing_subscription(&self, message: &Message) -> Option<Subscription> {
        matches!(self.config.socket_type, SocketType::Sub | SocketType::XSub)
            .then(|| Subscription::from_message(message))
            .flatten()
    }

    /// The membership change `message` carries, if this is a DISH socket
    /// and it is one.
    fn outgoing_membership(&self, message: &Message) -> Option<Membership> {
        (self.config.socket_type == SocketType::Dish)
            .then(|| Membership::from_message(message))
            .flatten()
    }

    /// Writes a JOIN or LEAVE command, as libzmq's DISH does whatever the
    /// peer's ZMTP 3.x version.
    fn encode_membership(
        &mut self,
        encoder: Encoder,
        change: &Membership,
    ) -> Result<(), EngineError> {
        let mut body = Vec::new();
        change.to_command().encode(&mut body);
        self.write_command(encoder, &body).map(drop)
    }

    /// Writes `subscription` as ZMTP 3.1 does, as a command, or in the
    /// message form older peers expect.
    fn encode_subscription(
        &mut self,
        encoder: Encoder,
        subscription: &Subscription,
    ) -> Result<(), EngineError> {
        if encoder.version() == Version::V3_1 {
            let mut body = Vec::new();
            subscription.to_command().encode(&mut body);
            self.write_command(encoder, &body).map(drop)
        } else {
            self.write_message(encoder, subscription.to_message())
        }
    }

    /// Reads from the stream into `decoder`. Returns whether anything arrived.
    fn fill(&mut self, decoder: &mut Decoder) -> Result<bool, EngineError> {
        let stream = &mut self.stream;
        match decoder.fill_into(|into| match into {
            ReadInto::Slice(buf) => stream.read(buf),
            ReadInto::Append(body, limit) => stream.read_appending(body, limit),
        }) {
            Ok(0) => Err(EngineError::PeerClosed),
            Ok(_) => Ok(true),
            Err(err) if err.kind() == io::ErrorKind::WouldBlock => Ok(false),
            Err(err) if err.kind() == io::ErrorKind::Interrupted => Ok(true),
            Err(err) => Err(EngineError::Io(err)),
        }
    }
}

/// Records a subscription sent on the session, for replay. Topics are a
/// set here: a subscriber cancels only its last subscription to a topic.
fn remember(subscriptions: &mut Topics, subscription: &Subscription) {
    match subscription {
        Subscription::Subscribe(topic) => {
            if !subscriptions.contains(topic) {
                subscriptions.add(topic);
            }
        }
        Subscription::Cancel(topic) => {
            subscriptions.remove(topic);
        }
    }
}

/// Records a DISH's join or leave for replay, as subscriptions are.
fn remember_membership(groups: &mut Topics, change: &Membership) {
    match change {
        Membership::Join(group) => {
            if !groups.contains(group.as_bytes()) {
                groups.add(group.as_bytes());
            }
        }
        Membership::Leave(group) => {
            groups.remove(group.as_bytes());
        }
    }
}

/// Asks the ZAP handler about `request` over `handler`, this connection's
/// pipes to it, the handshake waiting in `pending` for the reply.
fn ask(mut handler: Connection, request: &ZapRequest, pending: Pending) -> Mechanism {
    // The pipe has no limit. A handler that has gone since it was found
    // never answers, and the handshake times out.
    let _ = handler.tx.force_send(request.to_message());
    Mechanism::Authenticating {
        pending,
        handler: Some(Box::new(handler)),
        request_id: request.request_id.clone(),
    }
}

/// Offers `message` to the socket. Returns it if the pipe is full, in which
/// case the pipe's waker will bring the engine back. If the socket dropped
/// its receiver the message is discarded, so lingering sends carry on.
fn deliver(
    inbound: &mut Writer<Message>,
    message: Message,
    cx: &mut Context<'_>,
) -> Option<Message> {
    match inbound.poll_ready(cx) {
        Poll::Ready(Ok(())) => match inbound.try_send_unflushed(message) {
            Ok(()) | Err(TrySendError::Closed(_)) => None,
            Err(TrySendError::Full(message)) => Some(message),
        },
        Poll::Ready(Err(ReaderGone)) => None,
        Poll::Pending => Some(message),
    }
}

/// What `zmq_msg_gets` reads on every message from this connection, built
/// once as libzmq's `stream_engine_base_t` builds it: the peer's address and
/// the connection's descriptor where it has an address, then what ZAP returned, then the
/// peer's READY properties, the first of two with the same name kept. Empty
/// if there is nothing, as libzmq then attaches none.
fn connection_metadata(stream: &Stream, established: &Established) -> MessageMetadata {
    let mut properties = Vec::new();
    let address = stream.zap_address();
    if !address.is_empty() {
        properties.push((Frame::from("Peer-Address"), Frame::from(address)));
        // The private property behind libzmq's deprecated `ZMQ_SRCFD`,
        // which it sets wherever it sets the address.
        #[cfg(unix)]
        properties.push((
            Frame::from("__fd"),
            Frame::from(stream.raw_fd().to_string()),
        ));
    }
    if let Some(authenticated) = &established.authenticated {
        properties.push((Frame::from("User-Id"), authenticated.user_id.clone()));
        for (name, value) in authenticated.metadata.iter() {
            properties.push((Frame::copy_from_slice(name.as_bytes()), value.clone()));
        }
    }
    for (name, value) in established.metadata.iter() {
        properties.push((Frame::copy_from_slice(name.as_bytes()), value.clone()));
    }
    MessageMetadata::new(properties)
}

/// Attaches the connection's metadata to its first message only, for the
/// socket's [`Inbound`](crate::Inbound) to give to the rest, or to every
/// message when conflating, as a conflated pipe may replace the first.
fn announce(message: &mut Message, metadata: &mut Option<MessageMetadata>, conflated: bool) {
    let attached = if conflated {
        metadata.clone()
    } else {
        metadata.take()
    };
    if attached.is_some() {
        message.set_metadata(attached);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn each_side() -> [Security; 5] {
        let keys = || zmtp::Keypair::generate();
        [
            Security::Null,
            Security::PlainClient(zmtp::PlainCredentials {
                username: zmtp::Credential::default(),
                password: zmtp::Credential::default(),
            }),
            Security::PlainServer,
            Security::curve_client(keys(), keys().public()),
            Security::curve_server(keys()),
        ]
    }

    /// The code a monitor is given for `err` on each of [`each_side`].
    fn codes(err: HandshakeError) -> [Option<ProtocolCode>; 5] {
        each_side().map(|security| {
            match EngineError::Handshake(err.clone()).handshake_failure(&security) {
                Some(HandshakeFailure::Protocol(error)) => Some(error.code()),
                None => None,
                other => panic!("{other:?}"),
            }
        })
    }

    #[test]
    fn a_handshake_error_has_the_code_libzmq_gives_it_on_that_side() {
        use ProtocolCode as Code;
        let malformed =
            |command| HandshakeError::MalformedCommand(CommandError::Malformed { command });
        let metadata =
            HandshakeError::MalformedCommand(CommandError::InvalidMetadata { command: "READY" });
        let unexpected = Some(Code::UnexpectedCommand);
        // Null, PLAIN client, PLAIN server, CURVE client, CURVE server.
        assert_eq!(
            codes(HandshakeError::MalformedCommand(CommandError::MissingName)),
            [
                unexpected,
                unexpected,
                Some(Code::MalformedCommand),
                unexpected,
                Some(Code::MalformedCommand)
            ],
            "only libzmq's servers look at a command's shape first"
        );
        let clients_only = [None, Some(Code::InvalidMetadata)];
        let [null, client] = clients_only;
        for err in [
            metadata,
            HandshakeError::IncompatiblePeer {
                peer: SocketType::Pull,
            },
            HandshakeError::UnknownSocketType(Frame::from("NEW")),
            HandshakeError::InvalidPeerIdentity,
        ] {
            assert_eq!(
                codes(err.clone()),
                [null, client, null, client, null],
                "{err:?}"
            );
        }
        assert_eq!(
            codes(malformed("WELCOME"))[1..4],
            [
                Some(Code::MalformedWelcome),
                Some(Code::MalformedWelcome),
                Some(Code::Cryptographic)
            ],
            "libzmq's CURVE client checks WELCOME's size as it opens it"
        );
        for (err, code) in [
            (malformed("HELLO"), Code::MalformedHello),
            (malformed("INITIATE"), Code::MalformedInitiate),
            (malformed("READY"), Code::MalformedReady),
            (malformed("ERROR"), Code::MalformedError),
            (HandshakeError::UnexpectedMessage, Code::UnexpectedCommand),
            (HandshakeError::KeyExchange, Code::KeyExchange),
            (HandshakeError::Cryptographic, Code::Cryptographic),
        ] {
            assert_eq!(codes(err.clone()), [Some(code); 5], "{err:?}");
        }
        let reason = zmtp::ErrorReason::new("no").unwrap();
        for err in [
            HandshakeError::PeerError(reason),
            HandshakeError::LegacyPeer,
        ] {
            assert_eq!(codes(err.clone()), [None; 5], "{err:?}");
        }
    }

    #[test]
    fn only_a_peer_s_curve_mistakes_are_reported_after_a_handshake() {
        let after = |err| match EngineError::Curve(err).after_handshake() {
            Some(HandshakeFailure::Protocol(error)) => Some(error.code()),
            None => None,
            other => panic!("{other:?}"),
        };
        assert_eq!(
            after(CurveError::StaleNonce),
            Some(ProtocolCode::InvalidSequence)
        );
        assert_eq!(after(CurveError::NonceExhausted), None, "ours to send");
        assert_eq!(after(CurveError::MessageTooLarge), None, "ours to send");
        assert!(EngineError::PeerClosed.after_handshake().is_none());
    }

    #[test]
    fn a_reply_has_a_delimiter_and_a_body() {
        let message = |frames: &[&[u8]]| {
            let frames: Vec<_> = frames
                .iter()
                .map(|frame| zmtp::Frame::copy_from_slice(frame))
                .collect();
            Message::try_from(frames).unwrap()
        };
        assert!(is_reply(&message(&[b"", b"body"])));
        assert!(is_reply(&message(&[b"", b"body", b"more"])));
        assert!(is_reply(&message(&[b"\0\0\0\x01", b"", b"body"])));
        assert!(!is_reply(&message(&[b"body"])));
        assert!(!is_reply(&message(&[b""])), "nothing after the delimiter");
        assert!(!is_reply(&message(&[b"id", b"", b"body"])));
        assert!(
            !is_reply(&message(&[b"\0\0\0\x01", b"body"])),
            "four octets are a request id, which a delimiter follows"
        );
    }

    #[test]
    fn an_error_reason_is_a_zap_status_only_if_it_is_a_failure() {
        for status in [300, 400, 500] {
            assert_eq!(zap_status(status.to_string().as_bytes()), Some(status));
        }
        assert_eq!(zap_status(b"200"), None);
        assert_eq!(zap_status(b"Invalid client public key"), None);
    }

    /// Set before the connect is done, the limit would end the connect
    /// too, which libzmq leaves to `ZMQ_CONNECT_TIMEOUT`.
    #[cfg(target_os = "linux")]
    #[test]
    fn a_stream_is_given_its_retransmission_limit_once_connected() {
        use crate::transport::Address;

        let limit = Duration::from_secs(3);
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let mut config = ConnectionConfig::new(SocketType::Push);
        config.tcp.max_retransmit = Some(limit);
        let address = Address::Tcp(listener.local_addr().unwrap());
        let stream = Stream::connect(&address, &config.tcp).unwrap().stream;
        let mut engine = Engine::new(stream, config, None);
        let set = |engine: &mut Engine| {
            let Stream::Tcp(tcp) = engine.stream() else {
                unreachable!("made as TCP");
            };
            socket2::SockRef::from(&*tcp).tcp_user_timeout().unwrap()
        };
        assert_eq!(set(&mut engine), None);
        let until = Instant::now() + Duration::from_secs(5);
        while !engine.finish_connect().unwrap() {
            assert!(Instant::now() < until, "never connected");
            std::thread::yield_now();
        }
        assert_eq!(set(&mut engine), Some(limit));
    }
}
