//! Socket monitoring, as libzmq's `zmq_socket_monitor`: typed events about
//! a socket's listeners and connections, delivered to any number of
//! [`Monitor`]s.

use std::fmt;
use std::io;
use std::num::NonZeroUsize;
use std::ops::BitOr;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::{Context, Poll};
use std::time::Duration;

use zmq_pipe::{Hwm, Reader, RecvTimeoutError, TryRecvError, Writer, pipe};
use zmtp::{CurveError, GreetingError, HandshakeError, InvalidZapReply};

/// Events a monitor holds before dropping new ones, as libzmq's monitor
/// socket does at its default HWM.
const MONITOR_HWM: NonZeroUsize = NonZeroUsize::new(1000).unwrap();

/// Something that happened to one of a socket's listeners or connections.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct Event {
    /// The endpoint it concerns, as libzmq's `zmq_socket_monitor` names
    /// it: what the socket connected to, as it was written; the bound
    /// endpoint for a listener; and for a connection a listener accepted,
    /// the address it was accepted at, which for a listener on every
    /// interface is the one the peer came to. It is [`remote`](Self::remote)
    /// for what the socket connected to and [`local`](Self::local)
    /// otherwise.
    pub endpoint: String,
    /// Our end, as the version 2 events of libzmq's
    /// `zmq_socket_monitor_versioned`, a draft, have it: a listener's
    /// endpoint, or a connection's own address, such as
    /// `tcp://127.0.0.1:49152`. `None` for a connection not made yet. An
    /// `ipc` connection we made has no name: `ipc://`.
    pub local: Option<String>,
    /// The peer's end, as those events have it: what the socket
    /// connected to, or the address an accepted peer came from. `None`
    /// for a listener. An `ipc` peer has no name: `ipc://`.
    pub remote: Option<String>,
    pub kind: EventKind,
}

/// What happened. `inproc` connections, which have no listeners, streams
/// or handshakes, report nothing.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum EventKind {
    /// A listener is bound and accepting.
    Listening,
    /// Binding failed.
    BindFailed(io::ErrorKind),
    /// A listener accepted a connection; its handshake follows.
    Accepted,
    /// A listener failed to accept a connection.
    AcceptFailed(io::ErrorKind),
    /// A listener closed and what it left could not be removed: the
    /// file of an `ipc://*` bind, or the directory made for it, as
    /// libzmq's `ZMQ_EVENT_CLOSE_FAILED`. It comes in place of `Closed`.
    CloseFailed(io::ErrorKind),
    /// A listener closed, or a connection attempt failed and its socket
    /// closed, as libzmq's `ZMQ_EVENT_CLOSED` reports both.
    Closed,
    /// A connection attempt is under way: `Connected` follows, or
    /// `Closed` if it fails. Every `tcp` attempt reports it, as in
    /// libzmq, whose connect never completes at once; an `ipc` one does
    /// not.
    ConnectDelayed,
    /// A connection the socket made is up; its handshake follows.
    Connected,
    /// A connection attempt failed or a connection broke, and the next
    /// attempt follows after `interval`.
    ConnectRetried { interval: Duration },
    /// The security handshake completed: messages flow. Never told of a
    /// ZMTP 1.0 or 2.0 peer, which has none, though its messages flow
    /// too: as libzmq, whose `ZMQ_EVENT_HANDSHAKE_SUCCEEDED` this is.
    HandshakeSucceeded,
    /// The handshake failed. `Disconnected` follows.
    HandshakeFailed(HandshakeFailure),
    /// A connection that was up has ended.
    Disconnected,
    /// How much one connection has queued, as libzmq's draft
    /// `ZMQ_EVENT_PIPES_STATS`: the answer to
    /// [`Peers::ask_pipes_stats`](crate::Peers::ask_pipes_stats), one
    /// for each connection. Each count is as libzmq counts it: from
    /// the last time the reading end passed half the high-water mark,
    /// and without a mark, everything ever sent.
    PipesStats {
        /// Messages queued towards the peer.
        outbound: u64,
        /// Messages queued from the peer.
        inbound: u64,
    },
}

impl EventKind {
    /// The one bit of an [`EventMask`] that asks for this kind of event.
    pub fn mask(&self) -> EventMask {
        match self {
            Self::Connected => EventMask::CONNECTED,
            Self::ConnectDelayed => EventMask::CONNECT_DELAYED,
            Self::ConnectRetried { .. } => EventMask::CONNECT_RETRIED,
            Self::Listening => EventMask::LISTENING,
            Self::BindFailed(_) => EventMask::BIND_FAILED,
            Self::Accepted => EventMask::ACCEPTED,
            Self::AcceptFailed(_) => EventMask::ACCEPT_FAILED,
            Self::Closed => EventMask::CLOSED,
            Self::CloseFailed(_) => EventMask::CLOSE_FAILED,
            Self::Disconnected => EventMask::DISCONNECTED,
            Self::PipesStats { .. } => EventMask::PIPES_STATS,
            Self::HandshakeSucceeded => EventMask::HANDSHAKE_SUCCEEDED,
            Self::HandshakeFailed(HandshakeFailure::NoDetail) => {
                EventMask::HANDSHAKE_FAILED_NO_DETAIL
            }
            Self::HandshakeFailed(HandshakeFailure::Protocol(_)) => {
                EventMask::HANDSHAKE_FAILED_PROTOCOL
            }
            Self::HandshakeFailed(HandshakeFailure::Authentication { .. }) => {
                EventMask::HANDSHAKE_FAILED_AUTH
            }
        }
    }
}

/// Which kinds of event a monitor is told of, as the mask libzmq's
/// `zmq_socket_monitor` takes: kinds are joined with `|`, and each has
/// the bit of its `ZMQ_EVENT_*`. A kind that is not asked for takes no
/// room in the monitor's queue.
///
/// ```
/// use zmq_core::{EventKind, EventMask};
///
/// let mask = EventMask::CONNECTED | EventMask::DISCONNECTED;
/// assert!(mask.contains(EventKind::Disconnected.mask()));
/// assert!(!mask.contains(EventKind::Accepted.mask()));
/// assert!(EventMask::ALL.contains(mask));
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct EventMask(u32);

impl EventMask {
    /// [`EventKind::Connected`].
    pub const CONNECTED: Self = Self(0x0001);
    /// [`EventKind::ConnectDelayed`].
    pub const CONNECT_DELAYED: Self = Self(0x0002);
    /// [`EventKind::ConnectRetried`].
    pub const CONNECT_RETRIED: Self = Self(0x0004);
    /// [`EventKind::Listening`].
    pub const LISTENING: Self = Self(0x0008);
    /// [`EventKind::BindFailed`].
    pub const BIND_FAILED: Self = Self(0x0010);
    /// [`EventKind::Accepted`].
    pub const ACCEPTED: Self = Self(0x0020);
    /// [`EventKind::AcceptFailed`].
    pub const ACCEPT_FAILED: Self = Self(0x0040);
    /// [`EventKind::Closed`].
    pub const CLOSED: Self = Self(0x0080);
    /// [`EventKind::CloseFailed`].
    pub const CLOSE_FAILED: Self = Self(0x0100);
    /// [`EventKind::Disconnected`].
    pub const DISCONNECTED: Self = Self(0x0200);
    /// [`EventKind::HandshakeFailed`] with [`HandshakeFailure::NoDetail`].
    pub const HANDSHAKE_FAILED_NO_DETAIL: Self = Self(0x0800);
    /// [`EventKind::HandshakeSucceeded`].
    pub const HANDSHAKE_SUCCEEDED: Self = Self(0x1000);
    /// [`EventKind::HandshakeFailed`] with [`HandshakeFailure::Protocol`].
    pub const HANDSHAKE_FAILED_PROTOCOL: Self = Self(0x2000);
    /// [`EventKind::HandshakeFailed`] with
    /// [`HandshakeFailure::Authentication`].
    pub const HANDSHAKE_FAILED_AUTH: Self = Self(0x4000);
    /// [`EventKind::PipesStats`], a draft event in libzmq.
    pub const PIPES_STATS: Self = Self(0x1_0000);
    /// Every kind, libzmq's `ZMQ_EVENT_ALL_V2`.
    pub const ALL: Self = Self(0x1_FFFF);

    /// Whether every kind in `other` is asked for.
    #[must_use]
    pub const fn contains(self, other: Self) -> bool {
        self.0 & other.0 == other.0
    }
}

impl BitOr for EventMask {
    type Output = Self;

    fn bitor(self, other: Self) -> Self {
        Self(self.0 | other.0)
    }
}

/// The two ends an event is about, as libzmq's `endpoint_uri_pair_t`.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Ends<'a> {
    local: Option<&'a str>,
    remote: Option<&'a str>,
    /// Whether the local end names the event, and not the remote one.
    bound: bool,
}

impl<'a> Ends<'a> {
    /// A listener bound at `endpoint`.
    pub(crate) fn bound(endpoint: &'a str) -> Self {
        Self {
            local: Some(endpoint),
            remote: None,
            bound: true,
        }
    }

    /// A connection to `endpoint` that is not made yet, or no longer.
    pub(crate) fn connecting(endpoint: &'a str) -> Self {
        Self {
            local: None,
            remote: Some(endpoint),
            bound: false,
        }
    }

    /// A connection made to `endpoint` from the address `local`.
    pub(crate) fn connected(local: &'a str, endpoint: &'a str) -> Self {
        Self {
            local: Some(local),
            remote: Some(endpoint),
            bound: false,
        }
    }

    /// A connection accepted at the address `local` from `remote`.
    pub(crate) fn accepted(local: &'a str, remote: &'a str) -> Self {
        Self {
            local: Some(local),
            remote: Some(remote),
            bound: true,
        }
    }
}

/// Why a handshake failed.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum HandshakeFailure {
    /// Authentication refused the peer, with ZAP status 300 (try later),
    /// 400 (denied) or 500 (internal error). A client learns the status
    /// from the server's ERROR.
    Authentication { status: u16 },
    /// The peer broke the protocol, or the mechanism's rules.
    Protocol(ProtocolError),
    /// The connection broke, or the handshake took too long. Also told
    /// when a ZMTP 1.0 or 2.0 peer's connection ends, however long it
    /// lasted: it never had a handshake to complete.
    NoDetail,
}

/// The protocol error that ended a handshake, or that a CURVE peer made
/// after one. It displays what the peer got wrong; [`code`](Self::code)
/// is libzmq's name for it, and [`kind`](Self::kind) the part of the
/// protocol.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProtocolError {
    detail: ProtocolDetail,
    code: ProtocolCode,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ProtocolDetail {
    Greeting(GreetingError),
    Handshake(HandshakeError),
    Curve(CurveError),
    Zap(InvalidZapReply),
}

/// Which part of the protocol a [`ProtocolError`] is about.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum ProtocolErrorKind {
    /// The greeting: its signature, version or mechanism.
    Greeting,
    /// The mechanism's handshake commands.
    Handshake,
    /// A CURVE message after the handshake.
    Curve,
    /// The ZAP handler's reply to the server that asked it about a peer.
    Zap,
}

impl ProtocolError {
    pub(crate) fn new(detail: ProtocolDetail, code: ProtocolCode) -> Self {
        Self { detail, code }
    }

    /// What libzmq calls it: the value of its
    /// `ZMQ_EVENT_HANDSHAKE_FAILED_PROTOCOL`.
    pub fn code(&self) -> ProtocolCode {
        self.code
    }

    pub fn kind(&self) -> ProtocolErrorKind {
        match self.detail {
            ProtocolDetail::Greeting(_) => ProtocolErrorKind::Greeting,
            ProtocolDetail::Handshake(_) => ProtocolErrorKind::Handshake,
            ProtocolDetail::Curve(_) => ProtocolErrorKind::Curve,
            ProtocolDetail::Zap(_) => ProtocolErrorKind::Zap,
        }
    }

    fn detail(&self) -> &(dyn std::error::Error + 'static) {
        match &self.detail {
            ProtocolDetail::Greeting(err) => err,
            ProtocolDetail::Handshake(err) => err,
            ProtocolDetail::Curve(err) => err,
            ProtocolDetail::Zap(err) => err,
        }
    }
}

/// libzmq's `ZMQ_PROTOCOL_ERROR_*`: what a peer, or the ZAP handler, got
/// wrong, as far as libzmq tells one mistake from another.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum ProtocolCode {
    /// A command that was not the one due: `ZMTP_UNEXPECTED_COMMAND`.
    UnexpectedCommand,
    /// A CURVE message whose nonce did not increase:
    /// `ZMTP_INVALID_SEQUENCE`.
    InvalidSequence,
    /// A CURVE vouch that does not hold the keys it should:
    /// `ZMTP_KEY_EXCHANGE`.
    KeyExchange,
    /// A frame too short for the command name it begins with:
    /// `ZMTP_MALFORMED_COMMAND_UNSPECIFIED`.
    MalformedCommand,
    /// `ZMTP_MALFORMED_COMMAND_MESSAGE`.
    MalformedMessage,
    /// `ZMTP_MALFORMED_COMMAND_HELLO`.
    MalformedHello,
    /// `ZMTP_MALFORMED_COMMAND_INITIATE`.
    MalformedInitiate,
    /// `ZMTP_MALFORMED_COMMAND_ERROR`.
    MalformedError,
    /// `ZMTP_MALFORMED_COMMAND_READY`.
    MalformedReady,
    /// `ZMTP_MALFORMED_COMMAND_WELCOME`.
    MalformedWelcome,
    /// Metadata a client cannot take from its server:
    /// `ZMTP_INVALID_METADATA`.
    InvalidMetadata,
    /// A CURVE box that did not open: `ZMTP_CRYPTOGRAPHIC`.
    Cryptographic,
    /// A greeting that names another mechanism:
    /// `ZMTP_MECHANISM_MISMATCH`.
    MechanismMismatch,
    /// `ZAP_UNSPECIFIED`.
    ZapUnspecified,
    /// `ZAP_MALFORMED_REPLY`.
    ZapMalformedReply,
    /// `ZAP_BAD_REQUEST_ID`.
    ZapBadRequestId,
    /// `ZAP_BAD_VERSION`.
    ZapBadVersion,
    /// `ZAP_INVALID_STATUS_CODE`.
    ZapInvalidStatusCode,
    /// `ZAP_INVALID_METADATA`.
    ZapInvalidMetadata,
}

impl ProtocolCode {
    /// libzmq's number for it, as in `zmq.h`.
    pub fn number(self) -> u32 {
        match self {
            Self::UnexpectedCommand => 0x1000_0001,
            Self::InvalidSequence => 0x1000_0002,
            Self::KeyExchange => 0x1000_0003,
            Self::MalformedCommand => 0x1000_0011,
            Self::MalformedMessage => 0x1000_0012,
            Self::MalformedHello => 0x1000_0013,
            Self::MalformedInitiate => 0x1000_0014,
            Self::MalformedError => 0x1000_0015,
            Self::MalformedReady => 0x1000_0016,
            Self::MalformedWelcome => 0x1000_0017,
            Self::InvalidMetadata => 0x1000_0018,
            Self::Cryptographic => 0x1100_0001,
            Self::MechanismMismatch => 0x1100_0002,
            Self::ZapUnspecified => 0x2000_0000,
            Self::ZapMalformedReply => 0x2000_0001,
            Self::ZapBadRequestId => 0x2000_0002,
            Self::ZapBadVersion => 0x2000_0003,
            Self::ZapInvalidStatusCode => 0x2000_0004,
            Self::ZapInvalidMetadata => 0x2000_0005,
        }
    }
}

impl fmt::Display for ProtocolError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let part = match self.kind() {
            ProtocolErrorKind::Greeting => "greeting",
            ProtocolErrorKind::Handshake => "handshake",
            ProtocolErrorKind::Curve => "CURVE",
            ProtocolErrorKind::Zap => "ZAP",
        };
        write!(f, "{part}: {}", self.detail())
    }
}

impl std::error::Error for ProtocolError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(self.detail())
    }
}

/// Where a socket's events go: shared by the socket, its listeners and its
/// sessions. Cloning shares it.
#[derive(Clone, Default)]
pub struct MonitorSink {
    monitors: Arc<Mutex<Vec<Asked>>>,
}

/// The writing end of a [`Monitor`], and the kinds it asked for.
struct Asked {
    mask: EventMask,
    events: Writer<Event>,
}

/// Receives a socket's events from the moment it is made. Each monitor
/// hears every event of the kinds it asked for; one that falls 1000
/// events behind misses new ones until it catches up, as libzmq's does.
///
/// It receives as a socket does: `None` when nothing is waiting or the
/// timeout ran out, and an error, [`MonitorStopped`], when nothing ever
/// will be.
#[derive(Debug)]
pub struct Monitor {
    events: Reader<Event>,
}

impl MonitorSink {
    /// A new monitor of everything reported here from now on.
    pub fn monitor(&self) -> Monitor {
        self.monitor_of(EventMask::ALL)
    }

    /// A new monitor of the kinds of event in `mask` reported here from
    /// now on.
    pub fn monitor_of(&self, mask: EventMask) -> Monitor {
        let (writer, events) = pipe(Hwm::Messages(MONITOR_HWM));
        self.lock().push(Asked {
            mask,
            events: writer,
        });
        Monitor { events }
    }

    /// Whether any monitor still listening asked for a kind in `mask`.
    pub(crate) fn asks(&self, mask: EventMask) -> bool {
        self.lock()
            .iter()
            .any(|monitor| !monitor.events.is_closed() && monitor.mask.0 & mask.0 != 0)
    }

    /// Reports an event to every monitor that asked for its kind,
    /// forgetting monitors that are gone. Costs a lock and nothing more
    /// while nobody monitors.
    pub(crate) fn emit(&self, ends: Ends<'_>, kind: EventKind) {
        let mut monitors = self.lock();
        if monitors.is_empty() {
            return;
        }
        monitors.retain(|monitor| !monitor.events.is_closed());
        let asked = kind.mask();
        let endpoint = if ends.bound { ends.local } else { ends.remote };
        let event = Event {
            endpoint: endpoint.unwrap_or_default().to_owned(),
            local: ends.local.map(str::to_owned),
            remote: ends.remote.map(str::to_owned),
            kind,
        };
        for monitor in monitors.iter_mut() {
            if monitor.mask.contains(asked) {
                let _ = monitor.events.try_send(event.clone());
            }
        }
    }

    /// Ignores poisoning: a panic mid-`retain` or mid-send can at worst
    /// leave a closed monitor in the list, which the next `emit` drops.
    fn lock(&self) -> MutexGuard<'_, Vec<Asked>> {
        self.monitors.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// Why a socket could not be asked for its pipes' statistics.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum PipesStatsError {
    /// No monitor of the socket asks for [`EventMask::PIPES_STATS`]
    /// (libzmq's `EINVAL`).
    NotMonitored,
    /// The socket has no connections (libzmq's `EAGAIN`).
    NoPipes,
}

impl fmt::Display for PipesStatsError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::NotMonitored => "no monitor asks for pipes statistics",
            Self::NoPipes => "the socket has no connections",
        })
    }
}

impl std::error::Error for PipesStatsError {}

/// The monitored socket and all its connections are gone and every event
/// is read, so a [`Monitor`] has nothing more to say, as libzmq's
/// `ZMQ_EVENT_MONITOR_STOPPED`. Drop the monitor.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MonitorStopped;

impl fmt::Display for MonitorStopped {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("the monitored socket is gone")
    }
}

impl std::error::Error for MonitorStopped {}

impl Monitor {
    /// The next event, if one is waiting.
    pub fn try_recv(&mut self) -> Result<Option<Event>, MonitorStopped> {
        match self.events.try_recv() {
            Ok(event) => Ok(Some(event)),
            Err(TryRecvError::Empty) => Ok(None),
            Err(TryRecvError::Closed) => Err(MonitorStopped),
        }
    }

    /// The next event, waking `cx` for it if none is waiting.
    pub fn poll_recv(&mut self, cx: &mut Context<'_>) -> Poll<Result<Event, MonitorStopped>> {
        self.events
            .poll_recv(cx)
            .map(|event| event.ok_or(MonitorStopped))
    }

    /// The next event, blocking the thread, as a socket's `recv` does.
    pub fn recv(&mut self) -> Result<Event, MonitorStopped> {
        self.events.recv_blocking().ok_or(MonitorStopped)
    }

    /// The next event, waiting for one without blocking the thread, as a
    /// socket's `recv_async` does.
    pub async fn recv_async(&mut self) -> Result<Event, MonitorStopped> {
        self.events.recv().await.ok_or(MonitorStopped)
    }

    /// The next event, blocking the thread for at most `timeout`: `None` if
    /// it ran out.
    pub fn recv_timeout(&mut self, timeout: Duration) -> Result<Option<Event>, MonitorStopped> {
        match self.events.recv_timeout(timeout) {
            Ok(event) => Ok(Some(event)),
            Err(RecvTimeoutError::Timeout) => Ok(None),
            Err(RecvTimeoutError::Closed) => Err(MonitorStopped),
        }
    }
}

impl fmt::Debug for MonitorSink {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MonitorSink")
            .field("monitors", &self.lock().len())
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn try_recv_tells_an_empty_monitor_from_a_stopped_one() {
        let sink = MonitorSink::default();
        let mut monitor = sink.monitor();
        assert_eq!(monitor.try_recv(), Ok(None));
        sink.emit(Ends::bound("tcp://127.0.0.1:1"), EventKind::Closed);
        drop(sink);
        assert!(matches!(monitor.try_recv(), Ok(Some(_))));
        assert_eq!(monitor.try_recv(), Err(MonitorStopped));
    }

    #[test]
    fn recv_timeout_tells_a_quiet_monitor_from_a_stopped_one() {
        let sink = MonitorSink::default();
        let mut monitor = sink.monitor();
        assert_eq!(monitor.recv_timeout(Duration::ZERO), Ok(None));
        drop(sink);
        assert_eq!(monitor.recv_timeout(Duration::ZERO), Err(MonitorStopped));
    }

    #[test]
    fn each_way_of_waiting_gets_the_next_event_then_fails_once_stopped() {
        let sink = MonitorSink::default();
        let mut monitor = sink.monitor();
        for _ in 0..3 {
            sink.emit(Ends::bound("tcp://127.0.0.1:1"), EventKind::Closed);
        }
        drop(sink);
        let (_, waker) = crate::test_support::waker();
        let mut cx = Context::from_waker(&waker);
        assert!(matches!(monitor.poll_recv(&mut cx), Poll::Ready(Ok(_))));
        assert!(monitor.recv().is_ok());
        {
            let next = std::pin::pin!(monitor.recv_async());
            assert!(matches!(next.poll(&mut cx), Poll::Ready(Ok(_))));
        }
        assert_eq!(monitor.poll_recv(&mut cx), Poll::Ready(Err(MonitorStopped)));
        assert_eq!(monitor.recv(), Err(MonitorStopped));
        {
            let next = std::pin::pin!(monitor.recv_async());
            assert_eq!(next.poll(&mut cx), Poll::Ready(Err(MonitorStopped)));
        }
    }

    fn heard(monitor: &mut Monitor) -> Vec<Event> {
        std::iter::from_fn(|| monitor.try_recv().unwrap()).collect()
    }

    #[test]
    fn a_sink_knows_whether_a_monitor_still_listening_asks_for_a_kind() {
        let sink = MonitorSink::default();
        assert!(!sink.asks(EventMask::PIPES_STATS));
        let _closes = sink.monitor_of(EventMask::CLOSED);
        assert!(!sink.asks(EventMask::PIPES_STATS));
        let stats = sink.monitor_of(EventMask::PIPES_STATS | EventMask::CLOSED);
        assert!(sink.asks(EventMask::PIPES_STATS));
        drop(stats);
        assert!(!sink.asks(EventMask::PIPES_STATS), "its monitor is gone");
        let _all = sink.monitor();
        assert!(sink.asks(EventMask::PIPES_STATS), "every kind includes it");
    }

    #[test]
    fn a_monitor_is_told_only_of_the_kinds_in_its_mask() {
        let sink = MonitorSink::default();
        let mut all = sink.monitor();
        let mut some = sink.monitor_of(EventMask::CLOSED | EventMask::LISTENING);
        let mut none = sink.monitor_of(EventMask::CONNECT_DELAYED);
        let kinds = [EventKind::Listening, EventKind::Accepted, EventKind::Closed];
        for kind in &kinds {
            sink.emit(Ends::bound("tcp://127.0.0.1:1"), kind.clone());
        }
        let kinds_of = |monitor: &mut Monitor| -> Vec<EventKind> {
            heard(monitor).into_iter().map(|event| event.kind).collect()
        };
        assert_eq!(kinds_of(&mut all), kinds);
        assert_eq!(
            kinds_of(&mut some),
            [EventKind::Listening, EventKind::Closed]
        );
        assert_eq!(kinds_of(&mut none), []);
    }

    #[test]
    fn each_kind_has_the_bit_of_libzmq_s_event() {
        let not_found = io::ErrorKind::NotFound;
        let protocol = ProtocolError::new(
            ProtocolDetail::Curve(CurveError::Cryptographic),
            ProtocolCode::Cryptographic,
        );
        let bits = [
            (EventKind::Connected, 0x0001),
            (EventKind::ConnectDelayed, 0x0002),
            (
                EventKind::ConnectRetried {
                    interval: Duration::ZERO,
                },
                0x0004,
            ),
            (EventKind::Listening, 0x0008),
            (EventKind::BindFailed(not_found), 0x0010),
            (EventKind::Accepted, 0x0020),
            (EventKind::AcceptFailed(not_found), 0x0040),
            (EventKind::Closed, 0x0080),
            (EventKind::CloseFailed(not_found), 0x0100),
            (EventKind::Disconnected, 0x0200),
            (
                EventKind::HandshakeFailed(HandshakeFailure::NoDetail),
                0x0800,
            ),
            (EventKind::HandshakeSucceeded, 0x1000),
            (
                EventKind::HandshakeFailed(HandshakeFailure::Protocol(protocol)),
                0x2000,
            ),
            (
                EventKind::HandshakeFailed(HandshakeFailure::Authentication { status: 400 }),
                0x4000,
            ),
        ];
        for (kind, bit) in bits {
            assert_eq!(kind.mask(), EventMask(bit), "{kind:?}");
            assert!(EventMask::ALL.contains(kind.mask()), "{kind:?}");
        }
    }

    #[test]
    fn a_mask_holds_what_it_was_joined_from_and_no_more() {
        let mask = EventMask::CONNECTED | EventMask::CLOSED;
        assert!(mask.contains(EventMask::CONNECTED));
        assert!(mask.contains(EventMask::CLOSED));
        assert!(mask.contains(mask));
        assert!(!mask.contains(EventMask::ACCEPTED));
        assert!(!mask.contains(EventMask::CONNECTED | EventMask::ACCEPTED));
        assert!(!EventMask::CONNECTED.contains(mask));
    }

    /// As libzmq's version 1 event names one of its version 2 event's two.
    #[test]
    fn an_event_is_named_by_its_listener_s_end_or_by_what_it_connected_to() {
        let sink = MonitorSink::default();
        let mut monitor = sink.monitor();
        sink.emit(Ends::bound("tcp://0.0.0.0:1"), EventKind::Listening);
        sink.emit(
            Ends::accepted("tcp://127.0.0.1:1", "tcp://127.0.0.1:2"),
            EventKind::Accepted,
        );
        sink.emit(
            Ends::connecting("tcp://localhost:1"),
            EventKind::ConnectDelayed,
        );
        sink.emit(
            Ends::connected("tcp://127.0.0.1:2", "tcp://localhost:1"),
            EventKind::Connected,
        );
        let named: Vec<_> = heard(&mut monitor)
            .into_iter()
            .map(|event| (event.endpoint, event.local, event.remote))
            .collect();
        let end = |end: &str| Some(end.to_owned());
        assert_eq!(
            named,
            [
                ("tcp://0.0.0.0:1".to_owned(), end("tcp://0.0.0.0:1"), None),
                (
                    "tcp://127.0.0.1:1".to_owned(),
                    end("tcp://127.0.0.1:1"),
                    end("tcp://127.0.0.1:2")
                ),
                (
                    "tcp://localhost:1".to_owned(),
                    None,
                    end("tcp://localhost:1")
                ),
                (
                    "tcp://localhost:1".to_owned(),
                    end("tcp://127.0.0.1:2"),
                    end("tcp://localhost:1")
                ),
            ]
        );
    }
}
