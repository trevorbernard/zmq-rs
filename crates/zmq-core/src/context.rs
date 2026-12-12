//! The context: the I/O threads every connection runs on.

use std::collections::HashMap;
use std::fmt;
use std::io;
use std::net::SocketAddr;
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};

use std::sync::mpsc;
use std::task::{Context as TaskContext, Poll, Waker};
use std::time::{Duration, Instant};

use atomic_waker::AtomicWaker;
use zmq_pipe::{Hwm, Reader, TryRecvError, Writer, pipe, pipe_conflated};
use zmtp::{
    Established, Frame, Identity, InvalidName, Message, MessageMetadata, Metadata, PropertyName,
    SocketType, Ttl, Version, ZapDomain,
};

#[cfg(unix)]
use std::path::{Path, PathBuf};

use crate::accept_queue::{Accepted, Accepting, accept_queue};
use crate::io_thread::{
    ConnectPipes, ConnectRequest, IoCommand, IoThread, ListenRequest, SessionPipes, ThreadOptions,
};
use crate::monitor::Ends;
#[cfg(unix)]
use crate::transport::set_backlog;
use crate::transport::{Address, IpcCleanup, StreamListener, TcpTuning, listen_tcp};
use crate::{EventKind, MonitorSink, Reconnect, ReconnectStop, Security, SocksProxy};

/// libzmq's default ZMQ_HANDSHAKE_IVL.
const DEFAULT_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(30);

/// libzmq's default ZMQ_SNDHWM and ZMQ_RCVHWM.
const DEFAULT_HWM: NonZeroUsize = NonZeroUsize::new(1000).unwrap();

/// Owns the I/O threads. Cloning shares them; they stop when the last clone
/// is dropped, once every connection on them has delivered what it queued
/// or its linger has run out.
#[derive(Debug, Clone)]
pub struct Context {
    inner: Arc<Inner>,
}

#[derive(Debug)]
struct Inner {
    /// Dropping these stops and joins the threads.
    io_threads: Vec<IoThread>,
    /// Round-robin choice of I/O thread for new connections.
    next: AtomicUsize,
    /// The `inproc` names bound in this context, and connections waiting
    /// for a name to be bound.
    inproc: Arc<Mutex<InprocRegistry>>,
    termination: Termination,
    /// Whether a socket made from now on resolves to IPv6 unless told
    /// otherwise (`zmq_ctx_set` of `ZMQ_IPV6`).
    ipv6: AtomicBool,
    /// The most sockets that may be open at once (`ZMQ_MAX_SOCKETS`),
    /// for a context that has made none yet.
    max_sockets: AtomicUsize,
    sockets: Mutex<Sockets>,
    /// Whether a socket made from now on lingers unless told otherwise
    /// (`ZMQ_BLOCKY`).
    blocky: AtomicBool,
}

/// libzmq's `ZMQ_MAX_SOCKETS_DFLT`.
const DEFAULT_MAX_SOCKETS: usize = 1023;

/// How many sockets are open, of how many there may be.
#[derive(Debug, Default)]
struct Sockets {
    open: usize,
    /// Set when the first socket is made, as libzmq makes room for its
    /// sockets then: a limit set afterwards changes nothing.
    limit: Option<usize>,
}

/// A socket's place among those its context may have open at once, given
/// up when dropped.
#[derive(Debug)]
pub struct SocketSlot {
    context: Context,
}

impl Drop for SocketSlot {
    fn drop(&mut self) {
        self.context.sockets().open -= 1;
    }
}

/// Whether the context was shut down, and the sockets to wake when it is,
/// as libzmq's `ctx_t::_terminating` and its `stop` command to each socket.
#[derive(Debug, Default)]
struct Termination {
    terminated: AtomicBool,
    watchers: Mutex<Watchers>,
}

/// The sockets to wake at shutdown.
#[derive(Debug, Default)]
struct Watchers {
    /// One per live socket, and those of dropped sockets not yet pruned.
    list: Vec<Weak<AtomicWaker>>,
    /// How long `list` gets before the dropped sockets' are pruned from
    /// it: twice what the last pruning left, so that making a socket
    /// costs the same however many are open.
    prune_at: usize,
}

impl Termination {
    /// The shortest list worth pruning.
    const PRUNE_AT_LEAST: usize = 64;

    fn watch(&self) -> Arc<AtomicWaker> {
        let watcher = Arc::new(AtomicWaker::new());
        let mut watchers = self.watchers.lock().unwrap_or_else(PoisonError::into_inner);
        if watchers.list.len() >= watchers.prune_at {
            watchers.list.retain(|watcher| watcher.strong_count() > 0);
            watchers.prune_at = (watchers.list.len() * 2).max(Self::PRUNE_AT_LEAST);
        }
        watchers.list.push(Arc::downgrade(&watcher));
        watcher
    }

    fn terminate(&self) {
        // Set before waking: a socket registers its waker, then looks again.
        self.terminated.store(true, Ordering::SeqCst);
        // Woken outside the lock: a waker may run anything, such as code
        // that makes a socket.
        let watchers: Vec<_> = self
            .watchers
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .list
            .iter()
            .filter_map(Weak::upgrade)
            .collect();
        for watcher in watchers {
            watcher.wake();
        }
    }
}

#[derive(Debug, Default)]
struct InprocRegistry {
    bound: HashMap<String, InprocBinding>,
    pending: HashMap<String, Vec<PendingConnect>>,
}

impl InprocRegistry {
    /// Forgets names whose listener was dropped, and connections given up
    /// on while waiting for a bind once nothing they sent is left (libzmq
    /// delivers what a connection queued before its socket was closed), so
    /// names a program has stopped using do not pile up.
    fn prune(&mut self) {
        self.bound
            .retain(|_, binding| !binding.connections.is_closed());
        self.pending.retain(|_, waiting| {
            waiting.retain(|pending| !pending.server.rx.is_drained());
            !waiting.is_empty()
        });
    }
}

/// A bound `inproc` name. Free again once its listener is dropped.
#[derive(Debug)]
struct InprocBinding {
    end: InprocEnd,
    connections: Accepting,
}

/// A connection made before its name was bound. Its pipes already carry
/// the connector's messages; binding hands `server` to the listener.
#[derive(Debug)]
struct PendingConnect {
    end: InprocEnd,
    server: Connection,
    client: PeerSlot,
}

/// What one end of an `inproc` connection tells the other: what a
/// handshake would, and how much it buffers. Not its whole config, which
/// holds the socket's monitors and would keep them alive
/// as long as the name.
#[derive(Debug)]
struct InprocEnd {
    socket_type: SocketType,
    identity: Identity,
    send_hwm: Hwm,
    recv_hwm: Hwm,
    conflate_inbound: bool,
    conflate_outbound: bool,
    hello_message: Frame,
    disconnect_message: Frame,
}

impl From<&ConnectionConfig> for InprocEnd {
    fn from(config: &ConnectionConfig) -> Self {
        Self {
            socket_type: config.socket_type,
            identity: config.identity.clone(),
            send_hwm: config.send_hwm,
            recv_hwm: config.recv_hwm,
            conflate_inbound: config.conflate_inbound,
            conflate_outbound: config.conflate_outbound,
            hello_message: config.hello_message.clone(),
            disconnect_message: config.disconnect_message.clone(),
        }
    }
}

/// How a connection presents itself and buffers messages.
#[derive(Debug, Clone)]
pub struct ConnectionConfig {
    /// Our socket type, announced in the handshake.
    pub socket_type: SocketType,
    /// Our identity, announced to ROUTER peers.
    pub identity: Identity,
    /// Messages queued towards the peer before senders must wait.
    pub send_hwm: Hwm,
    /// Messages queued from the peer before we stop reading from it.
    pub recv_hwm: Hwm,
    /// Keep only the latest message from the peer, ignoring `recv_hwm`
    /// (`ZMQ_CONFLATE`).
    pub conflate_inbound: bool,
    /// Keep only the latest message towards the peer, ignoring `send_hwm`
    /// (`ZMQ_CONFLATE`).
    pub conflate_outbound: bool,
    /// The largest frame accepted from the peer, as libzmq's
    /// `ZMQ_MAXMSGSIZE`.
    pub max_message_size: Option<u64>,
    /// The largest message accepted from the peer, counting all its frames.
    /// libzmq has no such limit.
    pub max_multipart_size: Option<u64>,
    /// Whether messages from the peer carry the connection's properties.
    pub message_properties: MessageProperties,
    /// How a connecting session retries. Accepted connections never do.
    pub reconnect: Reconnect,
    /// Whether a TCP or IPC connection reaches the socket only once its
    /// handshake completes, and leaves it whenever it breaks, discarding
    /// what was queued on it (`ZMQ_IMMEDIATE`). Otherwise its pipes exist,
    /// and queue, from the start and across reconnections.
    pub immediate: bool,
    /// How long queued messages keep being delivered after the connection's
    /// sender is dropped. Shared by every connection made with a clone of
    /// this config, so that changing it reaches them all.
    pub linger: SharedLinger,
    /// The security mechanism, NULL by default.
    pub security: Security,
    /// The ZAP domain a server authenticates in (`ZMQ_ZAP_DOMAIN`), none
    /// by default. A NULL socket asks the ZAP handler only with one.
    pub zap_domain: ZapDomain,
    /// Whether a peer is refused when the domain calls for the ZAP handler
    /// and none is bound (`ZMQ_ZAP_ENFORCE_DOMAIN`), off by default.
    pub zap_enforce_domain: bool,
    /// Where connections find the ZAP handler: the context sets it when
    /// it binds or connects with this config.
    pub zap_handler: ZapHandler,
    /// ZMTP 3.1 heartbeats, off by default.
    pub heartbeat: Option<Heartbeat>,
    /// TCP keepalive probes, off by default.
    pub tcp_keepalive: Option<TcpKeepalive>,
    /// What TCP sockets are given before they connect or listen, nothing
    /// by default.
    pub tcp: TcpTuning,
    /// How many connections a listener holds for the socket to accept
    /// (`ZMQ_BACKLOG`): 100 by default, as libzmq's.
    pub backlog: u32,
    /// The SOCKS5 proxy TCP connections are made through
    /// (`ZMQ_SOCKS_PROXY`), none by default.
    pub socks_proxy: Option<SocksProxy>,
    /// Which I/O threads may serve what is bound or connected
    /// (`ZMQ_AFFINITY`): bit 0 is the first thread. Zero, the default,
    /// is any of them.
    pub affinity: u64,
    /// How long a TCP connect may take before the attempt is given up
    /// and retried (`ZMQ_CONNECT_TIMEOUT`). `None` or zero, the default,
    /// leaves it to the system.
    pub connect_timeout: Option<Duration>,
    /// How long the greeting and security handshake may take before the
    /// connection is dropped (`ZMQ_HANDSHAKE_IVL`, default 30 s). `None` or
    /// zero means no limit, as libzmq's 0 does.
    pub handshake_timeout: Option<Duration>,
    /// When a connecting session gives up instead of retrying
    /// (`ZMQ_RECONNECT_STOP`), never by default.
    pub reconnect_stop: ReconnectStop,
    /// The application's properties, announced to each peer in the
    /// handshake after ours (`ZMQ_METADATA`). Added with
    /// [`add_metadata`](Self::add_metadata).
    pub metadata: Metadata,
    /// What each peer is sent first on every connection, reconnections
    /// included (`ZMQ_HELLO_MSG`). Empty for nothing.
    pub hello_message: Frame,
    /// What the socket receives from a peer it accepted once that peer's
    /// connection ends (`ZMQ_DISCONNECT_MSG`). Empty for nothing.
    pub disconnect_message: Frame,
    /// What the socket receives from a peer it connected to each time that
    /// connection breaks (`ZMQ_HICCUP_MSG`). Empty for nothing.
    pub hiccup_message: Frame,
    /// Whether a ROUTER is told of peers connecting and disconnecting
    /// (`ZMQ_ROUTER_NOTIFY`), off by default.
    pub router_notify: RouterNotify,
    /// Where listeners and connections report [`Event`]s. Shared by every
    /// connection made with a clone of this config.
    ///
    /// [`Event`]: crate::Event
    pub monitor: MonitorSink,
}

/// Which changes to a TCP or IPC connection a ROUTER is told of, by an
/// empty message from that peer: libzmq's `ZMQ_ROUTER_NOTIFY`, with
/// `ZMQ_NOTIFY_CONNECT` and `ZMQ_NOTIFY_DISCONNECT`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RouterNotify {
    pub(crate) connect: bool,
    pub(crate) disconnect: bool,
}

impl RouterNotify {
    /// Whether the ROUTER is told that the handshake with a peer has
    /// completed.
    #[must_use]
    pub fn connect(mut self, notify: bool) -> Self {
        self.connect = notify;
        self
    }

    /// Whether the ROUTER is told that a connection has ended, having
    /// completed its handshake.
    #[must_use]
    pub fn disconnect(mut self, notify: bool) -> Self {
        self.disconnect = notify;
        self
    }
}

/// TCP keepalive probes on each TCP connection, which find a peer that
/// vanished without closing, as behind a NAT or load balancer that dropped
/// the connection: libzmq's `ZMQ_TCP_KEEPALIVE`, `ZMQ_TCP_KEEPALIVE_IDLE`,
/// `ZMQ_TCP_KEEPALIVE_INTVL` and `ZMQ_TCP_KEEPALIVE_CNT`. A field left
/// `None` keeps the system's default for it. The interval and count are
/// set on Linux, Android, macOS, iOS, FreeBSD and Windows only.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct TcpKeepalive {
    /// How long a connection is idle before the first probe.
    pub idle: Option<Duration>,
    /// How long between unanswered probes.
    pub interval: Option<Duration>,
    /// How many unanswered probes close the connection.
    pub count: Option<u32>,
}

/// ZMTP 3.1 heartbeats: libzmq's `ZMQ_HEARTBEAT_IVL`, `ZMQ_HEARTBEAT_TIMEOUT`
/// and `ZMQ_HEARTBEAT_TTL`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Heartbeat {
    /// How often to send a PING once the handshake is done. Zero sends
    /// none, as libzmq's 0.
    pub interval: Duration,
    /// How long to wait for any traffic after a PING before giving up on the
    /// connection. Zero never gives up, as libzmq's 0.
    pub timeout: Duration,
    /// How long the peer should wait for traffic from us before giving up,
    /// announced in each PING, in tenths of a second: `Ttl::try_from` a
    /// `Duration` takes its whole ones and refuses more than a PING can
    /// carry, as libzmq does. Zero announces none.
    pub ttl: Ttl,
}

impl Heartbeat {
    /// A PING every `interval`, timing out after the same interval and
    /// announcing no TTL, like libzmq's defaults.
    pub fn every(interval: Duration) -> Self {
        Self {
            interval,
            timeout: interval,
            ttl: Ttl::ZERO,
        }
    }
}

/// Whether received messages carry the properties of the connection they
/// arrived on, read with `Message::property` as libzmq's `zmq_msg_gets`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum MessageProperties {
    /// Every message over tcp or ipc carries its connection's properties.
    /// The default, as libzmq always attaches them.
    #[default]
    Attach,
    /// Messages carry none, which libzmq has no way to ask for. Saves
    /// sharing them with every message, a cost felt only by small messages.
    Off,
}

/// How long a closed connection keeps delivering the messages queued on it,
/// like libzmq's `ZMQ_LINGER`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Linger {
    /// Until every message is sent, or the context is dropped. libzmq's
    /// default (-1).
    #[default]
    Forever,
    /// At most this long. `Duration::ZERO` discards queued messages at once.
    For(Duration),
}

impl Linger {
    /// When a connection that starts lingering at `now` must stop, if ever.
    /// A linger too long for an `Instant` to reach lasts forever.
    pub(crate) fn deadline(self, now: Instant) -> Option<Instant> {
        match self {
            Self::Forever => None,
            Self::For(linger) => now.checked_add(linger),
        }
    }
}

/// A socket's [`Linger`], read when a connection's sender is dropped rather
/// than when the connection is made, as libzmq reads `ZMQ_LINGER` when the
/// socket closes. Clones share the one value.
#[derive(Debug, Clone, Default)]
pub struct SharedLinger(Arc<Mutex<Linger>>);

impl SharedLinger {
    /// A linger to share, starting as `linger`.
    pub fn new(linger: Linger) -> Self {
        Self(Arc::new(Mutex::new(linger)))
    }

    /// The linger now.
    pub fn get(&self) -> Linger {
        *self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Changes the linger for every holder of a clone.
    pub fn set(&self, linger: Linger) {
        *self.0.lock().unwrap_or_else(PoisonError::into_inner) = linger;
    }
}

/// [`Context::shutdown`] gave up on connections that were still delivering,
/// or still disconnected, when its timeout ran out.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct ShutdownTimedOut {
    /// How many connections were cut off.
    pub abandoned: usize,
}

/// One connection's message pipes, as seen from the socket.
///
/// Messages sent on `tx` are queued straight away and delivered once the
/// handshake completes. When the connection ends, both pipes close.
#[derive(Debug)]
pub struct Connection {
    /// Messages to the peer.
    pub tx: Writer<Message>,
    /// Messages from the peer.
    pub rx: Inbound,
    pub(crate) peer: PeerSlot,
}

/// Messages from a peer, each given the metadata of the connection it
/// arrived on as it is read. A session attaches the metadata to a
/// connection's first message only, and this reader to every message after,
/// so its shared count is changed on the reading socket's thread rather
/// than on both threads for every message: that cost a quarter of the
/// throughput at 8 octets.
#[derive(Debug)]
pub struct Inbound {
    reader: Reader<Message>,
    /// The metadata of the connection the latest message came from.
    metadata: Option<MessageMetadata>,
    /// Read last, once the peer is gone and everything it sent has been
    /// read: what an `inproc` binder hears of a connector leaving
    /// (`ZMQ_DISCONNECT_MSG`), as libzmq's pipe writes it when it ends.
    farewell: Option<Message>,
}

impl Inbound {
    pub(crate) fn new(reader: Reader<Message>) -> Self {
        Self {
            reader,
            metadata: None,
            farewell: None,
        }
    }

    /// The next message, if one is waiting.
    #[inline(always)]
    pub fn try_recv(&mut self) -> Result<Message, TryRecvError> {
        let mut message = match self.reader.try_recv() {
            Ok(message) => message,
            Err(TryRecvError::Closed) => return self.farewell.take().ok_or(TryRecvError::Closed),
            Err(TryRecvError::Empty) => return Err(TryRecvError::Empty),
        };
        self.attach(&mut message);
        Ok(message)
    }

    /// The next message, or `None` once the session is gone and every
    /// message it delivered has been read.
    #[inline(always)]
    pub fn poll_recv(&mut self, cx: &mut TaskContext<'_>) -> Poll<Option<Message>> {
        match self.reader.poll_recv(cx) {
            Poll::Ready(Some(mut message)) => {
                self.attach(&mut message);
                Poll::Ready(Some(message))
            }
            Poll::Ready(None) => Poll::Ready(self.farewell.take()),
            Poll::Pending => Poll::Pending,
        }
    }

    /// The next message, blocking the thread until one arrives; `None`
    /// once the session is gone and drained.
    #[inline]
    pub fn recv_blocking(&mut self) -> Option<Message> {
        let Some(mut message) = self.reader.recv_blocking() else {
            return self.farewell.take();
        };
        self.attach(&mut message);
        Some(message)
    }

    /// The next message, blocking the thread for at most `timeout`.
    pub fn recv_timeout(
        &mut self,
        timeout: Duration,
    ) -> Result<Message, zmq_pipe::RecvTimeoutError> {
        let mut message = match self.reader.recv_timeout(timeout) {
            Ok(message) => message,
            Err(zmq_pipe::RecvTimeoutError::Closed) => {
                return self
                    .farewell
                    .take()
                    .ok_or(zmq_pipe::RecvTimeoutError::Closed);
            }
            Err(timeout) => return Err(timeout),
        };
        self.attach(&mut message);
        Ok(message)
    }

    /// Whether the session is gone.
    pub fn is_closed(&self) -> bool {
        self.reader.is_closed()
    }

    /// Whether the session is gone and every message it delivered has been
    /// read.
    pub fn is_drained(&self) -> bool {
        self.reader.is_drained() && self.farewell.is_none()
    }

    pub(crate) fn set_hwm(&mut self, hwm: Hwm) {
        self.reader.set_hwm(hwm);
    }

    #[inline(always)]
    fn attach(&mut self, message: &mut Message) {
        match message.metadata() {
            // A connection's first message: what every one after it
            // carries. An empty one says the connection has none.
            Some(metadata) if metadata.is_empty() => {
                self.metadata = None;
                message.set_metadata(None);
            }
            Some(metadata) => self.metadata = Some(metadata.clone()),
            // Untouched without metadata, as over inproc.
            None => {
                if let Some(metadata) = &self.metadata {
                    message.set_metadata(Some(metadata.clone()));
                }
            }
        }
    }
}

/// What the most recent handshake established, shared by a session and its
/// connection. Written before any message from that handshake is delivered.
#[derive(Debug, Clone, Default)]
pub(crate) struct PeerSlot(Arc<PeerSlotInner>);

#[derive(Debug, Default)]
struct PeerSlotInner {
    /// Raised once `established` is first set, so asking about a peer still
    /// in its handshake, as routing does on every call, takes no lock.
    set: AtomicBool,
    established: Mutex<Option<Established>>,
    /// Raised while `stats` holds a question, so a session finds out
    /// without the lock each time it runs.
    stats_asked: AtomicBool,
    stats: Mutex<StatsAsked>,
}

/// A socket's question about its pipes, and who answers it.
#[derive(Debug, Default)]
struct StatsAsked {
    /// How many messages the socket counts towards the peer, while the
    /// question is open.
    outbound: Option<u64>,
    /// Wakes the session that answers, once one serves these pipes.
    session: Option<Waker>,
}

impl PeerSlot {
    pub(crate) fn set(&self, established: Established) {
        // Poisoning is ignored: storing a value cannot be left half done.
        *self
            .0
            .established
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(established);
        self.0.set.store(true, Ordering::Release);
    }

    /// Names the session that answers for these pipes, and wakes it if
    /// the socket has asked already.
    pub(crate) fn serve(&self, session: Waker) {
        let mut stats = self.stats();
        if stats.outbound.is_some() {
            session.wake_by_ref();
        }
        stats.session = Some(session);
    }

    /// Asks the session to report the pipes to monitors, given the
    /// socket's count of messages towards the peer. A session that
    /// has yet to take the pipes up answers once it has; over `inproc`
    /// there is none, and no answer.
    pub(crate) fn ask_stats(&self, outbound: u64) {
        let mut stats = self.stats();
        stats.outbound = Some(outbound);
        self.0.stats_asked.store(true, Ordering::Release);
        if let Some(session) = &stats.session {
            session.wake_by_ref();
        }
    }

    /// The socket's count, if it has asked since the last answer.
    pub(crate) fn take_stats_asked(&self) -> Option<u64> {
        if !self.0.stats_asked.load(Ordering::Acquire) {
            return None;
        }
        let mut stats = self.stats();
        self.0.stats_asked.store(false, Ordering::Release);
        stats.outbound.take()
    }

    /// Ignores poisoning: each field is replaced whole.
    fn stats(&self) -> MutexGuard<'_, StatsAsked> {
        self.0.stats.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn get(&self) -> Option<Established> {
        if !self.0.set.load(Ordering::Acquire) {
            return None;
        }
        self.0
            .established
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }
}

impl Connection {
    /// What the most recent handshake with the peer established, such as
    /// its identity and socket type. `None` until the first handshake
    /// completes; replaced after each reconnection.
    pub fn peer(&self) -> Option<Established> {
        self.peer.get()
    }
}

/// A listener's accept queue, as a socket keeps it.
#[derive(Debug)]
pub(crate) struct AcceptQueue {
    pub(crate) connections: Accepted,
    /// For a listener an I/O thread serves: disconnects once the thread has
    /// closed it, freeing its address.
    pub(crate) closed: Option<mpsc::Receiver<()>>,
}

/// A bound TCP port. Each peer that connects and completes the handshake
/// arrives as a [`Connection`]; peers that fail the handshake never appear.
/// Dropping the listener closes the port.
#[derive(Debug)]
pub struct Listener {
    local_addr: SocketAddr,
    connections: Accepted,
    closed: mpsc::Receiver<()>,
}

impl Listener {
    /// The bound address, with the actual port when binding to port 0.
    #[must_use]
    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    /// The next connection, if one is waiting.
    pub fn try_accept(&mut self) -> Result<Connection, TryRecvError> {
        self.connections.try_recv()
    }

    /// The next connection, or `None` once the listener has closed.
    pub fn poll_accept(&mut self, cx: &mut TaskContext<'_>) -> Poll<Option<Connection>> {
        self.connections.poll_recv(cx)
    }

    /// The next connection, waiting for one to arrive.
    pub async fn accept(&mut self) -> Option<Connection> {
        self.connections.recv().await
    }

    /// The next connection, blocking the thread until one arrives.
    pub fn accept_blocking(&mut self) -> Option<Connection> {
        self.connections.recv_blocking()
    }

    pub(crate) fn into_queue(self) -> AcceptQueue {
        AcceptQueue {
            connections: self.connections,
            closed: Some(self.closed),
        }
    }
}

/// A bound `ipc://` path: a Unix domain socket. Peers that complete the
/// handshake arrive as [`Connection`]s. Dropping the listener closes the
/// socket and removes its file.
#[cfg(unix)]
#[derive(Debug)]
pub struct IpcListener {
    path: PathBuf,
    connections: Accepted,
    closed: mpsc::Receiver<()>,
}

#[cfg(unix)]
impl IpcListener {
    /// The bound path.
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// The next connection, if one is waiting.
    pub fn try_accept(&mut self) -> Result<Connection, TryRecvError> {
        self.connections.try_recv()
    }

    /// The next connection, or `None` once the listener has closed.
    pub fn poll_accept(&mut self, cx: &mut TaskContext<'_>) -> Poll<Option<Connection>> {
        self.connections.poll_recv(cx)
    }

    /// The next connection, waiting for one to arrive.
    pub async fn accept(&mut self) -> Option<Connection> {
        self.connections.recv().await
    }

    /// The next connection, blocking the thread until one arrives.
    pub fn accept_blocking(&mut self) -> Option<Connection> {
        self.connections.recv_blocking()
    }

    pub(crate) fn into_queue(self) -> AcceptQueue {
        AcceptQueue {
            connections: self.connections,
            closed: Some(self.closed),
        }
    }
}

/// A bound `ipc://@name`: a Unix domain socket in Linux's abstract
/// namespace. Peers that complete the handshake arrive as [`Connection`]s.
/// Dropping the listener frees the name; there is no file.
#[cfg(any(target_os = "linux", target_os = "android"))]
#[derive(Debug)]
pub struct IpcAbstractListener {
    connections: Accepted,
    closed: mpsc::Receiver<()>,
}

#[cfg(any(target_os = "linux", target_os = "android"))]
impl IpcAbstractListener {
    /// The next connection, if one is waiting.
    pub fn try_accept(&mut self) -> Result<Connection, TryRecvError> {
        self.connections.try_recv()
    }

    /// The next connection, or `None` once the listener has closed.
    pub fn poll_accept(&mut self, cx: &mut TaskContext<'_>) -> Poll<Option<Connection>> {
        self.connections.poll_recv(cx)
    }

    /// The next connection, waiting for one to arrive.
    pub async fn accept(&mut self) -> Option<Connection> {
        self.connections.recv().await
    }

    /// The next connection, blocking the thread until one arrives.
    pub fn accept_blocking(&mut self) -> Option<Connection> {
        self.connections.recv_blocking()
    }

    pub(crate) fn into_queue(self) -> AcceptQueue {
        AcceptQueue {
            connections: self.connections,
            closed: Some(self.closed),
        }
    }
}

/// An `inproc` name bound in a context. Peers that connect to it with a
/// compatible socket type arrive as [`Connection`]s. Dropping it frees the
/// name.
#[derive(Debug)]
pub struct InprocListener {
    connections: Accepted,
}

impl InprocListener {
    /// The next connection, if one is waiting.
    pub fn try_accept(&mut self) -> Result<Connection, TryRecvError> {
        self.connections.try_recv()
    }

    /// The next connection, or `None` once the listener has closed.
    pub fn poll_accept(&mut self, cx: &mut TaskContext<'_>) -> Poll<Option<Connection>> {
        self.connections.poll_recv(cx)
    }

    /// The next connection, waiting for one to arrive.
    pub async fn accept(&mut self) -> Option<Connection> {
        self.connections.recv().await
    }

    /// The next connection, blocking the thread until one arrives.
    pub fn accept_blocking(&mut self) -> Option<Connection> {
        self.connections.recv_blocking()
    }

    pub(crate) fn into_queue(self) -> AcceptQueue {
        AcceptQueue {
            connections: self.connections,
            closed: None,
        }
    }
}

/// The `inproc` name of a context's ZAP handler (RFC 27).
const ZAP_ENDPOINT: &str = "zeromq.zap.01";

/// Where a connection finds its context's ZAP handler: the REP or ROUTER
/// socket bound at `inproc://zeromq.zap.01`, which says whether a peer may
/// connect. A connection looks when it has a peer to ask about, so a
/// handler bound after the connection's socket is found, and one since
/// closed is not.
///
/// One that belongs to no context, the default, finds none.
#[derive(Debug, Clone, Default)]
pub struct ZapHandler(Weak<Mutex<InprocRegistry>>);

impl ZapHandler {
    /// A new pipe pair to the handler, as libzmq's
    /// `session_base_t::zap_connect` makes one for each connection: without
    /// limit either way, and without the hello and disconnect messages of
    /// an `inproc` connection. `None` if no handler is bound.
    ///
    /// Only a REP or a ROUTER answers. A SERVER bound there is asked, as
    /// libzmq asks one, and never answers: it drops a message of several
    /// frames, as a ZAP request is, so the request is dropped here. So is
    /// one for a socket of any other type, on which libzmq aborts: taken
    /// for no handler, it would let in every client of a server that
    /// accepts without one.
    pub(crate) fn connect(&self) -> Option<Connection> {
        let registry = self.0.upgrade()?;
        // A panic in an `inproc` bind or connect can leave the registry
        // without connections that were waiting. Whether the handler is
        // bound is read all the same: a name is recorded last.
        let mut registry = registry.lock().unwrap_or_else(PoisonError::into_inner);
        let binding = registry
            .bound
            .get_mut(ZAP_ENDPOINT)
            .filter(|binding| !binding.connections.is_closed())?;
        let (tx, server_rx) = message_pipe(Hwm::Unlimited, false);
        let (server_tx, rx) = message_pipe(Hwm::Unlimited, false);
        let client = Connection {
            tx,
            rx: Inbound::new(rx),
            peer: PeerSlot::default(),
        };
        let server = Connection {
            tx: server_tx,
            rx: Inbound::new(server_rx),
            peer: PeerSlot::default(),
        };
        // A peer without an identity, which a ROUTER names itself, as it
        // does libzmq's session, which sends it an empty one.
        server.peer.set(introduce(&InprocEnd {
            socket_type: SocketType::Dealer,
            identity: Identity::default(),
            send_hwm: Hwm::Unlimited,
            recv_hwm: Hwm::Unlimited,
            conflate_inbound: false,
            conflate_outbound: false,
            hello_message: Frame::new(),
            disconnect_message: Frame::new(),
        }));
        client.peer.set(introduce(&binding.end));
        if !matches!(
            binding.end.socket_type,
            SocketType::Rep | SocketType::Router
        ) {
            return Some(client);
        }
        binding.connections.try_send(server).ok()?;
        Some(client)
    }
}

/// One direction of a connection: only the latest message if `conflate`,
/// otherwise up to `hwm`.
pub(crate) fn message_pipe(hwm: Hwm, conflate: bool) -> (Writer<Message>, Reader<Message>) {
    if conflate {
        pipe_conflated()
    } else {
        pipe(hwm)
    }
}

/// Introduces the two ends of an `inproc` connection to each other, as a
/// handshake would, and returns the server's end. Any two socket types are
/// paired, as in libzmq, which checks them only in the handshake that
/// `inproc` does not have.
///
/// The server's hello goes to the client here, and its disconnect message
/// waits for the client to leave, as libzmq sets both when it connects the
/// two pipes.
fn pair(
    server_end: &InprocEnd,
    client_end: &InprocEnd,
    mut server: Connection,
    client: &PeerSlot,
) -> Connection {
    server.peer.set(introduce(client_end));
    client.set(introduce(server_end));
    if !server_end.hello_message.is_empty() {
        let _ = server
            .tx
            .force_send(Message::new(server_end.hello_message.clone()));
    }
    if !server_end.disconnect_message.is_empty() {
        server.rx.farewell = Some(Message::new(server_end.disconnect_message.clone()));
    }
    server
}

/// What a handshake with the peer at `end` would establish.
fn introduce(end: &InprocEnd) -> Established {
    Established {
        version: Version::V3_1,
        peer_socket_type: Some(end.socket_type),
        peer_identity: if end.socket_type.sends_identity() {
            Frame::copy_from_slice(end.identity.as_bytes())
        } else {
            Frame::new()
        },
        metadata: Metadata::default(),
        authenticated: None,
        implicit_subscription: false,
    }
}

/// Passes a bind's result through, reporting a failure to the monitors.
fn reported<T>(result: io::Result<T>, config: &ConnectionConfig, endpoint: &str) -> io::Result<T> {
    result.inspect_err(|err| {
        config
            .monitor
            .emit(Ends::bound(endpoint), EventKind::BindFailed(err.kind()));
    })
}

impl ConnectionConfig {
    /// libzmq's defaults: empty identity, HWM 1000 each way, no frame limit.
    pub fn new(socket_type: SocketType) -> Self {
        let hwm = Hwm::Messages(DEFAULT_HWM);
        Self {
            socket_type,
            identity: Identity::default(),
            send_hwm: hwm,
            recv_hwm: hwm,
            conflate_inbound: false,
            conflate_outbound: false,
            max_message_size: None,
            max_multipart_size: None,
            message_properties: MessageProperties::default(),
            reconnect: Reconnect::default(),
            immediate: false,
            linger: SharedLinger::default(),
            security: Security::default(),
            zap_domain: ZapDomain::default(),
            zap_enforce_domain: false,
            zap_handler: ZapHandler::default(),
            heartbeat: None,
            tcp_keepalive: None,
            tcp: TcpTuning::default(),
            backlog: 100,
            socks_proxy: None,
            connect_timeout: None,
            affinity: 0,
            reconnect_stop: ReconnectStop::default(),
            metadata: Metadata::new(),
            hello_message: Frame::new(),
            disconnect_message: Frame::new(),
            hiccup_message: Frame::new(),
            router_notify: RouterNotify::default(),
            handshake_timeout: Some(DEFAULT_HANDSHAKE_TIMEOUT),
            monitor: MonitorSink::default(),
        }
    }
}

impl Context {
    /// A context with one I/O thread, like libzmq's default.
    pub fn new() -> io::Result<Self> {
        Self::with_io_threads(1)
    }

    /// A context with `threads` I/O threads. With none, as libzmq allows,
    /// it serves `inproc` alone: see [`has_io_thread_for`](Self::has_io_thread_for).
    pub fn with_io_threads(threads: usize) -> io::Result<Self> {
        Self::with_threads(threads, &ThreadOptions::default())
    }

    /// A context with `threads` I/O threads, started as `options` say.
    /// Fails with `InvalidInput` for a name prefix libzmq refuses.
    pub fn with_threads(threads: usize, options: &ThreadOptions) -> io::Result<Self> {
        options.check()?;
        let io_threads = (0..threads)
            .map(|index| IoThread::spawn(index, options))
            .collect::<io::Result<Vec<_>>>()?;
        Ok(Self {
            inner: Arc::new(Inner {
                io_threads,
                next: AtomicUsize::new(0),
                inproc: Arc::default(),
                termination: Termination::default(),
                ipv6: AtomicBool::new(false),
                max_sockets: AtomicUsize::new(DEFAULT_MAX_SOCKETS),
                sockets: Mutex::default(),
                blocky: AtomicBool::new(true),
            }),
        })
    }

    /// Sets whether sockets made from now on resolve to IPv6 unless told
    /// otherwise, as libzmq's `zmq_ctx_set` of `ZMQ_IPV6`. Off at first.
    pub fn set_ipv6(&self, ipv6: bool) {
        self.inner.ipv6.store(ipv6, Ordering::Relaxed);
    }

    /// What [`set_ipv6`](Self::set_ipv6) was last given.
    pub fn ipv6(&self) -> bool {
        self.inner.ipv6.load(Ordering::Relaxed)
    }

    /// Sets how many sockets may be open at once, as libzmq's
    /// `zmq_ctx_set` of `ZMQ_MAX_SOCKETS`: 1023 at first. As in libzmq,
    /// it is the limit only if set before the first socket is made.
    pub fn set_max_sockets(&self, max: NonZeroUsize) {
        self.inner.max_sockets.store(max.get(), Ordering::Relaxed);
    }

    /// What [`set_max_sockets`](Self::set_max_sockets) was last given.
    pub fn max_sockets(&self) -> usize {
        self.inner.max_sockets.load(Ordering::Relaxed)
    }

    /// Takes a place for a new socket, or `None` if as many are open as
    /// may be, libzmq's `EMFILE`.
    pub fn open_socket(&self) -> Option<SocketSlot> {
        let mut sockets = self.sockets();
        let limit = *sockets.limit.get_or_insert_with(|| self.max_sockets());
        if sockets.open >= limit {
            return None;
        }
        sockets.open += 1;
        Some(SocketSlot {
            context: self.clone(),
        })
    }

    fn sockets(&self) -> MutexGuard<'_, Sockets> {
        self.inner
            .sockets
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// Sets whether sockets made from now on linger unless told
    /// otherwise, as libzmq's `zmq_ctx_set` of `ZMQ_BLOCKY`. On at
    /// first.
    pub fn set_blocky(&self, blocky: bool) {
        self.inner.blocky.store(blocky, Ordering::Relaxed);
    }

    /// What [`set_blocky`](Self::set_blocky) was last given.
    pub fn blocky(&self) -> bool {
        self.inner.blocky.load(Ordering::Relaxed)
    }

    /// Binds a TCP port now, so errors such as an address in use are
    /// reported here, and accepts peers on an I/O thread. Accepted
    /// connections use `config`.
    pub fn bind(&self, addr: SocketAddr, config: ConnectionConfig) -> io::Result<Listener> {
        self.bind_or(addr, || Err(io::ErrorKind::Unsupported.into()), config)
    }

    /// As [`bind`](Self::bind). Where the system has no IPv6, an IPv6
    /// `addr` gives way to the IPv4 address `ipv4` returns, as libzmq
    /// resolves the endpoint again without `ZMQ_IPV6` there.
    pub fn bind_or(
        &self,
        addr: SocketAddr,
        ipv4: impl FnOnce() -> io::Result<SocketAddr>,
        config: ConnectionConfig,
    ) -> io::Result<Listener> {
        let bound = listen_tcp(addr, ipv4, &config.tcp, config.backlog).and_then(|listener| {
            let local_addr = listener.local_addr()?;
            Ok((listener, local_addr))
        });
        let (listener, local_addr) = reported(bound, &config, &format!("tcp://{addr}"))?;
        let endpoint = format!("tcp://{local_addr}");
        let (connections, closed) =
            self.listen(StreamListener::Tcp(listener), None, endpoint, config);
        Ok(Listener {
            local_addr,
            connections,
            closed,
        })
    }

    /// Binds a Unix domain socket at `path` for `ipc://`, and accepts peers
    /// on an I/O thread. A socket file nobody is listening on, as a crashed
    /// process leaves behind, is replaced; a live socket or any other file
    /// is `AddrInUse`. The file is removed when the listener closes.
    #[cfg(unix)]
    pub fn bind_ipc(&self, path: &Path, config: ConnectionConfig) -> io::Result<IpcListener> {
        let endpoint = format!("ipc://{}", path.display());
        let bound = crate::transport::bind_ipc(path).and_then(|(listener, cleanup)| {
            set_backlog(&listener, config.backlog)?;
            Ok((listener, cleanup))
        });
        let (listener, cleanup) = reported(bound, &config, &endpoint)?;
        let (connections, closed) = self.listen(
            StreamListener::Unix(listener),
            Some(cleanup),
            endpoint,
            config,
        );
        Ok(IpcListener {
            path: path.to_owned(),
            connections,
            closed,
        })
    }

    /// Binds a Unix domain socket at a fresh path in a new temporary
    /// directory, for `ipc://*`. Both are removed when the listener closes.
    #[cfg(unix)]
    pub fn bind_ipc_anywhere(&self, config: ConnectionConfig) -> io::Result<IpcListener> {
        let bound = crate::transport::bind_ipc_anywhere().and_then(|(listener, cleanup, path)| {
            set_backlog(&listener, config.backlog)?;
            Ok((listener, cleanup, path))
        });
        let (listener, cleanup, path) = reported(bound, &config, "ipc://*")?;
        let endpoint = format!("ipc://{}", path.display());
        let (connections, closed) = self.listen(
            StreamListener::Unix(listener),
            Some(cleanup),
            endpoint,
            config,
        );
        Ok(IpcListener {
            path,
            connections,
            closed,
        })
    }

    /// Binds `name` in Linux's abstract socket namespace, for
    /// `ipc://@name`, and accepts peers on an I/O thread. A live name is
    /// `AddrInUse`, and a name too long for `sun_path` is `InvalidInput`.
    /// There is no file: the name is free again once the listener closes.
    #[cfg(any(target_os = "linux", target_os = "android"))]
    pub fn bind_ipc_abstract(
        &self,
        name: &str,
        config: ConnectionConfig,
    ) -> io::Result<IpcAbstractListener> {
        let endpoint = format!("ipc://@{name}");
        let bound = crate::transport::bind_ipc_abstract(name).and_then(|listener| {
            set_backlog(&listener, config.backlog)?;
            Ok(listener)
        });
        let listener = reported(bound, &config, &endpoint)?;
        let (connections, closed) =
            self.listen(StreamListener::Unix(listener), None, endpoint, config);
        Ok(IpcAbstractListener {
            connections,
            closed,
        })
    }

    /// Serves a listener the application made and bound at `endpoint`,
    /// as libzmq serves the descriptor `ZMQ_USE_FD` names: as it is, so
    /// nothing a bind would apply of `config` reaches it, and whatever
    /// file it has is left when it closes. Accepted connections use
    /// `config`.
    pub(crate) fn adopt(
        &self,
        listener: StreamListener,
        endpoint: String,
        config: ConnectionConfig,
    ) -> AcceptQueue {
        let (connections, closed) = self.listen(listener, None, endpoint, config);
        AcceptQueue {
            connections,
            closed: Some(closed),
        }
    }

    /// Serves `listener`, bound at `endpoint`, on an I/O thread, returning
    /// its accept queue and a receiver that disconnects once the thread has
    /// closed it.
    fn listen(
        &self,
        listener: StreamListener,
        cleanup: Option<IpcCleanup>,
        endpoint: String,
        mut config: ConnectionConfig,
    ) -> (Accepted, mpsc::Receiver<()>) {
        config.zap_handler = self.zap_handler();
        config
            .monitor
            .emit(Ends::bound(&endpoint), EventKind::Listening);
        let (writer, connections) = accept_queue(config.socket_type);
        let (closing, closed) = mpsc::channel();
        self.io_thread(config.affinity)
            .send(IoCommand::Listen(Box::new(ListenRequest {
                listener,
                config,
                connections: writer,
                cleanup,
                endpoint,
                closed: closing,
            })));
        (connections, closed)
    }

    /// Binds the `inproc` `name` in this context. Fails with
    /// `AddrInUse` if a live listener already has it. Connections that were
    /// waiting for the name are paired at once.
    pub fn bind_inproc(&self, name: &str, config: ConnectionConfig) -> io::Result<InprocListener> {
        let mut registry = self.inproc();
        registry.prune();
        if registry
            .bound
            .get(name)
            .is_some_and(|binding| !binding.connections.is_closed())
        {
            return Err(io::Error::new(
                io::ErrorKind::AddrInUse,
                format!("inproc://{name} is already bound"),
            ));
        }
        let end = InprocEnd::from(&config);
        let (mut writer, connections) = accept_queue(config.socket_type);
        for pending in registry.pending.remove(name).unwrap_or_default() {
            let mut server = pending.server;
            // Made before the bind, with only the connector's marks: each
            // direction now holds what both sides would have buffered, as
            // for a connect to a bound name.
            server.rx.set_hwm(end.recv_hwm);
            server.tx.set_hwm(end.send_hwm);
            let _ = writer.try_send(pair(&end, &pending.end, server, &pending.client));
        }
        registry.bound.insert(
            name.to_owned(),
            InprocBinding {
                end,
                connections: writer,
            },
        );
        Ok(InprocListener { connections })
    }

    /// Connects to the `inproc` `name` in this context. If nothing is bound
    /// yet, the connection waits for a bind; messages sent meanwhile queue.
    pub fn connect_inproc(&self, name: &str, config: ConnectionConfig) -> Connection {
        let end = InprocEnd::from(&config);
        let mut registry = self.inproc();
        registry.prune();
        let binding = registry
            .bound
            .get_mut(name)
            .filter(|binding| !binding.connections.is_closed());
        let (conflate_out, conflate_in) = match &binding {
            Some(binding) => (
                end.conflate_outbound || binding.end.conflate_inbound,
                end.conflate_inbound || binding.end.conflate_outbound,
            ),
            None => (end.conflate_outbound, end.conflate_inbound),
        };
        let (mut tx, mut server_rx) = message_pipe(end.send_hwm, conflate_out);
        let (mut server_tx, mut rx) = message_pipe(end.recv_hwm, conflate_in);
        // Each direction holds what the sender and the receiver would each
        // have buffered, as in libzmq: each end sets its own mark, the
        // binder's once there is one, and again whenever its socket's
        // changes.
        tx.set_hwm(end.send_hwm);
        rx.set_hwm(end.recv_hwm);
        if let Some(binding) = &binding {
            server_rx.set_hwm(binding.end.recv_hwm);
            server_tx.set_hwm(binding.end.send_hwm);
        }
        let mut client = Connection {
            tx,
            rx: Inbound::new(rx),
            peer: PeerSlot::default(),
        };
        // Sent whether or not the name is bound yet, as libzmq does.
        if !end.hello_message.is_empty() {
            let _ = client
                .tx
                .force_send(Message::new(end.hello_message.clone()));
        }
        let server = Connection {
            tx: server_tx,
            rx: Inbound::new(server_rx),
            peer: PeerSlot::default(),
        };
        match binding {
            Some(binding) => {
                let _ =
                    binding
                        .connections
                        .try_send(pair(&binding.end, &end, server, &client.peer));
            }
            None => {
                let pending = registry.pending.entry(name.to_owned()).or_default();
                pending.push(PendingConnect {
                    end,
                    server,
                    client: client.peer.clone(),
                });
            }
        }
        client
    }

    /// Where this context's connections find its ZAP handler.
    fn zap_handler(&self) -> ZapHandler {
        ZapHandler(Arc::downgrade(&self.inner.inproc))
    }

    /// Unlike the crate's other locks, this one refuses a poisoned mutex: a
    /// bind drains `pending` before it records the name, so a panic part
    /// way through would lose connections or orphan them. Never called
    /// from `Drop`.
    fn inproc(&self) -> MutexGuard<'_, InprocRegistry> {
        self.inner
            .inproc
            .lock()
            .expect("a panic during an inproc bind or connect left the registry inconsistent")
    }

    /// Connects to a TCP peer in the background and returns the pipes for
    /// talking to it.
    pub fn connect(&self, addr: SocketAddr, config: ConnectionConfig) -> Connection {
        self.connect_to(Address::Tcp(addr), config)
    }

    /// Connects to the Unix domain socket at `path` in the background, for
    /// `ipc://`. Like a TCP connection, it retries until something listens
    /// there, and reconnects if the connection breaks.
    #[cfg(unix)]
    pub fn connect_ipc(&self, path: &Path, config: ConnectionConfig) -> Connection {
        self.connect_to(Address::Ipc(path.to_owned()), config)
    }

    /// Connects to `name` in Linux's abstract socket namespace in the
    /// background, for `ipc://@name`, retrying and reconnecting like
    /// [`connect_ipc`](Self::connect_ipc).
    #[cfg(any(target_os = "linux", target_os = "android"))]
    pub fn connect_ipc_abstract(&self, name: &str, config: ConnectionConfig) -> Connection {
        self.connect_to(Address::IpcAbstract(name.to_owned()), config)
    }

    pub(crate) fn connect_to(&self, addr: Address, mut config: ConnectionConfig) -> Connection {
        config.zap_handler = self.zap_handler();
        let (connection, pipes) = SessionPipes::new(&config);
        self.io_thread(config.affinity)
            .send(IoCommand::Connect(Box::new(ConnectRequest {
                addr,
                config,
                pipes: ConnectPipes::Now(pipes),
            })));
        connection
    }

    /// Connects to `addr` in the background, as `ZMQ_IMMEDIATE`: each time
    /// a handshake completes, a new [`Connection`] arrives on the returned
    /// queue, and it closes when that connection breaks. The queue's
    /// reader going away ends the session.
    pub(crate) fn connect_immediate(
        &self,
        addr: Address,
        mut config: ConnectionConfig,
    ) -> Accepted {
        config.zap_handler = self.zap_handler();
        let (writer, connections) = accept_queue(config.socket_type);
        self.io_thread(config.affinity)
            .send(IoCommand::Connect(Box::new(ConnectRequest {
                addr,
                config,
                pipes: ConnectPipes::Immediate(writer),
            })));
        connections
    }

    /// Closes every listener and connection, lets connections deliver their
    /// queued messages for up to `timeout` (or less, per their [`Linger`]),
    /// then stops the I/O threads. Affects every clone of this context.
    ///
    /// From the start, the context [is terminated](Self::is_terminated) and
    /// every socket waiting on it is woken, as libzmq's `zmq_ctx_shutdown`.
    ///
    /// Dropping the last clone does the same with no timeout, waiting as
    /// long as each connection's linger allows, as libzmq's `zmq_ctx_term`.
    pub fn shutdown(&self, timeout: Duration) -> Result<(), ShutdownTimedOut> {
        self.inner.termination.terminate();
        match self.inner.shutdown(Instant::now().checked_add(timeout)) {
            0 => Ok(()),
            abandoned => Err(ShutdownTimedOut { abandoned }),
        }
    }

    /// Whether [`shutdown`](Self::shutdown) has been called on any clone:
    /// libzmq's `ETERM` condition.
    pub fn is_terminated(&self) -> bool {
        self.inner.termination.terminated.load(Ordering::Acquire)
    }

    /// A waker slot that [`shutdown`](Self::shutdown) wakes, for one socket.
    pub(crate) fn watch_termination(&self) -> Arc<AtomicWaker> {
        self.inner.termination.watch()
    }

    /// Whether this is a forked child of the process that made the
    /// context: its I/O threads do not run here, so nothing waits for
    /// them.
    pub(crate) fn forked(&self) -> bool {
        self.inner.io_threads.iter().any(IoThread::forked)
    }

    /// Whether the context can bind and connect over `tcp` and `ipc` for
    /// a socket with `affinity`, which only `inproc` does without an I/O
    /// thread. Callers check before binding or connecting: libzmq's
    /// `EMTHREAD`, for a context without threads and for an affinity to
    /// none of those it has.
    pub fn has_io_thread_for(&self, affinity: u64) -> bool {
        self.allowed(affinity).next().is_some()
    }

    /// The I/O threads `affinity` allows, as libzmq's
    /// `choose_io_thread`: all of them for zero, and else those whose
    /// bit is set.
    fn allowed(&self, affinity: u64) -> impl Iterator<Item = &IoThread> + Clone {
        self.inner
            .io_threads
            .iter()
            .enumerate()
            .filter(move |&(index, _)| {
                let bit = u32::try_from(index)
                    .ok()
                    .and_then(|index| 1u64.checked_shl(index));
                affinity == 0 || bit.is_some_and(|bit| affinity & bit != 0)
            })
            .map(|(_, thread)| thread)
    }

    /// The next of the I/O threads `affinity` allows, round robin.
    fn io_thread(&self, affinity: u64) -> &IoThread {
        let allowed = self.allowed(affinity);
        let count = allowed.clone().count();
        assert!(
            count > 0,
            "a context without an I/O thread for a socket serves it inproc alone"
        );
        let next = self.inner.next.fetch_add(1, Ordering::Relaxed);
        allowed
            .clone()
            .nth(next % count)
            .expect("fewer than there are")
    }
}

impl Inner {
    /// Shuts the I/O threads down by `deadline`, or as their connections'
    /// lingers allow if `None`, and returns how many connections were cut
    /// off.
    fn shutdown(&self, deadline: Option<Instant>) -> usize {
        let reports: Vec<mpsc::Receiver<usize>> = self
            .io_threads
            .iter()
            .map(|thread| {
                let (done, report) = mpsc::channel();
                thread.send(IoCommand::Shutdown { deadline, done });
                report
            })
            .collect();
        let mut abandoned = 0;
        for (thread, report) in self.io_threads.iter().zip(reports) {
            // A thread already stopped by an earlier shutdown reports nothing.
            abandoned += report.recv().unwrap_or(0);
            thread.join();
        }
        abandoned
    }
}

impl Drop for Inner {
    /// Every socket is gone, as each holds a clone: lets their connections
    /// deliver what they queued, within their linger.
    fn drop(&mut self) {
        self.shutdown(None);
    }
}

impl ConnectionConfig {
    /// Adds an application property, as libzmq's `ZMQ_METADATA` does: its
    /// name must start with `X-` and its value must not be empty. A name
    /// already added keeps its first value, and the properties are
    /// announced sorted by name, as in libzmq.
    pub fn add_metadata(
        &mut self,
        name: impl AsRef<[u8]>,
        value: impl AsRef<[u8]>,
    ) -> Result<(), InvalidMetadata> {
        let (name, value) = (name.as_ref(), value.as_ref());
        if !name.starts_with(b"X-") {
            return Err(InvalidMetadata::NotApplication);
        }
        if value.is_empty() {
            return Err(InvalidMetadata::EmptyValue);
        }
        let name =
            PropertyName::new(Frame::copy_from_slice(name)).map_err(InvalidMetadata::Name)?;
        if self.metadata.get(name.as_bytes()).is_some() {
            return Ok(());
        }
        // Announced sorted by name, as libzmq, which keeps them in a map.
        let mut properties: Vec<_> = self
            .metadata
            .iter()
            .map(|(name, value)| (name.clone(), value.clone()))
            .collect();
        properties.push((name, Frame::copy_from_slice(value)));
        properties.sort_by(|a, b| a.0.as_bytes().cmp(b.0.as_bytes()));
        let mut sorted = Metadata::new();
        for (name, value) in properties {
            sorted
                .insert(name, value)
                .map_err(|_| InvalidMetadata::ValueTooLong)?;
        }
        self.metadata = sorted;
        Ok(())
    }
}

/// Why an application property was rejected.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum InvalidMetadata {
    /// The name does not start with `X-`, the prefix RFC 37 reserves for
    /// applications.
    NotApplication,
    Name(InvalidName),
    EmptyValue,
    /// The value is longer than RFC 37's 2^31 - 1 octets.
    ValueTooLong,
}

impl fmt::Display for InvalidMetadata {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotApplication => f.write_str("name does not start with X-"),
            Self::Name(name) => name.fmt(f),
            Self::EmptyValue => f.write_str("value is empty"),
            Self::ValueTooLong => f.write_str("value is longer than 2^31 - 1 octets"),
        }
    }
}

impl std::error::Error for InvalidMetadata {}

impl fmt::Display for ShutdownTimedOut {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "shutdown timed out with {} connections unfinished",
            self.abandoned
        )
    }
}

impl std::error::Error for ShutdownTimedOut {}

#[cfg(test)]
mod tests {
    use std::io::Read;

    use super::*;

    fn config(socket_type: SocketType) -> ConnectionConfig {
        ConnectionConfig::new(socket_type)
    }

    #[test]
    fn the_watchers_of_dropped_sockets_are_pruned_and_the_rest_still_woken() {
        let termination = Termination::default();
        let (woken, waker) = crate::test_support::waker();
        let kept = termination.watch();
        kept.register(&waker);
        for _ in 0..10_000 {
            drop(termination.watch());
        }
        let listed = termination.watchers.lock().unwrap().list.len();
        assert!(listed <= 2 * Termination::PRUNE_AT_LEAST, "{listed} listed");
        termination.terminate();
        assert_eq!(woken.0.load(Ordering::SeqCst), 1);
    }

    #[test]
    #[should_panic(expected = "left the registry inconsistent")]
    fn a_panic_holding_the_inproc_registry_stops_later_use_of_it() {
        let context = Context::new().unwrap();
        let panicking = context.clone();
        let panicked = std::thread::spawn(move || {
            let _registry = panicking.inproc();
            panic!("mid-update");
        })
        .join();
        assert!(panicked.is_err(), "the thread panics to poison the lock");
        context.connect_inproc("name", config(SocketType::Pair));
    }

    #[test]
    fn inproc_peers_learn_each_others_type_and_identity() {
        let context = Context::new().unwrap();
        let mut listener = context
            .bind_inproc("ids", config(SocketType::Router))
            .unwrap();
        let client = context.connect_inproc(
            "ids",
            ConnectionConfig {
                identity: Identity::new("me").unwrap(),
                ..config(SocketType::Dealer)
            },
        );
        let server = listener.try_accept().expect("paired at once");
        let seen = server.peer().unwrap();
        assert_eq!(seen.peer_socket_type, Some(SocketType::Dealer));
        assert_eq!(seen.peer_identity, Frame::from("me"));
        let seen = client.peer().unwrap();
        assert_eq!(seen.peer_socket_type, Some(SocketType::Router));
    }

    /// A subscriber that comes, subscribes and goes, as `inproc` and `tcp`
    /// bring it to a PUB that is never called.
    fn subscribe(connection: &mut Connection) {
        let subscription = zmtp::Subscription::Subscribe(Frame::from("topic"));
        connection.tx.try_send(subscription.to_message()).unwrap();
    }

    #[test]
    fn an_inproc_pub_never_called_forgets_the_subscribers_that_left() {
        let context = Context::new().unwrap();
        let listener = context
            .bind_inproc("idle", config(SocketType::Pub))
            .unwrap();
        for _ in 0..1000 {
            subscribe(&mut context.connect_inproc("idle", config(SocketType::Sub)));
        }
        let waiting = listener.connections.waiting();
        assert!(waiting < 100, "{waiting} of 1000 are kept");
    }

    #[test]
    fn a_tcp_pub_never_called_forgets_the_subscribers_that_left() {
        let context = Context::new().unwrap();
        let address = SocketAddr::from(([127, 0, 0, 1], 0));
        let listener = context.bind(address, config(SocketType::Pub)).unwrap();
        for _ in 0..300 {
            let mut subscriber = context.connect(listener.local_addr(), config(SocketType::Sub));
            subscribe(&mut subscriber);
            let started = Instant::now();
            while subscriber.peer().is_none() {
                assert!(started.elapsed() < Duration::from_secs(5), "no handshake");
                std::thread::sleep(Duration::from_millis(1));
            }
        }
        let waiting = listener.connections.waiting();
        assert!(waiting < 150, "{waiting} of 300 are kept");
    }

    #[test]
    fn inproc_names_no_longer_used_are_forgotten() {
        let context = Context::new().unwrap();
        for name in ["a", "b", "c"] {
            drop(context.bind_inproc(name, config(SocketType::Pull)).unwrap());
            drop(context.connect_inproc(&format!("never-{name}"), config(SocketType::Push)));
        }
        // Prunes before adding its own pending connect.
        let _last = context.connect_inproc("last", config(SocketType::Push));
        let registry = context.inproc();
        assert!(registry.bound.is_empty(), "dropped listeners are forgotten");
        assert_eq!(
            registry.pending.keys().collect::<Vec<_>>(),
            ["last"],
            "abandoned connects are forgotten"
        );
    }

    #[test]
    fn a_pending_connect_of_any_type_is_paired_by_the_bind() {
        // As libzmq pairs them: only a handshake checks socket types.
        let context = Context::new().unwrap();
        let client = context.connect_inproc("late", config(SocketType::Push));
        let mut listener = context
            .bind_inproc("late", config(SocketType::Push))
            .unwrap();
        let _server = listener.try_accept().expect("paired");
        assert!(!client.tx.is_closed());
        assert!(client.peer().is_some());
    }

    #[test]
    fn a_pending_connect_given_up_on_is_forgotten() {
        let context = Context::new().unwrap();
        drop(context.connect_inproc("gone", config(SocketType::Push)));
        let _kept = context.connect_inproc("gone", config(SocketType::Push));
        assert_eq!(context.inproc().pending["gone"].len(), 1);
    }

    /// Polls `poll` until it is ready, failing after five seconds.
    fn ready<T>(mut poll: impl FnMut(&mut std::task::Context<'_>) -> Poll<T>) -> T {
        let (_, waker) = crate::test_support::waker();
        let mut cx = std::task::Context::from_waker(&waker);
        let started = Instant::now();
        loop {
            if let Poll::Ready(value) = poll(&mut cx) {
                return value;
            }
            assert!(started.elapsed() < Duration::from_secs(5), "never ready");
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    #[test]
    fn a_tcp_listener_accepts_by_polling_and_blocking() {
        let context = Context::new().unwrap();
        let mut listener = context
            .bind("127.0.0.1:0".parse().unwrap(), config(SocketType::Pull))
            .unwrap();
        let _first = context.connect(listener.local_addr(), config(SocketType::Push));
        let _second = context.connect(listener.local_addr(), config(SocketType::Push));
        assert!(ready(|cx| listener.poll_accept(cx)).is_some());
        assert!(listener.accept_blocking().is_some());
    }

    #[cfg(unix)]
    #[test]
    fn an_ipc_listener_accepts_by_polling_and_waiting() {
        let context = Context::new().unwrap();
        let mut listener = context.bind_ipc_anywhere(config(SocketType::Pull)).unwrap();
        assert!(listener.try_accept().is_err(), "no one has connected");
        let _first = context.connect_ipc(listener.path(), config(SocketType::Push));
        let _second = context.connect_ipc(listener.path(), config(SocketType::Push));
        let _third = context.connect_ipc(listener.path(), config(SocketType::Push));
        assert!(ready(|cx| listener.poll_accept(cx)).is_some());
        {
            let mut accept = std::pin::pin!(listener.accept());
            assert!(ready(|cx| accept.as_mut().poll(cx)).is_some());
        }
        assert!(listener.accept_blocking().is_some());
    }

    #[cfg(any(target_os = "linux", target_os = "android"))]
    #[test]
    fn an_abstract_ipc_listener_accepts_by_polling_and_waiting() {
        let name = format!("zmq-core-accepts-{}", std::process::id());
        let context = Context::new().unwrap();
        let mut listener = context
            .bind_ipc_abstract(&name, config(SocketType::Pull))
            .unwrap();
        assert!(listener.try_accept().is_err(), "no one has connected");
        let _first = context.connect_ipc_abstract(&name, config(SocketType::Push));
        let _second = context.connect_ipc_abstract(&name, config(SocketType::Push));
        let _third = context.connect_ipc_abstract(&name, config(SocketType::Push));
        assert!(ready(|cx| listener.poll_accept(cx)).is_some());
        {
            let mut accept = std::pin::pin!(listener.accept());
            assert!(ready(|cx| accept.as_mut().poll(cx)).is_some());
        }
        assert!(listener.accept_blocking().is_some());
    }

    #[test]
    fn an_inproc_listener_accepts_by_polling_and_waiting() {
        let context = Context::new().unwrap();
        let mut listener = context
            .bind_inproc("accepts", config(SocketType::Pull))
            .unwrap();
        assert!(listener.try_accept().is_err(), "no one has connected");
        let _first = context.connect_inproc("accepts", config(SocketType::Push));
        let _second = context.connect_inproc("accepts", config(SocketType::Push));
        let _third = context.connect_inproc("accepts", config(SocketType::Push));
        assert!(ready(|cx| listener.poll_accept(cx)).is_some());
        {
            let mut accept = std::pin::pin!(listener.accept());
            assert!(ready(|cx| accept.as_mut().poll(cx)).is_some());
        }
        assert!(listener.accept_blocking().is_some());
        assert!(listener.try_accept().is_err(), "each was accepted once");
    }

    #[test]
    fn a_disconnect_message_is_the_last_thing_a_timed_receive_returns() {
        let context = Context::new().unwrap();
        let mut listener = context
            .bind_inproc(
                "farewell",
                ConnectionConfig {
                    disconnect_message: Frame::from("bye"),
                    ..config(SocketType::Router)
                },
            )
            .unwrap();
        let client = context.connect_inproc("farewell", config(SocketType::Dealer));
        let mut server = listener.try_accept().expect("paired at once");
        assert_eq!(
            server.rx.recv_timeout(Duration::from_millis(10)),
            Err(zmq_pipe::RecvTimeoutError::Timeout),
            "not while the peer is there"
        );
        drop(client);
        let five = Duration::from_secs(5);
        assert_eq!(
            server.rx.recv_timeout(five),
            Ok(Message::new(Frame::from("bye")))
        );
        assert_eq!(
            server.rx.recv_timeout(five),
            Err(zmq_pipe::RecvTimeoutError::Closed)
        );
    }

    #[test]
    fn inbound_is_closed_once_its_peer_is_gone() {
        let context = Context::new().unwrap();
        let mut listener = context
            .bind_inproc("closing", config(SocketType::Pair))
            .unwrap();
        let client = context.connect_inproc("closing", config(SocketType::Pair));
        let server = listener.try_accept().unwrap();
        assert!(!server.rx.is_closed());
        drop(client);
        assert!(server.rx.is_closed());
    }

    /// Sends a message too large for the kernel's socket buffers to take at
    /// once, then shuts the sending context down, with the connection still
    /// held or dropped first.
    fn shutdown_delivers_a_large_message_whole(hold_connection: bool) {
        const LEN: usize = 32 << 20;
        let receiving = Context::new().unwrap();
        let mut listener = receiving
            .bind("127.0.0.1:0".parse().unwrap(), config(SocketType::Pull))
            .unwrap();
        let sending = Context::new().unwrap();
        let mut connection = sending.connect(listener.local_addr(), config(SocketType::Push));
        connection
            .tx
            .try_send(Message::new(vec![7u8; LEN]))
            .unwrap();
        let held = hold_connection.then_some(connection);
        sending.shutdown(Duration::from_secs(5)).unwrap();
        drop(held);
        let mut accepted = listener.accept_blocking().unwrap();
        let message = accepted.rx.recv_timeout(Duration::from_secs(5)).unwrap();
        assert_eq!(message.last().len(), LEN);
    }

    #[test]
    fn shutdown_delivers_a_large_message_whole_on_an_open_connection() {
        shutdown_delivers_a_large_message_whole(true);
    }

    #[test]
    fn shutdown_delivers_a_large_message_whole_on_a_dropped_connection() {
        shutdown_delivers_a_large_message_whole(false);
    }

    #[test]
    fn shutdown_delivers_what_was_queued_before_the_connection_was_up() {
        let address = std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap();
        let sending = Context::new().unwrap();
        let mut connection = sending.connect(address, config(SocketType::Push));
        connection.tx.try_send(Message::new("queued")).unwrap();
        let shutting = sending.clone();
        let shutdown = std::thread::spawn(move || shutting.shutdown(Duration::from_secs(5)));
        std::thread::sleep(Duration::from_millis(100));
        let receiving = Context::new().unwrap();
        let mut listener = receiving.bind(address, config(SocketType::Pull)).unwrap();
        assert_eq!(shutdown.join().unwrap(), Ok(()));
        drop(connection);
        let mut accepted = listener.accept_blocking().unwrap();
        let message = accepted.rx.recv_timeout(Duration::from_secs(5)).unwrap();
        assert_eq!(message.last().as_ref(), b"queued");
    }

    #[test]
    fn a_connection_reset_during_the_greeting_reconnects_at_once() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let context = Context::new().unwrap();
        let _connection = context.connect(listener.local_addr().unwrap(), config(SocketType::Push));
        let (mut peer, _) = listener.accept().unwrap();
        let mut signature = [0u8; 10];
        peer.read_exact(&mut signature).unwrap();
        // Lets the engine finish its first read, so the reset wakes it.
        std::thread::sleep(Duration::from_millis(50));
        socket2::SockRef::from(&peer)
            .set_linger(Some(Duration::ZERO))
            .unwrap();
        drop(peer);
        let started = Instant::now();
        listener.accept().unwrap();
        assert!(started.elapsed() < Duration::from_secs(5));
    }

    #[test]
    fn a_connect_made_while_shutting_down_is_closed() {
        let unreachable = std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap();
        let context = Context::new().unwrap();
        // Holds the shutdown open for its linger: nobody can take it.
        let mut lingering = context.connect(
            unreachable,
            ConnectionConfig {
                linger: SharedLinger::new(Linger::For(Duration::from_secs(1))),
                ..config(SocketType::Push)
            },
        );
        lingering
            .tx
            .try_send(Message::new("never delivered"))
            .unwrap();
        drop(lingering);
        let shutting = context.clone();
        let shutdown = std::thread::spawn(move || shutting.shutdown(Duration::from_secs(5)));
        std::thread::sleep(Duration::from_millis(100));
        let mut late = context.connect(unreachable, config(SocketType::Pull));
        assert_eq!(
            late.rx.recv_timeout(Duration::from_millis(500)),
            Err(zmq_pipe::RecvTimeoutError::Closed)
        );
        assert_eq!(shutdown.join().unwrap(), Ok(()));
    }

    #[test]
    fn a_linger_shorter_than_the_shutdown_timeout_ends_the_shutdown_sooner() {
        let unreachable = std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap();
        let context = Context::new().unwrap();
        let mut connection = context.connect(
            unreachable,
            ConnectionConfig {
                linger: SharedLinger::new(Linger::For(Duration::from_millis(100))),
                ..config(SocketType::Push)
            },
        );
        connection
            .tx
            .try_send(Message::new("never delivered"))
            .unwrap();
        let started = Instant::now();
        let _ = context.shutdown(Duration::from_secs(10));
        assert!(started.elapsed() < Duration::from_secs(5));
    }

    #[test]
    fn empty_metadata_clears_what_earlier_messages_carried() {
        let (mut writer, reader) = pipe(Hwm::Unlimited);
        let mut inbound = Inbound::new(reader);
        let mut first = Message::new("first");
        first.set_metadata(Some(MessageMetadata::new([(
            Frame::from("Socket-Type"),
            Frame::from("PUSH"),
        )])));
        let mut reconnected = Message::new("reconnected");
        reconnected.set_metadata(Some(MessageMetadata::new(std::iter::empty())));
        for message in [
            first,
            Message::new("second"),
            reconnected,
            Message::new("third"),
        ] {
            writer.try_send(message).unwrap();
        }
        assert!(inbound.try_recv().unwrap().metadata().is_some());
        assert!(
            inbound.try_recv().unwrap().metadata().is_some(),
            "carried on"
        );
        assert!(inbound.try_recv().unwrap().metadata().is_none());
        assert!(inbound.try_recv().unwrap().metadata().is_none());
    }

    fn at_most(sockets: usize) -> NonZeroUsize {
        NonZeroUsize::new(sockets).unwrap()
    }

    #[test]
    fn a_socket_takes_a_place_and_gives_it_back_when_dropped() {
        let context = Context::new().unwrap();
        assert_eq!(context.max_sockets(), 1023);
        context.set_max_sockets(at_most(2));
        let first = context.open_socket().expect("room for two");
        // A clone is the same context.
        let second = context.clone().open_socket().expect("room for two");
        assert!(context.open_socket().is_none());
        drop(first);
        let third = context.open_socket().expect("room again");
        assert!(context.open_socket().is_none());
        drop((second, third));
        assert!(context.open_socket().is_some());
    }

    /// libzmq makes room for its sockets when the first is made.
    #[test]
    fn the_limit_is_what_it_was_when_the_first_socket_was_made() {
        let context = Context::new().unwrap();
        context.set_max_sockets(at_most(5));
        context.set_max_sockets(at_most(1));
        let only = context.open_socket().expect("room for one");
        context.set_max_sockets(at_most(5));
        assert_eq!(context.max_sockets(), 5);
        assert!(context.open_socket().is_none());
        // Nor does having none open again make it new.
        drop(only);
        let _only = context.open_socket().expect("room for one");
        assert!(context.open_socket().is_none());
    }

    #[test]
    fn a_context_blocks_until_told_not_to() {
        let context = Context::new().unwrap();
        assert!(context.blocky());
        context.clone().set_blocky(false);
        assert!(!context.blocky());
    }

    #[test]
    fn a_prefix_libzmq_refuses_makes_no_context() {
        let options = ThreadOptions {
            name_prefix: Some(String::new()),
            ..ThreadOptions::default()
        };
        let err = Context::with_threads(1, &options).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
    }

    /// As libzmq's `choose_io_thread`.
    #[test]
    fn an_affinity_allows_the_threads_whose_bits_it_has() {
        let context = Context::with_io_threads(3).unwrap();
        let threads = &context.inner.io_threads;
        let allowed = |affinity: u64| -> Vec<usize> {
            context
                .allowed(affinity)
                .map(|thread| {
                    threads
                        .iter()
                        .position(|other| std::ptr::eq(thread, other))
                        .unwrap()
                })
                .collect()
        };
        assert_eq!(allowed(0), [0, 1, 2]);
        assert_eq!(allowed(0b001), [0]);
        assert_eq!(allowed(0b110), [1, 2]);
        assert_eq!(allowed(0b1000), [] as [usize; 0]);
        assert_eq!(allowed(u64::MAX), [0, 1, 2]);
        assert!(context.has_io_thread_for(0b100));
        assert!(!context.has_io_thread_for(0b1000));
        assert!(!Context::with_io_threads(0).unwrap().has_io_thread_for(0));

        // Each of those allowed takes its turn, and no other.
        let turns = |affinity: u64| -> Vec<usize> {
            (0..4)
                .map(|_| {
                    let chosen = context.io_thread(affinity);
                    threads
                        .iter()
                        .position(|other| std::ptr::eq(chosen, other))
                        .unwrap()
                })
                .collect()
        };
        let mut both = turns(0b101);
        both.sort_unstable();
        assert_eq!(both, [0, 0, 2, 2]);
        assert_eq!(turns(0b010), [1, 1, 1, 1]);
    }
}
