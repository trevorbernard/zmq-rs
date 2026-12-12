//! Per-socket options, given when the socket is created, and a context's.

use std::fmt;
use std::num::NonZeroUsize;

use std::time::Duration;

use zmq_core::{Heartbeat, Linger, MessageProperties, Reconnect, Security, TcpKeepalive};
use zmq_pipe::Hwm;
use zmtp::{Credential, Frame, Identity, ZapDomain};

use crate::Error;
use crate::endpoint::{Target, connect_target};

/// How a context is made: its I/O threads, and what the sockets made in
/// it start with. Given to [`Context::with_options`](crate::Context::with_options),
/// as libzmq's `zmq_ctx_set` before the first socket.
///
/// ```
/// use zmq::{Context, ContextOptions};
///
/// let context = Context::with_options(
///     ContextOptions::new()
///         .io_threads(2)
///         .thread_name_prefix("orders"),
/// )?;
/// # Ok::<(), std::io::Error>(())
/// ```
#[derive(Debug, Clone)]
pub struct ContextOptions {
    pub(crate) io_threads: usize,
    pub(crate) max_sockets: Option<NonZeroUsize>,
    pub(crate) blocky: bool,
    pub(crate) ipv6: bool,
    pub(crate) threads: zmq_core::ThreadOptions,
}

impl Default for ContextOptions {
    fn default() -> Self {
        Self {
            io_threads: 1,
            max_sockets: None,
            blocky: true,
            ipv6: false,
            threads: zmq_core::ThreadOptions::default(),
        }
    }
}

impl ContextOptions {
    /// libzmq's defaults: one I/O thread, 1023 sockets, sockets that
    /// linger and do not resolve to IPv6.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// How many I/O threads the context has (`ZMQ_IO_THREADS`), as
    /// [`Context::with_io_threads`](crate::Context::with_io_threads).
    #[must_use]
    pub fn io_threads(mut self, threads: usize) -> Self {
        self.io_threads = threads;
        self
    }

    /// How many sockets may be open at once (`ZMQ_MAX_SOCKETS`), as
    /// [`Context::set_max_sockets`](crate::Context::set_max_sockets).
    #[must_use]
    pub fn max_sockets(mut self, max: NonZeroUsize) -> Self {
        self.max_sockets = Some(max);
        self
    }

    /// Whether sockets linger unless told otherwise (`ZMQ_BLOCKY`), as
    /// [`Context::set_blocky`](crate::Context::set_blocky).
    #[must_use]
    pub fn blocky(mut self, blocky: bool) -> Self {
        self.blocky = blocky;
        self
    }

    /// Whether sockets resolve to IPv6 unless told otherwise
    /// (`ZMQ_IPV6`), as [`Context::set_ipv6`](crate::Context::set_ipv6).
    #[must_use]
    pub fn ipv6(mut self, ipv6: bool) -> Self {
        self.ipv6 = ipv6;
        self
    }

    /// What the I/O threads' names start with (`ZMQ_THREAD_NAME_PREFIX`,
    /// libzmq's `zmq_ctx_set_ext`): thread 0 of a context with the prefix
    /// `orders` is `orders/ZMQbg/IO/0`, and `ZMQbg/IO/0` without one, as
    /// libzmq names it. The system may keep less of a name: Linux keeps
    /// 15 octets. The prefix is 1 to 16 octets, as libzmq takes;
    /// [`Context::with_options`](crate::Context::with_options) fails
    /// with `InvalidInput` for any other.
    #[must_use]
    pub fn thread_name_prefix(mut self, prefix: impl Into<String>) -> Self {
        self.threads.name_prefix = Some(prefix.into());
        self
    }

    /// The CPUs the I/O threads may run on
    /// (`ZMQ_THREAD_AFFINITY_CPU_ADD`), each by its number; with none, the
    /// default, they run where the system lets the process. Linux only:
    /// ignored elsewhere, and where the system refuses the set, as for a
    /// CPU the machine does not have. libzmq aborts there.
    #[must_use]
    pub fn thread_affinity(mut self, cpus: impl IntoIterator<Item = usize>) -> Self {
        self.threads.affinity = cpus.into_iter().collect();
        self
    }
}

/// How a socket presents itself and buffers messages. Given when the socket
/// is created, so it applies to every connection the socket makes.
///
/// Each option can be changed later with the socket's method of the same
/// name prefixed with `set_`, such as
/// [`set_linger`](crate::Socket::set_linger), as libzmq's `zmq_setsockopt`
/// on a live socket: the linger and the high-water marks change for the
/// connections the socket has, every other option for binds and connects
/// made afterwards.
///
/// Starts from libzmq's defaults; each method sets one option and returns
/// the options, so they chain:
///
/// ```
/// use std::time::Duration;
/// use zmq::{Context, Dealer, Identity, Linger, SocketOptions};
///
/// let options = SocketOptions::new()
///     .identity(Identity::new("worker-1")?)
///     .linger(Linger::For(Duration::ZERO));
/// let context = Context::new()?;
/// let worker = context.socket_with::<Dealer>(options)?;
/// # drop(worker);
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
#[derive(Debug, Clone)]
pub struct SocketOptions {
    pub(crate) identity: Identity,
    pub(crate) send_hwm: Hwm,
    pub(crate) recv_hwm: Hwm,
    /// `None` is the socket type's default.
    pub(crate) linger: Option<Linger>,
    pub(crate) reconnect: Reconnect,
    pub(crate) immediate: bool,
    pub(crate) max_message_size: Option<u64>,
    pub(crate) max_multipart_size: Option<u64>,
    pub(crate) message_properties: MessageProperties,
    pub(crate) security: Security,
    pub(crate) zap_domain: ZapDomain,
    pub(crate) zap_enforce_domain: bool,
    pub(crate) heartbeat: Option<Heartbeat>,
    pub(crate) tcp_keepalive: Option<TcpKeepalive>,
    pub(crate) backlog: u32,
    pub(crate) type_of_service: u8,
    pub(crate) bind_to_device: Option<String>,
    /// `None` is the system's.
    pub(crate) send_buffer: Option<usize>,
    /// `None` is the system's.
    pub(crate) recv_buffer: Option<usize>,
    /// `None` or zero is the system's.
    pub(crate) tcp_max_retransmit: Option<Duration>,
    /// `None` or zero is the system's.
    pub(crate) connect_timeout: Option<Duration>,
    pub(crate) affinity: u64,
    pub(crate) socks_proxy: Option<SocksProxy>,
    /// `None` is the context's.
    pub(crate) ipv6: Option<bool>,
    /// `None` or zero is no limit.
    pub(crate) handshake_timeout: Option<Duration>,
}

impl Default for SocketOptions {
    /// libzmq's defaults.
    fn default() -> Self {
        let hwm = Hwm::from(1000);
        Self {
            identity: Identity::default(),
            send_hwm: hwm,
            recv_hwm: hwm,
            linger: None,
            reconnect: Reconnect::default(),
            immediate: false,
            max_message_size: None,
            max_multipart_size: None,
            message_properties: MessageProperties::default(),
            security: Security::default(),
            zap_domain: ZapDomain::default(),
            zap_enforce_domain: false,
            heartbeat: None,
            tcp_keepalive: None,
            backlog: 100,
            type_of_service: 0,
            bind_to_device: None,
            send_buffer: None,
            recv_buffer: None,
            tcp_max_retransmit: None,
            connect_timeout: None,
            affinity: 0,
            socks_proxy: None,
            ipv6: None,
            handshake_timeout: Some(Duration::from_secs(30)),
        }
    }
}

impl SocketOptions {
    /// libzmq's defaults, as [`SocketOptions::default`].
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// The identity announced to ROUTER peers (`ZMQ_ROUTING_ID`). Empty by
    /// default, in which case a ROUTER generates one for us.
    #[must_use]
    pub fn identity(mut self, identity: Identity) -> Self {
        self.identity = identity;
        self
    }

    /// Messages queued per peer towards it (`ZMQ_SNDHWM`, default 1000): a
    /// number, zero for no limit, or an [`Hwm`].
    #[must_use]
    pub fn send_hwm(mut self, hwm: impl Into<Hwm>) -> Self {
        self.send_hwm = hwm.into();
        self
    }

    /// Messages queued per peer from it (`ZMQ_RCVHWM`, default 1000), as
    /// [`send_hwm`](Self::send_hwm) takes it.
    #[must_use]
    pub fn recv_hwm(mut self, hwm: impl Into<Hwm>) -> Self {
        self.recv_hwm = hwm.into();
        self
    }

    /// How long queued messages are still delivered after the socket is
    /// dropped (`ZMQ_LINGER`). Dropping the context waits that long for
    /// them. The default is the socket type's, as libzmq's: forever, but
    /// not at all for SUB, XSUB and DISH, whose subscriptions and joins a
    /// peer that never comes would otherwise hold up the context.
    #[must_use]
    pub fn linger(mut self, linger: Linger) -> Self {
        self.linger = Some(linger);
        self
    }

    /// How connections retry (`ZMQ_RECONNECT_IVL`, default 100 ms).
    #[must_use]
    pub fn reconnect(mut self, reconnect: Reconnect) -> Self {
        self.reconnect = reconnect;
        self
    }

    /// Whether a TCP or IPC connection becomes a peer only once its
    /// handshake completes, and stops being one whenever it breaks,
    /// discarding what was queued on it (`ZMQ_IMMEDIATE`, default off). Off,
    /// messages queue on it from [`connect`](crate::Socket::connect) on and
    /// across reconnections. `inproc` ignores it, and PEER's `connect_peer`
    /// fails while it is set.
    #[must_use]
    pub fn immediate(mut self, immediate: bool) -> Self {
        self.immediate = immediate;
        self
    }

    /// The largest frame accepted from peers, in octets
    /// (`ZMQ_MAXMSGSIZE`). A peer that sends a larger one is disconnected.
    /// As in libzmq, a message of several frames may be larger: see
    /// [`max_multipart_size`](Self::max_multipart_size). No limit by
    /// default.
    #[must_use]
    pub fn max_message_size(mut self, octets: u64) -> Self {
        self.max_message_size = Some(octets);
        self
    }

    /// The largest message accepted from peers, in octets, counting all its
    /// frames, an empty one as one octet. A peer that sends a larger one
    /// is disconnected. libzmq has no such limit: without it, as there, a
    /// peer can send a message of frames without end, all of which are
    /// held until the last. No limit by default.
    #[must_use]
    pub fn max_multipart_size(mut self, octets: u64) -> Self {
        self.max_multipart_size = Some(octets);
        self
    }

    /// Whether received messages carry their connection's properties, read
    /// with [`Message::property`](crate::Message::property) as libzmq's
    /// `zmq_msg_gets`. On by default, as in libzmq.
    #[must_use]
    pub fn message_properties(mut self, message_properties: MessageProperties) -> Self {
        self.message_properties = message_properties;
        self
    }

    /// The security mechanism (`ZMQ_PLAIN_SERVER` and friends), NULL by
    /// default.
    #[must_use]
    pub fn security(mut self, security: Security) -> Self {
        self.security = security;
        self
    }

    /// The domain a server authenticates in (`ZMQ_ZAP_DOMAIN`), none by
    /// default: what the ZAP handler, the REP or ROUTER socket bound at
    /// `inproc://zeromq.zap.01` in the socket's context, is told with each
    /// request. A NULL socket asks the handler only with a domain; see
    /// [`Security`] for when each mechanism asks.
    #[must_use]
    pub fn zap_domain(mut self, domain: ZapDomain) -> Self {
        self.zap_domain = domain;
        self
    }

    /// Whether a peer is refused when the [domain](Self::zap_domain) calls
    /// for the ZAP handler and none is bound (`ZMQ_ZAP_ENFORCE_DOMAIN`),
    /// off by default: a NULL socket or a CURVE server then accepts it
    /// unasked. With this set and no domain, a CURVE server asks nobody.
    #[must_use]
    pub fn zap_enforce_domain(mut self, enforce: bool) -> Self {
        self.zap_enforce_domain = enforce;
        self
    }

    /// ZMTP 3.1 heartbeats (`ZMQ_HEARTBEAT_IVL` and friends), off by
    /// default.
    #[must_use]
    pub fn heartbeat(mut self, heartbeat: Heartbeat) -> Self {
        self.heartbeat = Some(heartbeat);
        self
    }

    /// TCP keepalive probes on TCP connections (`ZMQ_TCP_KEEPALIVE` and
    /// friends), off by default, leaving the system's setting. They find a
    /// peer that vanished without closing, as when a NAT or load balancer
    /// drops an idle connection.
    #[must_use]
    pub fn tcp_keepalive(mut self, keepalive: TcpKeepalive) -> Self {
        self.tcp_keepalive = Some(keepalive);
        self
    }

    /// How many connections a `tcp` or `ipc` listener holds until the I/O
    /// thread accepts them (`ZMQ_BACKLOG`): 100 by default, as libzmq's.
    /// The system may hold fewer.
    #[must_use]
    pub fn backlog(mut self, backlog: u32) -> Self {
        self.backlog = backlog;
        self
    }

    /// The IP type of service, or IPv6 traffic class, of what TCP
    /// connections send (`ZMQ_TOS`), set before they connect or listen.
    /// Zero, the default, leaves the system's.
    #[must_use]
    pub fn type_of_service(mut self, type_of_service: u8) -> Self {
        self.type_of_service = type_of_service;
        self
    }

    /// The network interface TCP connections and listeners are bound to
    /// (`ZMQ_BINDTODEVICE`, Linux's `SO_BINDTODEVICE`), none by default. A
    /// bind fails, and a connect keeps retrying, where the system does not
    /// support or permit it.
    #[must_use]
    pub fn bind_to_device(mut self, device: impl Into<String>) -> Self {
        self.bind_to_device = Some(device.into());
        self
    }

    /// The size of the kernel's send buffer for each TCP connection, in
    /// octets (`ZMQ_SNDBUF`, the system's `SO_SNDBUF`), set before it
    /// connects or listens. The system's own by default; the system may
    /// round what it is given.
    #[must_use]
    pub fn send_buffer(mut self, octets: usize) -> Self {
        self.send_buffer = Some(octets);
        self
    }

    /// The size of the kernel's receive buffer for each TCP connection,
    /// in octets (`ZMQ_RCVBUF`, the system's `SO_RCVBUF`), as
    /// [`send_buffer`](Self::send_buffer) is of its send buffer.
    #[must_use]
    pub fn recv_buffer(mut self, octets: usize) -> Self {
        self.recv_buffer = Some(octets);
        self
    }

    /// How long data sent on a TCP connection may go unacknowledged
    /// before the connection is given up (`ZMQ_TCP_MAXRT`, Linux's
    /// `TCP_USER_TIMEOUT`), so that a peer that vanished is noticed
    /// sooner than the system's retransmissions notice it. It is set once
    /// the connection is made, so it does not limit the connect:
    /// [`connect_timeout`](Self::connect_timeout) does. Zero, the
    /// default, leaves the system's. Ignored where the system has no
    /// such option.
    #[must_use]
    pub fn tcp_max_retransmit(mut self, limit: Duration) -> Self {
        self.tcp_max_retransmit = Some(limit);
        self
    }

    /// Which of the context's I/O threads may serve the socket's binds
    /// and connects (`ZMQ_AFFINITY`): bit 0 stands for the first thread,
    /// bit 1 for the second, and so on. Zero, the default, is any of
    /// them. A bind or connect over `tcp` or `ipc` fails with
    /// [`Error::NoIoThread`] if the context has none of the threads
    /// asked for, as in libzmq.
    ///
    /// ```
    /// use zmq::{Context, Pull, SocketOptions};
    ///
    /// let context = Context::with_io_threads(2)?;
    /// // Served by the second thread alone.
    /// let mut jobs = context.socket_with::<Pull>(SocketOptions::new().affinity(0b10))?;
    /// jobs.bind("tcp://127.0.0.1:*")?;
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    #[must_use]
    pub fn affinity(mut self, threads: u64) -> Self {
        self.affinity = threads;
        self
    }

    /// How long a TCP connect may take before the attempt is given up
    /// (`ZMQ_CONNECT_TIMEOUT`). It is then retried as
    /// [`reconnect`](Self::reconnect) says, as one the system gave up.
    /// Zero, the default, leaves it to the system, which may take
    /// minutes. A connect through a
    /// [SOCKS proxy](Self::socks_proxy) is not timed, as in libzmq.
    #[must_use]
    pub fn connect_timeout(mut self, timeout: Duration) -> Self {
        self.connect_timeout = Some(timeout);
        self
    }

    /// Whether `tcp` endpoints are resolved to IPv6 (`ZMQ_IPV6`; its
    /// inverse is libzmq's deprecated `ZMQ_IPV4ONLY`). Off unless the
    /// context [says otherwise](crate::Context::set_ipv6), as in libzmq.
    ///
    /// Without it, an address, an interface or a host name is its IPv4
    /// address, `tcp://*` binds `0.0.0.0`, and an IPv6 address is none: a
    /// bind to one fails with [`NoSuchDevice`](crate::Error::NoSuchDevice),
    /// and a connect to one is accepted and never made, unless through a
    /// [SOCKS proxy](Self::socks_proxy), which is asked for it as written.
    ///
    /// With it, a host or an interface is its IPv6 address if it has
    /// one, so `localhost` may be `::1` alone; `tcp://*` binds `::`,
    /// which IPv4 peers reach too; and an IPv4 address is the same
    /// address mapped into IPv6, so a bind to `tcp://127.0.0.1:5555`
    /// is reported as `tcp://[::ffff:127.0.0.1]:5555` and serves IPv4
    /// peers, whose addresses are mapped likewise. On a system without
    /// IPv6 the option does nothing.
    ///
    /// ```
    /// use zmq::{Context, Pull, SocketOptions};
    ///
    /// let context = Context::new()?;
    /// let mut jobs = context.socket_with::<Pull>(SocketOptions::new().ipv6(true))?;
    /// # if std::net::TcpListener::bind("[::1]:0").is_ok() {
    /// let bound = jobs.bind("tcp://*:*")?;
    /// assert!(bound.to_string().starts_with("tcp://[::]:"));
    /// # }
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    #[must_use]
    pub fn ipv6(mut self, ipv6: bool) -> Self {
        self.ipv6 = Some(ipv6);
        self
    }

    /// The SOCKS5 proxy TCP connections are made through
    /// (`ZMQ_SOCKS_PROXY`), none by default.
    #[must_use]
    pub fn socks_proxy(mut self, proxy: SocksProxy) -> Self {
        self.socks_proxy = Some(proxy);
        self
    }

    /// How long a handshake may take (`ZMQ_HANDSHAKE_IVL`, default 30 s).
    /// Zero means no limit, as libzmq's 0 does.
    #[must_use]
    pub fn handshake_timeout(mut self, timeout: Duration) -> Self {
        self.handshake_timeout = Some(timeout);
        self
    }
}

/// A SOCKS5 proxy (RFC 1928) for a socket's TCP connections, as libzmq's
/// `ZMQ_SOCKS_PROXY`. The proxy is asked to connect to each endpoint, a host
/// name being left for it to resolve; `ipc` and `inproc` connects, and
/// binds, do not go through it.
///
/// ```
/// let proxy = zmq::SocksProxy::new("proxy.example:1080")?;
/// let options = zmq::SocketOptions::new().socks_proxy(proxy);
/// # Ok::<(), zmq::Error>(())
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SocksProxy(pub(crate) zmq_core::SocksProxy);

impl SocksProxy {
    /// The proxy at `address`: `host:port`, as libzmq takes it, without
    /// `tcp://`. The host is resolved for each connection attempt, as an
    /// endpoint's is. `source;host:port` reaches the proxy from `source`,
    /// as an endpoint's source does.
    pub fn new(address: &str) -> Result<Self, Error> {
        let invalid = || Error::InvalidEndpoint(address.to_owned());
        // Parsed as an address of either family: which one the socket
        // resolves to is its own option, known when it connects.
        let endpoint = format!("tcp://{address}");
        let target = connect_target(&endpoint, false).or_else(|_| connect_target(&endpoint, true));
        let (host, port, source) = match target {
            Ok(Target::Tcp(addr)) => (addr.ip().to_string(), addr.port(), None),
            Ok(Target::TcpHost { host, port, source }) => (host, port, source),
            _ => return Err(invalid()),
        };
        if port == 0 {
            return Err(invalid());
        }
        Ok(Self(zmq_core::SocksProxy {
            host,
            port,
            source,
            username: Credential::default(),
            password: Credential::default(),
        }))
    }

    /// Authenticates to the proxy with a user name and password (RFC
    /// 1929), as libzmq's draft `ZMQ_SOCKS_USERNAME` and
    /// `ZMQ_SOCKS_PASSWORD`. As in libzmq, an empty user name means no
    /// authentication, whatever the password.
    #[cfg(feature = "draft")]
    #[must_use]
    pub fn with_credentials(mut self, username: Credential, password: Credential) -> Self {
        self.0.username = username;
        self.0.password = password;
        self
    }
}

/// A peer's address on a ROUTER socket: the identity it announced, or one
/// the ROUTER generated for it. 1 to 255 octets.
#[derive(Clone, PartialEq, Eq, Hash)]
pub struct RoutingId(Frame);

/// A routing id must be 1 to 255 octets.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InvalidRoutingId;

impl RoutingId {
    /// Validates `id`: 1 to 255 octets.
    pub fn new(id: impl Into<Frame>) -> Result<Self, InvalidRoutingId> {
        let id = id.into();
        if id.is_empty() || id.len() > usize::from(u8::MAX) {
            return Err(InvalidRoutingId);
        }
        Ok(Self(id))
    }

    /// The routing id's octets.
    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }

    /// A routing id the table already validated.
    pub(crate) fn trusted(id: Frame) -> Self {
        Self(id)
    }
}

/// The routing id's octets as a frame, without a copy: to put it back in
/// front of a message, as a broker does to remember where a request came
/// from.
impl From<RoutingId> for Frame {
    fn from(id: RoutingId) -> Self {
        id.0
    }
}

impl fmt::Debug for RoutingId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "RoutingId(b\"{}\")", self.0.escape_ascii())
    }
}

impl fmt::Display for InvalidRoutingId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a routing id must be 1 to 255 octets")
    }
}

impl std::error::Error for InvalidRoutingId {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn routing_ids_are_1_to_255_octets() {
        assert_eq!(RoutingId::new("a").unwrap().as_bytes(), b"a");
        assert_eq!(RoutingId::new(vec![0; 255]).unwrap().as_bytes().len(), 255);
        assert_eq!(RoutingId::new(Frame::new()), Err(InvalidRoutingId));
        assert_eq!(RoutingId::new(vec![1; 256]), Err(InvalidRoutingId));
    }

    #[test]
    fn defaults_match_libzmq() {
        let options = SocketOptions::default();
        let thousand = Hwm::from(1000);
        assert_eq!(options.send_hwm, thousand);
        assert_eq!(options.recv_hwm, thousand);
        assert_eq!(options.linger, None);
        assert_eq!(options.identity, Identity::default());
        assert_eq!(options.socks_proxy, None);
    }

    #[test]
    fn message_properties_are_attached_by_default_as_in_libzmq() {
        assert_eq!(
            SocketOptions::default().message_properties,
            MessageProperties::Attach
        );
    }

    #[test]
    fn debug_shows_the_octets() {
        assert_eq!(
            format!("{:?}", RoutingId::new("a\x00").unwrap()),
            r#"RoutingId(b"a\x00")"#
        );
    }
}
