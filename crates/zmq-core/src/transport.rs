//! The byte streams connections run over: TCP, and on Unix, the Unix domain
//! sockets behind `ipc://` endpoints, including Linux's abstract names.
//!
//! On Unix a connection is held as the standard library's stream, made by
//! mio's non-blocking connect or accept and registered by its descriptor:
//! the standard streams can read into uninitialized memory (see
//! [`Stream::read_appending`]), and mio's do not offer that. Elsewhere
//! mio's streams are used as they are.

use std::fmt;
use std::io::{self, Read, Write};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, SocketAddrV6, ToSocketAddrs};
use std::time::Duration;

use mio::event::Source;
use mio::net::TcpListener;
use mio::{Interest, Registry, Token};

use crate::{SocksProxy, TcpKeepalive};

#[cfg(any(target_os = "linux", target_os = "android"))]
pub(crate) use ipc::bind_ipc_abstract;
#[cfg(unix)]
pub(crate) use ipc::{IpcCleanup, bind_ipc, bind_ipc_anywhere};
#[cfg(unix)]
use mio::net::UnixListener;
#[cfg(unix)]
use mio::unix::SourceFd;
#[cfg(unix)]
use std::os::fd::AsRawFd;
#[cfg(unix)]
use std::path::PathBuf;

/// A connection's TCP stream.
#[cfg(unix)]
type TcpStream = std::net::TcpStream;
#[cfg(not(unix))]
type TcpStream = mio::net::TcpStream;

#[cfg(unix)]
type UnixStream = std::os::unix::net::UnixStream;

/// Resolves `host` as libzmq does: to an IPv4 address without `ipv6`
/// (`ZMQ_IPV6`), and with it to an IPv6 address if the host has one,
/// otherwise to its IPv4 address mapped into IPv6 (`::ffff:a.b.c.d`). So
/// without `ipv6` an IPv6 address does not resolve, but for a mapped one,
/// which is its IPv4 address; and with it `localhost` may be `::1` alone,
/// which a listener bound to `127.0.0.1` never hears from. Blocks while
/// a name is looked up.
pub fn resolve_tcp(host: &str, port: u16, ipv6: bool) -> io::Result<SocketAddr> {
    let addrs: Vec<SocketAddr> = (host, port).to_socket_addrs()?.collect();
    let found = if ipv6 {
        addrs
            .iter()
            .find(|addr| addr.is_ipv6())
            .or_else(|| addrs.first())
            .copied()
            .map(mapped)
    } else {
        addrs
            .iter()
            .find_map(|addr| match addr.ip().to_canonical() {
                IpAddr::V4(ip) => Some(SocketAddr::from((ip, port))),
                IpAddr::V6(_) => None,
            })
    };
    found.ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, format!("{host} has no address")))
}

/// `addr` as an IPv6 address: an IPv4 one mapped, as libzmq has the
/// resolver map it with `ZMQ_IPV6`.
fn mapped(addr: SocketAddr) -> SocketAddr {
    match addr {
        SocketAddr::V4(v4) => SocketAddr::from((v4.ip().to_ipv6_mapped(), v4.port())),
        SocketAddr::V6(_) => addr,
    }
}

/// The address of the network interface named `name`, as libzmq binds
/// `tcp://eth0:port` and connects from `tcp://eth0:port;...`: its first
/// IPv6 address with `ipv6`, and its first IPv4 one without. `None` if
/// there is no such interface or it has no address of that family.
pub fn interface_addr(name: &str, port: u16, ipv6: bool) -> Option<SocketAddr> {
    let interface = if_addrs::get_if_addrs()
        .ok()?
        .into_iter()
        .find(|interface| interface.name == name && interface.ip().is_ipv6() == ipv6)?;
    Some(scoped(interface.ip(), port, interface.index.unwrap_or(0)))
}

/// `ip` and `port` as the address of the interface numbered `index`. A
/// link-local address means nothing without its interface, and no other
/// address has one.
fn scoped(ip: IpAddr, port: u16, index: u32) -> SocketAddr {
    match ip {
        IpAddr::V6(ip) if ip.is_unicast_link_local() => {
            SocketAddr::V6(SocketAddrV6::new(ip, port, 0, index))
        }
        ip => SocketAddr::new(ip, port),
    }
}

/// What a TCP socket is given before it connects or listens, as libzmq's
/// `tcp_open_socket` sets it. The default sets nothing.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TcpTuning {
    /// The IP type of service, or IPv6 traffic class, of what the socket
    /// sends (`ZMQ_TOS`). Zero leaves the system's.
    pub type_of_service: u8,
    /// The network interface the socket is bound to (`ZMQ_BINDTODEVICE`,
    /// Linux's `SO_BINDTODEVICE`). A connect or bind fails where that is
    /// not supported or not permitted.
    pub bind_to_device: Option<String>,
    /// How long a blocking receive busy-polls the device before sleeping
    /// (`ZMQ_BUSY_POLL`, Linux's `SO_BUSY_POLL`). Ignored where that is
    /// not supported or not permitted.
    pub busy_poll: Option<Duration>,
    /// The kernel's send buffer for the socket, in octets (`ZMQ_SNDBUF`).
    /// `None` leaves the system's.
    pub send_buffer: Option<usize>,
    /// The kernel's receive buffer for the socket, in octets
    /// (`ZMQ_RCVBUF`). `None` leaves the system's.
    pub recv_buffer: Option<usize>,
    /// The priority of what the socket sends (`ZMQ_PRIORITY`, Linux's
    /// `SO_PRIORITY`). Zero leaves the system's. Ignored where that is
    /// not supported or not permitted.
    pub priority: u32,
    /// How long sent data may go unacknowledged before the connection is
    /// given up (`ZMQ_TCP_MAXRT`, Linux's `TCP_USER_TIMEOUT`). `None` or
    /// zero leaves the system's. Ignored where that is not supported.
    pub max_retransmit: Option<Duration>,
    /// Whether a host name is resolved to an IPv6 address (`ZMQ_IPV6`),
    /// as [`resolve_tcp`] does for each attempt to connect to one.
    pub ipv6: bool,
}

impl TcpTuning {
    /// Sets the type of service, on a socket of either family: one of the
    /// two options fails on each, as libzmq expects of the IPv6 one.
    fn set_type_of_service(&self, socket: &socket2::Socket) {
        if self.type_of_service == 0 {
            return;
        }
        let tos = u32::from(self.type_of_service);
        let _ = socket.set_tos_v4(tos);
        #[cfg(unix)]
        let _ = socket.set_tclass_v6(tos);
    }

    /// Sets the priority, if one is asked for. libzmq aborts where the
    /// system refuses it; the system's is kept.
    fn set_priority(&self, socket: &socket2::Socket) {
        #[cfg(any(target_os = "linux", target_os = "android"))]
        if self.priority != 0 {
            let _ = socket.set_priority(self.priority);
        }
        #[cfg(not(any(target_os = "linux", target_os = "android")))]
        let _ = socket;
    }

    /// Applies everything to a socket yet to connect or listen. Only
    /// binding to the device can fail, as in libzmq.
    fn apply(&self, socket: &socket2::Socket) -> io::Result<()> {
        self.set_type_of_service(socket);
        self.set_priority(socket);
        if let Some(device) = &self.bind_to_device {
            #[cfg(any(target_os = "linux", target_os = "android"))]
            socket.bind_device(Some(device.as_bytes()))?;
            #[cfg(not(any(target_os = "linux", target_os = "android")))]
            {
                let _ = device;
                return Err(io::ErrorKind::Unsupported.into());
            }
        }
        if let Some(octets) = self.send_buffer {
            let _ = socket.set_send_buffer_size(octets);
        }
        if let Some(octets) = self.recv_buffer {
            let _ = socket.set_recv_buffer_size(octets);
        }
        #[cfg(target_os = "linux")]
        if let Some(busy_poll) = self.busy_poll {
            let micros = u32::try_from(busy_poll.as_micros()).unwrap_or(u32::MAX);
            if micros > 0 {
                let _ = socket.set_busy_poll(micros);
            }
        }
        Ok(())
    }
}

/// A non-blocking TCP socket for `addr`'s family, tuned. An IPv6 one
/// takes IPv4 peers too, by their mapped addresses, as libzmq sets every
/// one it opens: not every system does by default.
fn tcp_socket(addr: SocketAddr, tuning: &TcpTuning) -> io::Result<socket2::Socket> {
    let socket = socket2::Socket::new(
        socket2::Domain::for_address(addr),
        socket2::Type::STREAM,
        Some(socket2::Protocol::TCP),
    )?;
    if addr.is_ipv6() {
        let _ = socket.set_only_v6(false);
    }
    socket.set_nonblocking(true)?;
    tuning.apply(&socket)?;
    Ok(socket)
}

/// What `open` makes for `addr`, or, where the system has no IPv6, for
/// the IPv4 address `ipv4` gives in its place: libzmq's `tcp_open_socket`
/// resolves the name again without `ZMQ_IPV6` there, so that the option
/// can be set on any system. Returns the address used.
fn downgrading<T>(
    addr: SocketAddr,
    ipv4: impl FnOnce() -> io::Result<SocketAddr>,
    open: impl Fn(SocketAddr) -> io::Result<T>,
) -> io::Result<(T, SocketAddr)> {
    match open(addr) {
        Err(err) if addr.is_ipv6() && no_such_family(&err) => {
            let addr = ipv4()?;
            Ok((open(addr)?, addr))
        }
        opened => Ok((opened?, addr)),
    }
}

/// Whether a socket could not be made because the system does not have
/// its address family.
fn no_such_family(err: &io::Error) -> bool {
    #[cfg(unix)]
    return err.raw_os_error() == Some(libc::EAFNOSUPPORT);
    #[cfg(not(unix))]
    return err.kind() == io::ErrorKind::Unsupported;
}

/// Listens on `addr`, as mio's listener does, tuned first, with room for
/// `backlog` connections not yet accepted (`ZMQ_BACKLOG`). Where the
/// system has no IPv6, an IPv6 `addr` gives way to what `ipv4` returns.
pub(crate) fn listen_tcp(
    addr: SocketAddr,
    ipv4: impl FnOnce() -> io::Result<SocketAddr>,
    tuning: &TcpTuning,
    backlog: u32,
) -> io::Result<TcpListener> {
    let (socket, addr) = downgrading(addr, ipv4, |addr| tcp_socket(addr, tuning))?;
    #[cfg(unix)]
    socket.set_reuse_address(true)?;
    socket.bind(&addr.into())?;
    socket.listen(backlog.try_into().unwrap_or(i32::MAX))?;
    Ok(TcpListener::from_std(socket.into()))
}

/// Gives a listener that is already listening another backlog, as an `ipc`
/// one is by the time it is bound.
#[cfg(unix)]
pub(crate) fn set_backlog(listener: &impl std::os::fd::AsFd, backlog: u32) -> io::Result<()> {
    socket2::SockRef::from(listener).listen(backlog.try_into().unwrap_or(i32::MAX))
}

/// Starts a non-blocking connection to `addr`, tuned first, from `source`
/// if given, as libzmq does for `tcp://source;host:port`: reusing the
/// address, so that one source port can reach several servers. Where the
/// system has no IPv6, an IPv6 `addr` gives way to what `ipv4` returns.
/// Returns whether the connect is still under way, which libzmq
/// reports.
fn connect_tcp(
    source: Option<SocketAddr>,
    addr: SocketAddr,
    ipv4: impl FnOnce() -> io::Result<SocketAddr>,
    tuning: &TcpTuning,
) -> io::Result<(TcpStream, bool)> {
    let (socket, addr) = downgrading(addr, ipv4, |addr| tcp_socket(addr, tuning))?;
    if let Some(source) = source {
        socket.set_reuse_address(true)?;
        socket.bind(&of_family(source, addr).into())?;
    }
    let delayed = match socket.connect(&addr.into()) {
        Ok(()) => false,
        Err(err) if in_progress(&err) => true,
        Err(err) => return Err(err),
    };
    let stream = std::net::TcpStream::from(socket);
    #[cfg(not(unix))]
    let stream = mio::net::TcpStream::from_std(stream);
    Ok((stream, delayed))
}

/// `source` for a socket of `addr`'s family. The two differ where an IPv6
/// address gave way to an IPv4 one, and for a SOCKS proxy's source, which
/// is given before the socket says which family it resolves to: an IPv4
/// address and the same address mapped into IPv6 stand for each other, as
/// do the addresses of every interface.
fn of_family(source: SocketAddr, addr: SocketAddr) -> SocketAddr {
    let ip: IpAddr = match (source.ip(), addr.is_ipv6()) {
        (IpAddr::V4(ip), true) if ip.is_unspecified() => Ipv6Addr::UNSPECIFIED.into(),
        (IpAddr::V4(ip), true) => ip.to_ipv6_mapped().into(),
        (IpAddr::V6(ip), false) if ip.is_unspecified() => Ipv4Addr::UNSPECIFIED.into(),
        (IpAddr::V6(ip), false) => ip.to_canonical(),
        // Of the family already: as it is, with its scope.
        _ => return source,
    };
    SocketAddr::new(ip, source.port())
}

/// Whether a non-blocking connect failed only because it is under way.
fn in_progress(err: &io::Error) -> bool {
    #[cfg(unix)]
    if err.raw_os_error() == Some(libc::EINPROGRESS) {
        return true;
    }
    err.kind() == io::ErrorKind::WouldBlock
}

/// Nothing to clean up without `ipc://`.
#[cfg(not(unix))]
#[derive(Debug)]
pub(crate) enum IpcCleanup {}

#[cfg(not(unix))]
impl IpcCleanup {
    pub(crate) fn remove(&mut self) -> io::Result<()> {
        match *self {}
    }
}

/// Where a connecting session connects, and reconnects.
#[derive(Debug, Clone)]
pub(crate) enum Address {
    Tcp(SocketAddr),
    /// A host name or address, resolved for each attempt as libzmq
    /// resolves it, so a reconnect follows a name to a new address. Made
    /// from `source` if given, as libzmq's `tcp://source;host:port`.
    TcpHost {
        host: String,
        port: u16,
        source: Option<SocketAddr>,
    },
    #[cfg(unix)]
    Ipc(PathBuf),
    /// A name in Linux's abstract socket namespace, for `ipc://@name`.
    #[cfg(any(target_os = "linux", target_os = "android"))]
    IpcAbstract(String),
}

impl Address {
    /// What a SOCKS5 proxy is asked to connect to for this address, and
    /// how the proxy itself is reached; `None` unless it is a TCP one. A
    /// host name is left for the proxy to resolve, and a connect's source
    /// address is dropped, as libzmq drops it: the proxy's own is used.
    pub(crate) fn through(&self, proxy: &SocksProxy) -> Option<(Self, String, u16)> {
        let (host, port) = match self {
            Self::Tcp(addr) => (addr.ip().to_string(), addr.port()),
            Self::TcpHost { host, port, .. } => (host.clone(), *port),
            #[cfg(unix)]
            Self::Ipc(_) => return None,
            #[cfg(any(target_os = "linux", target_os = "android"))]
            Self::IpcAbstract(_) => return None,
        };
        let proxy = Self::TcpHost {
            host: proxy.host.clone(),
            port: proxy.port,
            source: proxy.source,
        };
        Some((proxy, host, port))
    }
}

impl fmt::Display for Address {
    /// The endpoint string, as libzmq writes it.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Tcp(addr) => write!(f, "tcp://{addr}"),
            Self::TcpHost { host, port, source } => {
                f.write_str("tcp://")?;
                if let Some(source) = source {
                    write!(f, "{source};")?;
                }
                if host.contains(':') {
                    write!(f, "[{host}]:{port}")
                } else {
                    write!(f, "{host}:{port}")
                }
            }
            #[cfg(unix)]
            Self::Ipc(path) => write!(f, "ipc://{}", path.display()),
            #[cfg(any(target_os = "linux", target_os = "android"))]
            Self::IpcAbstract(name) => write!(f, "ipc://@{name}"),
        }
    }
}

/// One connection's byte stream.
#[derive(Debug)]
pub(crate) enum Stream {
    Tcp(TcpStream),
    #[cfg(unix)]
    Unix(UnixStream),
}

/// A stream that [`Stream::connect`] started connecting.
#[derive(Debug)]
pub(crate) struct Connecting {
    pub(crate) stream: Stream,
    /// Whether the connect did not complete at once, as a `tcp` one
    /// never does: libzmq's `ZMQ_EVENT_CONNECT_DELAYED`.
    pub(crate) delayed: bool,
}

/// A listening socket.
#[derive(Debug)]
pub(crate) enum StreamListener {
    Tcp(TcpListener),
    #[cfg(unix)]
    Unix(UnixListener),
}

/// Forwards to the inner stream or listener.
macro_rules! delegate {
    ($self:ident, $inner:ident => $call:expr) => {
        match $self {
            Self::Tcp($inner) => $call,
            #[cfg(unix)]
            Self::Unix($inner) => $call,
        }
    };
}

impl Stream {
    /// Starts a non-blocking connection to `address`, a TCP one tuned
    /// first.
    pub(crate) fn connect(address: &Address, tuning: &TcpTuning) -> io::Result<Connecting> {
        let tcp = |(stream, delayed)| Connecting {
            stream: Self::Tcp(stream),
            delayed,
        };
        #[cfg(unix)]
        let unix = |stream: mio::net::UnixStream| Connecting {
            stream: Self::Unix(stream.into()),
            delayed: false,
        };
        match address {
            Address::Tcp(addr) => {
                let ipv4 = || resolve_tcp(&addr.ip().to_string(), addr.port(), false);
                connect_tcp(None, *addr, ipv4, tuning).map(tcp)
            }
            Address::TcpHost { host, port, source } => {
                let addr = resolve_tcp(host, *port, tuning.ipv6)?;
                let ipv4 = || resolve_tcp(host, *port, false);
                connect_tcp(*source, addr, ipv4, tuning).map(tcp)
            }
            #[cfg(unix)]
            Address::Ipc(path) => mio::net::UnixStream::connect(path).map(unix),
            #[cfg(any(target_os = "linux", target_os = "android"))]
            Address::IpcAbstract(name) => {
                mio::net::UnixStream::connect_addr(&ipc::abstract_addr(name)?).map(unix)
            }
        }
    }

    /// Appends up to `limit` octets to `buf`, as many as have arrived.
    /// Fails with `WouldBlock` if none have; `Ok(0)` is the end of the
    /// stream.
    pub(crate) fn read_appending(&mut self, buf: &mut Vec<u8>, limit: usize) -> io::Result<usize> {
        let before = buf.len();
        // A workaround for reading into uninitialized memory, which
        // `Read::read` cannot do: its buffer must be initialized, so a
        // fresh one costs a memset of every octet before the kernel
        // overwrites them. `Read::read_buf`, which takes uninitialized
        // memory, is unstable (rust-lang/rust#78485). `read_to_end` is
        // stable and reads into `buf`'s spare capacity through the
        // stream's own `read_buf`, which the standard TCP and Unix streams
        // implement without zeroing. `take` stops it at `limit`. On a
        // non-blocking stream it ends in `WouldBlock` once the socket is
        // drained, keeping what it read. Revisit once `read_buf` is stable.
        let result = delegate!(self, stream => (&*stream).take(limit as u64).read_to_end(buf));
        let read = buf.len() - before;
        match result {
            Err(err) if err.kind() == io::ErrorKind::WouldBlock && read > 0 => Ok(read),
            Err(err) => Err(err),
            Ok(_) => Ok(read),
        }
    }

    /// Whether a non-blocking connect has completed. Fails if it failed.
    pub(crate) fn finish_connect(&self) -> io::Result<bool> {
        // The peer is asked for before the error. A connection can fail
        // between the two, and of one that has, macOS says `EINVAL` for
        // its peer where Linux says `ENOTCONN`: asked for second, the
        // error is there to say why.
        let (connected, error) = match self {
            Self::Tcp(stream) => (stream.peer_addr().map(drop), stream.take_error()?),
            #[cfg(unix)]
            Self::Unix(stream) => (stream.peer_addr().map(drop), stream.take_error()?),
        };
        if let Some(err) = error {
            return Err(err);
        }
        match connected {
            Ok(()) => Ok(true),
            Err(err) if err.kind() == io::ErrorKind::NotConnected => Ok(false),
            Err(err) => Err(err),
        }
    }

    /// Sets a TCP stream's options, connecting or accepted, as libzmq's
    /// `tune_tcp_socket` and `tune_tcp_keepalives`: Nagle off, as batching
    /// happens in the encoder, and keepalive probes if asked for. An
    /// accepted stream is given the type of service and the priority here, as libzmq's
    /// listener gives it. Failures leave the system's defaults.
    pub(crate) fn tune(&self, keepalive: Option<&TcpKeepalive>, tuning: &TcpTuning) {
        let Self::Tcp(stream) = self else {
            return;
        };
        let _ = stream.set_nodelay(true);
        tuning.set_type_of_service(&socket2::SockRef::from(stream));
        tuning.set_priority(&socket2::SockRef::from(stream));
        let Some(keepalive) = keepalive else {
            return;
        };
        let mut params = socket2::TcpKeepalive::new();
        if let Some(idle) = keepalive.idle {
            params = params.with_time(idle);
        }
        #[cfg(any(
            target_os = "linux",
            target_os = "android",
            target_os = "macos",
            target_os = "ios",
            target_os = "freebsd",
            target_os = "windows",
        ))]
        {
            if let Some(interval) = keepalive.interval {
                params = params.with_interval(interval);
            }
            if let Some(count) = keepalive.count {
                params = params.with_retries(count);
            }
        }
        let _ = socket2::SockRef::from(stream).set_tcp_keepalive(&params);
    }

    /// Sets what libzmq sets only once a TCP stream is connected, or
    /// accepted: how long sent data may go unacknowledged. Set sooner,
    /// it would limit the connect too, which `ZMQ_CONNECT_TIMEOUT` does.
    pub(crate) fn tune_connected(&self, tuning: &TcpTuning) {
        #[cfg(any(target_os = "linux", target_os = "android"))]
        if let Self::Tcp(stream) = self
            && let Some(limit) = tuning.max_retransmit.filter(|limit| !limit.is_zero())
        {
            let _ = socket2::SockRef::from(stream).set_tcp_user_timeout(Some(limit));
        }
        #[cfg(not(any(target_os = "linux", target_os = "android")))]
        let _ = tuning;
    }

    /// Our end and the peer's as libzmq's monitor names them: a TCP
    /// address as an endpoint, and `ipc://` for an `ipc` stream, whose
    /// ends have no name of their own. `None` for an address the system
    /// will not tell.
    pub(crate) fn ends(&self) -> (Option<String>, Option<String>) {
        match self {
            Self::Tcp(stream) => {
                let endpoint = |addr: io::Result<SocketAddr>| Some(format!("tcp://{}", addr.ok()?));
                (endpoint(stream.local_addr()), endpoint(stream.peer_addr()))
            }
            #[cfg(unix)]
            Self::Unix(_) => (Some("ipc://".to_owned()), Some("ipc://".to_owned())),
        }
    }

    /// The connection's descriptor, which libzmq's deprecated `ZMQ_SRCFD`
    /// gives for a message.
    #[cfg(unix)]
    pub(crate) fn raw_fd(&self) -> std::os::fd::RawFd {
        delegate!(self, stream => stream.as_raw_fd())
    }

    /// The peer's address as libzmq's engine has it, for ZAP and for
    /// `Peer-Address`: its IP for TCP. For IPC on Linux, `localhost` and
    /// the peer's user, group and process ids, as a libzmq built against
    /// glibc gives; nothing elsewhere.
    pub(crate) fn zap_address(&self) -> String {
        match self {
            Self::Tcp(stream) => stream
                .peer_addr()
                .map(|addr| addr.ip().to_string())
                .unwrap_or_default(),
            #[cfg(unix)]
            Self::Unix(stream) => unix_peer_address(stream),
        }
    }
}

/// As libzmq's `get_peer_address`: the name glibc's `getnameinfo` gives
/// every Unix socket, then `SO_PEERCRED`'s `:uid:gid:pid` if it can be read.
#[cfg(target_os = "linux")]
fn unix_peer_address(stream: &UnixStream) -> String {
    use std::fmt::Write as _;

    let mut address = String::from("localhost");
    if let Ok(peer) = rustix::net::sockopt::socket_peercred(stream) {
        let (uid, gid, pid) = (
            peer.uid.as_raw(),
            peer.gid.as_raw(),
            peer.pid.as_raw_nonzero(),
        );
        let _ = write!(address, ":{uid}:{gid}:{pid}");
    }
    address
}

#[cfg(all(unix, not(target_os = "linux")))]
fn unix_peer_address(_stream: &UnixStream) -> String {
    String::new()
}

impl StreamListener {
    /// Takes the next waiting connection.
    pub(crate) fn accept(&self) -> io::Result<Stream> {
        match self {
            Self::Tcp(listener) => listener
                .accept()
                .map(|(stream, _)| Stream::Tcp(stream.into())),
            #[cfg(unix)]
            Self::Unix(listener) => listener
                .accept()
                .map(|(stream, _)| Stream::Unix(stream.into())),
        }
    }
}

impl Read for Stream {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        delegate!(self, stream => stream.read(buf))
    }
}

impl Write for Stream {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        delegate!(self, stream => stream.write(buf))
    }

    // Forwarded: the default writes only the first slice.
    fn write_vectored(&mut self, bufs: &[io::IoSlice<'_>]) -> io::Result<usize> {
        delegate!(self, stream => stream.write_vectored(bufs))
    }

    fn flush(&mut self) -> io::Result<()> {
        delegate!(self, stream => stream.flush())
    }
}

/// Registered by descriptor on Unix, where the streams are the standard
/// library's.
#[cfg(unix)]
impl Source for Stream {
    fn register(
        &mut self,
        registry: &Registry,
        token: Token,
        interests: Interest,
    ) -> io::Result<()> {
        let fd = delegate!(self, stream => stream.as_raw_fd());
        SourceFd(&fd).register(registry, token, interests)
    }

    fn reregister(
        &mut self,
        registry: &Registry,
        token: Token,
        interests: Interest,
    ) -> io::Result<()> {
        let fd = delegate!(self, stream => stream.as_raw_fd());
        SourceFd(&fd).reregister(registry, token, interests)
    }

    fn deregister(&mut self, registry: &Registry) -> io::Result<()> {
        let fd = delegate!(self, stream => stream.as_raw_fd());
        SourceFd(&fd).deregister(registry)
    }
}

#[cfg(not(unix))]
impl Source for Stream {
    fn register(
        &mut self,
        registry: &Registry,
        token: Token,
        interests: Interest,
    ) -> io::Result<()> {
        delegate!(self, stream => stream.register(registry, token, interests))
    }

    fn reregister(
        &mut self,
        registry: &Registry,
        token: Token,
        interests: Interest,
    ) -> io::Result<()> {
        delegate!(self, stream => stream.reregister(registry, token, interests))
    }

    fn deregister(&mut self, registry: &Registry) -> io::Result<()> {
        delegate!(self, stream => stream.deregister(registry))
    }
}

impl Source for StreamListener {
    fn register(
        &mut self,
        registry: &Registry,
        token: Token,
        interests: Interest,
    ) -> io::Result<()> {
        delegate!(self, listener => listener.register(registry, token, interests))
    }

    fn reregister(
        &mut self,
        registry: &Registry,
        token: Token,
        interests: Interest,
    ) -> io::Result<()> {
        delegate!(self, listener => listener.reregister(registry, token, interests))
    }

    fn deregister(&mut self, registry: &Registry) -> io::Result<()> {
        delegate!(self, listener => listener.deregister(registry))
    }
}

#[cfg(unix)]
mod ipc {
    //! Binding `ipc://` paths, and removing them again.

    use std::fs;
    use std::io;
    use std::os::unix::fs::{FileTypeExt, MetadataExt};
    use std::path::{Path, PathBuf};
    use std::sync::atomic::{AtomicU64, Ordering};

    use mio::net::UnixListener;

    /// Removes a bound socket's file when its listener closes, and the
    /// directory a wildcard bind made for it. Only the file this bind
    /// created is removed: if something else has replaced it since, it
    /// stays.
    #[derive(Debug)]
    pub(crate) struct IpcCleanup {
        path: PathBuf,
        /// The file's device and inode when we created it.
        identity: (u64, u64),
        temp_dir: Option<PathBuf>,
        /// Whether [`remove`](Self::remove) has run.
        removed: bool,
    }

    impl IpcCleanup {
        /// Removes the file, and the directory of a wildcard bind, once.
        /// Fails only for a wildcard bind, whose file or directory could
        /// not be removed: libzmq reports that, and nothing for a file it
        /// was given the path of.
        pub(crate) fn remove(&mut self) -> io::Result<()> {
            if std::mem::replace(&mut self.removed, true) {
                return Ok(());
            }
            let file = match fs::symlink_metadata(&self.path) {
                Ok(metadata) if (metadata.dev(), metadata.ino()) == self.identity => {
                    fs::remove_file(&self.path)
                }
                Ok(_) => Ok(()),
                Err(err) => Err(err),
            };
            let Some(dir) = &self.temp_dir else {
                return Ok(());
            };
            let dir = fs::remove_dir(dir);
            file.and(dir)
        }
    }

    impl Drop for IpcCleanup {
        fn drop(&mut self) {
            let _ = self.remove();
        }
    }

    /// Binds a Unix domain socket at `path`.
    ///
    /// libzmq unlinks whatever is at `path` first. We remove only a socket
    /// file nobody is listening on, as a crashed process leaves behind; a
    /// live socket or any other file is `AddrInUse`.
    pub(crate) fn bind_ipc(path: &Path) -> io::Result<(UnixListener, IpcCleanup)> {
        if let Ok(metadata) = fs::symlink_metadata(path) {
            let stale = metadata.file_type().is_socket()
                && std::os::unix::net::UnixStream::connect(path)
                    .is_err_and(|err| err.kind() == io::ErrorKind::ConnectionRefused);
            if !stale {
                return Err(io::Error::new(
                    io::ErrorKind::AddrInUse,
                    format!("{} is in use", path.display()),
                ));
            }
            fs::remove_file(path)?;
        }
        let listener = UnixListener::bind(path)?;
        let metadata = fs::symlink_metadata(path)?;
        let cleanup = IpcCleanup {
            path: path.to_owned(),
            identity: (metadata.dev(), metadata.ino()),
            temp_dir: None,
            removed: false,
        };
        Ok((listener, cleanup))
    }

    /// `name` in the abstract namespace. Fails if it is too long for
    /// `sun_path`.
    #[cfg(any(target_os = "linux", target_os = "android"))]
    pub(crate) fn abstract_addr(name: &str) -> io::Result<std::os::unix::net::SocketAddr> {
        #[cfg(target_os = "android")]
        use std::os::android::net::SocketAddrExt;
        #[cfg(target_os = "linux")]
        use std::os::linux::net::SocketAddrExt;
        std::os::unix::net::SocketAddr::from_abstract_name(name)
    }

    /// Binds `name` in the abstract namespace, for `ipc://@name`. There is
    /// no file, so nothing is stale and nothing needs removing: the kernel
    /// refuses a live name and frees it when the listener closes.
    #[cfg(any(target_os = "linux", target_os = "android"))]
    pub(crate) fn bind_ipc_abstract(name: &str) -> io::Result<UnixListener> {
        UnixListener::bind_addr(&abstract_addr(name)?)
    }

    /// Binds a socket at a fresh path in a new temporary directory, for an
    /// `ipc://*` endpoint, as libzmq does.
    pub(crate) fn bind_ipc_anywhere() -> io::Result<(UnixListener, IpcCleanup, PathBuf)> {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let base = std::env::temp_dir();
        let dir = loop {
            let dir = base.join(format!(
                "zmq-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            ));
            match fs::create_dir(&dir) {
                Ok(()) => break dir,
                Err(err) if err.kind() == io::ErrorKind::AlreadyExists => {}
                Err(err) => return Err(err),
            }
        };
        let path = dir.join("socket");
        match bind_ipc(&path) {
            Ok((listener, mut cleanup)) => {
                cleanup.temp_dir = Some(dir);
                Ok((listener, cleanup, path))
            }
            Err(err) => {
                let _ = fs::remove_dir(&dir);
                Err(err)
            }
        }
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use std::time::Duration;

    fn pair() -> (Stream, UnixStream) {
        let (ours, theirs) = UnixStream::pair().unwrap();
        ours.set_nonblocking(true).unwrap();
        (Stream::Unix(ours), theirs)
    }

    /// For a bind or connect that has no IPv4 address to fall back to.
    fn no_ipv4() -> io::Result<SocketAddr> {
        Err(io::ErrorKind::Unsupported.into())
    }

    fn addr(written: &str) -> SocketAddr {
        written.parse().unwrap()
    }

    fn ipv6_available() -> bool {
        std::net::TcpListener::bind("[::1]:0").is_ok()
    }

    #[test]
    fn without_ipv6_an_address_resolves_only_to_ipv4() {
        assert_eq!(
            resolve_tcp("127.0.0.1", 7, false).unwrap(),
            addr("127.0.0.1:7")
        );
        assert!(resolve_tcp("::1", 7, false).is_err());
        // As glibc resolves it for libzmq.
        assert_eq!(
            resolve_tcp("::ffff:127.0.0.1", 7, false).unwrap(),
            addr("127.0.0.1:7")
        );
    }

    #[test]
    fn with_ipv6_an_ipv4_address_is_mapped_into_ipv6() {
        assert_eq!(
            resolve_tcp("127.0.0.1", 7, true).unwrap(),
            addr("[::ffff:127.0.0.1]:7")
        );
        assert_eq!(resolve_tcp("::1", 7, true).unwrap(), addr("[::1]:7"));
    }

    #[test]
    fn a_name_resolves_to_the_family_asked_for() {
        assert!(resolve_tcp("localhost", 7, false).unwrap().is_ipv4());
        assert!(resolve_tcp("localhost", 7, true).unwrap().is_ipv6());
    }

    #[cfg(any(target_os = "linux", target_os = "android"))]
    #[test]
    fn an_interface_is_its_address_of_the_family_asked_for() {
        assert_eq!(interface_addr("lo", 7, false), Some(addr("127.0.0.1:7")));
        if ipv6_available() {
            assert_eq!(interface_addr("lo", 7, true), Some(addr("[::1]:7")));
        }
        assert_eq!(interface_addr("no-such-interface", 7, false), None);
        assert_eq!(interface_addr("no-such-interface", 7, true), None);
    }

    #[test]
    fn only_a_link_local_address_is_scoped_to_its_interface() {
        let link_local = scoped("fe80::1".parse().unwrap(), 7, 3);
        assert_eq!(
            link_local,
            SocketAddr::V6(SocketAddrV6::new("fe80::1".parse().unwrap(), 7, 0, 3))
        );
        assert_eq!(scoped("::1".parse().unwrap(), 7, 3), addr("[::1]:7"));
        assert_eq!(
            scoped("2001:db8::1".parse().unwrap(), 7, 3),
            addr("[2001:db8::1]:7")
        );
        assert_eq!(
            scoped("127.0.0.1".parse().unwrap(), 7, 3),
            addr("127.0.0.1:7")
        );
    }

    /// Opens as a system without IPv6 does.
    fn without_ipv6(addr: SocketAddr) -> io::Result<SocketAddr> {
        if addr.is_ipv6() {
            Err(io::Error::from_raw_os_error(libc::EAFNOSUPPORT))
        } else {
            Ok(addr)
        }
    }

    #[test]
    fn a_system_without_ipv6_is_given_the_ipv4_address() {
        let ipv4 = addr("127.0.0.1:7");
        let opened = downgrading(addr("[::1]:7"), || Ok(ipv4), without_ipv6).unwrap();
        assert_eq!(opened, (ipv4, ipv4));
    }

    #[test]
    fn a_system_without_ipv6_fails_as_the_ipv4_address_does() {
        let unresolved = || Err(io::ErrorKind::NotFound.into());
        let err = downgrading(addr("[::1]:7"), unresolved, without_ipv6).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::NotFound);
    }

    #[test]
    fn only_a_missing_ipv6_gives_way_to_ipv4() {
        let never = || -> io::Result<SocketAddr> { panic!("asked for an IPv4 address") };
        let in_use = |_| -> io::Result<()> { Err(io::ErrorKind::AddrInUse.into()) };
        let err = downgrading(addr("[::1]:7"), never, in_use).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::AddrInUse);

        let no_family =
            |_| -> io::Result<()> { Err(io::Error::from_raw_os_error(libc::EAFNOSUPPORT)) };
        let err = downgrading(addr("127.0.0.1:7"), never, no_family).unwrap_err();
        assert_eq!(err.raw_os_error(), Some(libc::EAFNOSUPPORT));

        let opened = downgrading(addr("[::1]:7"), never, Ok).unwrap();
        assert_eq!(opened, (addr("[::1]:7"), addr("[::1]:7")));
    }

    #[test]
    fn a_source_is_of_the_family_of_the_address_it_connects_to() {
        let ipv4 = addr("127.0.0.1:7");
        for (source, of_ipv4) in [
            ("[::ffff:127.0.0.1]:9", "127.0.0.1:9"),
            ("[::]:9", "0.0.0.0:9"),
            ("127.0.0.1:9", "127.0.0.1:9"),
        ] {
            assert_eq!(of_family(addr(source), ipv4), addr(of_ipv4), "{source}");
        }
        let ipv6 = addr("[::1]:7");
        for (source, of_ipv6) in [
            ("127.0.0.1:9", "[::ffff:127.0.0.1]:9"),
            ("0.0.0.0:9", "[::]:9"),
            ("[::ffff:127.0.0.1]:9", "[::ffff:127.0.0.1]:9"),
            ("[::1]:9", "[::1]:9"),
        ] {
            assert_eq!(of_family(addr(source), ipv6), addr(of_ipv6), "{source}");
        }
        // A link-local source keeps the interface it is scoped to.
        let scoped = SocketAddr::V6(SocketAddrV6::new("fe80::1".parse().unwrap(), 9, 0, 3));
        assert_eq!(of_family(scoped, ipv6), scoped);
    }

    #[test]
    fn a_host_is_resolved_for_the_connection_as_the_tuning_says() {
        if !ipv6_available() {
            return;
        }
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = Address::TcpHost {
            host: "127.0.0.1".to_owned(),
            port: listener.local_addr().unwrap().port(),
            source: None,
        };
        for ipv6 in [false, true] {
            let tuning = TcpTuning {
                ipv6,
                ..TcpTuning::default()
            };
            let Stream::Tcp(tcp) = Stream::connect(&address, &tuning).unwrap().stream else {
                unreachable!()
            };
            let (_accepted, peer) = listener.accept().unwrap();
            assert!(peer.ip().is_loopback());
            assert_eq!(tcp.local_addr().unwrap().is_ipv6(), ipv6);
        }
    }

    #[test]
    fn read_appending_stops_at_the_limit_and_keeps_what_it_read() {
        let (mut stream, mut peer) = pair();
        peer.write_all(&[1; 100]).unwrap();
        let mut buf = vec![9];
        assert_eq!(stream.read_appending(&mut buf, 60).unwrap(), 60);
        assert_eq!(buf.len(), 61);
        assert_eq!(
            stream.read_appending(&mut buf, 60).unwrap(),
            40,
            "then what has arrived"
        );
        assert_eq!(buf, [&[9][..], &[1; 100]].concat());
        let err = stream.read_appending(&mut buf, 60).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::WouldBlock, "nothing more yet");
        drop(peer);
        assert_eq!(
            stream.read_appending(&mut buf, 60).unwrap(),
            0,
            "end of stream"
        );
    }

    /// A refusal can arrive between the two things `finish_connect` asks
    /// the socket. macOS then says `EINVAL` of the peer, which is not a
    /// refusal and was retried where `ReconnectStop` says not to.
    #[test]
    fn a_refused_connection_fails_as_refused_whenever_it_is_asked_about() {
        let addr = zmq_test_ports::free_port();
        for attempt in 0..200 {
            let connecting = connect_tcp(None, addr, no_ipv4, &TcpTuning::default());
            let err = match connecting.map(|(stream, _)| Stream::Tcp(stream)) {
                Err(err) => err,
                Ok(stream) => loop {
                    match stream.finish_connect() {
                        Ok(false) => {}
                        Ok(true) => panic!("connected to a port nothing listens on"),
                        Err(err) => break err,
                    }
                },
            };
            assert_eq!(
                err.kind(),
                io::ErrorKind::ConnectionRefused,
                "attempt {attempt}: {err}"
            );
        }
    }

    #[test]
    fn tuning_turns_nagle_off_and_keepalive_on() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let stream = Stream::Tcp(TcpStream::connect(listener.local_addr().unwrap()).unwrap());
        let Stream::Tcp(tcp) = &stream else {
            unreachable!("made as TCP");
        };
        stream.tune(
            Some(&TcpKeepalive {
                idle: Some(Duration::from_secs(30)),
                interval: Some(Duration::from_secs(5)),
                count: Some(4),
            }),
            &TcpTuning::default(),
        );
        let socket = socket2::SockRef::from(tcp);
        assert!(socket.tcp_nodelay().unwrap());
        assert!(socket.keepalive().unwrap());
        assert_eq!(
            socket.tcp_keepalive_time().unwrap(),
            Duration::from_secs(30)
        );
        assert_eq!(
            socket.tcp_keepalive_interval().unwrap(),
            Duration::from_secs(5)
        );
        assert_eq!(socket.tcp_keepalive_retries().unwrap(), 4);
    }

    fn serviced(type_of_service: u8) -> TcpTuning {
        TcpTuning {
            type_of_service,
            ..TcpTuning::default()
        }
    }

    #[test]
    fn a_connection_and_its_listener_carry_the_type_of_service() {
        let listener = listen_tcp(
            "127.0.0.1:0".parse().unwrap(),
            no_ipv4,
            &serviced(0x28),
            100,
        )
        .unwrap();
        assert_eq!(socket2::SockRef::from(&listener).tos_v4().unwrap(), 0x28);

        let address = Address::Tcp(listener.local_addr().unwrap());
        let Stream::Tcp(tcp) = Stream::connect(&address, &serviced(0x58)).unwrap().stream else {
            unreachable!("made as TCP");
        };
        assert_eq!(socket2::SockRef::from(&tcp).tos_v4().unwrap(), 0x58);
    }

    #[cfg(unix)]
    #[test]
    fn an_accepted_stream_is_given_the_type_of_service() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let _client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let (accepted, _) = listener.accept().unwrap();
        let stream = Stream::Tcp(accepted);
        stream.tune(None, &serviced(0x28));
        let Stream::Tcp(tcp) = &stream else {
            unreachable!("made as TCP");
        };
        assert_eq!(socket2::SockRef::from(tcp).tos_v4().unwrap(), 0x28);
    }

    #[test]
    fn an_ipv6_connection_carries_the_traffic_class() {
        let Ok(listener) = listen_tcp("[::1]:0".parse().unwrap(), no_ipv4, &serviced(0x28), 100)
        else {
            return; // no IPv6 here
        };
        assert_eq!(socket2::SockRef::from(&listener).tclass_v6().unwrap(), 0x28);
    }

    #[cfg(any(target_os = "linux", target_os = "android"))]
    #[test]
    fn a_socket_is_bound_to_its_device() {
        let tuning = TcpTuning {
            bind_to_device: Some("lo".to_owned()),
            ..TcpTuning::default()
        };
        let listener = match listen_tcp("127.0.0.1:0".parse().unwrap(), no_ipv4, &tuning, 100) {
            Ok(listener) => listener,
            // Before Linux 5.7 this takes CAP_NET_RAW.
            Err(err) if err.kind() == io::ErrorKind::PermissionDenied => return,
            Err(err) => panic!("{err}"),
        };
        assert_eq!(
            socket2::SockRef::from(&listener).device().unwrap(),
            Some(b"lo".to_vec())
        );

        let address = Address::Tcp(listener.local_addr().unwrap());
        let Stream::Tcp(tcp) = Stream::connect(&address, &tuning).unwrap().stream else {
            unreachable!("made as TCP");
        };
        assert_eq!(
            socket2::SockRef::from(&tcp).device().unwrap(),
            Some(b"lo".to_vec())
        );
    }

    #[cfg(any(target_os = "linux", target_os = "android"))]
    #[test]
    fn a_device_that_does_not_exist_fails_the_bind_and_the_connect() {
        let tuning = TcpTuning {
            bind_to_device: Some("no-such-device".to_owned()),
            ..TcpTuning::default()
        };
        let addr = "127.0.0.1:0".parse().unwrap();
        assert!(listen_tcp(addr, no_ipv4, &tuning, 100).is_err());
        assert!(Stream::connect(&Address::Tcp(addr), &tuning).is_err());
    }

    /// Raising it takes CAP_NET_ADMIN, so only that it is harmless is
    /// checked, and that it took if it was permitted.
    #[cfg(target_os = "linux")]
    #[test]
    fn busy_polling_is_set_where_permitted() {
        let tuning = TcpTuning {
            busy_poll: Some(Duration::from_micros(50)),
            ..TcpTuning::default()
        };
        let listener = listen_tcp("127.0.0.1:0".parse().unwrap(), no_ipv4, &tuning, 100).unwrap();
        let set = socket2::SockRef::from(&listener).busy_poll().unwrap();
        assert!(set == 50 || set == 0, "{set}");
    }

    #[test]
    fn a_socket_s_buffers_are_those_asked_for() {
        // The system rounds, and Linux doubles, what it is given: a
        // larger request is told from a smaller one. macOS gives a socket
        // other sizes once it is connected, 65328 and 326640 for 16384 and
        // 32768: each is read of a connection that is up, so that like
        // is told from like, and held only to be the larger.
        let sizes = |octets| {
            let tuning = TcpTuning {
                send_buffer: Some(octets),
                recv_buffer: Some(octets * 2),
                ..TcpTuning::default()
            };
            let listener =
                listen_tcp("127.0.0.1:0".parse().unwrap(), no_ipv4, &tuning, 100).unwrap();
            let address = Address::Tcp(listener.local_addr().unwrap());
            let Stream::Tcp(tcp) = Stream::connect(&address, &tuning).unwrap().stream else {
                unreachable!("made as TCP");
            };
            // Accepted, so up at both ends.
            let started = std::time::Instant::now();
            let _accepted = loop {
                match listener.accept() {
                    Ok(accepted) => break accepted,
                    Err(err) if err.kind() == io::ErrorKind::WouldBlock => {
                        assert!(started.elapsed() < Duration::from_secs(5), "not accepted");
                        std::thread::sleep(Duration::from_millis(1));
                    }
                    Err(err) => panic!("{err}"),
                }
            };
            let (listener, tcp) = (
                socket2::SockRef::from(&listener),
                socket2::SockRef::from(&tcp),
            );
            [
                listener.send_buffer_size().unwrap(),
                listener.recv_buffer_size().unwrap(),
                tcp.send_buffer_size().unwrap(),
                tcp.recv_buffer_size().unwrap(),
            ]
        };
        let (small, large) = (sizes(16 * 1024), sizes(64 * 1024));
        for (small, large) in small.into_iter().zip(large) {
            assert!(small >= 16 * 1024, "{small}");
            assert!(large > small, "{large} after {small}");
        }
        // The receive buffer is its own, twice the send buffer here: just
        // that on a listener, which no connection changes.
        assert_eq!(large[1], large[0] * 2);
        assert!(large[3] > large[2], "{large:?}");
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn a_socket_has_the_priority_asked_for() {
        // Up to 6 takes no privilege.
        let tuning = TcpTuning {
            priority: 6,
            ..TcpTuning::default()
        };
        let listener = listen_tcp("127.0.0.1:0".parse().unwrap(), no_ipv4, &tuning, 100).unwrap();
        assert_eq!(socket2::SockRef::from(&listener).priority().unwrap(), 6);
        let address = Address::Tcp(listener.local_addr().unwrap());
        let Stream::Tcp(tcp) = Stream::connect(&address, &tuning).unwrap().stream else {
            unreachable!("made as TCP");
        };
        assert_eq!(socket2::SockRef::from(&tcp).priority().unwrap(), 6);

        // An accepted stream is given it when tuned, as libzmq's listener
        // gives it, whatever its listener had.
        let plain = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let _client = std::net::TcpStream::connect(plain.local_addr().unwrap()).unwrap();
        let accepted = Stream::Tcp(TcpStream::from(plain.accept().unwrap().0));
        let Stream::Tcp(tcp) = &accepted else {
            unreachable!("made as TCP");
        };
        assert_eq!(socket2::SockRef::from(tcp).priority().unwrap(), 0);
        accepted.tune(None, &tuning);
        assert_eq!(socket2::SockRef::from(tcp).priority().unwrap(), 6);
    }

    /// libzmq aborts there.
    #[cfg(target_os = "linux")]
    #[test]
    fn a_priority_the_system_refuses_is_harmless() {
        let tuning = TcpTuning {
            priority: 7,
            ..TcpTuning::default()
        };
        let listener = listen_tcp("127.0.0.1:0".parse().unwrap(), no_ipv4, &tuning, 100).unwrap();
        // Taken with CAP_NET_ADMIN, and left alone without.
        let set = socket2::SockRef::from(&listener).priority().unwrap();
        assert!(set == 7 || set == 0, "{set}");
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn unacknowledged_data_is_limited_only_once_connected() {
        let limit = Duration::from_millis(2500);
        let tuning = TcpTuning {
            max_retransmit: Some(limit),
            ..TcpTuning::default()
        };
        let listener = listen_tcp("127.0.0.1:0".parse().unwrap(), no_ipv4, &tuning, 100).unwrap();
        let address = Address::Tcp(listener.local_addr().unwrap());
        let stream = Stream::connect(&address, &tuning).unwrap().stream;
        let Stream::Tcp(tcp) = &stream else {
            unreachable!("made as TCP");
        };
        let socket = socket2::SockRef::from(tcp);
        // Set before, it would end the connect as well.
        stream.tune(None, &tuning);
        assert_eq!(socket.tcp_user_timeout().unwrap(), None);
        stream.tune_connected(&tuning);
        assert_eq!(socket.tcp_user_timeout().unwrap(), Some(limit));

        // Zero and none both leave the system's.
        for none in [Some(Duration::ZERO), None] {
            let stream = Stream::connect(&address, &TcpTuning::default())
                .unwrap()
                .stream;
            let Stream::Tcp(tcp) = &stream else {
                unreachable!("made as TCP");
            };
            stream.tune_connected(&TcpTuning {
                max_retransmit: none,
                ..TcpTuning::default()
            });
            assert_eq!(
                socket2::SockRef::from(tcp).tcp_user_timeout().unwrap(),
                None
            );
        }
    }

    #[test]
    fn keepalive_stays_off_unless_asked_for() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let stream = Stream::Tcp(TcpStream::connect(listener.local_addr().unwrap()).unwrap());
        let Stream::Tcp(tcp) = &stream else {
            unreachable!("made as TCP");
        };
        stream.tune(None, &TcpTuning::default());
        let socket = socket2::SockRef::from(tcp);
        assert!(socket.tcp_nodelay().unwrap());
        assert!(!socket.keepalive().unwrap());
    }

    #[test]
    fn a_tcp_connect_is_under_way_and_its_ends_are_both_addresses() {
        let tuning = TcpTuning::default();
        let listener = listen_tcp("127.0.0.1:0".parse().unwrap(), no_ipv4, &tuning, 100).unwrap();
        let server = listener.local_addr().unwrap();
        let Connecting { stream, delayed } =
            Stream::connect(&Address::Tcp(server), &tuning).unwrap();
        assert!(delayed);
        let accepted = loop {
            match listener.accept() {
                Ok((accepted, _)) => break Stream::Tcp(accepted.into()),
                Err(err) if err.kind() == io::ErrorKind::WouldBlock => {
                    std::thread::sleep(Duration::from_millis(1));
                }
                Err(err) => panic!("{err}"),
            }
        };
        let server = format!("tcp://{server}");
        let client = stream.ends().0.expect("the client's own address");
        assert_ne!(client, server);
        assert_eq!(stream.ends(), (Some(client.clone()), Some(server.clone())));
        assert_eq!(accepted.ends(), (Some(server), Some(client)));
    }

    #[test]
    fn an_ipc_connect_is_made_at_once_and_its_ends_have_no_name() {
        let (_listener, _cleanup, path) = ipc::bind_ipc_anywhere().unwrap();
        let Connecting { stream, delayed } =
            Stream::connect(&Address::Ipc(path), &TcpTuning::default()).unwrap();
        assert!(!delayed);
        let nameless = Some("ipc://".to_owned());
        assert_eq!(stream.ends(), (nameless.clone(), nameless));
    }

    #[test]
    fn a_wildcard_bind_s_file_and_directory_are_removed_once() {
        let (_listener, mut cleanup, path) = ipc::bind_ipc_anywhere().unwrap();
        let dir = path.parent().unwrap().to_owned();
        assert!(cleanup.remove().is_ok());
        assert!(!dir.exists());
        // Something else at the path now is not ours to remove.
        std::fs::create_dir(&dir).unwrap();
        std::fs::write(&path, b"").unwrap();
        assert!(cleanup.remove().is_ok());
        drop(cleanup);
        assert!(path.exists());
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// libzmq's `ZMQ_EVENT_CLOSE_FAILED` is this error.
    #[test]
    fn a_wildcard_bind_whose_file_is_gone_fails_to_be_removed() {
        let (_listener, mut cleanup, path) = ipc::bind_ipc_anywhere().unwrap();
        std::fs::remove_file(&path).unwrap();
        let err = cleanup.remove().unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::NotFound);
        // The directory made for it goes all the same.
        assert!(!path.parent().unwrap().exists());
    }

    #[test]
    fn a_wildcard_bind_whose_directory_is_not_empty_fails_to_be_removed() {
        let (_listener, mut cleanup, path) = ipc::bind_ipc_anywhere().unwrap();
        let dir = path.parent().unwrap().to_owned();
        std::fs::write(dir.join("other"), b"").unwrap();
        assert!(cleanup.remove().is_err());
        assert!(!path.exists());
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// A file at a path we were given is not reported, as libzmq leaves
    /// it.
    #[test]
    fn a_named_bind_whose_file_is_gone_is_removed_without_complaint() {
        let dir = std::env::temp_dir().join(format!("zmq-core-gone-{}", std::process::id()));
        std::fs::create_dir(&dir).unwrap();
        let path = dir.join("socket");
        let (_listener, mut cleanup) = ipc::bind_ipc(&path).unwrap();
        std::fs::remove_file(&path).unwrap();
        assert!(cleanup.remove().is_ok());
        std::fs::remove_dir(&dir).unwrap();
    }
}
