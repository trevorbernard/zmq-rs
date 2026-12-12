//! Endpoint strings, as libzmq writes them: `tcp://host:port`,
//! `ipc://path`, `ipc://@name` (Linux, Android) and `inproc://name`.

use std::borrow::Cow;
use std::fmt;
use std::io;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::path::PathBuf;

/// Why making a socket, binding or connecting failed.
#[derive(Debug)]
#[non_exhaustive]
pub enum Error {
    /// The endpoint is not `transport://address`, or the address is
    /// malformed for its transport (libzmq's `EINVAL`).
    InvalidEndpoint(String),
    /// The transport is not supported (yet) (libzmq's `EPROTONOSUPPORT`).
    UnsupportedTransport(String),
    /// The transport is not one this type of socket can use this way:
    /// over `udp`, only a DISH binds and only a RADIO connects (libzmq's
    /// `ENOCOMPATPROTO`).
    IncompatibleTransport(String),
    /// The endpoint to bind names no interface, address or host of this
    /// machine (libzmq's `ENODEV`).
    NoSuchDevice(String),
    /// The `ipc` endpoint's path or name is too long for a Unix socket
    /// address (libzmq's `ENAMETOOLONG`).
    NameTooLong(String),
    /// The operating system refused, e.g. the address is in use.
    Io(io::Error),
    /// The socket is not bound or connected there, for
    /// [`Socket::unbind`](crate::Socket::unbind) and
    /// [`Socket::disconnect`](crate::Socket::disconnect).
    UnknownEndpoint(String),
    /// The context was shut down (libzmq's `ETERM`).
    Terminated,
    /// Another peer of the socket has that routing id, for
    /// [`Socket::connect_with_routing_id`](crate::Socket::connect_with_routing_id).
    RoutingIdInUse,
    /// The context has no I/O thread, so only `inproc` can be bound or
    /// connected to (libzmq's `EMTHREAD`).
    NoIoThread,
    /// The context has as many sockets open as it may have
    /// ([`Context::set_max_sockets`](crate::Context::set_max_sockets);
    /// libzmq's `EMFILE`).
    TooManySockets,
    /// The socket's `immediate` option is set, with which a peer cannot be
    /// named before its connection is up, for `connect_peer` (libzmq's
    /// `EFAULT`).
    Immediate,
}

impl From<crate::Terminated> for Error {
    fn from(_: crate::Terminated) -> Self {
        Self::Terminated
    }
}

/// Where a socket is bound, as [`Socket::bind`](crate::Socket::bind)
/// reports it. Displays as an endpoint string another socket can connect
/// to.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum Endpoint {
    /// A TCP address, with the actual port when bound to `*`.
    Tcp(SocketAddr),
    /// A Unix domain socket's path, for `ipc://`. Unix only.
    Ipc(PathBuf),
    /// A name in the abstract socket namespace, without the leading `@`,
    /// for `ipc://@name`. Linux and Android only.
    IpcAbstract(String),
    /// An `inproc` name, reachable from sockets of the same context.
    Inproc(String),
}

impl Endpoint {
    /// The TCP address, for a TCP endpoint.
    #[must_use]
    pub fn tcp_addr(&self) -> Option<SocketAddr> {
        match self {
            Self::Tcp(addr) => Some(*addr),
            Self::Ipc(_) | Self::IpcAbstract(_) | Self::Inproc(_) => None,
        }
    }
}

impl From<SocketAddr> for Endpoint {
    fn from(addr: SocketAddr) -> Self {
        Self::Tcp(addr)
    }
}

impl fmt::Display for Endpoint {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Tcp(addr) => write!(f, "tcp://{addr}"),
            Self::Ipc(path) => write!(f, "ipc://{}", path.display()),
            Self::IpcAbstract(name) => write!(f, "ipc://@{name}"),
            Self::Inproc(name) => write!(f, "inproc://{name}"),
        }
    }
}

mod sealed {
    pub trait Sealed {}
}

/// An endpoint to bind or connect: a string as libzmq writes it, such as
/// `tcp://127.0.0.1:5555`, or the [`Endpoint`] a bind returned.
pub trait ToEndpoint: sealed::Sealed {
    /// The endpoint as libzmq writes it.
    #[doc(hidden)]
    fn written(&self) -> Cow<'_, str>;
}

impl sealed::Sealed for str {}
impl sealed::Sealed for String {}
impl sealed::Sealed for Endpoint {}
impl<T: sealed::Sealed + ?Sized> sealed::Sealed for &T {}

impl ToEndpoint for str {
    fn written(&self) -> Cow<'_, str> {
        Cow::Borrowed(self)
    }
}

impl ToEndpoint for String {
    fn written(&self) -> Cow<'_, str> {
        Cow::Borrowed(self)
    }
}

impl ToEndpoint for Endpoint {
    fn written(&self) -> Cow<'_, str> {
        Cow::Owned(self.to_string())
    }
}

impl<T: ToEndpoint + ?Sized> ToEndpoint for &T {
    fn written(&self) -> Cow<'_, str> {
        (**self).written()
    }
}

/// What a bind or connect is aimed at.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Target {
    Tcp(SocketAddr),
    /// A host name to connect to, resolved for each connection attempt, as
    /// libzmq resolves it.
    TcpHost {
        host: String,
        port: u16,
        /// Where to connect from, as libzmq's `tcp://source;host:port`.
        source: Option<SocketAddr>,
    },
    Ipc(PathBuf),
    /// `ipc://*`: a fresh path in a new temporary directory.
    IpcAnywhere,
    /// `ipc://@name`: `name` in Linux's abstract socket namespace.
    #[cfg(any(target_os = "linux", target_os = "android"))]
    IpcAbstract(String),
    Inproc(String),
}

impl Target {
    /// The endpoint aimed at; `None` for `ipc://*`, which names no path
    /// until bound.
    pub(crate) fn into_endpoint(self) -> Option<Endpoint> {
        match self {
            Self::Tcp(addr) => Some(Endpoint::Tcp(addr)),
            Self::TcpHost { .. } => None,
            Self::Ipc(path) => Some(Endpoint::Ipc(path)),
            Self::IpcAnywhere => None,
            #[cfg(any(target_os = "linux", target_os = "android"))]
            Self::IpcAbstract(name) => Some(Endpoint::IpcAbstract(name)),
            Self::Inproc(name) => Some(Endpoint::Inproc(name)),
        }
    }

    /// The address a TCP target resolves to now, looking a host name up,
    /// to IPv6 with `ipv6` and to IPv4 without.
    pub(crate) fn resolve(&self, ipv6: bool) -> Option<SocketAddr> {
        match self {
            Self::Tcp(addr) => Some(*addr),
            Self::TcpHost { host, port, .. } => zmq_core::resolve_tcp(host, *port, ipv6).ok(),
            _ => None,
        }
    }

    /// Whether a connection made to `self` is one `wanted`, as given to
    /// `disconnect`, names: the same target, or one that resolves to the
    /// same address, `wanted_addr` being what `wanted` resolves to.
    pub(crate) fn names(&self, wanted: &Self, wanted_addr: Option<SocketAddr>, ipv6: bool) -> bool {
        self == wanted || (wanted_addr.is_some() && self.resolve(ipv6) == wanted_addr)
    }
}

/// How many octets a Unix socket address holds of a path, with the zero
/// that ends it: the size of `sun_path`.
#[cfg(any(target_os = "linux", target_os = "android"))]
const SUN_PATH: usize = 108;
#[cfg(not(any(target_os = "linux", target_os = "android")))]
const SUN_PATH: usize = 104;

/// Refuses `udp` to a socket of type `kind` that cannot use it to bind,
/// or else to connect, as libzmq does. Only a DISH binds over it and only
/// a RADIO connects.
pub(crate) fn compatible(endpoint: &str, kind: zmtp::SocketType, bind: bool) -> Result<(), Error> {
    let user = if bind {
        zmtp::SocketType::Dish
    } else {
        zmtp::SocketType::Radio
    };
    if endpoint.starts_with("udp://") && kind != user {
        return Err(Error::IncompatibleTransport("udp".to_owned()));
    }
    Ok(())
}

/// Parses `endpoint` for binding, a `tcp` one resolved to IPv6 with `ipv6`.
pub(crate) fn bind_target(endpoint: &str, ipv6: bool) -> Result<Target, Error> {
    match local_target(endpoint)? {
        Some(target) => Ok(target),
        None => bind_addr(endpoint, ipv6).map(Target::Tcp),
    }
}

/// Parses `endpoint` for connecting, a `tcp` one resolved to IPv6 with
/// `ipv6`.
pub(crate) fn connect_target(endpoint: &str, ipv6: bool) -> Result<Target, Error> {
    match local_target(endpoint)? {
        Some(Target::IpcAnywhere) => Err(invalid(endpoint)),
        Some(target) => Ok(target),
        None => connect_addr(endpoint, ipv6),
    }
}

/// An `ipc://path` or `inproc://name` endpoint, whose path or name must not
/// be empty. On Linux and Android, `ipc://@name` is an abstract name, where
/// `*` is a literal name and not a wildcard, as in libzmq. Elsewhere it is a
/// relative path.
fn local_target(endpoint: &str) -> Result<Option<Target>, Error> {
    if let Some(name) = endpoint.strip_prefix("inproc://") {
        return match name {
            "" => Err(invalid(endpoint)),
            name => Ok(Some(Target::Inproc(name.to_owned()))),
        };
    }
    if let Some(path) = endpoint.strip_prefix("ipc://") {
        if !cfg!(unix) {
            return Err(Error::UnsupportedTransport("ipc".to_owned()));
        }
        // As libzmq measures it, the `@` of an abstract name included.
        if path.len() >= SUN_PATH {
            return Err(Error::NameTooLong(endpoint.to_owned()));
        }
        #[cfg(any(target_os = "linux", target_os = "android"))]
        if let Some(name) = path.strip_prefix('@') {
            return match name {
                "" => Err(invalid(endpoint)),
                name => Ok(Some(Target::IpcAbstract(name.to_owned()))),
            };
        }
        return match path {
            "" => Err(invalid(endpoint)),
            "*" => Ok(Some(Target::IpcAnywhere)),
            path => Ok(Some(Target::Ipc(PathBuf::from(path)))),
        };
    }
    Ok(None)
}

/// The address to bind for `endpoint`: `*` for every interface, an
/// address, an interface name or a host name, as libzmq binds, each of
/// them resolved to IPv6 with `ipv6` (`ZMQ_IPV6`) and to IPv4 without.
/// `*` as the port means any free port.
pub(crate) fn bind_addr(endpoint: &str, ipv6: bool) -> Result<SocketAddr, Error> {
    let address = tcp_address(endpoint)?;
    // No host at all is one that does not resolve. `::1:5`, an IPv6
    // address without its brackets, has one.
    if address
        .rsplit_once(':')
        .is_some_and(|(host, port)| host.is_empty() && !port.is_empty())
    {
        return Err(Error::NoSuchDevice(endpoint.to_owned()));
    }
    let (host, port) = host_port(address, endpoint)?;
    let port = local_port(port, endpoint)?;
    if let Some(addr) = local_addr(host, port, ipv6) {
        return Ok(addr);
    }
    // A host name is resolved at once, as libzmq's bind does. One
    // that does not resolve is libzmq's ENODEV, and so is an IPv6
    // address without `ipv6`.
    zmq_core::resolve_tcp(host, port, ipv6).map_err(|_| Error::NoSuchDevice(endpoint.to_owned()))
}

/// What to connect to for `endpoint`. A host name is resolved only when
/// connecting, as libzmq defers it, so it must only look like one. With
/// `tcp://source;host:port`, the connection is made from `source`, an
/// address of our own as for a bind, but never a host name: libzmq looks
/// nothing up for it.
///
/// An address is one only if libzmq resolves it with `ipv6` (`ZMQ_IPV6`)
/// as it is, an IPv4 one without and an IPv6 one with. One it resolves to
/// another, as an IPv4 address with `ipv6` to the same mapped into IPv6,
/// is kept as written, and resolved when connecting as a name is: it is
/// what the socket's monitors and its SOCKS proxy are told. An IPv6
/// address without `ipv6` is kept too, and resolves to nothing: no
/// connection is made to it, but through a SOCKS proxy, which is asked
/// for it as written.
fn connect_addr(endpoint: &str, ipv6: bool) -> Result<Target, Error> {
    let address = tcp_address(endpoint)?;
    let (source, address) = match address.rsplit_once(';') {
        Some((source, address)) => {
            let (host, port) = host_port(source, endpoint)?;
            let source = local_addr(host, local_port(port, endpoint)?, ipv6)
                .ok_or_else(|| invalid(endpoint))?;
            (Some(source), address)
        }
        None => (None, address),
    };
    let (host, port) = host_port(address, endpoint)?;
    if host == "*" || port == "*" {
        return Err(invalid(endpoint));
    }
    let port = parse_port(port, endpoint)?;
    let written = host.parse::<IpAddr>();
    // An IPv6 address may have a scope such as `fe80::1%eth0`, which
    // only the system resolver parses.
    let scoped = host
        .split_once('%')
        .is_some_and(|(ip, scope)| ip.parse::<Ipv6Addr>().is_ok() && !scope.is_empty());
    if written.is_ok() || scoped {
        // Numeric, so nothing is looked up. An address that resolves to
        // nothing is an IPv6 one without `ipv6`: no connection is ever
        // made to it, but it is what a SOCKS proxy is asked for.
        if let Ok(addr) = zmq_core::resolve_tcp(host, port, ipv6) {
            let rewritten = written.is_ok_and(|ip| ip != addr.ip());
            if !rewritten && source.is_none() {
                return Ok(Target::Tcp(addr));
            }
        }
    } else if !is_host_name(host) {
        return Err(invalid(endpoint));
    }
    Ok(Target::TcpHost {
        host: host.to_owned(),
        port,
        source,
    })
}

/// An address of our own, as libzmq takes one for a bind or a connect's
/// source: `*` for every interface, an address, or an interface name,
/// each of the family `ipv6` calls for. Nothing is looked up.
fn local_addr(host: &str, port: u16, ipv6: bool) -> Option<SocketAddr> {
    if host == "*" {
        let any: IpAddr = if ipv6 {
            Ipv6Addr::UNSPECIFIED.into()
        } else {
            Ipv4Addr::UNSPECIFIED.into()
        };
        return Some(SocketAddr::new(any, port));
    }
    if host.parse::<IpAddr>().is_ok() {
        return zmq_core::resolve_tcp(host, port, ipv6).ok();
    }
    zmq_core::interface_addr(host, port, ipv6)
}

/// A port of our own: `*` for any free one.
fn local_port(port: &str, endpoint: &str) -> Result<u16, Error> {
    match port {
        "*" => Ok(0),
        port => parse_port(port, endpoint),
    }
}

/// Whether `host` looks like a host name: letters, digits, `.`, `-` and
/// `_`, starting with a letter or digit, as libzmq checks a connect's.
fn is_host_name(host: &str) -> bool {
    host.starts_with(|c: char| c.is_ascii_alphanumeric())
        && host
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | '_'))
}

/// The address of a `tcp://` endpoint.
fn tcp_address(endpoint: &str) -> Result<&str, Error> {
    let (transport, address) = endpoint
        .split_once("://")
        .ok_or_else(|| invalid(endpoint))?;
    if transport.is_empty() {
        return Err(invalid(endpoint));
    }
    if transport != "tcp" {
        return Err(Error::UnsupportedTransport(transport.to_owned()));
    }
    Ok(address)
}

/// Splits `host:port`, removing brackets around an IPv6 host.
fn host_port<'a>(address: &'a str, endpoint: &str) -> Result<(&'a str, &'a str), Error> {
    let (host, port) = address.rsplit_once(':').ok_or_else(|| invalid(endpoint))?;
    let host = host
        .strip_prefix('[')
        .and_then(|host| host.strip_suffix(']'))
        .unwrap_or(host);
    if host.is_empty() || port.is_empty() {
        return Err(invalid(endpoint));
    }
    Ok((host, port))
}

fn parse_port(port: &str, endpoint: &str) -> Result<u16, Error> {
    port.parse().map_err(|_| invalid(endpoint))
}

fn invalid(endpoint: &str) -> Error {
    Error::InvalidEndpoint(endpoint.to_owned())
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidEndpoint(endpoint) => write!(f, "invalid endpoint \"{endpoint}\""),
            Self::UnsupportedTransport(transport) => {
                write!(f, "unsupported transport \"{transport}\"")
            }
            Self::IncompatibleTransport(transport) => {
                write!(
                    f,
                    "transport \"{transport}\" is not for this type of socket"
                )
            }
            Self::NoSuchDevice(endpoint) => {
                write!(f, "no interface or address to bind for \"{endpoint}\"")
            }
            Self::NameTooLong(endpoint) => write!(f, "\"{endpoint}\" is too long"),
            // The io error is the source, so reporters that walk sources
            // print it once.
            Self::Io(_) => f.write_str("the operating system refused"),
            Self::UnknownEndpoint(endpoint) => {
                write!(f, "not bound or connected at \"{endpoint}\"")
            }
            Self::Terminated => crate::Terminated.fmt(f),
            Self::RoutingIdInUse => f.write_str("another peer has that routing id"),
            Self::NoIoThread => f.write_str("the context has no I/O thread"),
            Self::TooManySockets => f.write_str("the context has as many sockets open as it may"),
            Self::Immediate => f.write_str("the socket's immediate option is set"),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(err) => Some(err),
            _ => None,
        }
    }
}

/// Where a Unix `listener` the application made is bound: a path, or on
/// Linux a name in the abstract namespace.
#[cfg(unix)]
pub(crate) fn of_unix_listener(
    listener: &std::os::unix::net::UnixListener,
) -> std::io::Result<Endpoint> {
    let addr = listener.local_addr()?;
    if let Some(path) = addr.as_pathname() {
        return Ok(Endpoint::Ipc(path.to_owned()));
    }
    #[cfg(any(target_os = "linux", target_os = "android"))]
    {
        #[cfg(target_os = "android")]
        use std::os::android::net::SocketAddrExt as _;
        #[cfg(target_os = "linux")]
        use std::os::linux::net::SocketAddrExt as _;

        if let Some(name) = addr
            .as_abstract_name()
            .and_then(|name| std::str::from_utf8(name).ok())
        {
            return Ok(Endpoint::IpcAbstract(name.to_owned()));
        }
    }
    Err(std::io::Error::new(
        std::io::ErrorKind::InvalidInput,
        "a Unix listener bound to no name",
    ))
}

#[cfg(test)]
mod properties;

#[cfg(test)]
mod tests {
    use super::*;

    fn addr(s: &str) -> SocketAddr {
        s.parse().unwrap()
    }

    #[test]
    fn bind_wildcards() {
        assert_eq!(
            bind_addr("tcp://*:5555", false).unwrap(),
            addr("0.0.0.0:5555")
        );
        assert_eq!(
            bind_addr("tcp://127.0.0.1:*", false).unwrap(),
            addr("127.0.0.1:0")
        );
        assert_eq!(bind_addr("tcp://*:*", false).unwrap(), addr("0.0.0.0:0"));
    }

    #[test]
    fn with_ipv6_a_bind_is_to_an_ipv6_address() {
        assert_eq!(bind_addr("tcp://*:5555", true).unwrap(), addr("[::]:5555"));
        assert_eq!(bind_addr("tcp://[::1]:7", true).unwrap(), addr("[::1]:7"));
        // Without its brackets, as libzmq takes it.
        assert_eq!(bind_addr("tcp://::1:7", true).unwrap(), addr("[::1]:7"));
        // An IPv4 address is the same one, mapped.
        assert_eq!(
            bind_addr("tcp://127.0.0.1:*", true).unwrap(),
            addr("[::ffff:127.0.0.1]:0")
        );
        assert!(bind_addr("tcp://localhost:7", true).unwrap().is_ipv6());
    }

    #[test]
    fn without_ipv6_an_ipv6_address_is_not_bound_and_resolves_to_nothing() {
        for endpoint in ["tcp://[::1]:7", "tcp://::1:7", "tcp://[::]:7"] {
            assert!(
                matches!(bind_addr(endpoint, false), Err(Error::NoSuchDevice(_))),
                "{endpoint}"
            );
            assert_eq!(
                connect_addr(endpoint, false).unwrap().resolve(false),
                None,
                "{endpoint}"
            );
        }
        assert!(matches!(
            connect_addr("tcp://[::1]:0;127.0.0.1:7", false),
            Err(Error::InvalidEndpoint(_))
        ));
        // Not an address of either family.
        assert!(matches!(
            connect_addr("tcp://[::zz]:7", false),
            Err(Error::InvalidEndpoint(_))
        ));
        // A scope names an interface.
        assert!(matches!(
            connect_addr("tcp://[fe80::1%]:7", true),
            Err(Error::InvalidEndpoint(_))
        ));
    }

    #[test]
    fn connect_addresses() {
        assert_eq!(
            connect_addr("tcp://127.0.0.1:5555", false).unwrap(),
            Target::Tcp(addr("127.0.0.1:5555"))
        );
        assert_eq!(
            connect_addr("tcp://[::1]:5555", true).unwrap(),
            Target::Tcp(addr("[::1]:5555"))
        );
        // Resolved only when connecting, as libzmq does.
        for ipv6 in [false, true] {
            assert_eq!(
                connect_addr("tcp://no-such-host.invalid:5555", ipv6).unwrap(),
                Target::TcpHost {
                    host: "no-such-host.invalid".into(),
                    port: 5555,
                    source: None,
                }
            );
        }
    }

    /// Reported as the mapped address, a connection would be named to the
    /// socket's monitors and its SOCKS proxy as libzmq does not name it.
    #[test]
    fn an_address_libzmq_resolves_to_another_is_kept_as_written() {
        for (endpoint, ipv6, host) in [
            ("tcp://127.0.0.1:5555", true, "127.0.0.1"),
            ("tcp://[::ffff:127.0.0.1]:5555", false, "::ffff:127.0.0.1"),
        ] {
            let target = connect_addr(endpoint, ipv6).unwrap();
            assert_eq!(
                target,
                Target::TcpHost {
                    host: host.into(),
                    port: 5555,
                    source: None,
                }
            );
            let resolved = target.resolve(ipv6).unwrap();
            assert_eq!(resolved.is_ipv6(), ipv6, "{endpoint}");
            assert_eq!(resolved.ip().to_canonical(), addr("127.0.0.1:1").ip());
        }
        // Mapped already, with the option that maps.
        assert_eq!(
            connect_addr("tcp://[::ffff:127.0.0.1]:5555", true).unwrap(),
            Target::Tcp(addr("[::ffff:127.0.0.1]:5555"))
        );
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn binds_take_an_interface_name() {
        assert_eq!(bind_addr("tcp://lo:*", false).unwrap(), addr("127.0.0.1:0"));
        assert_eq!(
            bind_addr("tcp://lo:5555", false).unwrap(),
            addr("127.0.0.1:5555")
        );
        if std::net::TcpListener::bind("[::1]:0").is_ok() {
            assert_eq!(
                bind_addr("tcp://lo:5555", true).unwrap(),
                addr("[::1]:5555")
            );
        }
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn connections_can_name_their_source() {
        assert_eq!(
            connect_addr("tcp://127.0.0.1:*;localhost:5555", false).unwrap(),
            Target::TcpHost {
                host: "localhost".into(),
                port: 5555,
                source: Some(addr("127.0.0.1:0")),
            }
        );
        assert_eq!(
            connect_addr("tcp://lo:6000;127.0.0.1:5555", false).unwrap(),
            Target::TcpHost {
                host: "127.0.0.1".into(),
                port: 5555,
                source: Some(addr("127.0.0.1:6000")),
            }
        );
        // With IPv6 the source is mapped, as the address it connects to is.
        assert_eq!(
            connect_addr("tcp://127.0.0.1:*;localhost:5555", true).unwrap(),
            Target::TcpHost {
                host: "localhost".into(),
                port: 5555,
                source: Some(addr("[::ffff:127.0.0.1]:0")),
            }
        );
        // A source is an address of our own: no host names, and a port.
        for endpoint in [
            "tcp://localhost:0;127.0.0.1:5555",
            "tcp://127.0.0.1;127.0.0.1:5555",
            "tcp://;127.0.0.1:5555",
        ] {
            assert!(
                matches!(
                    connect_addr(endpoint, false),
                    Err(Error::InvalidEndpoint(_))
                ),
                "{endpoint}"
            );
        }
    }

    #[test]
    fn connect_host_names_must_look_like_one() {
        for endpoint in [
            "tcp://-lead:1",
            "tcp://sp ace:1",
            "tcp://a/b:1",
            "tcp://a!b:1",
        ] {
            assert!(
                matches!(
                    connect_addr(endpoint, false),
                    Err(Error::InvalidEndpoint(_))
                ),
                "{endpoint}"
            );
        }
        assert!(connect_addr("tcp://under_score-1.example:1", false).is_ok());
    }

    #[test]
    fn binding_a_host_that_does_not_resolve_is_no_such_device() {
        for endpoint in ["tcp://no-such-host.invalid:5555", "tcp://:5"] {
            assert!(
                matches!(bind_addr(endpoint, false), Err(Error::NoSuchDevice(_))),
                "{endpoint}"
            );
        }
        assert_eq!(
            bind_addr("tcp://localhost:7", false).unwrap(),
            addr("127.0.0.1:7")
        );
    }

    #[test]
    fn connect_rejects_wildcards() {
        for endpoint in ["tcp://*:5555", "tcp://127.0.0.1:*"] {
            assert!(
                matches!(
                    connect_addr(endpoint, false),
                    Err(Error::InvalidEndpoint(_))
                ),
                "{endpoint}"
            );
        }
    }

    #[test]
    fn malformed_endpoints() {
        for endpoint in [
            "127.0.0.1:5555",
            "tcp://127.0.0.1",
            "tcp://127.0.0.1:port",
            "tcp://:",
            "://x",
        ] {
            assert!(
                matches!(bind_addr(endpoint, false), Err(Error::InvalidEndpoint(_))),
                "{endpoint}"
            );
        }
    }

    #[cfg(unix)]
    #[test]
    fn an_ipc_path_must_fit_a_socket_address() {
        let ipc = |length| format!("ipc://{}", "x".repeat(length));
        for parse in [bind_target, connect_target] {
            assert!(parse(&ipc(SUN_PATH - 1), false).is_ok());
            assert!(matches!(
                parse(&ipc(SUN_PATH), false),
                Err(Error::NameTooLong(endpoint)) if endpoint == ipc(SUN_PATH)
            ));
        }
    }

    #[cfg(any(target_os = "linux", target_os = "android"))]
    #[test]
    fn an_abstract_name_must_fit_a_socket_address_with_its_at_sign() {
        let name = |length| format!("ipc://@{}", "x".repeat(length));
        for parse in [bind_target, connect_target] {
            assert!(parse(&name(SUN_PATH - 2), false).is_ok());
            assert!(matches!(
                parse(&name(SUN_PATH - 1), false),
                Err(Error::NameTooLong(_))
            ));
        }
    }

    #[test]
    fn udp_is_for_a_dish_that_binds_and_a_radio_that_connects() {
        use zmtp::SocketType::{Dish, Push, Radio};
        let udp = "udp://127.0.0.1:5555";
        for (kind, bind, allowed) in [
            (Dish, true, true),
            (Dish, false, false),
            (Radio, true, false),
            (Radio, false, true),
            (Push, true, false),
            (Push, false, false),
        ] {
            assert_eq!(
                compatible(udp, kind, bind).is_ok(),
                allowed,
                "{kind:?} bind {bind}"
            );
            assert!(compatible("tcp://127.0.0.1:5555", kind, bind).is_ok());
        }
        assert!(matches!(
            compatible(udp, Push, true),
            Err(Error::IncompatibleTransport(transport)) if transport == "udp"
        ));
    }

    #[test]
    fn inproc_endpoints() {
        assert!(
            matches!(bind_target("inproc://work", false), Ok(Target::Inproc(n)) if n == "work")
        );
        assert!(
            matches!(connect_target("inproc://a/b", false), Ok(Target::Inproc(n)) if n == "a/b")
        );
        assert!(matches!(
            bind_target("inproc://", false),
            Err(Error::InvalidEndpoint(_))
        ));
        assert_eq!(Endpoint::Inproc("x".into()).to_string(), "inproc://x");
        assert_eq!(
            Endpoint::Tcp(addr("127.0.0.1:5")).to_string(),
            "tcp://127.0.0.1:5"
        );
    }

    #[test]
    fn ipc_endpoints() {
        assert!(
            matches!(bind_target("ipc:///tmp/x", false), Ok(Target::Ipc(p)) if p == std::path::Path::new("/tmp/x"))
        );
        assert!(
            matches!(connect_target("ipc://rel/y", false), Ok(Target::Ipc(p)) if p == std::path::Path::new("rel/y"))
        );
        assert!(matches!(
            bind_target("ipc://*", false),
            Ok(Target::IpcAnywhere)
        ));
        assert!(matches!(
            connect_target("ipc://*", false),
            Err(Error::InvalidEndpoint(_))
        ));
        assert!(matches!(
            bind_target("ipc://", false),
            Err(Error::InvalidEndpoint(_))
        ));
        assert_eq!(Endpoint::Ipc("/tmp/x".into()).to_string(), "ipc:///tmp/x");
    }

    #[cfg(any(target_os = "linux", target_os = "android"))]
    #[test]
    fn abstract_ipc_endpoints() {
        assert!(
            matches!(bind_target("ipc://@feed", false), Ok(Target::IpcAbstract(n)) if n == "feed")
        );
        assert!(
            matches!(connect_target("ipc://@a/b", false), Ok(Target::IpcAbstract(n)) if n == "a/b")
        );
        assert!(matches!(bind_target("ipc://@*", false), Ok(Target::IpcAbstract(n)) if n == "*"));
        assert!(
            matches!(connect_target("ipc://@*", false), Ok(Target::IpcAbstract(n)) if n == "*")
        );
        assert!(matches!(
            bind_target("ipc://@", false),
            Err(Error::InvalidEndpoint(_))
        ));
        assert_eq!(
            Endpoint::IpcAbstract("feed".into()).to_string(),
            "ipc://@feed"
        );
    }

    #[cfg(all(unix, not(any(target_os = "linux", target_os = "android"))))]
    #[test]
    fn at_names_are_paths_off_linux() {
        assert!(
            matches!(bind_target("ipc://@feed", false), Ok(Target::Ipc(p)) if p == std::path::Path::new("@feed"))
        );
    }

    #[test]
    fn other_transports_are_unsupported() {
        assert!(matches!(
            bind_target("pgm://eth0;239.192.1.1:5555", false),
            Err(Error::UnsupportedTransport(t)) if t == "pgm"
        ));
    }

    #[test]
    fn messages() {
        assert_eq!(
            Error::InvalidEndpoint("tcp://x".into()).to_string(),
            "invalid endpoint \"tcp://x\""
        );
        assert_eq!(
            Error::UnsupportedTransport("ipc".into()).to_string(),
            "unsupported transport \"ipc\""
        );
        assert_eq!(
            Error::IncompatibleTransport("udp".into()).to_string(),
            "transport \"udp\" is not for this type of socket"
        );
        assert_eq!(
            Error::NoSuchDevice("tcp://eth9:5".into()).to_string(),
            "no interface or address to bind for \"tcp://eth9:5\""
        );
        assert_eq!(
            Error::NameTooLong("ipc://x".into()).to_string(),
            "\"ipc://x\" is too long"
        );
        let refused = Error::Io(io::Error::from(io::ErrorKind::AddrInUse));
        assert_eq!(refused.to_string(), "the operating system refused");
        let source = std::error::Error::source(&refused).map(ToString::to_string);
        assert_eq!(
            source,
            Some(io::Error::from(io::ErrorKind::AddrInUse).to_string())
        );
    }
}
