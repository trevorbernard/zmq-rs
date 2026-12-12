//! `ZMQ_IPV6`, against libzmq: what each of us resolves an endpoint to
//! with the option and without, who then reaches whom, and what a server
//! is told its peer's address is.

use std::any::Any;
use std::net::{TcpListener, ToSocketAddrs};
use std::time::Duration;

use zmq::{Context, Error, Pull, Push, SocketOptions};
use zmq_interop::libzmq::{self, Kind, Msg, Socket, errno, option};
use zmq_interop::skip;

const FIVE: Duration = Duration::from_secs(5);

/// How long nothing arriving is waited for, of a message that is on the
/// loopback interface if it is anywhere.
const BRIEFLY: Duration = Duration::from_millis(200);

/// Whether this host can bind the IPv6 loopback; skips otherwise.
fn ipv6_available() -> bool {
    let available = TcpListener::bind("[::1]:0").is_ok();
    if !available {
        skip("IPv6 is not available");
    }
    available
}

/// The loopback interface's name.
const LOOPBACK: &str = if cfg!(any(target_os = "linux", target_os = "android")) {
    "lo"
} else {
    "lo0"
};

/// An endpoint without its port.
fn host(endpoint: &str) -> String {
    endpoint
        .rsplit_once(':')
        .map_or(endpoint, |(host, _)| host)
        .to_owned()
}

/// Where libzmq reports a bind of `endpoint` to be, or the `errno` it
/// fails with.
fn theirs_binds(endpoint: &str, ipv6: bool) -> Result<String, i32> {
    let socket = Socket::new(Kind::Pull);
    socket.set(option::IPV6, i32::from(ipv6));
    socket
        .try_bind(endpoint)
        .map(|()| host(&socket.last_endpoint()))
        .map_err(|err| errno(&err).expect("libzmq's own failure"))
}

/// Where a bind of ours is reported to be, or libzmq's `errno` for the
/// failure.
fn ours_binds(endpoint: &str, ipv6: bool) -> Result<String, i32> {
    let context = Context::new().unwrap();
    let mut socket = context
        .socket_with::<Pull>(SocketOptions::new().ipv6(ipv6))
        .unwrap();
    socket
        .bind(endpoint)
        .map(|bound| host(&bound.to_string()))
        .map_err(|err| match err {
            Error::NoSuchDevice(_) => libc::ENODEV,
            Error::Io(err) => err.raw_os_error().expect("the system's error"),
            other => panic!("{endpoint}: {other}"),
        })
}

#[test]
fn a_bind_is_reported_where_libzmq_reports_it() {
    if !ipv6_available() {
        return;
    }
    let interface = format!("tcp://{LOOPBACK}:*");
    let mut endpoints = vec![
        "tcp://*:*",
        "tcp://127.0.0.1:*",
        "tcp://0.0.0.0:*",
        "tcp://[::1]:*",
        "tcp://::1:*",
        "tcp://[::]:*",
        "tcp://localhost:*",
        "tcp://no-such-host.invalid:*",
        &interface,
    ];
    // An IPv4 address written as mapped into IPv6 is that IPv4 address
    // without the option, by glibc's resolver.
    if cfg!(all(target_os = "linux", target_env = "gnu")) {
        endpoints.push("tcp://[::ffff:127.0.0.1]:*");
    }
    for ipv6 in [false, true] {
        for endpoint in &endpoints {
            assert_eq!(
                ours_binds(endpoint, ipv6),
                theirs_binds(endpoint, ipv6),
                "{endpoint}, ipv6 {ipv6}"
            );
        }
    }
}

/// What libzmq does, so that a difference is ours: the endpoints above
/// that are told apart by the option.
#[test]
fn libzmq_binds_ipv6_only_with_the_option() {
    if !ipv6_available() {
        return;
    }
    assert_eq!(theirs_binds("tcp://*:*", false).unwrap(), "tcp://0.0.0.0");
    assert_eq!(theirs_binds("tcp://*:*", true).unwrap(), "tcp://[::]");
    assert_eq!(theirs_binds("tcp://[::1]:*", false), Err(libc::ENODEV));
    assert_eq!(theirs_binds("tcp://[::1]:*", true).unwrap(), "tcp://[::1]");
    assert_eq!(
        theirs_binds("tcp://127.0.0.1:*", true).unwrap(),
        "tcp://[::ffff:127.0.0.1]"
    );
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Side {
    Ours,
    Theirs,
}

enum Server {
    Ours(Box<zmq::Socket<Pull>>),
    Theirs(Socket),
}

impl Server {
    /// Bound to `endpoint`, with its port; `None` if the bind is refused.
    fn bind(side: Side, context: &Context, endpoint: &str, ipv6: bool) -> Option<(Self, u16)> {
        let port = |bound: &str| bound.rsplit_once(':').unwrap().1.parse().unwrap();
        match side {
            Side::Ours => {
                let mut socket = context
                    .socket_with::<Pull>(SocketOptions::new().ipv6(ipv6))
                    .unwrap();
                let bound = socket.bind(endpoint).ok()?.to_string();
                Some((Self::Ours(Box::new(socket)), port(&bound)))
            }
            Side::Theirs => {
                let socket = Socket::new(Kind::Pull);
                socket.set(option::IPV6, i32::from(ipv6));
                socket.try_bind(endpoint).ok()?;
                let bound = socket.last_endpoint();
                Some((Self::Theirs(socket), port(&bound)))
            }
        }
    }

    /// The address of the peer whose message arrives within `timeout`,
    /// as the message's `Peer-Address` gives it.
    fn peer_address(&mut self, timeout: Duration) -> Option<String> {
        match self {
            Self::Ours(socket) => {
                let message = socket.recv_timeout(timeout).unwrap()?;
                let address = message.property("Peer-Address").expect("a TCP peer");
                Some(String::from_utf8(address.to_vec()).unwrap())
            }
            Self::Theirs(socket) => {
                socket.set_receive_timeout(timeout);
                let mut msg = Msg::new();
                socket.recv_msg(&mut msg).ok()?;
                Some(msg.gets("Peer-Address").expect("a TCP peer"))
            }
        }
    }
}

/// A socket of `side`'s connected to `endpoint`, with a message on its
/// way, to be kept for as long as the connection is wanted.
fn connect(side: Side, context: &Context, endpoint: &str, ipv6: bool) -> Box<dyn Any> {
    match side {
        Side::Ours => {
            let mut socket = context
                .socket_with::<Push>(
                    SocketOptions::new()
                        .ipv6(ipv6)
                        .linger(zmq::Linger::For(Duration::ZERO)),
                )
                .unwrap();
            socket.connect(endpoint).unwrap();
            let _ = socket.try_send("hello");
            Box::new(socket)
        }
        Side::Theirs => {
            let socket = Socket::new(Kind::Push);
            socket.set(option::IPV6, i32::from(ipv6));
            socket.connect_str(endpoint);
            let _ = socket.send_now(&[b"hello"]);
            Box::new(socket)
        }
    }
}

/// The families of address a server bound to `bind` hears from, IPv4 and
/// then IPv6, as libzmq binds; `None` if it does not bind.
fn heard(bind: &str, ipv6: bool, localhost_is_ipv6: bool) -> Option<(bool, bool)> {
    Some(match (bind, ipv6) {
        ("*", false) => (true, false),
        // `::`, which takes IPv4 peers by their mapped addresses.
        ("*", true) => (true, true),
        // With the option, the same address mapped: still IPv4's.
        ("127.0.0.1", _) => (true, false),
        ("[::1]", false) => return None,
        ("[::1]", true) => (false, true),
        ("localhost", true) if localhost_is_ipv6 => (false, true),
        ("localhost", _) => (true, false),
        other => unreachable!("{other:?}"),
    })
}

/// Whether a connection to `host` is one over IPv6, as libzmq connects;
/// `None` if it makes none.
fn over_ipv6(host: &str, ipv6: bool, localhost_is_ipv6: bool) -> Option<bool> {
    match (host, ipv6) {
        ("127.0.0.1", _) => Some(false),
        ("[::1]", false) => None,
        ("[::1]", true) => Some(true),
        ("localhost", true) => Some(localhost_is_ipv6),
        ("localhost", false) => Some(false),
        other => unreachable!("{other:?}"),
    }
}

/// What a server is told the address of a loopback peer is, as libzmq
/// tells it: one that came over IPv4 to a server with the option is
/// mapped into IPv6, as the server's own address is.
fn told(over_ipv6: bool, server_ipv6: bool) -> &'static str {
    match (over_ipv6, server_ipv6) {
        (true, _) => "::1",
        (false, true) => "::ffff:127.0.0.1",
        (false, false) => "127.0.0.1",
    }
}

/// A `server` bound to `bind` hears from a `client` of every endpoint
/// and option that reaches it, and from no other, with either option of
/// its own, and is told the peer's address as libzmq tells it.
fn reaches(server: Side, client: Side, bind: &str) {
    if !ipv6_available() {
        return;
    }
    let localhost_is_ipv6 = ("localhost", 0)
        .to_socket_addrs()
        .is_ok_and(|mut addrs| addrs.any(|addr| addr.is_ipv6()));
    let context = Context::new().unwrap();
    for server_ipv6 in [false, true] {
        let heard = heard(bind, server_ipv6, localhost_is_ipv6);
        for host in ["127.0.0.1", "[::1]", "localhost"] {
            for client_ipv6 in [false, true] {
                let case = format!(
                    "{server:?} at {bind} (ipv6 {server_ipv6}) from {client:?} to {host} (ipv6 {client_ipv6})"
                );
                let bound = Server::bind(server, &context, &format!("tcp://{bind}:*"), server_ipv6);
                assert_eq!(bound.is_some(), heard.is_some(), "{case}");
                let (Some((mut bound, port)), Some((ipv4, ipv6))) = (bound, heard) else {
                    continue;
                };
                let _client = connect(
                    client,
                    &context,
                    &format!("tcp://{host}:{port}"),
                    client_ipv6,
                );
                let expected = over_ipv6(host, client_ipv6, localhost_is_ipv6)
                    .filter(|over_ipv6| if *over_ipv6 { ipv6 } else { ipv4 })
                    .map(|over_ipv6| told(over_ipv6, server_ipv6).to_owned());
                let timeout = if expected.is_some() { FIVE } else { BRIEFLY };
                assert_eq!(bound.peer_address(timeout), expected, "{case}");
            }
        }
    }
}

macro_rules! reach_tests {
    ($($name:ident: $server:ident from $client:ident at $bind:literal;)*) => {$(
        #[test]
        fn $name() {
            reaches(Side::$server, Side::$client, $bind);
        }
    )*};
}

// libzmq's from libzmq's shows that the rules above are libzmq's.
reach_tests! {
    libzmq_hears_libzmq_at_every_interface: Theirs from Theirs at "*";
    libzmq_hears_libzmq_at_an_ipv4_address: Theirs from Theirs at "127.0.0.1";
    libzmq_hears_libzmq_at_an_ipv6_address: Theirs from Theirs at "[::1]";
    libzmq_hears_libzmq_at_a_name: Theirs from Theirs at "localhost";
    we_hear_libzmq_at_every_interface: Ours from Theirs at "*";
    we_hear_libzmq_at_an_ipv4_address: Ours from Theirs at "127.0.0.1";
    we_hear_libzmq_at_an_ipv6_address: Ours from Theirs at "[::1]";
    we_hear_libzmq_at_a_name: Ours from Theirs at "localhost";
    libzmq_hears_us_at_every_interface: Theirs from Ours at "*";
    libzmq_hears_us_at_an_ipv4_address: Theirs from Ours at "127.0.0.1";
    libzmq_hears_us_at_an_ipv6_address: Theirs from Ours at "[::1]";
    libzmq_hears_us_at_a_name: Theirs from Ours at "localhost";
}

/// A context's `ZMQ_IPV6` is what its sockets start with, and a socket's
/// own, or `ZMQ_IPV4ONLY`, its inverse, then says otherwise.
#[test]
fn a_context_s_option_is_its_sockets_until_they_say_otherwise() {
    if !ipv6_available() {
        return;
    }
    let theirs = libzmq::Context::new();
    assert_eq!(theirs.get(option::IPV6), 0);
    let before = Socket::in_context(&theirs, Kind::Pull);
    theirs.set(option::IPV6, 1);
    assert_eq!(theirs.get(option::IPV6), 1);
    let after = Socket::in_context(&theirs, Kind::Pull);
    let told_otherwise = Socket::in_context(&theirs, Kind::Pull);
    told_otherwise.set(option::IPV4ONLY, 1);
    assert_eq!(
        [&before, &after, &told_otherwise].map(|socket| socket.get(option::IPV6)),
        [0, 1, 0]
    );
    let theirs = [before, after, told_otherwise].map(|socket| {
        socket
            .try_bind("tcp://*:*")
            .map(|()| host(&socket.last_endpoint()))
            .unwrap()
    });

    let context = Context::new().unwrap();
    assert!(!context.ipv6());
    let mut before = context.socket::<Pull>().unwrap();
    context.set_ipv6(true);
    assert!(context.ipv6());
    let mut after = context.socket::<Pull>().unwrap();
    let mut told_otherwise = context
        .socket_with::<Pull>(SocketOptions::new().ipv6(false))
        .unwrap();
    let ours = [&mut before, &mut after, &mut told_otherwise]
        .map(|socket| host(&socket.bind("tcp://*:*").unwrap().to_string()));

    assert_eq!(ours, theirs);
    assert_eq!(ours, ["tcp://0.0.0.0", "tcp://[::]", "tcp://0.0.0.0"]);
}

/// The option holds for what a socket binds after it is set, and a bind
/// made before keeps the address it had.
#[test]
fn the_option_is_for_binds_made_after_it() {
    if !ipv6_available() {
        return;
    }
    let theirs = Socket::new(Kind::Pull);
    theirs.bind("tcp://*:*");
    let mut theirs_bound = vec![host(&theirs.last_endpoint())];
    theirs.set(option::IPV6, 1);
    theirs.bind("tcp://*:*");
    theirs_bound.push(host(&theirs.last_endpoint()));

    let context = Context::new().unwrap();
    let mut ours = context.socket::<Pull>().unwrap();
    let mut ours_bound = vec![host(&ours.bind("tcp://*:*").unwrap().to_string())];
    ours.set_ipv6(true);
    ours_bound.push(host(&ours.bind("tcp://*:*").unwrap().to_string()));

    assert_eq!(ours_bound, theirs_bound);
    assert_eq!(ours_bound, ["tcp://0.0.0.0", "tcp://[::]"]);
}

/// libzmq takes 0 and 1 alone, which a `bool` is.
#[test]
fn libzmq_takes_the_option_as_a_flag() {
    let theirs = Socket::new(Kind::Pull);
    for value in [-1, 2] {
        let err = theirs.try_set(option::IPV6, value).unwrap_err();
        assert_eq!(errno(&err), Some(libc::EINVAL), "{value}");
    }
}
