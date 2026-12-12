//! `SocketOptions::ipv6` (`ZMQ_IPV6`): which family a `tcp` endpoint is
//! resolved to, with the option and without, as libzmq resolves it.

use std::net::TcpListener;
use std::time::Duration;

use zmq::{
    Context, Error, EventKind, EventMask, Linger, Message, Pull, Push, Socket, SocketOptions,
};
use zmq_test_ports::free_port;

const FIVE: Duration = Duration::from_secs(5);
const BRIEFLY: Duration = Duration::from_millis(300);

/// Whether this host can bind the IPv6 loopback, without which there is
/// nothing to tell the option by.
fn ipv6_available() -> bool {
    let available = TcpListener::bind("[::1]:0").is_ok();
    if !available {
        eprintln!("ipv6 is not available");
    }
    available
}

fn options(ipv6: bool) -> SocketOptions {
    SocketOptions::new()
        .ipv6(ipv6)
        .linger(Linger::For(Duration::ZERO))
}

fn port(endpoint: &str) -> &str {
    endpoint.rsplit_once(':').unwrap().1
}

/// A PUSH of `context` with the option as `ipv6`, connected to `endpoint`
/// with `hello` on its way.
fn connected(context: &Context, endpoint: &str, ipv6: bool) -> Socket<Push> {
    let mut push = context.socket_with::<Push>(options(ipv6)).unwrap();
    push.connect(endpoint).unwrap();
    push.try_send("hello").unwrap();
    push
}

/// The address `pull` is told its next message's sender has.
fn peer_address(pull: &mut Socket<Pull>) -> String {
    let message = pull.recv_timeout(FIVE).unwrap().expect("hello");
    assert_eq!(message, Message::from("hello"));
    String::from_utf8(message.property("Peer-Address").unwrap().to_vec()).unwrap()
}

#[test]
fn an_ipv6_address_is_bound_only_with_the_option() {
    if !ipv6_available() {
        return;
    }
    let context = Context::new().unwrap();
    let mut without = context.socket::<Pull>().unwrap();
    assert!(matches!(
        without.bind("tcp://[::1]:*"),
        Err(Error::NoSuchDevice(_))
    ));
    let mut with = context.socket_with::<Pull>(options(true)).unwrap();
    let bound = with.bind("tcp://[::1]:*").unwrap().to_string();
    assert!(bound.starts_with("tcp://[::1]:"), "{bound}");
}

/// libzmq takes the connect and retries for good, naming the endpoint as
/// it was written.
#[test]
fn a_connection_to_an_ipv6_address_is_made_only_with_the_option() {
    if !ipv6_available() {
        return;
    }
    let context = Context::new().unwrap();
    let mut pull = context.socket_with::<Pull>(options(true)).unwrap();
    let endpoint = pull.bind("tcp://[::1]:*").unwrap().to_string();

    let mut without = context.socket_with::<Push>(options(false)).unwrap();
    let mut monitor = without.monitor();
    without.connect(&endpoint).unwrap();
    without.try_send("hello").unwrap();
    assert_eq!(pull.recv_timeout(BRIEFLY).unwrap(), None);
    let event = monitor.recv_timeout(FIVE).unwrap().expect("a retry");
    assert!(
        matches!(event.kind, EventKind::ConnectRetried { .. }),
        "{event:?}"
    );
    assert_eq!(event.endpoint, endpoint);

    let _with = connected(&context, &endpoint, true);
    assert_eq!(peer_address(&mut pull), "::1");
}

/// `::` takes IPv4 peers by their addresses mapped into IPv6.
#[test]
fn every_interface_is_of_both_families_with_the_option() {
    if !ipv6_available() {
        return;
    }
    let context = Context::new().unwrap();
    let mut pull = context.socket_with::<Pull>(options(true)).unwrap();
    let bound = pull.bind("tcp://*:*").unwrap().to_string();
    assert!(bound.starts_with("tcp://[::]:"), "{bound}");
    let port = port(&bound);

    let _ipv4 = connected(&context, &format!("tcp://127.0.0.1:{port}"), false);
    assert_eq!(peer_address(&mut pull), "::ffff:127.0.0.1");
    let _ipv6 = connected(&context, &format!("tcp://[::1]:{port}"), true);
    assert_eq!(peer_address(&mut pull), "::1");
}

#[test]
fn every_interface_is_ipv4_s_without_the_option() {
    if !ipv6_available() {
        return;
    }
    let context = Context::new().unwrap();
    let mut pull = context.socket::<Pull>().unwrap();
    let bound = pull.bind("tcp://*:*").unwrap().to_string();
    assert!(bound.starts_with("tcp://0.0.0.0:"), "{bound}");
    let port = port(&bound);

    let _ipv6 = connected(&context, &format!("tcp://[::1]:{port}"), true);
    assert_eq!(pull.recv_timeout(BRIEFLY).unwrap(), None);
    let _ipv4 = connected(&context, &format!("tcp://127.0.0.1:{port}"), false);
    assert_eq!(peer_address(&mut pull), "127.0.0.1");
}

/// With the option an IPv4 address is the same address mapped into IPv6:
/// a bind to it is reported so, serves IPv4 peers, and is undone by the
/// endpoint as it was written, and a connection to it is named to the
/// socket's monitors as it was written, as libzmq names it.
#[test]
fn an_ipv4_address_is_mapped_into_ipv6_with_the_option() {
    if !ipv6_available() {
        return;
    }
    let context = Context::new().unwrap();
    let mut pull = context.socket_with::<Pull>(options(true)).unwrap();
    let written = format!("tcp://127.0.0.1:{}", free_port().port());
    let bound = pull.bind(&written).unwrap().to_string();
    assert_eq!(bound, written.replace("127.0.0.1", "[::ffff:127.0.0.1]"));

    for client_ipv6 in [false, true] {
        let mut push = context.socket_with::<Push>(options(client_ipv6)).unwrap();
        let mut monitor = push.monitor_of(EventMask::CONNECTED);
        push.connect(&written).unwrap();
        push.try_send("hello").unwrap();
        assert_eq!(peer_address(&mut pull), "::ffff:127.0.0.1");
        let event = monitor.recv_timeout(FIVE).unwrap().expect("connected");
        assert_eq!(event.kind, EventKind::Connected);
        assert_eq!(event.endpoint, written, "ipv6 {client_ipv6}");
    }

    pull.unbind(&written).unwrap();
    assert!(matches!(
        pull.unbind(&bound),
        Err(Error::UnknownEndpoint(_))
    ));
}

/// As libzmq's `zmq_ctx_set` of `ZMQ_IPV6`: the default of the sockets
/// made after it.
#[test]
fn a_context_s_option_is_that_of_the_sockets_made_after_it() {
    if !ipv6_available() {
        return;
    }
    let context = Context::new().unwrap();
    assert!(!context.ipv6());
    let mut before = context.socket::<Pull>().unwrap();
    context.clone().set_ipv6(true);
    assert!(context.ipv6());
    let mut after = context.socket::<Pull>().unwrap();
    let mut told_otherwise = context.socket_with::<Pull>(options(false)).unwrap();

    let bound = [&mut before, &mut after, &mut told_otherwise]
        .map(|socket| socket.bind("tcp://*:*").unwrap().to_string());
    assert!(bound[0].starts_with("tcp://0.0.0.0:"), "{}", bound[0]);
    assert!(bound[1].starts_with("tcp://[::]:"), "{}", bound[1]);
    assert!(bound[2].starts_with("tcp://0.0.0.0:"), "{}", bound[2]);
}

#[test]
fn the_option_set_on_a_socket_holds_for_binds_and_connects_made_after() {
    if !ipv6_available() {
        return;
    }
    let context = Context::new().unwrap();
    let mut pull = context.socket::<Pull>().unwrap();
    let ipv4 = pull.bind("tcp://*:*").unwrap().to_string();
    pull.set_ipv6(true);
    let ipv6 = pull.bind("tcp://[::1]:*").unwrap().to_string();
    assert!(ipv4.starts_with("tcp://0.0.0.0:"), "{ipv4}");

    let mut push = context.socket_with::<Push>(options(false)).unwrap();
    push.connect(&ipv6).unwrap();
    push.try_send("hello").unwrap();
    assert_eq!(pull.recv_timeout(BRIEFLY).unwrap(), None);
    // The connection made before would go on resolving to nothing; one
    // made now is to the address.
    push.disconnect(&ipv6).unwrap();
    push.set_ipv6(true);
    push.connect(&ipv6).unwrap();
    push.try_send("hello").unwrap();
    assert_eq!(peer_address(&mut pull), "::1");
}
