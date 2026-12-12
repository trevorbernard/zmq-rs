//! Undoing binds and connects, as libzmq's `zmq_unbind` and
//! `zmq_disconnect`, and spreading connections over I/O threads.

use std::net::TcpListener;
use std::time::Duration;

use zmq::{Context, Error, Message, Pull, Push, Reconnect, SocketOptions};
use zmq_test_ports::{free_endpoint, free_port};

const FIVE: Duration = Duration::from_secs(5);
const BRIEFLY: Duration = Duration::from_millis(200);

fn fast_reconnect() -> SocketOptions {
    SocketOptions::new().reconnect(Reconnect::Fixed {
        interval: Duration::from_millis(10),
    })
}

#[test]
fn connections_spread_over_several_io_threads() {
    let context = Context::with_io_threads(3).unwrap();
    let mut pulls: Vec<_> = (0..3).map(|_| context.socket::<Pull>().unwrap()).collect();
    let mut push = context.socket::<Push>().unwrap();
    for pull in &mut pulls {
        let bound = pull.bind(free_endpoint()).unwrap();
        push.connect(&bound).unwrap();
    }
    for i in 0..3 {
        push.send(format!("m{i}")).unwrap();
    }
    for pull in &mut pulls {
        assert!(
            pull.recv_timeout(FIVE).unwrap().is_some(),
            "every peer gets one"
        );
    }
}

#[test]
fn a_context_without_io_threads_refuses_tcp_and_ipc() {
    let context = Context::with_io_threads(0).unwrap();
    let mut pull = context.socket::<Pull>().unwrap();
    for endpoint in ["tcp://127.0.0.1:*", "ipc://*"] {
        assert!(
            matches!(pull.bind(endpoint), Err(zmq::Error::NoIoThread)),
            "{endpoint}"
        );
    }
    assert!(matches!(
        pull.connect("ipc:///nowhere"),
        Err(zmq::Error::NoIoThread)
    ));
    pull.bind("inproc://without-threads").unwrap();
}

#[test]
fn an_unbound_port_can_be_bound_again_at_once() {
    let context = Context::new().unwrap();
    let mut first = context.socket::<Pull>().unwrap();
    let bound = first.bind(free_endpoint()).unwrap().to_string();
    first.unbind(&bound).unwrap();
    let mut second = context.socket::<Pull>().unwrap();
    second.bind(&bound).expect("the port is free");
}

#[test]
fn unbinding_closes_accepted_connections() {
    let context = Context::new().unwrap();
    let mut first = context.socket::<Pull>().unwrap();
    let bound = first.bind(free_endpoint()).unwrap().to_string();
    let mut push = context.socket_with::<Push>(fast_reconnect()).unwrap();
    let mut monitor = push.monitor();
    push.connect(&bound).unwrap();
    push.send("before").unwrap();
    assert_eq!(
        first.recv_timeout(FIVE).unwrap(),
        Some(Message::from("before"))
    );
    first.unbind(&bound).unwrap();
    // Sent before the push sees its connection end, a message would go
    // down that connection and be lost, as in libzmq.
    while monitor.recv_timeout(FIVE).unwrap().expect("an event").kind
        != zmq::EventKind::Disconnected
    {}
    // The push reconnects to whoever binds the port next.
    let mut second = context.socket::<Pull>().unwrap();
    second.bind(&bound).unwrap();
    push.send("after").unwrap();
    assert_eq!(
        second.recv_timeout(FIVE).unwrap(),
        Some(Message::from("after"))
    );
    assert_eq!(first.recv_timeout(BRIEFLY).unwrap(), None);
}

#[test]
fn a_wildcard_host_names_the_same_bind() {
    let port = free_port().port();
    let context = Context::new().unwrap();
    let mut pull = context.socket::<Pull>().unwrap();
    pull.bind(format!("tcp://*:{port}")).unwrap();
    pull.unbind(format!("tcp://0.0.0.0:{port}")).unwrap();
    pull.bind(format!("tcp://0.0.0.0:{port}")).unwrap();
    pull.unbind(format!("tcp://*:{port}")).unwrap();
}

#[test]
fn unbinding_what_is_not_bound_fails() {
    let context = Context::new().unwrap();
    let mut pull = context.socket::<Pull>().unwrap();
    let bound = pull.bind("tcp://127.0.0.1:*").unwrap().to_string();
    assert!(matches!(
        pull.unbind("tcp://127.0.0.1:*"),
        Err(Error::UnknownEndpoint(_))
    ));
    pull.unbind(&bound).unwrap();
    assert!(matches!(
        pull.unbind(&bound),
        Err(Error::UnknownEndpoint(_))
    ));
    assert!(matches!(
        pull.unbind("nonsense"),
        Err(Error::InvalidEndpoint(_))
    ));
}

#[cfg(unix)]
#[test]
fn unbinding_ipc_removes_its_file() {
    let context = Context::new().unwrap();
    let mut pull = context.socket::<Pull>().unwrap();
    let bound = pull.bind("ipc://*").unwrap();
    let zmq::Endpoint::Ipc(path) = &bound else {
        panic!("an ipc endpoint");
    };
    assert!(path.exists());
    pull.unbind(&bound).unwrap();
    assert!(!path.exists());
}

#[test]
fn an_unbound_inproc_name_is_free() {
    let context = Context::new().unwrap();
    let mut first = context.socket::<Pull>().unwrap();
    first.bind("inproc://name").unwrap();
    first.unbind("inproc://name").unwrap();
    let mut second = context.socket::<Pull>().unwrap();
    second.bind("inproc://name").expect("the name is free");
}

#[test]
fn a_disconnected_peer_gets_no_more() {
    let context = Context::new().unwrap();
    let mut kept = context.socket::<Pull>().unwrap();
    let kept_at = kept.bind(free_endpoint()).unwrap().to_string();
    let mut dropped = context.socket::<Pull>().unwrap();
    let dropped_at = dropped.bind(free_endpoint()).unwrap().to_string();
    let mut push = context.socket::<Push>().unwrap();
    push.connect(&kept_at).unwrap();
    push.connect(&dropped_at).unwrap();
    push.disconnect(&dropped_at).unwrap();
    for i in 0..4 {
        push.send(format!("m{i}")).unwrap();
    }
    for i in 0..4 {
        assert_eq!(
            kept.recv_timeout(FIVE).unwrap(),
            Some(Message::from(format!("m{i}")))
        );
    }
    assert_eq!(dropped.recv_timeout(BRIEFLY).unwrap(), None);
}

#[test]
fn a_disconnected_endpoint_is_not_retried() {
    let context = Context::new().unwrap();
    let endpoint = free_endpoint();
    let mut push = context.socket_with::<Push>(fast_reconnect()).unwrap();
    push.connect(&endpoint).unwrap();
    push.disconnect(&endpoint).unwrap();
    let mut pull = context.socket::<Pull>().unwrap();
    pull.bind(&endpoint).unwrap();
    assert!(push.send_timeout("lost", BRIEFLY).is_err(), "no peer left");
    assert_eq!(pull.recv_timeout(BRIEFLY).unwrap(), None);
}

#[test]
fn a_connection_can_be_named_by_its_address() {
    let context = Context::new().unwrap();
    let mut pull = context.socket::<Pull>().unwrap();
    let port = match pull.bind(free_endpoint()).unwrap() {
        zmq::Endpoint::Tcp(addr) => addr.port(),
        other => panic!("a tcp endpoint, not {other}"),
    };
    let mut push = context.socket::<Push>().unwrap();
    push.connect(format!("tcp://localhost:{port}")).unwrap();
    // Another connection, which no name for the first one is a name for.
    let other = format!("tcp://127.0.0.1:{}", free_port().port());
    push.connect(&other).unwrap();
    push.disconnect(format!("tcp://127.0.0.1:{port}")).unwrap();
    assert!(matches!(
        push.disconnect(format!("tcp://localhost:{port}")),
        Err(Error::UnknownEndpoint(_))
    ));
    push.disconnect(&other).unwrap();
}

#[test]
fn an_immediate_connection_can_be_disconnected() {
    let context = Context::new().unwrap();
    let mut pull = context.socket::<Pull>().unwrap();
    let bound = pull.bind(free_endpoint()).unwrap().to_string();
    let mut push = context
        .socket_with::<Push>(fast_reconnect().immediate(true))
        .unwrap();
    push.connect(&bound).unwrap();
    push.send("connected").unwrap();
    assert_eq!(
        pull.recv_timeout(FIVE).unwrap(),
        Some(Message::from("connected"))
    );
    push.disconnect(&bound).unwrap();
    assert!(push.send_timeout("lost", BRIEFLY).is_err(), "no peer left");
}

#[test]
fn an_inproc_connection_can_be_disconnected() {
    let context = Context::new().unwrap();
    let mut pull = context.socket::<Pull>().unwrap();
    pull.bind("inproc://pipeline").unwrap();
    let mut push = context.socket::<Push>().unwrap();
    push.connect("inproc://pipeline").unwrap();
    push.disconnect("inproc://pipeline").unwrap();
    assert!(push.send_timeout("lost", BRIEFLY).is_err(), "no peer left");
}

#[test]
fn a_host_name_is_resolved_when_connecting_not_before() {
    let context = Context::new().unwrap();
    let mut push = context.socket_with::<Push>(fast_reconnect()).unwrap();
    let mut monitor = push.monitor();
    let endpoint = "tcp://no-such-host.invalid:5555";
    push.connect(endpoint).unwrap();
    // Each attempt looks the name up again, and retries when it fails.
    let retried = monitor
        .recv_timeout(FIVE)
        .unwrap()
        .expect("a retry in time");
    assert_eq!(retried.endpoint, endpoint);
    assert!(matches!(
        retried.kind,
        zmq::EventKind::ConnectRetried { .. }
    ));
    push.disconnect(endpoint).unwrap();
}

#[cfg(target_os = "linux")]
#[test]
fn a_socket_binds_an_interface_by_name() {
    let context = Context::new().unwrap();
    let mut pull = context.socket::<Pull>().unwrap();
    let bound = pull.bind("tcp://lo:*").unwrap();
    assert!(bound.tcp_addr().unwrap().ip().is_loopback(), "{bound}");
    let mut push = context.socket::<Push>().unwrap();
    push.connect(&bound).unwrap();
    push.send("over lo").unwrap();
    assert_eq!(
        pull.recv_timeout(FIVE).unwrap(),
        Some(Message::from("over lo"))
    );
}

#[test]
fn a_connection_leaves_from_its_source() {
    let source_port = free_port().port();
    let listener = TcpListener::bind(free_port()).unwrap();
    let address = listener.local_addr().unwrap();
    let context = Context::new().unwrap();
    let mut push = context.socket::<Push>().unwrap();
    push.connect(format!("tcp://127.0.0.1:{source_port};{address}"))
        .unwrap();
    let (_, peer) = listener.accept().unwrap();
    assert_eq!(peer.port(), source_port);
}

#[test]
fn what_bind_returns_can_be_connected_to_and_unbound() {
    let context = Context::new().unwrap();
    let mut endpoints = vec![
        "tcp://127.0.0.1:*".to_owned(),
        "inproc://returned".to_owned(),
    ];
    #[cfg(unix)]
    endpoints.push("ipc://*".to_owned());
    #[cfg(target_os = "linux")]
    endpoints.push(format!("ipc://@zmq-rs-returned-{}", std::process::id()));
    for endpoint in endpoints {
        let mut pull = context.socket::<Pull>().unwrap();
        let bound = pull.bind(&endpoint).unwrap();
        let mut push = context.socket::<Push>().unwrap();
        push.connect(&bound).unwrap();
        push.send("hi").unwrap();
        assert_eq!(
            pull.recv_timeout(FIVE).unwrap(),
            Some("hi".into()),
            "{endpoint}"
        );
        push.disconnect(&bound).unwrap();
        pull.unbind(bound).unwrap();
    }
}

#[test]
fn a_socket_tells_where_it_last_went() {
    let context = Context::new().unwrap();
    let mut push = context.socket::<Push>().unwrap();
    assert_eq!(push.last_endpoint(), None);

    let bound = push.bind("tcp://127.0.0.1:*").unwrap().to_string();
    assert_eq!(push.last_endpoint(), Some(bound.as_str()));

    // As written, not as resolved.
    let written = format!("tcp://localhost:{}", free_port().port());
    push.connect(written.as_str()).unwrap();
    assert_eq!(push.last_endpoint(), Some(written.as_str()));

    assert!(push.connect("tcp://no-port").is_err());
    assert_eq!(
        push.last_endpoint(),
        Some(written.as_str()),
        "it went nowhere"
    );

    push.bind("inproc://last").unwrap();
    assert_eq!(push.last_endpoint(), Some("inproc://last"));
}

#[test]
fn a_listener_of_the_application_s_needs_an_io_thread() {
    let context = Context::with_io_threads(0).unwrap();
    let mut pull = context.socket::<Pull>().unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    assert!(matches!(
        pull.bind_tcp_listener(listener),
        Err(Error::NoIoThread)
    ));
}

#[test]
fn a_listener_of_the_application_s_is_unbound_as_any_other() {
    let context = Context::new().unwrap();
    let mut pull = context.socket::<Pull>().unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let bound = pull.bind_tcp_listener(listener).unwrap();
    assert_eq!(bound.tcp_addr(), Some(addr));
    assert_eq!(pull.last_endpoint(), Some(bound.to_string().as_str()));

    pull.unbind(format!("tcp://{addr}")).unwrap();
    assert!(matches!(
        pull.unbind(format!("tcp://{addr}")),
        Err(Error::UnknownEndpoint(_))
    ));
    // Closed with the unbind, so the port can be bound again.
    let started = std::time::Instant::now();
    while TcpListener::bind(addr).is_err() {
        assert!(started.elapsed() < FIVE, "the listener was never closed");
        std::thread::sleep(Duration::from_millis(5));
    }
}

#[cfg(target_os = "linux")]
#[test]
fn a_listener_in_the_abstract_namespace_is_bound_by_its_name() {
    use std::os::linux::net::SocketAddrExt;
    use std::os::unix::net::{SocketAddr, UnixListener};

    let name = format!("zmq-rs-listener-{}", std::process::id());
    let listener =
        UnixListener::bind_addr(&SocketAddr::from_abstract_name(&name).unwrap()).unwrap();
    let context = Context::new().unwrap();
    let mut pull = context.socket::<Pull>().unwrap();
    let bound = pull.bind_unix_listener(listener).unwrap();
    assert_eq!(bound.to_string(), format!("ipc://@{name}"));

    let mut push = context.socket::<Push>().unwrap();
    push.connect(bound).unwrap();
    push.send("job").unwrap();
    assert_eq!(pull.recv_timeout(FIVE).unwrap(), Some(Message::from("job")));
}
