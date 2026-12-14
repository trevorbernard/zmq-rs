//! Socket monitoring, as libzmq's `zmq_socket_monitor`: typed events about
//! a socket's listeners and connections.

use std::net::TcpListener;
use std::thread;
use std::time::{Duration, Instant};

use zmq::{
    Context, Credential, Event, EventKind, EventMask, HandshakeFailure, Monitor, PlainCredentials,
    Pull, Push, Reconnect, Security, SocketOptions,
};
use zmq_test_ports::{free_endpoint, free_port};
use zmq_test_zap::ZapHandler;

const FIVE: Duration = Duration::from_secs(5);

/// Every event up to and including the first matching `wanted`, failing
/// after five seconds with everything seen so far.
fn events_until(monitor: &mut Monitor, wanted: impl Fn(&EventKind) -> bool) -> Vec<EventKind> {
    let started = Instant::now();
    let mut seen = Vec::new();
    loop {
        if let Ok(Some(event)) = monitor.try_recv() {
            let done = wanted(&event.kind);
            seen.push(event.kind);
            if done {
                return seen;
            }
            continue;
        }
        assert!(started.elapsed() < FIVE, "not among {seen:#?}");
        thread::sleep(Duration::from_millis(1));
    }
}

/// Waits for the first event matching `wanted`, failing after five seconds
/// with everything seen so far.
fn expect(monitor: &mut Monitor, wanted: impl Fn(&EventKind) -> bool) -> Event {
    let started = Instant::now();
    let mut seen = Vec::new();
    loop {
        if let Ok(Some(event)) = monitor.try_recv() {
            if wanted(&event.kind) {
                return event;
            }
            seen.push(event);
            continue;
        }
        assert!(started.elapsed() < FIVE, "not among {seen:#?}");
        thread::sleep(Duration::from_millis(1));
    }
}

#[test]
fn binding_reports_listening_or_bind_failed() {
    let context = Context::new().unwrap();
    let mut first = context.socket::<Pull>().unwrap();
    let mut monitor = first.monitor();
    let bound = first.bind(free_endpoint()).unwrap();
    let event = expect(&mut monitor, |kind| *kind == EventKind::Listening);
    assert_eq!(event.endpoint, bound.to_string());

    let mut second = context.socket::<Pull>().unwrap();
    let mut second_monitor = second.monitor();
    assert!(second.bind(&bound).is_err());
    let event = expect(&mut second_monitor, |kind| {
        *kind == EventKind::BindFailed(std::io::ErrorKind::AddrInUse)
    });
    assert_eq!(event.endpoint, bound.to_string());
}

#[test]
fn both_ends_report_a_connection_and_its_handshake() {
    let context = Context::new().unwrap();
    let mut pull = context.socket::<Pull>().unwrap();
    let mut server = pull.monitor();
    let bound = pull.bind(free_endpoint()).unwrap();
    let mut push = context.socket::<Push>().unwrap();
    let mut client = push.monitor();
    push.connect(&bound).unwrap();

    let connected = expect(&mut client, |kind| *kind == EventKind::Connected);
    assert_eq!(connected.endpoint, bound.to_string());
    expect(&mut client, |kind| *kind == EventKind::HandshakeSucceeded);
    let accepted = expect(&mut server, |kind| *kind == EventKind::Accepted);
    assert_eq!(accepted.endpoint, bound.to_string());
    expect(&mut server, |kind| *kind == EventKind::HandshakeSucceeded);
}

#[test]
fn a_lost_peer_is_reported_and_retried() {
    let context = Context::new().unwrap();
    let mut pull = context.socket::<Pull>().unwrap();
    let bound = pull.bind(free_endpoint()).unwrap();
    let mut push = context
        .socket_with::<Push>(SocketOptions::new().reconnect(Reconnect::Fixed {
            interval: Duration::from_millis(30),
        }))
        .unwrap();
    let mut client = push.monitor();
    push.connect(&bound).unwrap();
    expect(&mut client, |kind| *kind == EventKind::HandshakeSucceeded);
    drop(pull);
    expect(&mut client, |kind| *kind == EventKind::Disconnected);
    let retried = expect(&mut client, |kind| {
        matches!(kind, EventKind::ConnectRetried { .. })
    });
    let EventKind::ConnectRetried { interval } = retried.kind else {
        unreachable!()
    };
    assert!(interval <= Duration::from_millis(60), "{interval:?}");
}

#[test]
fn closing_a_listener_reports_closed() {
    let context = Context::new().unwrap();
    let mut pull = context.socket::<Pull>().unwrap();
    let mut monitor = pull.monitor();
    let bound = pull.bind(free_endpoint()).unwrap();
    drop(pull);
    let event = expect(&mut monitor, |kind| *kind == EventKind::Closed);
    assert_eq!(event.endpoint, bound.to_string());
}

#[test]
fn an_incompatible_peer_is_disconnected_and_no_more_is_said_as_libzmq_says_no_more() {
    let context = Context::new().unwrap();
    let mut server_socket = context.socket::<Push>().unwrap();
    let mut server = server_socket.monitor();
    let bound = server_socket.bind(free_endpoint()).unwrap();
    let mut client_socket = context
        .socket_with::<Push>(SocketOptions::new().reconnect(Reconnect::Never))
        .unwrap();
    let mut client = client_socket.monitor();
    client_socket.connect(&bound).unwrap();

    let disconnected = |kind: &EventKind| *kind == EventKind::Disconnected;
    assert_eq!(
        events_until(&mut server, disconnected),
        [
            EventKind::Listening,
            EventKind::Accepted,
            EventKind::Disconnected
        ]
    );
    assert_eq!(
        events_until(&mut client, disconnected),
        [
            EventKind::ConnectDelayed,
            EventKind::Connected,
            EventKind::Disconnected
        ]
    );
}

#[test]
fn a_denied_client_is_reported_as_an_authentication_failure() {
    let context = Context::new().unwrap();
    let _handler = ZapHandler::denying(&context);
    let mut pull = context
        .socket_with::<Pull>(SocketOptions::new().security(Security::PlainServer))
        .unwrap();
    let mut server = pull.monitor();
    let bound = pull.bind(free_endpoint()).unwrap();
    let mut push = context
        .socket_with::<Push>(SocketOptions::new().security(Security::PlainClient(
            PlainCredentials {
                username: Credential::new("who").unwrap(),
                password: Credential::new("me").unwrap(),
            },
        )))
        .unwrap();
    let mut client = push.monitor();
    push.connect(&bound).unwrap();
    let denied = EventKind::HandshakeFailed(HandshakeFailure::Authentication { status: 400 });
    expect(&mut server, |kind| *kind == denied);
    expect(&mut client, |kind| *kind == denied);
}

#[test]
fn a_silent_server_fails_the_handshake_without_detail() {
    let listener = TcpListener::bind(free_port()).unwrap();
    let context = Context::new().unwrap();
    let mut push = context
        .socket_with::<Push>(
            SocketOptions::new()
                .handshake_timeout(Duration::from_millis(50))
                .reconnect(Reconnect::Never),
        )
        .unwrap();
    let mut client = push.monitor();
    push.connect(format!("tcp://{}", listener.local_addr().unwrap()))
        .unwrap();
    let (_silent, _) = listener.accept().unwrap();
    expect(&mut client, |kind| *kind == EventKind::Connected);
    expect(&mut client, |kind| {
        *kind == EventKind::HandshakeFailed(HandshakeFailure::NoDetail)
    });
    expect(&mut client, |kind| *kind == EventKind::Disconnected);
}

/// ZMTP 1.0 and 2.0 have no security handshake, and libzmq tells its
/// monitors of nothing else: an old peer's never succeeds, and has failed
/// when the peer leaves, though its messages arrived.
#[test]
fn an_old_peer_s_handshake_never_succeeds_and_has_failed_when_it_leaves() {
    use std::io::Write;

    let context = Context::new().unwrap();
    let mut pull = context.socket::<Pull>().unwrap();
    let mut monitor = pull.monitor();
    let bound = pull.bind("tcp://127.0.0.1:*").unwrap().to_string();
    let mut peer = std::net::TcpStream::connect(bound.strip_prefix("tcp://").unwrap()).unwrap();
    // A ZMTP 2.0 PUSH: its greeting, an empty identity, and a message.
    peer.write_all(&[0xff, 0, 0, 0, 0, 0, 0, 0, 1, 0x7f, 1, 8, 0, 0])
        .unwrap();
    peer.write_all(b"\x00\x03one").unwrap();
    assert_eq!(pull.recv_timeout(FIVE).unwrap(), Some("one".into()));
    drop(peer);
    assert_eq!(
        events_until(&mut monitor, |kind| *kind == EventKind::Disconnected),
        [
            EventKind::Listening,
            EventKind::Accepted,
            EventKind::HandshakeFailed(HandshakeFailure::NoDetail),
            EventKind::Disconnected,
        ]
    );
}

#[test]
fn backoff_starts_over_once_a_connection_is_made() {
    let listener = TcpListener::bind(free_port()).unwrap();
    let address = listener.local_addr().unwrap();
    // Accepts each connection and drops it before any handshake.
    thread::spawn(move || {
        for stream in listener.incoming() {
            drop(stream);
        }
    });
    let initial = Duration::from_millis(20);
    let context = Context::new().unwrap();
    let mut push = context
        .socket_with::<Push>(SocketOptions::new().reconnect(Reconnect::Backoff {
            initial,
            max: Duration::from_secs(1),
        }))
        .unwrap();
    let mut monitor = push.monitor();
    push.connect(format!("tcp://{address}")).unwrap();
    for _ in 0..4 {
        let event = expect(&mut monitor, |kind| {
            matches!(kind, EventKind::ConnectRetried { .. })
        });
        let EventKind::ConnectRetried { interval } = event.kind else {
            unreachable!("matched above");
        };
        assert!(interval < 2 * initial, "{interval:?} grew past the first");
    }
}

#[test]
fn a_zero_handshake_timeout_means_none() {
    let no_limit = || SocketOptions::new().handshake_timeout(Duration::ZERO);
    let context = Context::new().unwrap();
    let mut pull = context.socket_with::<Pull>(no_limit()).unwrap();
    let bound = pull.bind(free_endpoint()).unwrap();
    let mut push = context.socket_with::<Push>(no_limit()).unwrap();
    let mut client = push.monitor();
    push.connect(&bound).unwrap();
    expect(&mut client, |kind| *kind == EventKind::HandshakeSucceeded);
    push.send("through").unwrap();
    assert_eq!(
        pull.recv_timeout(FIVE).unwrap(),
        Some(zmq::Message::from("through"))
    );
}

#[test]
fn every_monitor_hears_every_event() {
    let context = Context::new().unwrap();
    let mut pull = context.socket::<Pull>().unwrap();
    let mut first = pull.monitor();
    let mut second = pull.monitor();
    pull.bind(free_endpoint()).unwrap();
    expect(&mut first, |kind| *kind == EventKind::Listening);
    expect(&mut second, |kind| *kind == EventKind::Listening);
}

#[cfg(unix)]
#[test]
fn ipc_endpoints_are_reported_too() {
    let context = Context::new().unwrap();
    let mut pull = context.socket::<Pull>().unwrap();
    let mut monitor = pull.monitor();
    let bound = pull.bind("ipc://*").unwrap();
    let mut push = context.socket::<Push>().unwrap();
    push.connect(&bound).unwrap();
    let accepted = expect(&mut monitor, |kind| *kind == EventKind::Accepted);
    assert_eq!(accepted.endpoint, bound.to_string());
}

#[test]
fn an_accepted_connection_is_not_also_reported_as_connected() {
    let context = Context::new().unwrap();
    let mut pull = context.socket::<Pull>().unwrap();
    let mut server = pull.monitor();
    let bound = pull.bind(free_endpoint()).unwrap();
    let mut push = context.socket::<Push>().unwrap();
    push.connect(&bound).unwrap();
    let seen = events_until(&mut server, |kind| *kind == EventKind::HandshakeSucceeded);
    assert_eq!(
        seen,
        [
            EventKind::Listening,
            EventKind::Accepted,
            EventKind::HandshakeSucceeded
        ]
    );
}

#[test]
fn an_attempt_that_never_connects_closes_and_retries() {
    let context = Context::new().unwrap();
    let mut push = context
        .socket_with::<Push>(SocketOptions::new().reconnect(Reconnect::Fixed {
            interval: Duration::from_millis(10),
        }))
        .unwrap();
    let mut monitor = push.monitor();
    push.connect(free_endpoint()).unwrap();
    let mut seen = Vec::new();
    for _ in 0..3 {
        seen.extend(events_until(&mut monitor, |kind| {
            matches!(kind, EventKind::ConnectRetried { .. })
        }));
    }
    // As libzmq reports them: under way, then neither `Connected` nor
    // `Disconnected`.
    assert_eq!(seen.len(), 9, "{seen:?}");
    for attempt in seen.as_chunks::<3>().0 {
        assert!(
            matches!(
                attempt,
                [
                    EventKind::ConnectDelayed,
                    EventKind::Closed,
                    EventKind::ConnectRetried { .. }
                ]
            ),
            "{seen:?}"
        );
    }
}

/// Waits for `monitor` to report its socket gone, past any events.
#[test]
fn a_monitor_made_with_a_mask_hears_only_those_kinds() {
    let context = Context::new().unwrap();
    let mut pull = context.socket::<Pull>().unwrap();
    let mut push = context.socket::<Push>().unwrap();
    let mut masked = push.monitor_of(EventMask::HANDSHAKE_SUCCEEDED | EventMask::DISCONNECTED);
    let mut all = push.monitor();
    let bound = pull.bind(free_endpoint()).unwrap();
    push.connect(&bound).unwrap();
    expect(&mut all, |kind| *kind == EventKind::HandshakeSucceeded);
    pull.unbind(&bound).unwrap();
    expect(&mut all, |kind| *kind == EventKind::Disconnected);
    let heard: Vec<EventKind> = std::iter::from_fn(|| masked.try_recv().unwrap())
        .map(|event| event.kind)
        .collect();
    assert_eq!(
        heard,
        [EventKind::HandshakeSucceeded, EventKind::Disconnected]
    );
}

/// A listener on every interface is bound at none a peer can be told
/// of.
#[test]
fn an_accepted_connection_is_named_by_the_address_the_peer_came_to() {
    let context = Context::new().unwrap();
    let mut pull = context.socket::<Pull>().unwrap();
    let mut push = context.socket::<Push>().unwrap();
    let mut server = pull.monitor();
    let mut client = push.monitor();
    let bound = pull.bind("tcp://*:*").unwrap().to_string();
    let port = bound.rsplit_once(':').unwrap().1;
    let written = format!("tcp://localhost:{port}");
    let came_to = format!("tcp://127.0.0.1:{port}");
    push.connect(&written).unwrap();

    let listening = expect(&mut server, |kind| *kind == EventKind::Listening);
    assert_eq!(listening.endpoint, bound);
    assert_eq!(
        (listening.local.as_deref(), listening.remote),
        (Some(&*bound), None)
    );

    let delayed = expect(&mut client, |kind| *kind == EventKind::ConnectDelayed);
    assert_eq!(
        (delayed.local, delayed.remote.as_deref()),
        (None, Some(&*written))
    );
    let connected = expect(&mut client, |kind| *kind == EventKind::Connected);
    assert_eq!(connected.endpoint, written);
    assert_eq!(connected.remote.as_deref(), Some(&*written));
    let own = connected.local.expect("the client's own address");
    assert!(
        own.starts_with("tcp://127.0.0.1:") && own != came_to,
        "{own}"
    );

    for kind in [EventKind::Accepted, EventKind::HandshakeSucceeded] {
        let event = expect(&mut server, |seen| *seen == kind);
        assert_eq!(event.endpoint, came_to, "{kind:?}");
        assert_eq!(event.local.as_deref(), Some(&*came_to), "{kind:?}");
        assert_eq!(event.remote.as_deref(), Some(&*own), "{kind:?}");
    }
}

/// What a connection no longer has is not said of its next attempt.
#[test]
fn a_retry_is_about_no_address_of_our_own() {
    let context = Context::new().unwrap();
    let mut pull = context.socket::<Pull>().unwrap();
    let mut push = context
        .socket_with::<Push>(SocketOptions::new().reconnect(Reconnect::Fixed {
            interval: Duration::from_millis(10),
        }))
        .unwrap();
    let mut monitor = push.monitor();
    let bound = pull.bind(free_endpoint()).unwrap().to_string();
    push.connect(&bound).unwrap();
    expect(&mut monitor, |kind| *kind == EventKind::HandshakeSucceeded);
    drop(pull);
    let lost = expect(&mut monitor, |kind| *kind == EventKind::Disconnected);
    assert!(lost.local.is_some(), "{lost:?}");
    for _ in 0..2 {
        let retried = expect(&mut monitor, |kind| {
            matches!(kind, EventKind::ConnectRetried { .. })
        });
        assert_eq!(
            (retried.local, retried.remote.as_deref()),
            (None, Some(&*bound))
        );
    }
}

#[cfg(unix)]
#[test]
fn a_wildcard_ipc_listener_whose_file_is_gone_fails_to_close() {
    let gone = EventKind::CloseFailed(std::io::ErrorKind::NotFound);
    let context = Context::new().unwrap();

    let mut unbound = context.socket::<Pull>().unwrap();
    let mut monitor = unbound.monitor();
    let bound = unbound.bind("ipc://*").unwrap().to_string();
    std::fs::remove_file(bound.strip_prefix("ipc://").unwrap()).unwrap();
    unbound.unbind(&bound).unwrap();
    let kinds = events_until(&mut monitor, |kind| *kind != EventKind::Listening);
    assert_eq!(kinds, [EventKind::Listening, gone.clone()]);

    // A socket that closes says the same of its listeners.
    let mut closed = context.socket::<Pull>().unwrap();
    let mut monitor = closed.monitor();
    let bound = closed.bind("ipc://*").unwrap().to_string();
    std::fs::remove_file(bound.strip_prefix("ipc://").unwrap()).unwrap();
    drop(closed);
    let kinds = events_until(&mut monitor, |kind| *kind != EventKind::Listening);
    assert_eq!(kinds, [EventKind::Listening, gone]);
}

fn assert_closes(mut monitor: Monitor) {
    let started = Instant::now();
    while let Ok(event) = monitor.recv_timeout(FIVE) {
        assert!(event.is_some(), "still open");
        assert!(started.elapsed() < FIVE, "still open");
    }
    assert_eq!(
        monitor.recv_timeout(Duration::ZERO),
        Err(zmq::MonitorStopped)
    );
}

#[test]
fn a_monitor_closes_with_its_socket_after_an_inproc_bind() {
    let context = Context::new().unwrap();
    let mut socket = context.socket::<Pull>().unwrap();
    let monitor = socket.monitor();
    socket.bind("inproc://bound-then-dropped").unwrap();
    drop(socket);
    assert_closes(monitor);
}

#[test]
fn a_monitor_closes_with_its_socket_after_an_inproc_connect() {
    let context = Context::new().unwrap();
    let mut socket = context.socket::<Pull>().unwrap();
    let monitor = socket.monitor();
    socket.connect("inproc://never-bound").unwrap();
    drop(socket);
    assert_closes(monitor);
}

const BRIEFLY: Duration = Duration::from_millis(100);

/// A socket bound once, its monitor, and where it is bound: the monitor
/// has one event to give, `Listening`.
fn listening(context: &Context) -> (zmq::Socket<Pull>, Monitor, String) {
    let mut socket = context.socket::<Pull>().unwrap();
    let monitor = socket.monitor();
    let bound = socket.bind(free_endpoint()).unwrap().to_string();
    (socket, monitor, bound)
}

#[test]
fn a_monitor_is_polled_with_sockets_until_an_event_waits() {
    let context = Context::new().unwrap();
    let mut socket = context.socket::<Pull>().unwrap();
    let mut monitor = socket.monitor();
    assert_eq!(
        zmq::poll_timeout([monitor.readable(), socket.readable()], BRIEFLY),
        Ok(None)
    );
    let bound = socket.bind(free_endpoint()).unwrap().to_string();
    assert_eq!(
        zmq::poll_timeout([monitor.readable(), socket.readable()], FIVE),
        Ok(Some([true, false]))
    );
    let event = monitor.try_recv().unwrap().expect("readable");
    assert_eq!((event.kind, event.endpoint), (EventKind::Listening, bound));
    assert_eq!(monitor.try_recv(), Ok(None));
}

#[test]
fn a_poll_wakes_for_an_event_that_comes_later() {
    let context = Context::new().unwrap();
    let mut socket = context.socket::<Pull>().unwrap();
    let mut monitor = socket.monitor();
    let binder = thread::spawn(move || {
        thread::sleep(BRIEFLY);
        socket.bind(free_endpoint()).unwrap();
        socket
    });
    assert_eq!(
        zmq::poll_timeout([monitor.readable()], FIVE),
        Ok(Some([true]))
    );
    binder.join().unwrap();
}

/// A poll takes the event it finds, so each receive has to hand it over:
/// it is the only one there is.
#[test]
fn every_receive_returns_the_event_a_poll_found() {
    type Receive = fn(&mut Monitor) -> Option<Event>;
    let receives: [(&str, Receive); 5] = [
        ("try_recv", |monitor| monitor.try_recv().unwrap()),
        ("recv", |monitor| monitor.recv().ok()),
        ("recv_timeout", |monitor| {
            monitor.recv_timeout(Duration::ZERO).unwrap()
        }),
        ("poll_recv", |monitor| {
            let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
            match monitor.poll_recv(&mut cx) {
                std::task::Poll::Ready(event) => event.ok(),
                std::task::Poll::Pending => None,
            }
        }),
        ("recv_async", |monitor| {
            let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
            match std::pin::pin!(monitor.recv_async()).poll(&mut cx) {
                std::task::Poll::Ready(event) => event.ok(),
                std::task::Poll::Pending => None,
            }
        }),
    ];
    let context = Context::new().unwrap();
    for (name, receive) in receives {
        let (_socket, mut monitor, bound) = listening(&context);
        // Twice: an event the poll took still counts.
        for _ in 0..2 {
            assert_eq!(
                zmq::poll_timeout([monitor.readable()], FIVE),
                Ok(Some([true])),
                "{name}"
            );
        }
        let event = receive(&mut monitor).unwrap_or_else(|| panic!("{name} found none"));
        assert_eq!(
            (event.kind, event.endpoint),
            (EventKind::Listening, bound),
            "{name}"
        );
        assert_eq!(
            zmq::poll_timeout([monitor.readable()], Duration::ZERO),
            Ok(None),
            "{name}"
        );
    }
}

#[test]
fn events_come_in_order_whether_a_poll_took_one_or_not() {
    let context = Context::new().unwrap();
    let (mut socket, mut monitor, first) = listening(&context);
    assert_eq!(zmq::poll([monitor.readable()]), Ok([true]));
    let second = socket.bind(free_endpoint()).unwrap().to_string();
    let endpoints: Vec<_> = (0..2)
        .map(|_| monitor.recv_timeout(FIVE).unwrap().expect("two").endpoint)
        .collect();
    assert_eq!(endpoints, [first, second]);
}

/// Otherwise a loop that polls a monitor waits forever once its socket is
/// gone.
#[test]
fn a_stopped_monitor_is_readable_and_its_receive_says_why() {
    let context = Context::new().unwrap();
    let (socket, mut monitor, _) = listening(&context);
    drop(socket);
    let started = Instant::now();
    loop {
        assert_eq!(
            zmq::poll_timeout([monitor.readable()], FIVE),
            Ok(Some([true]))
        );
        match monitor.try_recv() {
            Ok(event) => assert!(event.is_some(), "readable"),
            Err(zmq::MonitorStopped) => break,
        }
        assert!(started.elapsed() < FIVE, "still open");
    }
    assert_eq!(zmq::poll([monitor.readable()]), Ok([true]));
    assert_eq!(monitor.try_recv(), Err(zmq::MonitorStopped));
}

/// Whether `fd` turns readable within `timeout`, as an event loop would
/// find it.
fn readable_within(fd: &zmq::SocketFd, timeout: Duration) -> bool {
    use std::os::fd::AsFd;

    let item = zmq::PollItem::fd_readable(fd.as_fd()).unwrap();
    zmq::poll_timeout([item], timeout).unwrap().is_some()
}

fn signalled(fd: &zmq::SocketFd) -> bool {
    readable_within(fd, FIVE)
}

fn quiet(fd: &zmq::SocketFd) -> bool {
    !readable_within(fd, BRIEFLY)
}

#[test]
fn a_monitor_s_new_descriptor_is_readable_until_the_monitor_is_looked_at() {
    use std::os::fd::AsRawFd;

    let context = Context::new().unwrap();
    let socket = context.socket::<Pull>().unwrap();
    let mut monitor = socket.monitor();
    let fd = monitor.fd().unwrap();
    assert_eq!(monitor.fd().unwrap().as_raw_fd(), fd.as_raw_fd());
    assert!(signalled(&fd));
    assert_eq!(monitor.try_recv(), Ok(None));
    assert!(quiet(&fd));
}

#[test]
fn an_event_makes_a_monitor_s_descriptor_readable() {
    let context = Context::new().unwrap();
    let mut socket = context.socket::<Pull>().unwrap();
    let mut monitor = socket.monitor();
    let fd = monitor.fd().unwrap();
    assert_eq!(monitor.try_recv(), Ok(None));
    assert!(quiet(&fd));

    for round in 0..3 {
        let bound = socket.bind(free_endpoint()).unwrap().to_string();
        assert!(signalled(&fd), "round {round}");
        let event = monitor.try_recv().unwrap().expect("signalled");
        assert_eq!((event.kind, event.endpoint), (EventKind::Listening, bound));
        // Quiet only once the monitor has been found with no more.
        assert_eq!(monitor.try_recv(), Ok(None), "round {round}");
        assert!(quiet(&fd), "round {round}");
    }
}

/// Otherwise a loop that waits on the descriptor waits forever once the
/// socket is gone.
#[test]
fn a_monitor_that_stops_makes_its_descriptor_readable() {
    let context = Context::new().unwrap();
    let socket = context.socket::<Pull>().unwrap();
    let mut monitor = socket.monitor();
    let fd = monitor.fd().unwrap();
    assert_eq!(monitor.try_recv(), Ok(None));
    assert!(quiet(&fd));

    drop(socket);
    assert!(signalled(&fd));
    assert_eq!(monitor.try_recv(), Err(zmq::MonitorStopped));
}

#[test]
fn an_event_a_poll_took_is_received_with_a_descriptor_too() {
    let context = Context::new().unwrap();
    let (_socket, mut monitor, bound) = listening(&context);
    let _fd = monitor.fd().unwrap();
    assert_eq!(
        zmq::poll_timeout([monitor.readable()], FIVE),
        Ok(Some([true]))
    );
    let event = monitor.try_recv().unwrap().expect("readable");
    assert_eq!((event.kind, event.endpoint), (EventKind::Listening, bound));
}

#[cfg(feature = "draft")]
mod pipes_stats {
    use zmq::{EventMask, Hwm, PipesStatsError, Pull, Push};

    use super::*;

    #[test]
    fn a_monitor_that_is_gone_no_longer_asks_for_pipes_statistics() {
        let context = Context::new().unwrap();
        let mut push = context.socket::<Push>().unwrap();
        let monitor = push.monitor_of(EventMask::PIPES_STATS);
        assert_eq!(push.monitor_pipes_stats(), Err(PipesStatsError::NoPipes));
        drop(monitor);
        assert_eq!(
            push.monitor_pipes_stats(),
            Err(PipesStatsError::NotMonitored)
        );
    }

    #[test]
    fn a_monitor_of_every_event_is_told_each_connection_s_queues() {
        let context = Context::new().unwrap();
        let options = SocketOptions::new().send_hwm(Hwm::from(4));
        let mut push = context.socket_with::<Push>(options).unwrap();
        let mut monitor = push.monitor();
        let endpoint = push.bind(free_endpoint()).unwrap().to_string();
        let mut pulls = [(); 2].map(|()| {
            let mut pull = context.socket::<Pull>().unwrap();
            pull.connect(&endpoint).unwrap();
            pull
        });
        // Both are up before the first job, so each is sent one.
        for _ in 0..2 {
            expect(&mut monitor, |kind| {
                matches!(kind, EventKind::HandshakeSucceeded)
            });
        }
        for _ in 0..2 {
            push.send_timeout("job", FIVE).unwrap();
        }
        for pull in &mut pulls {
            pull.recv_timeout(FIVE).unwrap().expect("a job");
        }
        push.monitor_pipes_stats().unwrap();
        for _ in 0..2 {
            let event = expect(&mut monitor, |kind| {
                matches!(kind, EventKind::PipesStats { .. })
            });
            // Counted from the last low-water mark the reader passed: 0.
            assert_eq!(
                event.kind,
                EventKind::PipesStats {
                    outbound: 1,
                    inbound: 0
                }
            );
            assert_eq!(event.local.as_deref(), Some(endpoint.as_str()));
            assert_eq!(event.endpoint, endpoint);
        }
        assert_eq!(monitor.recv_timeout(BRIEFLY).unwrap(), None, "one each");
    }

    #[test]
    fn an_inproc_connection_reports_no_pipes_statistics() {
        let context = Context::new().unwrap();
        let mut push = context.socket::<Push>().unwrap();
        push.bind("inproc://monitor-pipes-stats").unwrap();
        let mut pull = context.socket::<Pull>().unwrap();
        pull.connect("inproc://monitor-pipes-stats").unwrap();
        push.send_timeout("job", FIVE).unwrap();
        let mut monitor = push.monitor_of(EventMask::PIPES_STATS);
        assert_eq!(push.monitor_pipes_stats(), Ok(()));
        assert_eq!(monitor.recv_timeout(BRIEFLY).unwrap(), None);
    }
}
