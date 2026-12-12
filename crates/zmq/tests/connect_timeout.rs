//! `SocketOptions::connect_timeout` (`ZMQ_CONNECT_TIMEOUT`): giving up a
//! TCP connect that is not answered sooner than the system does.

use std::time::{Duration, Instant};

use zmq::{Context, EventKind, EventMask, Linger, Monitor, Push, Reconnect, Socket, SocketOptions};
use zmq_test_ports::Unanswering;

const TIMEOUT: Duration = Duration::from_millis(150);
/// Long enough to tell a retry from the attempt before it. An interval is
/// this and up to as much again, as libzmq spreads them.
const RETRY: Duration = Duration::from_millis(700);
/// The system gives up a connect only after minutes.
const WELL_PAST_THE_TIMEOUT: Duration = Duration::from_millis(600);

fn options() -> SocketOptions {
    SocketOptions::new()
        .linger(Linger::For(Duration::ZERO))
        .reconnect(Reconnect::Fixed { interval: RETRY })
}

fn connecting(
    context: &Context,
    options: SocketOptions,
    to: &Unanswering,
) -> (Socket<Push>, Monitor) {
    let mut push = context.socket_with::<Push>(options).unwrap();
    let monitor = push.monitor();
    push.connect(to.endpoint()).unwrap();
    (push, monitor)
}

/// What the monitor hears within `window`.
fn heard(monitor: &mut Monitor, window: Duration) -> Vec<EventKind> {
    let until = Instant::now() + window;
    let mut kinds = Vec::new();
    while let Some(left) = until.checked_duration_since(Instant::now()) {
        match monitor.recv_timeout(left).unwrap() {
            Some(event) => kinds.push(event.kind),
            None => break,
        }
    }
    kinds
}

#[test]
fn an_unanswered_connect_is_given_up_after_the_timeout_and_retried() {
    let Some(unanswering) = Unanswering::new() else {
        return;
    };
    let context = Context::new().unwrap();
    let started = Instant::now();
    let (_push, mut monitor) =
        connecting(&context, options().connect_timeout(TIMEOUT), &unanswering);

    let delayed = monitor
        .recv_timeout(Duration::from_secs(5))
        .unwrap()
        .expect("under way");
    assert!(
        matches!(delayed.kind, EventKind::ConnectDelayed),
        "{delayed:?}"
    );
    let closed = monitor
        .recv_timeout(Duration::from_secs(5))
        .unwrap()
        .expect("given up");
    let after = started.elapsed();
    assert!(matches!(closed.kind, EventKind::Closed), "{closed:?}");
    assert_eq!(closed.endpoint, unanswering.endpoint());
    assert!(after >= TIMEOUT, "given up after {after:?}");
    let retried = monitor
        .recv_timeout(Duration::from_secs(5))
        .unwrap()
        .expect("a retry");
    assert!(
        matches!(retried.kind, EventKind::ConnectRetried { interval } if (RETRY..RETRY * 2).contains(&interval)),
        "{retried:?}"
    );

    // The retry is timed as the first attempt was.
    let delayed = monitor
        .recv_timeout(Duration::from_secs(5))
        .unwrap()
        .expect("under way");
    assert!(
        matches!(delayed.kind, EventKind::ConnectDelayed),
        "{delayed:?}"
    );
    let again = monitor
        .recv_timeout(Duration::from_secs(5))
        .unwrap()
        .expect("given up again");
    assert!(matches!(again.kind, EventKind::Closed), "{again:?}");
    assert!(started.elapsed() >= TIMEOUT + RETRY + TIMEOUT);
}

#[test]
fn an_unanswered_connect_is_left_to_the_system_without_a_timeout() {
    let Some(unanswering) = Unanswering::new() else {
        return;
    };
    let context = Context::new().unwrap();
    for options in [options(), options().connect_timeout(Duration::ZERO)] {
        let (_push, mut monitor) = connecting(&context, options, &unanswering);
        assert_eq!(
            heard(&mut monitor, WELL_PAST_THE_TIMEOUT),
            [EventKind::ConnectDelayed]
        );
    }
}

#[test]
fn the_timeout_set_on_a_socket_is_for_connects_made_after() {
    let Some(unanswering) = Unanswering::new() else {
        return;
    };
    let context = Context::new().unwrap();
    let mut push = context.socket_with::<Push>(options()).unwrap();
    let mut monitor = push.monitor_of(EventMask::CLOSED);
    push.set_connect_timeout(TIMEOUT);
    push.connect(unanswering.endpoint()).unwrap();
    let closed = monitor
        .recv_timeout(Duration::from_secs(5))
        .unwrap()
        .expect("given up");
    assert!(matches!(closed.kind, EventKind::Closed), "{closed:?}");
}

/// libzmq's SOCKS connecter has no connect timer, so neither have we: the
/// connect to the proxy is the system's to give up.
#[test]
fn a_connect_to_a_socks_proxy_is_not_timed() {
    let Some(unanswering) = Unanswering::new() else {
        return;
    };
    let context = Context::new().unwrap();
    let proxy = zmq::SocksProxy::new(&unanswering.addr().to_string()).unwrap();
    let options = options().connect_timeout(TIMEOUT).socks_proxy(proxy);
    let mut push = context.socket_with::<Push>(options).unwrap();
    let mut monitor = push.monitor();
    push.connect("tcp://127.0.0.1:5555").unwrap();
    assert_eq!(
        heard(&mut monitor, WELL_PAST_THE_TIMEOUT),
        [EventKind::ConnectDelayed]
    );
}

#[test]
fn a_connect_that_is_answered_in_time_is_kept() {
    let context = Context::new().unwrap();
    let mut pull = context.socket::<zmq::Pull>().unwrap();
    let bound = pull.bind("tcp://127.0.0.1:*").unwrap().to_string();
    let mut push = context
        .socket_with::<Push>(options().connect_timeout(TIMEOUT))
        .unwrap();
    let mut monitor = push.monitor();
    push.connect(&bound).unwrap();
    push.send("hello").unwrap();
    assert!(pull.recv_timeout(Duration::from_secs(5)).unwrap().is_some());
    // The timeout does not end a connection that was made within it.
    let kinds = heard(&mut monitor, WELL_PAST_THE_TIMEOUT);
    assert!(
        matches!(
            kinds[..],
            [
                EventKind::ConnectDelayed,
                EventKind::Connected,
                EventKind::HandshakeSucceeded
            ]
        ),
        "{kinds:?}"
    );
}
