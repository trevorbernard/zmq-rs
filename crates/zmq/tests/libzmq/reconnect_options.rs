//! libzmq's `tests/test_reconnect_options.cpp`: what a connecting socket's
//! monitor hears when its peer goes away, and how `ZMQ_RECONNECT_STOP`
//! (zmq-rs's `set_reconnect_stop`, with the `draft` feature) ends the
//! retrying.
//!
//! Where libzmq's test ends on a `CLOSED`,
//! these also check that no retry follows.

use std::time::Duration;

use zmq::{Context, EventKind, Monitor, Pub, Reconnect, Socket, Sub};
use zmq_test_ports::free_endpoint;

use crate::support::{FIVE, SETTLE, zero_linger};

fn expect(monitor: &mut Monitor, kind: EventKind) {
    let event = monitor.recv_timeout(FIVE).unwrap().expect("an event");
    assert_eq!(event.kind, kind);
}

fn expect_retry(monitor: &mut Monitor) {
    let event = monitor.recv_timeout(FIVE).unwrap().expect("an event");
    assert!(
        matches!(event.kind, EventKind::ConnectRetried { .. }),
        "{event:?}"
    );
}

fn expect_nothing(monitor: &mut Monitor, wait: Duration) {
    assert_eq!(
        monitor
            .recv_timeout(wait)
            .map(|event| event.map(|event| event.kind)),
        Ok(None)
    );
}

fn publisher(context: &Context, endpoint: &str) -> Socket<Pub> {
    let mut publisher = context.socket_with::<Pub>(zero_linger()).unwrap();
    publisher.bind(endpoint).unwrap();
    publisher
}

fn subscriber(context: &Context, interval: Duration) -> Socket<Sub> {
    context
        .socket_with::<Sub>(zero_linger().reconnect(Reconnect::Fixed { interval }))
        .unwrap()
}

/// Connects to a publisher at `endpoint` that then goes away, as each of
/// libzmq's cases starts.
fn lose_the_publisher(context: &Context, sub: &mut Socket<Sub>, monitor: &mut Monitor) -> String {
    let endpoint = free_endpoint();
    let publisher = publisher(context, &endpoint);
    sub.connect(&endpoint).unwrap();
    expect(monitor, EventKind::ConnectDelayed);
    expect(monitor, EventKind::Connected);
    expect(monitor, EventKind::HandshakeSucceeded);
    drop(publisher);
    expect(monitor, EventKind::Disconnected);
    expect_retry(monitor);
    endpoint
}

#[test]
fn reconnect_default() {
    let context = Context::new().unwrap();
    // So long that only one reconnection is scheduled.
    let mut sub = subscriber(&context, Duration::from_secs(60));
    let mut monitor = sub.monitor();
    lose_the_publisher(&context, &mut sub, &mut monitor);
    expect_nothing(&mut monitor, SETTLE);
}

#[test]
fn reconnect_success() {
    let context = Context::new().unwrap();
    let mut sub = subscriber(&context, Duration::from_secs(1));
    let mut monitor = sub.monitor();
    let endpoint = lose_the_publisher(&context, &mut sub, &mut monitor);
    expect_nothing(&mut monitor, SETTLE);

    let _publisher = publisher(&context, &endpoint);
    expect(&mut monitor, EventKind::ConnectDelayed);
    expect(&mut monitor, EventKind::Connected);
    expect(&mut monitor, EventKind::HandshakeSucceeded);
    expect_nothing(&mut monitor, SETTLE);
}

#[cfg(feature = "draft")]
mod stop {
    use std::net::TcpListener;

    use zmq::{HandshakeFailure, ReconnectStop};
    use zmq_test_ports::free_port;

    use super::*;

    /// Several of the default 100 to 200 ms retry intervals.
    const RETRIES: Duration = Duration::from_secs(1);

    #[test]
    fn reconnect_stop_on_refused() {
        let context = Context::new().unwrap();
        let mut sub = context.socket_with::<Sub>(zero_linger()).unwrap();
        sub.set_reconnect_stop(ReconnectStop::default().connection_refused(true));
        let mut monitor = sub.monitor();
        lose_the_publisher(&context, &mut sub, &mut monitor);
        // The one retry is refused, and is the last.
        expect(&mut monitor, EventKind::ConnectDelayed);
        expect(&mut monitor, EventKind::Closed);
        expect_nothing(&mut monitor, RETRIES);
    }

    /// Without the option, the same refusals are retried for good.
    #[test]
    fn a_refusal_is_retried_by_default() {
        let context = Context::new().unwrap();
        let mut sub = context.socket_with::<Sub>(zero_linger()).unwrap();
        let mut monitor = sub.monitor();
        lose_the_publisher(&context, &mut sub, &mut monitor);
        expect(&mut monitor, EventKind::ConnectDelayed);
        expect(&mut monitor, EventKind::Closed);
        expect_retry(&mut monitor);
        expect(&mut monitor, EventKind::ConnectDelayed);
        expect(&mut monitor, EventKind::Closed);
        expect_retry(&mut monitor);
    }

    #[test]
    fn reconnect_stop_on_handshake_failed() {
        // libzmq's is a STREAM socket: it accepts and says nothing.
        let dummy = TcpListener::bind(free_port()).unwrap();
        let endpoint = format!("tcp://{}", dummy.local_addr().unwrap());

        let context = Context::new().unwrap();
        let mut sub = context
            .socket_with::<Sub>(zero_linger().handshake_timeout(Duration::from_secs(1)))
            .unwrap();
        sub.set_reconnect_stop(ReconnectStop::default().handshake_failed(true));
        let mut monitor = sub.monitor();
        sub.connect(&endpoint).unwrap();

        expect(&mut monitor, EventKind::ConnectDelayed);
        expect(&mut monitor, EventKind::Connected);
        expect(
            &mut monitor,
            EventKind::HandshakeFailed(HandshakeFailure::NoDetail),
        );
        expect(&mut monitor, EventKind::Disconnected);
        expect_nothing(&mut monitor, RETRIES);
    }

    /// Without the option, a handshake that times out is tried again.
    #[test]
    fn a_handshake_timeout_is_retried_by_default() {
        let dummy = TcpListener::bind(free_port()).unwrap();
        let endpoint = format!("tcp://{}", dummy.local_addr().unwrap());

        let context = Context::new().unwrap();
        let mut sub = context
            .socket_with::<Sub>(zero_linger().handshake_timeout(Duration::from_secs(1)))
            .unwrap();
        let mut monitor = sub.monitor();
        sub.connect(&endpoint).unwrap();

        expect(&mut monitor, EventKind::ConnectDelayed);
        expect(&mut monitor, EventKind::Connected);
        expect(
            &mut monitor,
            EventKind::HandshakeFailed(HandshakeFailure::NoDetail),
        );
        expect(&mut monitor, EventKind::Disconnected);
        expect_retry(&mut monitor);
    }

    /// libzmq's sets `ZMQ_RECONNECT_STOP_AFTER_DISCONNECT`, without which
    /// its retries stop only when the socket is next called; zmq-rs has no
    /// such flag and stops at once.
    #[cfg(unix)]
    #[test]
    fn reconnect_stop_after_disconnect() {
        let context = Context::new().unwrap();
        // An endpoint that cannot be connected to: nothing is bound to it
        // any more.
        let endpoint = context
            .socket::<Pub>()
            .unwrap()
            .bind("ipc://*")
            .unwrap()
            .to_string();

        let mut sub = context.socket_with::<Sub>(zero_linger()).unwrap();
        let mut monitor = sub.monitor();
        sub.connect(&endpoint).unwrap();
        expect(&mut monitor, EventKind::Closed);
        expect_retry(&mut monitor);

        sub.disconnect(&endpoint).unwrap();
        // One attempt may have been on its way.
        while let Ok(Some(event)) = monitor.recv_timeout(SETTLE) {
            assert!(
                matches!(
                    event.kind,
                    EventKind::Closed | EventKind::ConnectRetried { .. }
                ),
                "{event:?}"
            );
        }
        expect_nothing(&mut monitor, RETRIES);
    }
}
