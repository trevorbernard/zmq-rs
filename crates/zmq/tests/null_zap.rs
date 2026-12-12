//! NULL connections authenticated through ZAP, as libzmq authenticates a
//! NULL socket with a ZAP domain: by the peer's address. When the handler is
//! asked is in `zap_handler.rs`.

use std::io::Write;
use std::net::TcpStream;
use std::thread;
use std::time::{Duration, Instant};

use zmq::{
    Context, EventKind, HandshakeFailure, Monitor, Pull, Push, SocketOptions, ZapDomain, ZapReply,
};
use zmq_test_ports::free_endpoint;
use zmq_test_zap::ZapHandler;

const FIVE: Duration = Duration::from_secs(5);

/// Waits for the first event matching `wanted`.
fn expect(monitor: &mut Monitor, wanted: impl Fn(&EventKind) -> bool) -> EventKind {
    let started = Instant::now();
    let mut seen = Vec::new();
    loop {
        if let Ok(Some(event)) = monitor.try_recv() {
            if wanted(&event.kind) {
                return event.kind;
            }
            seen.push(event.kind);
            continue;
        }
        assert!(started.elapsed() < FIVE, "not among {seen:#?}");
        thread::sleep(Duration::from_millis(1));
    }
}

/// A NULL socket that asks the handler: one with a domain.
fn guarded() -> SocketOptions {
    SocketOptions::new().zap_domain(ZapDomain::new("lan").unwrap())
}

#[test]
fn a_denied_peer_hears_400_and_gets_nothing_through() {
    let context = Context::new().unwrap();
    let _handler = ZapHandler::denying(&context);
    let mut pull = context.socket_with::<Pull>(guarded()).unwrap();
    let mut server = pull.monitor();
    let bound = pull.bind(free_endpoint()).unwrap();
    let mut push = context.socket::<Push>().unwrap();
    let mut client = push.monitor();
    push.connect(&bound).unwrap();
    // A refused client has no pipe left, so `send` could block for good.
    let _ = push.try_send("keep out");
    let denied = EventKind::HandshakeFailed(HandshakeFailure::Authentication { status: 400 });
    assert_eq!(expect(&mut server, |kind| *kind == denied), denied);
    assert_eq!(expect(&mut client, |kind| *kind == denied), denied);
    assert_eq!(pull.try_recv().unwrap(), None);
}

#[test]
fn a_temporary_failure_closes_without_a_word() {
    let context = Context::new().unwrap();
    let _handler = ZapHandler::serve(&context, |_| ZapReply::TemporaryFailure);
    let mut pull = context.socket_with::<Pull>(guarded()).unwrap();
    let bound = pull.bind(free_endpoint()).unwrap();
    let mut push = context.socket::<Push>().unwrap();
    let mut client = push.monitor();
    push.connect(&bound).unwrap();
    // No ERROR is sent for 300, so the client only sees the connection go.
    expect(&mut client, |kind| {
        *kind == EventKind::HandshakeFailed(HandshakeFailure::NoDetail)
    });
}

#[test]
fn a_zmtp_1_0_peer_is_refused() {
    let context = Context::new().unwrap();
    let _handler = ZapHandler::accepting(&context, "local");
    let mut pull = context.socket_with::<Pull>(guarded()).unwrap();
    let mut server = pull.monitor();
    let bound = pull.bind(free_endpoint()).unwrap();
    let mut legacy = TcpStream::connect(bound.tcp_addr().unwrap()).unwrap();
    legacy.write_all(b"\x01\x00\x06\x00hello").unwrap();
    // Refused at the greeting, as libzmq refuses it, and no more said of
    // it than libzmq says: that it was disconnected.
    let failed = std::cell::Cell::new(false);
    expect(&mut server, |kind| {
        failed.set(failed.get() || matches!(kind, EventKind::HandshakeFailed(_)));
        *kind == EventKind::Disconnected
    });
    assert!(!failed.get());
    assert_eq!(pull.try_recv().unwrap(), None);
}
