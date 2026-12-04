//! libzmq's `tests/test_security_zap.cpp`: ZAP handlers that answer badly
//! or not at all, for NULL, PLAIN and CURVE servers, watched through both
//! sides' monitors.
//!
//! The handler is libzmq's `zap_handler_generic`: a REP socket at
//! `inproc://zeromq.zap.01` that reads the request's frames and writes
//! the reply's, wrong in the way each case asks for.
//!
//! Where libzmq's handler leaves a reply unfinished, by sending all but
//! its last frame, ours does not reply: a zmq-rs message is sent whole.

use std::error::Error;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use zmq::{
    Context, Credential, Dealer, EventKind, HandshakeFailure, Identity, InvalidZapReply, Keypair,
    Linger, Message, Monitor, PlainCredentials, PublicKey, Rep, Security, Socket, SocketOptions,
    ZapDomain,
};
use zmq_test_ports::free_endpoint;

use crate::support::{FIVE, SETTLE};

const DOMAIN: &str = "ZAPTEST";
const ROUTING_ID: &str = "IDENT";
const USERNAME: &str = "testuser";
const PASSWORD: &str = "testpass";
const CONTENT: &str = "12345678ABCDEFGH12345678abcdefgh";

fn content() -> Message {
    let mut message = Message::new(CONTENT);
    message.push(CONTENT);
    message
}

#[derive(Debug, Clone, Copy)]
enum Mechanism {
    Null,
    Plain,
    Curve,
}

/// libzmq's `zap_protocol_t`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Protocol {
    WrongVersion,
    WrongRequestId,
    StatusInvalid,
    StatusInternalError,
    StatusTemporaryFailure,
    TooManyParts,
    Disconnect,
    DoNotRecv,
    DoNotSend,
}

/// libzmq's `zap_handler_generic` on its thread, and how many requests it
/// has handled.
struct Handler {
    stop: Arc<AtomicBool>,
    handled: Arc<AtomicUsize>,
    thread: Option<JoinHandle<()>>,
}

impl Handler {
    fn start(context: &Context, protocol: Protocol, valid_client: PublicKey) -> Self {
        let mut handler = context.socket::<Rep>().unwrap();
        handler.bind("inproc://zeromq.zap.01").unwrap();
        let stop = Arc::new(AtomicBool::new(false));
        let handled = Arc::new(AtomicUsize::new(0));
        let (stopped, count) = (Arc::clone(&stop), Arc::clone(&handled));
        let thread = thread::spawn(move || {
            while !stopped.load(Ordering::Acquire) {
                // Ordered not to receive: the requests wait unread.
                if protocol == Protocol::DoNotRecv {
                    thread::sleep(Duration::from_millis(10));
                    continue;
                }
                let Some(request) = handler.recv_timeout(Duration::from_millis(10)).unwrap() else {
                    continue;
                };
                if protocol == Protocol::Disconnect {
                    break;
                }
                let frames: Vec<&[u8]> = request.body().iter().map(|frame| &frame[..]).collect();
                let [
                    version,
                    sequence,
                    _domain,
                    _address,
                    routing_id,
                    mechanism,
                    credentials @ ..,
                ] = frames.as_slice()
                else {
                    panic!("not a ZAP request: {frames:?}");
                };
                let authenticated = match (*mechanism, credentials) {
                    (b"CURVE", [key]) => *key == valid_client.as_bytes(),
                    (b"PLAIN", [username, password]) => {
                        *username == USERNAME.as_bytes() && *password == PASSWORD.as_bytes()
                    }
                    (b"NULL", []) => true,
                    _ => panic!("unsupported mechanism: {frames:?}"),
                };
                assert_eq!(*version, b"1.0");
                assert_eq!(*routing_id, ROUTING_ID.as_bytes());

                let version: &[u8] = if protocol == Protocol::WrongVersion {
                    b"invalid_version"
                } else {
                    version
                };
                let sequence: &[u8] = if protocol == Protocol::WrongRequestId {
                    b"invalid_request_id"
                } else {
                    sequence
                };
                let mut reply = vec![version.to_vec(), sequence.to_vec()];
                if authenticated {
                    let status: &[u8] = match protocol {
                        Protocol::StatusInternalError => b"500",
                        Protocol::StatusTemporaryFailure => b"300",
                        Protocol::StatusInvalid => b"invalid_status",
                        _ => b"200",
                    };
                    reply.extend([status.to_vec(), b"OK".to_vec(), b"anonymous".to_vec()]);
                    if protocol == Protocol::TooManyParts {
                        reply.push(Vec::new());
                    }
                } else {
                    reply.extend([
                        b"400".to_vec(),
                        b"Invalid client public key".to_vec(),
                        Vec::new(),
                    ]);
                }
                reply.push(Vec::new());
                count.fetch_add(1, Ordering::AcqRel);
                if protocol == Protocol::DoNotSend {
                    continue;
                }
                let mut frames = reply.into_iter();
                let mut message = Message::new(frames.next().unwrap());
                message.extend(frames.map(zmq::Frame::from));
                // The server may have given up on its client meanwhile.
                let _ = request.reply(message);
            }
        });
        Self {
            stop,
            handled,
            thread: Some(thread),
        }
    }

    fn handled(&self) -> usize {
        self.handled.load(Ordering::Acquire)
    }
}

impl Drop for Handler {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        if let Some(thread) = self.thread.take()
            && let Err(panic) = thread.join()
            && !thread::panicking()
        {
            std::panic::resume_unwind(panic);
        }
    }
}

/// The server and a valid client for `mechanism`, as libzmq's
/// `socket_config_*` functions, and the client's key for the handler to
/// know it by. Both close with zero linger, as libzmq's tests close them.
///
/// The CURVE server always enforces its domain, as libzmq's
/// `socket_config_curve_server` does; the NULL server only where a case
/// asks, with `enforce`.
fn options(mechanism: Mechanism, enforce: bool) -> (SocketOptions, SocketOptions, PublicKey) {
    let client_keys = Keypair::generate();
    let client_key = client_keys.public();
    let (server, client, enforce) = match mechanism {
        Mechanism::Null => (Security::Null, Security::Null, enforce),
        Mechanism::Plain => (
            Security::PlainServer,
            Security::PlainClient(PlainCredentials {
                username: Credential::new(USERNAME).unwrap(),
                password: Credential::new(PASSWORD).unwrap(),
            }),
            false,
        ),
        Mechanism::Curve => {
            let server = Keypair::generate();
            let server_key = server.public();
            (
                Security::curve_server(server),
                Security::curve_client(client_keys, server_key),
                true,
            )
        }
    };
    let zero_linger = SocketOptions::new().linger(Linger::For(Duration::ZERO));
    (
        zero_linger
            .clone()
            .identity(Identity::new(ROUTING_ID).unwrap())
            .security(server)
            .zap_domain(ZapDomain::new(DOMAIN).unwrap())
            .zap_enforce_domain(enforce),
        zero_linger.security(client),
        client_key,
    )
}

/// The server and a client, each with its monitor, the client connected:
/// libzmq's `setup_context_and_server_side` and
/// `create_and_connect_client`. `protocol` is how the handler answers,
/// `None` for no handler at all.
struct Pair {
    handler: Option<Handler>,
    server: Socket<Dealer>,
    server_monitor: Monitor,
    client: Socket<Dealer>,
    client_monitor: Monitor,
}

fn connect(
    context: &Context,
    mechanism: Mechanism,
    protocol: Option<Protocol>,
    enforce: bool,
) -> Pair {
    let (server_options, client_options, client_key) = options(mechanism, enforce);
    let handler = protocol.map(|protocol| Handler::start(context, protocol, client_key));
    let mut server = context.socket_with::<Dealer>(server_options).unwrap();
    let server_monitor = server.monitor();
    let endpoint = server.bind(free_endpoint()).unwrap().to_string();
    let mut client = context.socket_with::<Dealer>(client_options).unwrap();
    let client_monitor = client.monitor();
    client.connect(&endpoint).unwrap();
    Pair {
        handler,
        server,
        server_monitor,
        client,
        client_monitor,
    }
}

/// Neither direction gets through, as libzmq's `expect_bounce_fail`.
fn expect_bounce_fail(pair: &mut Pair) {
    let _ = pair.client.try_send(content());
    assert_eq!(pair.server.recv_timeout(SETTLE).unwrap(), None);
    let _ = pair.server.try_send(content());
    assert_eq!(pair.client.recv_timeout(SETTLE).unwrap(), None);
}

/// The handshake events `monitor` has reported, successes and failures,
/// which are the ones libzmq's tests ask their monitors for: waits at
/// most `timeout` for the first, and as libzmq's tests for the rest.
fn handshake_events(monitor: &mut Monitor, timeout: Duration) -> Vec<EventKind> {
    let mut events = Vec::new();
    let mut wait = timeout;
    while let Ok(Some(event)) = monitor.recv_timeout(wait) {
        if matches!(
            event.kind,
            EventKind::HandshakeSucceeded | EventKind::HandshakeFailed(_)
        ) {
            events.push(event.kind);
            wait = wait.min(Duration::from_millis(250));
        }
    }
    events
}

/// libzmq's `expect_monitor_event_multiple`: the failure `expected` is
/// among `events`, and the others are failures with no detail. libzmq
/// passes over those whose error is the client's leaving; ours carry no
/// error to tell them by.
fn assert_reported(events: &[EventKind], expected: impl Fn(&HandshakeFailure) -> bool) {
    let mut reported = false;
    for event in events {
        match event {
            EventKind::HandshakeFailed(failure) if expected(failure) => reported = true,
            EventKind::HandshakeFailed(HandshakeFailure::NoDetail) => {}
            _ => panic!("{events:?}"),
        }
    }
    assert!(reported, "{events:?}");
}

fn authentication(status: u16) -> HandshakeFailure {
    HandshakeFailure::Authentication { status }
}

/// libzmq's `test_zap_unsuccessful`: the client fails to bounce and
/// closes, the server has reported `expected`, and the handler had been
/// asked. Gives back the client's monitor.
fn zap_unsuccessful(mut pair: Pair, expected: impl Fn(&HandshakeFailure) -> bool) -> Monitor {
    expect_bounce_fail(&mut pair);
    drop(pair.client);
    let events = handshake_events(&mut pair.server_monitor, FIVE);
    assert_reported(&events, expected);
    assert!(pair.handler.as_ref().expect("a handler").handled() >= 1);
    pair.client_monitor
}

/// libzmq's `test_zap_protocol_error`: the server reports the reply's
/// fault, `ZMQ_PROTOCOL_ERROR_ZAP_*`, and nothing gets through.
fn zap_protocol_error(mechanism: Mechanism, protocol: Protocol, expected: &InvalidZapReply) {
    let context = Context::new().unwrap();
    let pair = connect(&context, mechanism, Some(protocol), false);
    zap_unsuccessful(pair, |failure| {
        matches!(failure, HandshakeFailure::Protocol(error)
            if error.source().and_then(|fault| fault.downcast_ref()) == Some(expected))
    });
}

fn zap_protocol_error_wrong_version(mechanism: Mechanism) {
    zap_protocol_error(
        mechanism,
        Protocol::WrongVersion,
        &InvalidZapReply::BadVersion,
    );
}

fn zap_protocol_error_wrong_request_id(mechanism: Mechanism) {
    zap_protocol_error(
        mechanism,
        Protocol::WrongRequestId,
        &InvalidZapReply::BadRequestId,
    );
}

fn zap_protocol_error_wrong_status_invalid(mechanism: Mechanism) {
    zap_protocol_error(
        mechanism,
        Protocol::StatusInvalid,
        &InvalidZapReply::InvalidStatusCode,
    );
}

fn zap_protocol_error_too_many_parts(mechanism: Mechanism) {
    zap_protocol_error(
        mechanism,
        Protocol::TooManyParts,
        &InvalidZapReply::Malformed,
    );
}

/// Status 300: the server reports the failure. The client hears no ERROR,
/// so its monitor has nothing but the connection's end.
fn zap_wrong_status_temporary_failure(mechanism: Mechanism) {
    let context = Context::new().unwrap();
    let protocol = Protocol::StatusTemporaryFailure;
    let pair = connect(&context, mechanism, Some(protocol), false);
    let mut client_monitor = zap_unsuccessful(pair, |failure| *failure == authentication(300));
    let events = handshake_events(&mut client_monitor, Duration::ZERO);
    let no_detail = EventKind::HandshakeFailed(HandshakeFailure::NoDetail);
    assert!(events.iter().all(|event| *event == no_detail), "{events:?}");
}

/// Status 500: both sides report it, the client once, as the server's
/// ERROR stops it reconnecting.
fn zap_wrong_status_internal_error(mechanism: Mechanism) {
    let context = Context::new().unwrap();
    let protocol = Protocol::StatusInternalError;
    let mut pair = connect(&context, mechanism, Some(protocol), false);
    expect_bounce_fail(&mut pair);
    let events = handshake_events(&mut pair.client_monitor, FIVE);
    assert_eq!(events, [EventKind::HandshakeFailed(authentication(500))]);
    zap_unsuccessful(pair, |failure| *failure == authentication(500));
}

/// libzmq's `test_zap_unsuccessful_no_handler`: once the client has
/// closed, the server has reported a failure with no detail, at least
/// once, and no other. Its handshake timeout is the default, 30 s, so a
/// server waiting for its handler reports this from the client's leaving.
fn zap_unsuccessful_no_handler(mut pair: Pair) {
    expect_bounce_fail(&mut pair);
    drop(pair.client);
    let events = handshake_events(&mut pair.server_monitor, FIVE);
    assert_reported(&events, |failure| *failure == HandshakeFailure::NoDetail);
}

/// A domain enforced with no handler started.
fn zap_unsuccessful_no_handler_started(mechanism: Mechanism) {
    let context = Context::new().unwrap();
    zap_unsuccessful_no_handler(connect(&context, mechanism, None, true));
}

/// A handler that takes a request and goes, unbinding its socket.
fn zap_unsuccessful_disconnect(mechanism: Mechanism) {
    let context = Context::new().unwrap();
    let protocol = Protocol::Disconnect;
    zap_unsuccessful_no_handler(connect(&context, mechanism, Some(protocol), false));
}

/// A handler that never reads its socket.
fn zap_unsuccessful_do_not_recv(mechanism: Mechanism) {
    let context = Context::new().unwrap();
    let protocol = Protocol::DoNotRecv;
    zap_unsuccessful_no_handler(connect(&context, mechanism, Some(protocol), false));
}

/// A handler that reads each request and never answers.
fn zap_unsuccessful_do_not_send(mechanism: Mechanism) {
    let context = Context::new().unwrap();
    let protocol = Protocol::DoNotSend;
    zap_unsuccessful_no_handler(connect(&context, mechanism, Some(protocol), false));
}

macro_rules! zap_error_tests {
    ($mechanism:ident: $($test:ident => $case:ident),* $(,)?) => {
        $(
            #[test]
            fn $test() {
                $case(Mechanism::$mechanism);
            }
        )*
    };
}

zap_error_tests! { Null:
    zap_protocol_error_wrong_version_null => zap_protocol_error_wrong_version,
    zap_protocol_error_wrong_request_id_null => zap_protocol_error_wrong_request_id,
    zap_protocol_error_wrong_status_invalid_null => zap_protocol_error_wrong_status_invalid,
    zap_protocol_error_too_many_parts_null => zap_protocol_error_too_many_parts,
    zap_wrong_status_temporary_failure_null => zap_wrong_status_temporary_failure,
    zap_wrong_status_internal_error_null => zap_wrong_status_internal_error,
    zap_unsuccessful_no_handler_started_null => zap_unsuccessful_no_handler_started,
    zap_unsuccessful_disconnect_null => zap_unsuccessful_disconnect,
    zap_unsuccessful_do_not_recv_null => zap_unsuccessful_do_not_recv,
    zap_unsuccessful_do_not_send_null => zap_unsuccessful_do_not_send,
}

zap_error_tests! { Plain:
    zap_protocol_error_wrong_version_plain => zap_protocol_error_wrong_version,
    zap_protocol_error_wrong_request_id_plain => zap_protocol_error_wrong_request_id,
    zap_protocol_error_wrong_status_invalid_plain => zap_protocol_error_wrong_status_invalid,
    zap_protocol_error_too_many_parts_plain => zap_protocol_error_too_many_parts,
    zap_wrong_status_temporary_failure_plain => zap_wrong_status_temporary_failure,
    zap_wrong_status_internal_error_plain => zap_wrong_status_internal_error,
    zap_unsuccessful_no_handler_started_plain => zap_unsuccessful_no_handler_started,
    zap_unsuccessful_disconnect_plain => zap_unsuccessful_disconnect,
    zap_unsuccessful_do_not_recv_plain => zap_unsuccessful_do_not_recv,
    zap_unsuccessful_do_not_send_plain => zap_unsuccessful_do_not_send,
}

zap_error_tests! { Curve:
    zap_protocol_error_wrong_version_curve => zap_protocol_error_wrong_version,
    zap_protocol_error_wrong_request_id_curve => zap_protocol_error_wrong_request_id,
    zap_protocol_error_wrong_status_invalid_curve => zap_protocol_error_wrong_status_invalid,
    zap_protocol_error_too_many_parts_curve => zap_protocol_error_too_many_parts,
    zap_wrong_status_temporary_failure_curve => zap_wrong_status_temporary_failure,
    zap_wrong_status_internal_error_curve => zap_wrong_status_internal_error,
    zap_unsuccessful_no_handler_started_curve => zap_unsuccessful_no_handler_started,
    zap_unsuccessful_disconnect_curve => zap_unsuccessful_disconnect,
    zap_unsuccessful_do_not_recv_curve => zap_unsuccessful_do_not_recv,
    zap_unsuccessful_do_not_send_curve => zap_unsuccessful_do_not_send,
}
