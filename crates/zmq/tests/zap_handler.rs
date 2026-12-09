//! The ZAP handler socket at `inproc://zeromq.zap.01` (RFC 27), which every
//! server socket of its context asks about each client, and when each
//! mechanism asks it, as libzmq does.

use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};

use zmq::{
    Context, Credential, EventKind, HandshakeFailure, Identity, Keypair, Linger, Message, Monitor,
    PlainCredentials, ProtocolErrorKind, Pull, Push, Rep, Router, Security, Socket, SocketOptions,
    ZapCredentials, ZapDomain, ZapReply, ZapRequest,
};
use zmq_test_ports::free_endpoint;
use zmq_test_zap::{ENDPOINT, ZapHandler};

const FIVE: Duration = Duration::from_secs(5);
const BRIEFLY: Duration = Duration::from_millis(300);

/// Sockets that close at once, so that a test whose client was refused
/// does not wait at its end for what the client queued.
fn options() -> SocketOptions {
    SocketOptions::new().linger(Linger::For(Duration::ZERO))
}

fn domain(name: &'static str) -> ZapDomain {
    ZapDomain::new(name).unwrap()
}

fn plain_client() -> Security {
    Security::PlainClient(PlainCredentials {
        username: Credential::new("admin").unwrap(),
        password: Credential::new("secret").unwrap(),
    })
}

/// A server and a client that has connected to it and sent `hello`.
fn pair(
    context: &Context,
    server: SocketOptions,
    client: SocketOptions,
) -> (Socket<Pull>, Socket<Push>) {
    let mut pull = context.socket_with::<Pull>(server).unwrap();
    let endpoint = pull.bind(free_endpoint()).unwrap().to_string();
    let mut push = context.socket_with::<Push>(client).unwrap();
    push.connect(&endpoint).unwrap();
    // A refused client has no pipe, so `send` could wait for good.
    let _ = push.try_send("hello");
    (pull, push)
}

fn delivered(pull: &mut Socket<Pull>) -> bool {
    pull.recv_timeout(FIVE).unwrap() == Some(Message::from("hello"))
}

fn kept_out(pull: &mut Socket<Pull>) -> bool {
    pull.recv_timeout(BRIEFLY).unwrap().is_none()
}

/// A handler that records each request and answers with `reply`.
fn recording(context: &Context, reply: ZapReply) -> (ZapHandler, mpsc::Receiver<ZapRequest>) {
    let (seen, requests) = mpsc::channel();
    let handler = ZapHandler::serve(context, move |request| {
        let _ = seen.send(request.clone());
        reply.clone()
    });
    (handler, requests)
}

fn accept() -> ZapReply {
    ZapReply::Ok {
        user_id: "anyone".into(),
        metadata: zmq::Metadata::new(),
    }
}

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

fn no_detail(kind: &EventKind) -> bool {
    *kind == EventKind::HandshakeFailed(HandshakeFailure::NoDetail)
}

#[test]
fn a_curve_server_asks_the_handler_about_the_client_s_key() {
    let context = Context::new().unwrap();
    let (_handler, requests) = recording(&context, accept());
    let keys = Keypair::generate();
    let client_keys = Keypair::generate();
    let client_key = client_keys.public();
    let client = options().security(Security::curve_client(client_keys, keys.public()));
    let server = options()
        .security(Security::curve_server(keys))
        .identity(Identity::new("server").unwrap())
        .zap_domain(domain("global"));
    let (mut pull, _push) = pair(&context, server, client);

    assert!(delivered(&mut pull));
    let request = requests.recv_timeout(FIVE).unwrap();
    assert_eq!(request.credentials, ZapCredentials::Curve(client_key));
    assert_eq!(request.domain, "global");
    assert_eq!(request.address, "127.0.0.1");
    assert_eq!(request.identity, "server");
    assert_eq!(request.request_id, "1");
}

#[test]
fn a_client_the_handler_denies_is_kept_out_and_told_400() {
    let context = Context::new().unwrap();
    let _handler = ZapHandler::denying(&context);
    let keys = Keypair::generate();
    let server_key = keys.public();
    let mut pull = context
        .socket_with::<Pull>(options().security(Security::curve_server(keys)))
        .unwrap();
    let mut server = pull.monitor();
    let endpoint = pull.bind(free_endpoint()).unwrap().to_string();
    let mut push = context
        .socket_with::<Push>(
            options().security(Security::curve_client(Keypair::generate(), server_key)),
        )
        .unwrap();
    let mut client = push.monitor();
    push.connect(&endpoint).unwrap();
    let _ = push.try_send("hello");

    let denied = EventKind::HandshakeFailed(HandshakeFailure::Authentication { status: 400 });
    assert_eq!(expect(&mut server, |kind| *kind == denied), denied);
    assert_eq!(expect(&mut client, |kind| *kind == denied), denied);
    assert!(kept_out(&mut pull));
}

/// libzmq's Stonehouse pattern: encryption without authentication.
#[test]
fn a_curve_server_with_no_handler_accepts_whoever_knows_its_key() {
    let context = Context::new().unwrap();
    let keys = Keypair::generate();
    let client = options().security(Security::curve_client(Keypair::generate(), keys.public()));
    let server = options()
        .security(Security::curve_server(keys))
        .zap_domain(domain("global"));
    let (mut pull, _push) = pair(&context, server, client);
    assert!(delivered(&mut pull));
}

#[test]
fn a_curve_server_enforcing_its_domain_refuses_everyone_while_no_handler_is_bound() {
    let context = Context::new().unwrap();
    let keys = Keypair::generate();
    let server_key = keys.public();
    let mut pull = context
        .socket_with::<Pull>(
            options()
                .security(Security::curve_server(keys))
                .zap_domain(domain("global"))
                .zap_enforce_domain(true),
        )
        .unwrap();
    let mut server = pull.monitor();
    let endpoint = pull.bind(free_endpoint()).unwrap().to_string();
    let mut push = context
        .socket_with::<Push>(
            options().security(Security::curve_client(Keypair::generate(), server_key)),
        )
        .unwrap();
    push.connect(&endpoint).unwrap();
    let _ = push.try_send("hello");

    expect(&mut server, no_detail);
    assert!(kept_out(&mut pull));
}

/// libzmq's `curve_server_t::process_initiate`: enforcing with no domain
/// to enforce is encryption without authentication, handler or none.
#[test]
fn a_curve_server_enforcing_no_domain_asks_nobody() {
    let context = Context::new().unwrap();
    let (_handler, requests) = recording(&context, ZapReply::AuthenticationFailure);
    let keys = Keypair::generate();
    let client = options().security(Security::curve_client(Keypair::generate(), keys.public()));
    let server = options()
        .security(Security::curve_server(keys))
        .zap_enforce_domain(true);
    let (mut pull, _push) = pair(&context, server, client);

    assert!(delivered(&mut pull));
    assert!(requests.try_recv().is_err(), "the handler was asked");
}

#[test]
fn a_null_socket_without_a_domain_asks_nobody() {
    let context = Context::new().unwrap();
    let (_handler, requests) = recording(&context, ZapReply::AuthenticationFailure);
    let (mut pull, _push) = pair(&context, options(), options());

    assert!(delivered(&mut pull));
    assert!(requests.try_recv().is_err(), "the handler was asked");
}

#[test]
fn a_null_socket_with_a_domain_asks_about_the_peer_s_address() {
    let context = Context::new().unwrap();
    let (_handler, requests) = recording(&context, accept());
    let (mut pull, _push) = pair(&context, options().zap_domain(domain("lan")), options());

    assert!(delivered(&mut pull));
    let request = requests.recv_timeout(FIVE).unwrap();
    assert_eq!(request.credentials, ZapCredentials::Null);
    assert_eq!(request.domain, "lan");
    assert_eq!(request.address, "127.0.0.1");
}

#[test]
fn a_null_peer_the_handler_denies_is_kept_out() {
    let context = Context::new().unwrap();
    let _handler = ZapHandler::denying(&context);
    let (mut pull, _push) = pair(&context, options().zap_domain(domain("lan")), options());
    assert!(kept_out(&mut pull));
}

/// libzmq ignores a domain whose handler is missing.
#[test]
fn a_null_socket_with_a_domain_and_no_handler_accepts_its_peer() {
    let context = Context::new().unwrap();
    let (mut pull, _push) = pair(&context, options().zap_domain(domain("lan")), options());
    assert!(delivered(&mut pull));
}

/// libzmq reports the failure and sends no READY, so that the connection
/// stays until a handshake timeout ends it.
#[test]
fn a_null_socket_enforcing_its_domain_leaves_its_peer_waiting_while_no_handler_is_bound() {
    let context = Context::new().unwrap();
    let mut pull = context
        .socket_with::<Pull>(
            options()
                .zap_domain(domain("lan"))
                .zap_enforce_domain(true)
                .handshake_timeout(Duration::from_secs(1)),
        )
        .unwrap();
    let mut server = pull.monitor();
    let endpoint = pull.bind(free_endpoint()).unwrap().to_string();
    let mut push = context.socket_with::<Push>(options()).unwrap();
    let mut client = push.monitor();
    push.connect(&endpoint).unwrap();
    let _ = push.try_send("hello");

    let asked = Instant::now();
    expect(&mut server, no_detail);
    assert!(asked.elapsed() < Duration::from_millis(900), "not at once");
    // The client hears nothing until the server's timeout closes it.
    expect(&mut client, |kind| *kind == EventKind::Disconnected);
    assert!(
        asked.elapsed() >= Duration::from_millis(900),
        "closed early"
    );
    assert!(kept_out(&mut pull));
}

#[test]
fn a_plain_server_asks_about_the_username_and_password() {
    let context = Context::new().unwrap();
    let (_handler, requests) = recording(&context, accept());
    let server = options().security(Security::PlainServer);
    let (mut pull, _push) = pair(&context, server, options().security(plain_client()));

    assert!(delivered(&mut pull));
    let request = requests.recv_timeout(FIVE).unwrap();
    let ZapCredentials::Plain(credentials) = request.credentials else {
        panic!("not PLAIN: {:?}", request.credentials);
    };
    assert_eq!(credentials.username.expose(), b"admin");
    assert_eq!(credentials.password.expose(), b"secret");
    assert_eq!(request.domain, "");
}

/// PLAIN is nothing without a handler to check the password.
#[test]
fn a_plain_server_refuses_everyone_while_no_handler_is_bound() {
    let context = Context::new().unwrap();
    let mut pull = context
        .socket_with::<Pull>(options().security(Security::PlainServer))
        .unwrap();
    let mut server = pull.monitor();
    let endpoint = pull.bind(free_endpoint()).unwrap().to_string();
    let mut push = context
        .socket_with::<Push>(options().security(plain_client()))
        .unwrap();
    push.connect(&endpoint).unwrap();
    let _ = push.try_send("hello");

    expect(&mut server, no_detail);
    assert!(kept_out(&mut pull));
}

/// The handler is looked for when there is a client to ask about, as
/// libzmq's `zap_connect` looks.
#[test]
fn a_handler_bound_after_the_server_is_found() {
    let context = Context::new().unwrap();
    let mut pull = context
        .socket_with::<Pull>(options().security(Security::PlainServer))
        .unwrap();
    let endpoint = pull.bind(free_endpoint()).unwrap().to_string();
    let _handler = ZapHandler::accepting(&context, "late");
    let mut push = context
        .socket_with::<Push>(options().security(plain_client()))
        .unwrap();
    push.connect(&endpoint).unwrap();
    push.send("hello").unwrap();
    assert!(delivered(&mut pull));
}

#[test]
fn a_handler_that_has_closed_is_no_handler() {
    let context = Context::new().unwrap();
    drop(ZapHandler::denying(&context));
    let keys = Keypair::generate();
    let client = options().security(Security::curve_client(Keypair::generate(), keys.public()));
    let (mut pull, _push) = pair(
        &context,
        options().security(Security::curve_server(keys)),
        client,
    );
    assert!(delivered(&mut pull));
}

/// A handler in another context is not this one's.
#[test]
fn a_handler_serves_its_own_context_only() {
    let other = Context::new().unwrap();
    let (_handler, requests) = recording(&other, ZapReply::AuthenticationFailure);
    let context = Context::new().unwrap();
    let (mut pull, _push) = pair(&context, options().zap_domain(domain("lan")), options());

    assert!(delivered(&mut pull));
    assert!(
        requests.try_recv().is_err(),
        "the other context's was asked"
    );
}

/// A ROUTER reads the request after the connection's identity and with
/// its delimiter, and the reply made from it goes back the same way.
#[test]
fn a_router_serves_as_the_handler() {
    let context = Context::new().unwrap();
    let mut handler = context.socket::<Router>().unwrap();
    handler.bind(ENDPOINT).unwrap();
    let (mut pull, _push) = pair(
        &context,
        options().security(Security::PlainServer),
        options().security(plain_client()),
    );

    let (from, message) = handler.recv_timeout(FIVE).unwrap().expect("a request");
    assert!(message.get(0).is_some_and(|delimiter| delimiter.is_empty()));
    let request = ZapRequest::try_from(&message).unwrap();
    assert_eq!(request.credentials.mechanism(), "PLAIN");
    handler.send(&from, request.accept("admin")).unwrap();
    assert!(delivered(&mut pull));
}

/// The frames are RFC 27's, for a handler that reads them itself.
#[test]
fn a_handler_may_read_and_write_the_frames_itself() {
    let context = Context::new().unwrap();
    let mut handler = context.socket::<Rep>().unwrap();
    handler.bind(ENDPOINT).unwrap();
    let server = options()
        .security(Security::PlainServer)
        .identity(Identity::new("server").unwrap())
        .zap_domain(domain("global"));
    let (mut pull, _push) = pair(&context, server, options().security(plain_client()));

    let request = handler.recv_timeout(FIVE).unwrap().expect("a request");
    assert_eq!(
        request.body(),
        &Message::from([
            "1.0",
            "1",
            "global",
            "127.0.0.1",
            "server",
            "PLAIN",
            "admin",
            "secret"
        ])
    );
    request
        .reply(Message::from(["1.0", "1", "200", "OK", "admin", ""]))
        .unwrap();
    assert!(delivered(&mut pull));
}

/// What libzmq reports as `ZMQ_PROTOCOL_ERROR_ZAP_*`.
#[test]
fn a_reply_that_is_not_one_fails_the_handshake_as_a_zap_protocol_error() {
    let replies: [&[&str]; 4] = [
        &["2.0", "1", "200", "OK", "admin", ""],
        &["1.0", "2", "200", "OK", "admin", ""],
        &["1.0", "1", "999", "OK", "admin", ""],
        &["1.0", "1", "200", "OK", "admin", "", "more"],
    ];
    for reply in replies {
        let context = Context::new().unwrap();
        let mut handler = context.socket::<Rep>().unwrap();
        handler.bind(ENDPOINT).unwrap();
        let mut pull = context
            .socket_with::<Pull>(options().security(Security::PlainServer))
            .unwrap();
        let mut server = pull.monitor();
        let endpoint = pull.bind(free_endpoint()).unwrap().to_string();
        let mut push = context
            .socket_with::<Push>(options().security(plain_client()))
            .unwrap();
        push.connect(&endpoint).unwrap();
        let _ = push.try_send("hello");

        let request = handler.recv_timeout(FIVE).unwrap().expect("a request");
        let mut message = Message::new(reply[0]);
        message.extend(reply[1..].iter().map(|&frame| zmq::Frame::from(frame)));
        request.reply(message).unwrap();

        expect(&mut server, |kind| {
            matches!(
                kind,
                EventKind::HandshakeFailed(HandshakeFailure::Protocol(error))
                    if error.kind() == ProtocolErrorKind::Zap
            )
        });
        assert!(kept_out(&mut pull), "{reply:?}");
    }
}

#[test]
fn a_handler_that_never_answers_leaves_the_client_to_the_handshake_timeout() {
    let context = Context::new().unwrap();
    let mut handler = context.socket::<Rep>().unwrap();
    handler.bind(ENDPOINT).unwrap();
    let mut pull = context
        .socket_with::<Pull>(
            options()
                .security(Security::PlainServer)
                .handshake_timeout(Duration::from_millis(500)),
        )
        .unwrap();
    let mut server = pull.monitor();
    let endpoint = pull.bind(free_endpoint()).unwrap().to_string();
    let mut push = context
        .socket_with::<Push>(options().security(plain_client()))
        .unwrap();
    push.connect(&endpoint).unwrap();
    let _ = push.try_send("hello");

    let _unanswered = handler.recv_timeout(FIVE).unwrap().expect("a request");
    let asked = Instant::now();
    expect(&mut server, no_detail);
    assert!(
        asked.elapsed() >= Duration::from_millis(300),
        "gave up early"
    );
    assert!(kept_out(&mut pull));
}

/// libzmq reports `EPIPE` as soon as the client has closed. Each
/// mechanism waits at a different point of its handshake: a NULL client's
/// READY is still unread.
#[test]
fn a_client_that_leaves_an_unanswered_handshake_is_given_up_at_once() {
    let keys = Keypair::generate();
    let curve_client = Security::curve_client(Keypair::generate(), keys.public());
    for (server, client) in [
        (options().zap_domain(domain("global")), options()),
        (
            options().security(Security::PlainServer),
            options().security(plain_client()),
        ),
        (
            options().security(Security::curve_server(keys)),
            options().security(curve_client),
        ),
    ] {
        let context = Context::new().unwrap();
        let mut handler = context.socket::<Rep>().unwrap();
        handler.bind(ENDPOINT).unwrap();
        // The handshake timeout is left at its 30 s.
        let mut pull = context.socket_with::<Pull>(server).unwrap();
        let mut monitor = pull.monitor();
        let endpoint = pull.bind(free_endpoint()).unwrap().to_string();
        let mut push = context.socket_with::<Push>(client).unwrap();
        push.connect(&endpoint).unwrap();

        let _unanswered = handler.recv_timeout(FIVE).unwrap().expect("a request");
        drop(push);
        expect(&mut monitor, no_detail);
    }
}

/// libzmq aborts on a socket of another type bound there. Taken for no
/// handler, it would let every client in, as a CURVE server without one
/// does.
#[test]
fn a_socket_of_another_type_bound_there_lets_no_client_in() {
    let context = Context::new().unwrap();
    let mut not_a_handler = context.socket::<Pull>().unwrap();
    not_a_handler.bind(ENDPOINT).unwrap();
    let keys = Keypair::generate();
    let client = options().security(Security::curve_client(Keypair::generate(), keys.public()));
    let (mut pull, _push) = pair(
        &context,
        options().security(Security::curve_server(keys)),
        client,
    );

    assert!(kept_out(&mut pull));
    assert_eq!(not_a_handler.try_recv().unwrap(), None);
}

/// libzmq takes a SERVER for a handler, and a SERVER drops a message of
/// several frames, as a request is: the client waits for an answer that
/// never comes. Taken for no handler, it would let every client in.
#[cfg(feature = "draft")]
#[test]
fn a_server_socket_bound_there_is_asked_and_never_answers() {
    let context = Context::new().unwrap();
    let mut deaf = context.socket::<zmq::Server>().unwrap();
    deaf.bind(ENDPOINT).unwrap();
    let keys = Keypair::generate();
    let client = options().security(Security::curve_client(Keypair::generate(), keys.public()));
    let (mut pull, _push) = pair(
        &context,
        options().security(Security::curve_server(keys)),
        client,
    );

    assert!(kept_out(&mut pull));
    assert!(deaf.try_recv().unwrap().is_none());
}

#[test]
fn a_domain_set_on_a_socket_holds_for_binds_made_after() {
    let context = Context::new().unwrap();
    let (_handler, requests) = recording(&context, accept());
    let mut pull = context.socket_with::<Pull>(options()).unwrap();
    pull.set_zap_domain(domain("later"));
    pull.set_zap_enforce_domain(true);
    let endpoint = pull.bind(free_endpoint()).unwrap().to_string();
    let mut push = context.socket_with::<Push>(options()).unwrap();
    push.connect(&endpoint).unwrap();
    push.send("hello").unwrap();

    assert!(delivered(&mut pull));
    assert_eq!(requests.recv_timeout(FIVE).unwrap().domain, "later");
}

/// The handler's user id is the peer's, on each of its messages.
#[test]
fn the_user_id_the_handler_gives_is_on_the_peer_s_messages() {
    let context = Context::new().unwrap();
    let _handler = ZapHandler::accepting(&context, "alice");
    let server = options()
        .security(Security::PlainServer)
        .message_properties(zmq::MessageProperties::Attach);
    let (mut pull, _push) = pair(&context, server, options().security(plain_client()));

    let message = pull.recv_timeout(FIVE).unwrap().expect("hello");
    assert_eq!(message.property("User-Id"), Some(&b"alice"[..]));
}
