//! CURVE between our own sockets: encrypted, authenticated by key.

use std::sync::mpsc;
use std::thread;
use std::time::Duration;

use zmq::{
    Context, Dealer, Frame, Heartbeat, Keypair, Linger, Message, Metadata, Pub, Pull, Push, Router,
    Security, SocketOptions, Sub, ZapCredentials, ZapDomain, ZapReply, ZapRequest,
};
use zmq_test_ports::free_endpoint;
use zmq_test_zap::ZapHandler;

const FIVE: Duration = Duration::from_secs(5);

/// Runs `f` on another thread and fails the test if it takes longer than
/// `limit`, so a lost wakeup fails instead of hanging the suite.
fn within<T: Send + 'static>(limit: Duration, f: impl FnOnce() -> T + Send + 'static) -> T {
    let (done, result) = mpsc::channel();
    thread::spawn(move || {
        let _ = done.send(f());
    });
    result
        .recv_timeout(limit)
        .unwrap_or_else(|_| panic!("timed out after {limit:?}"))
}

fn secured(security: Security) -> SocketOptions {
    SocketOptions::new().security(security)
}

#[test]
fn push_and_pull_over_curve() {
    let server = Keypair::generate();
    let server_key = server.public();
    let context = Context::new().unwrap();
    let mut pull = context
        .socket_with::<Pull>(secured(Security::curve_server(server)))
        .unwrap();
    let bound = pull.bind(free_endpoint()).unwrap();
    let mut push = context
        .socket_with::<Push>(secured(Security::curve_client(
            Keypair::generate(),
            server_key,
        )))
        .unwrap();
    push.connect(&bound).unwrap();
    let big =
        Message::try_from(vec![Frame::from("header"), Frame::from(vec![9; 200_000])]).unwrap();
    push.send(big.clone()).unwrap();
    push.send("small").unwrap();
    let received = within(FIVE, move || [pull.recv().unwrap(), pull.recv().unwrap()]);
    assert_eq!(received, [big, Message::from("small")]);
}

#[test]
fn max_multipart_size_counts_every_frame_of_a_curve_message() {
    let server = Keypair::generate();
    let server_key = server.public();
    let context = Context::new().unwrap();
    let mut pull = context
        .socket_with::<Pull>(secured(Security::curve_server(server)).max_multipart_size(1000))
        .unwrap();
    let bound = pull.bind(free_endpoint()).unwrap();
    let mut push = context
        .socket_with::<Push>(secured(Security::curve_client(
            Keypair::generate(),
            server_key,
        )))
        .unwrap();
    push.connect(&bound).unwrap();
    let within_limit =
        Message::try_from(vec![Frame::from(vec![1; 400]), Frame::from(vec![2; 400])]).unwrap();
    let over_limit =
        Message::try_from(vec![Frame::from(vec![3; 600]), Frame::from(vec![4; 600])]).unwrap();
    push.send(within_limit.clone()).unwrap();
    push.send(over_limit).unwrap();
    let received = within(FIVE, move || {
        let first = pull.recv().unwrap();
        (
            first,
            pull.recv_timeout(Duration::from_millis(500)).unwrap(),
        )
    });
    assert_eq!(received, (within_limit, None));
}

#[test]
fn the_handler_sees_the_clients_public_key() {
    let server = Keypair::generate();
    let server_key = server.public();
    let client = Keypair::generate();
    let client_key = client.public();
    let allowed = client_key;
    let context = Context::new().unwrap();
    let _handler = ZapHandler::serve(&context, move |request: &ZapRequest| {
        if request.credentials == ZapCredentials::Curve(allowed) {
            ZapReply::Ok {
                user_id: Frame::from("trusted"),
                metadata: Metadata::new(),
            }
        } else {
            ZapReply::AuthenticationFailure
        }
    });
    let mut router = context
        .socket_with::<Router>(
            secured(Security::curve_server(server)).zap_domain(ZapDomain::new("domain").unwrap()),
        )
        .unwrap();
    let bound = router.bind(free_endpoint()).unwrap();

    let mut trusted = context
        .socket_with::<Dealer>(secured(Security::curve_client(client, server_key)))
        .unwrap();
    trusted.connect(&bound).unwrap();
    trusted.send("let me in").unwrap();
    let mut stranger = context
        .socket_with::<Dealer>(secured(Security::curve_client(
            Keypair::generate(),
            server_key,
        )))
        .unwrap();
    stranger.connect(&bound).unwrap();
    // A refused client has no pipe left, so `send` could block for good.
    let _ = stranger.try_send("me too");

    let (from, message, mut router) = within(FIVE, move || {
        let (from, message) = router.recv().unwrap();
        (from, message, router)
    });
    assert_eq!(message, Message::from("let me in"));
    thread::sleep(Duration::from_millis(200));
    assert_eq!(
        router.try_recv().unwrap(),
        None,
        "the stranger never gets through"
    );
    router.send(&from, "welcome").unwrap();
    assert_eq!(
        within(FIVE, move || trusted.recv().unwrap()),
        Message::from("welcome")
    );
}

#[test]
fn a_client_with_the_wrong_server_key_gets_nowhere() {
    let context = Context::new().unwrap();
    let mut pull = context
        .socket_with::<Pull>(secured(Security::curve_server(Keypair::generate())))
        .unwrap();
    let bound = pull.bind(free_endpoint()).unwrap();
    let mut push = context
        .socket_with::<Push>(
            secured(Security::curve_client(
                Keypair::generate(),
                Keypair::generate().public(),
            ))
            .linger(Linger::For(Duration::ZERO)),
        )
        .unwrap();
    push.connect(&bound).unwrap();
    push.send("lost").unwrap();
    thread::sleep(Duration::from_millis(300));
    assert_eq!(pull.try_recv().unwrap(), None);
}

#[test]
fn a_plaintext_client_cannot_talk_to_a_curve_server() {
    let context = Context::new().unwrap();
    let mut pull = context
        .socket_with::<Pull>(secured(Security::curve_server(Keypair::generate())))
        .unwrap();
    let bound = pull.bind(free_endpoint()).unwrap();
    let mut push = context
        .socket_with::<Push>(SocketOptions::new().linger(Linger::For(Duration::ZERO)))
        .unwrap();
    push.connect(&bound).unwrap();
    // A refused client has no pipe left, so `send` could block for good.
    let _ = push.try_send("in the clear");
    thread::sleep(Duration::from_millis(300));
    assert_eq!(pull.try_recv().unwrap(), None);
}

#[test]
fn heartbeats_and_subscriptions_travel_boxed() {
    let server = Keypair::generate();
    let server_key = server.public();
    let context = Context::new().unwrap();
    let mut publisher = context
        .socket_with::<Pub>(
            SocketOptions::new()
                .security(Security::curve_server(server))
                .heartbeat(Heartbeat::every(Duration::from_millis(20))),
        )
        .unwrap();
    let bound = publisher.bind(free_endpoint()).unwrap();
    let mut subscriber = context
        .socket_with::<Sub>(
            SocketOptions::new()
                .security(Security::curve_client(Keypair::generate(), server_key))
                .heartbeat(Heartbeat::every(Duration::from_millis(20))),
        )
        .unwrap();
    subscriber.subscribe("news");
    subscriber.connect(&bound).unwrap();
    let started = std::time::Instant::now();
    while publisher.send("news: boxed").unwrap() == 0 {
        assert!(started.elapsed() < FIVE, "the subscription never arrived");
        thread::sleep(Duration::from_millis(5));
    }
    // Several heartbeat intervals pass; the connection stays up.
    thread::sleep(Duration::from_millis(200));
    assert_eq!(publisher.send("sports").unwrap(), 0);
    assert_eq!(publisher.send("news: still here").unwrap(), 1);
    let received = within(FIVE, move || {
        [subscriber.recv().unwrap(), subscriber.recv().unwrap()]
    });
    assert_eq!(
        received,
        [
            Message::from("news: boxed"),
            Message::from("news: still here")
        ]
    );
}

#[cfg(unix)]
#[test]
fn curve_over_ipc() {
    let server = Keypair::generate();
    let server_key = server.public();
    let context = Context::new().unwrap();
    let mut pull = context
        .socket_with::<Pull>(secured(Security::curve_server(server)))
        .unwrap();
    let bound = pull.bind("ipc://*").unwrap();
    let mut push = context
        .socket_with::<Push>(secured(Security::curve_client(
            Keypair::generate(),
            server_key,
        )))
        .unwrap();
    push.connect(&bound).unwrap();
    push.send("over a unix socket, encrypted").unwrap();
    assert_eq!(
        within(FIVE, move || pull.recv().unwrap()),
        Message::from("over a unix socket, encrypted")
    );
}
