//! ROUTER's sending, handover and probing, as libzmq's
//! `ZMQ_ROUTER_MANDATORY`, `ZMQ_ROUTER_HANDOVER` and `ZMQ_PROBE_ROUTER`.

use std::future::Future;
use std::sync::mpsc;
use std::task::{Context as TaskContext, Poll, Waker};
use std::thread;
use std::time::Duration;

use zmq::{
    Context, Dealer, Frame, Hwm, Identity, Message, Router, RoutingId, SendError, SocketOptions,
};

const FIVE: Duration = Duration::from_secs(5);

fn within<T: Send + 'static>(limit: Duration, f: impl FnOnce() -> T + Send + 'static) -> T {
    let (done, result) = mpsc::channel();
    thread::spawn(move || {
        let _ = done.send(f());
    });
    result
        .recv_timeout(limit)
        .unwrap_or_else(|_| panic!("timed out after {limit:?}"))
}

fn one() -> Hwm {
    Hwm::from(1)
}

fn named(id: &str) -> SocketOptions {
    SocketOptions::new().identity(Identity::new(id.to_owned()).unwrap())
}

fn id(text: &str) -> RoutingId {
    RoutingId::new(text.to_owned()).unwrap()
}

/// A ROUTER bound to `name`, and a DEALER called `d` connected to it that
/// queues at most one message from it.
fn router_and_slow_dealer(
    context: &Context,
    name: &str,
) -> (zmq::Socket<Router>, zmq::Socket<Dealer>) {
    let mut router = context
        .socket_with::<Router>(SocketOptions::new().send_hwm(one()))
        .unwrap();
    router.bind(format!("inproc://{name}")).unwrap();
    let mut dealer = context
        .socket_with::<Dealer>(named("d").recv_hwm(one()))
        .unwrap();
    dealer.connect(format!("inproc://{name}")).unwrap();
    (router, dealer)
}

#[test]
fn try_send_to_an_unknown_routing_id_hands_the_message_back() {
    let context = Context::new().unwrap();
    let mut router = context.socket::<Router>().unwrap();
    assert_eq!(
        router.try_send(&id("nobody"), "lost"),
        Err(SendError::UnknownPeer(Message::from("lost")))
    );
}

#[test]
fn send_to_an_unknown_routing_id_fails_at_once() {
    let context = Context::new().unwrap();
    let mut router = context.socket::<Router>().unwrap();
    let result = within(FIVE, move || router.send(&id("nobody"), "lost"));
    assert_eq!(result, Err(SendError::UnknownPeer(Message::from("lost"))));
}

#[test]
fn try_send_to_a_full_peer_hands_the_message_back() {
    let context = Context::new().unwrap();
    let (mut router, _dealer) = router_and_slow_dealer(&context, "full");
    // The inproc pipe holds the ROUTER's send HWM plus the DEALER's receive
    // HWM.
    assert_eq!(router.try_send(&id("d"), "1"), Ok(()));
    assert_eq!(router.try_send(&id("d"), "2"), Ok(()));
    assert_eq!(
        router.try_send(&id("d"), "3"),
        Err(SendError::Full(Message::from("3")))
    );
}

#[test]
fn send_waits_while_the_peer_is_full() {
    let context = Context::new().unwrap();
    let (mut router, mut dealer) = router_and_slow_dealer(&context, "wait");
    router.try_send(&id("d"), "1").unwrap();
    router.try_send(&id("d"), "2").unwrap();
    let (started, wait) = mpsc::channel();
    let sender = thread::spawn(move || {
        started.send(()).unwrap();
        router.send(&id("d"), "3")
    });
    wait.recv().unwrap();
    thread::sleep(Duration::from_millis(50));
    assert!(!sender.is_finished(), "the third message waits for room");
    let received = within(FIVE, move || {
        [
            dealer.recv().unwrap(),
            dealer.recv().unwrap(),
            dealer.recv().unwrap(),
        ]
    });
    assert_eq!(received, ["1", "2", "3"].map(Message::from));
    assert_eq!(sender.join().unwrap(), Ok(()));
}

#[test]
fn send_async_reaches_a_known_peer() {
    let context = Context::new().unwrap();
    let mut router = context.socket::<Router>().unwrap();
    router.bind("inproc://async").unwrap();
    let mut dealer = context.socket_with::<Dealer>(named("d")).unwrap();
    dealer.connect("inproc://async").unwrap();
    let sent = std::pin::pin!(router.send_async(&id("d"), "hi"))
        .poll(&mut TaskContext::from_waker(Waker::noop()));
    assert_eq!(sent, Poll::Ready(Ok(())));
    assert_eq!(
        within(FIVE, move || dealer.recv().unwrap()),
        Message::from("hi")
    );
}

#[test]
fn a_duplicate_identity_is_ignored_without_handover() {
    let context = Context::new().unwrap();
    let mut router = context.socket::<Router>().unwrap();
    router.bind("inproc://dup").unwrap();
    let mut first = context.socket_with::<Dealer>(named("same")).unwrap();
    first.connect("inproc://dup").unwrap();
    first.send("first").unwrap();
    let (from, _, mut router) = within(FIVE, move || {
        let (from, message) = router.recv().unwrap();
        (from, message, router)
    });
    assert_eq!(from, id("same"));
    let mut second = context.socket_with::<Dealer>(named("same")).unwrap();
    second.connect("inproc://dup").unwrap();
    second.send("second").unwrap();
    thread::sleep(Duration::from_millis(50));
    assert_eq!(router.try_recv().unwrap(), None, "the newcomer is ignored");
    router.send(&id("same"), "to the first").unwrap();
    assert_eq!(
        within(FIVE, move || first.recv().unwrap()),
        Message::from("to the first")
    );
}

#[test]
fn with_handover_a_duplicate_identity_takes_over() {
    let context = Context::new().unwrap();
    let mut router = context.socket::<Router>().unwrap();
    router.set_handover(true);
    router.bind("inproc://handover").unwrap();
    let mut first = context.socket_with::<Dealer>(named("same")).unwrap();
    first.connect("inproc://handover").unwrap();
    first.send("first").unwrap();
    let mut router = within(FIVE, move || {
        assert_eq!(router.recv().unwrap(), (id("same"), Message::from("first")));
        router
    });
    let mut second = context.socket_with::<Dealer>(named("same")).unwrap();
    second.connect("inproc://handover").unwrap();
    second.send("second").unwrap();
    let mut router = within(FIVE, move || {
        assert_eq!(
            router.recv().unwrap(),
            (id("same"), Message::from("second"))
        );
        router
    });
    router.send(&id("same"), "to the second").unwrap();
    assert_eq!(
        within(FIVE, move || second.recv().unwrap()),
        Message::from("to the second")
    );
    assert_eq!(
        first.try_recv().unwrap(),
        None,
        "the first lost its routing id"
    );
    assert!(
        first.try_send("still there?").is_err(),
        "and was disconnected"
    );
}

#[test]
fn a_probing_router_greets_each_new_peer_with_an_empty_message() {
    let context = Context::new().unwrap();
    let mut router = context.socket::<Router>().unwrap();
    router.set_probe(true);
    router.bind("inproc://probe").unwrap();
    let mut dealer = context.socket::<Dealer>().unwrap();
    dealer.connect("inproc://probe").unwrap();
    // The ROUTER sees the peer once it next looks at its peers.
    let _ = router.try_recv().unwrap();
    assert_eq!(
        within(FIVE, move || dealer.recv().unwrap()),
        Message::new(Frame::new())
    );
}

#[test]
fn a_probing_dealer_greets_its_router_so_the_router_learns_its_id() {
    let context = Context::new().unwrap();
    let mut router = context.socket::<Router>().unwrap();
    router.bind("inproc://dealer-probe").unwrap();
    let mut dealer = context.socket_with::<Dealer>(named("prober")).unwrap();
    dealer.set_probe(true);
    dealer.connect("inproc://dealer-probe").unwrap();
    assert_eq!(
        within(FIVE, move || router.recv().unwrap()),
        (id("prober"), Message::new(Frame::new()))
    );
}

#[test]
fn a_probing_req_greets_its_router_before_any_request() {
    let context = Context::new().unwrap();
    let mut router = context.socket::<Router>().unwrap();
    router.bind("inproc://req-probe").unwrap();
    let mut req = context.socket_with::<zmq::Req>(named("asker")).unwrap();
    req.set_probe(true);
    req.connect("inproc://req-probe").unwrap();
    let (probe, mut router) = within(FIVE, move || (router.recv().unwrap(), router));
    assert_eq!(probe, (id("asker"), Message::new(Frame::new())));

    // The probe is not a request: the REQ still sends one and takes
    // its reply.
    let asking = thread::spawn(move || req.request("ping").unwrap());
    let mut ping = Message::new(Frame::new());
    ping.push(Frame::from("ping"));
    let (asked, mut router) = within(FIVE, move || (router.recv().unwrap(), router));
    assert_eq!(asked, (id("asker"), ping));
    let mut pong = Message::new(Frame::new());
    pong.push(Frame::from("pong"));
    router.send(&id("asker"), pong).unwrap();
    assert_eq!(
        within(FIVE, move || asking.join().unwrap()),
        Message::from("pong")
    );
}

#[test]
fn a_router_probes_the_peers_it_connects_to() {
    let context = Context::new().unwrap();
    let mut listener = context.socket_with::<Router>(named("listener")).unwrap();
    listener.bind("inproc://router-to-router").unwrap();
    let mut router = context.socket::<Router>().unwrap();
    router.set_probe(true);
    router.connect("inproc://router-to-router").unwrap();
    let (from, message) = within(FIVE, move || listener.recv().unwrap());
    assert_eq!(from.as_bytes()[0], 0, "a generated id");
    assert_eq!(message, Message::new(Frame::new()));
}

#[cfg(feature = "draft")]
#[test]
fn a_router_tells_whether_a_peer_has_room_without_sending_to_it() {
    let context = Context::new().unwrap();
    let (mut router, mut dealer) = router_and_slow_dealer(&context, "room");
    assert_eq!(router.peer_has_room(&id("nobody")), None);
    // Taken in by the ROUTER's next send or receive, as in libzmq.
    assert_eq!(router.peer_has_room(&id("d")), None);
    assert_eq!(router.try_send(&id("d"), "1"), Ok(()));
    assert_eq!(router.peer_has_room(&id("d")), Some(true));

    assert_eq!(router.try_send(&id("d"), "2"), Ok(()));
    assert_eq!(router.peer_has_room(&id("d")), Some(false));
    assert_eq!(
        router.try_send(&id("d"), "3"),
        Err(SendError::Full(Message::from("3")))
    );

    assert_eq!(dealer.recv_timeout(FIVE).unwrap(), Some(Message::from("1")));
    assert_eq!(dealer.recv_timeout(FIVE).unwrap(), Some(Message::from("2")));
    assert_eq!(router.peer_has_room(&id("d")), Some(true));
    assert_eq!(dealer.try_recv().unwrap(), None, "asking sent nothing");

    drop(dealer);
    assert_eq!(router.peer_has_room(&id("d")), None);
}
