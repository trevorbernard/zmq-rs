//! libzmq's `tests/test_router_mandatory.cpp`: `ZMQ_ROUTER_MANDATORY`, a
//! ROUTER send failing for an unknown routing id, and the draft
//! `zmq_socket_get_peer_state`, whether a peer has room.
//!
//! zmq-rs's ROUTER is always mandatory: a send to an unknown routing id
//! fails and hands the message back (README, "Differences from libzmq").
//! Whether a peer has room is `peer_has_room`, a draft call as libzmq's is.

use zmq::{
    Context, Dealer, Identity, Message, Router, RoutingId, SendError, Socket, SocketOptions,
};
use zmq_test_ports::free_endpoint;

use crate::support::FIVE;

fn dealer_called(
    context: &Context,
    identity: &'static str,
    options: SocketOptions,
) -> Socket<Dealer> {
    context
        .socket_with::<Dealer>(options.identity(Identity::new(identity).unwrap()))
        .unwrap()
}

#[test]
fn basic() {
    let context = Context::new().unwrap();
    let mut router = context.socket::<Router>().unwrap();
    let endpoint = router.bind(free_endpoint()).unwrap().to_string();

    // libzmq's default silently drops a message for an unknown peer;
    // zmq-rs reports it, as libzmq does with mandatory routing.
    let unknown = RoutingId::new("UNKNOWN").unwrap();
    assert!(matches!(
        router.try_send(&unknown, "DATA"),
        Err(SendError::UnknownPeer(_))
    ));
    assert!(router.send(&unknown, "DATA").is_err());

    let mut dealer = dealer_called(&context, "X", SocketOptions::default());
    dealer.connect(&endpoint).unwrap();
    dealer.send("Hello").unwrap();
    let (from, _) = router.recv_timeout(FIVE).unwrap().expect("Hello from X");
    assert_eq!(from.as_bytes(), b"X");

    // Now X is known, the send works.
    router.send(&from, "Hello").unwrap();
    assert_eq!(
        dealer.recv_timeout(FIVE).unwrap(),
        Some(Message::from("Hello"))
    );
}

/// As the C test's `send_msg_to_peer_if_ready`.
#[cfg(feature = "draft")]
fn send_msg_to_peer_if_ready(router: &mut Socket<Router>, peer: &RoutingId) -> bool {
    let ready = router.peer_has_room(peer).expect("the peer is connected");
    if ready {
        router.try_send(peer, "Hello").expect("a peer with room");
    }
    ready
}

#[cfg(feature = "draft")]
#[test]
fn get_peer_state() {
    let hwm = zmq::Hwm::from(100);
    let context = Context::new().unwrap();
    let mut router = context
        .socket_with::<Router>(SocketOptions::new().send_hwm(hwm))
        .unwrap();
    router.bind("inproc://test_get_peer_state").unwrap();
    let low_hwm = || SocketOptions::new().recv_hwm(hwm);
    let mut dealer1 = dealer_called(&context, "X", low_hwm());
    let mut dealer2 = dealer_called(&context, "Y", low_hwm());
    dealer1.connect("inproc://test_get_peer_state").unwrap();
    dealer2.connect("inproc://test_get_peer_state").unwrap();

    // A message from each dealer, to know both connections are ready.
    for dealer in [&mut dealer1, &mut dealer2] {
        dealer.send("Hello").unwrap();
        router
            .recv_timeout(FIVE)
            .unwrap()
            .expect("Hello from a dealer");
    }

    let x = RoutingId::new("X").unwrap();
    let y = RoutingId::new("Y").unwrap();
    let (mut dealer1_sent, mut dealer2_sent, mut dealer1_received) = (0, 0, 0);
    let mut dealer2_blocked = false;
    for _ in 0..10_000 {
        if send_msg_to_peer_if_ready(&mut router, &x) {
            dealer1_sent += 1;
        }
        if send_msg_to_peer_if_ready(&mut router, &y) {
            dealer2_sent += 1;
        } else {
            dealer2_blocked = true;
        }
        // dealer2 is never read, so its queue fills.
        while let Some(message) = dealer1.try_recv().unwrap() {
            assert_eq!(message, Message::from("Hello"));
            dealer1_received += 1;
        }
    }
    assert!(dealer2_blocked, "dealer2 never filled up");
    assert!(
        dealer2_sent < dealer1_sent,
        "{dealer2_sent} to Y, {dealer1_sent} to X"
    );
    assert!(dealer1_received > 0);
}

/// The C test also passes a null socket and a non-ROUTER socket, neither of
/// which can be written here.
#[cfg(feature = "draft")]
#[test]
fn get_peer_state_corner_cases() {
    let context = Context::new().unwrap();
    let mut router = context.socket::<Router>().unwrap();
    assert_eq!(router.peer_has_room(&RoutingId::new("foo").unwrap()), None);
}
