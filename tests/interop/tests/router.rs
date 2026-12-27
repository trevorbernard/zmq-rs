//! DEALER and ROUTER (RFC 28) through the typed `zmq` API, against libzmq.

use std::sync::mpsc;
use std::thread;
use std::time::Duration;

use zmq::{Context, Dealer, Frame, Identity, Message, Router, RoutingId, SendError, SocketOptions};
use zmq_interop::libzmq::{Kind, Socket};
use zmq_test_ports::free_endpoint;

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

fn identity(id: &str) -> SocketOptions {
    SocketOptions::new().identity(Identity::new(id.to_owned()).unwrap())
}

fn id(text: &str) -> RoutingId {
    RoutingId::new(text.to_owned()).unwrap()
}

fn message(parts: &[&[u8]]) -> Message {
    let frames = parts
        .iter()
        .map(|p| Frame::copy_from_slice(p))
        .collect::<Vec<_>>();
    Message::try_from(frames).unwrap()
}

#[test]
fn our_dealer_talks_to_a_libzmq_router() {
    let router = Socket::new(Kind::Router);
    let addr = router.bind_loopback();
    let context = Context::new().unwrap();
    let mut dealer = context.socket_with::<Dealer>(identity("d1")).unwrap();
    dealer.connect(format!("tcp://{addr}")).unwrap();

    dealer.send("hello").unwrap();
    assert_eq!(router.recv().unwrap(), [&b"d1"[..], b"hello"]);
    router.send(&[b"d1", b"reply"]).unwrap();
    let reply = within(Duration::from_secs(5), move || dealer.recv().unwrap());
    assert_eq!(reply, Message::from("reply"));
}

#[test]
fn our_router_talks_to_a_libzmq_dealer() {
    let context = Context::new().unwrap();
    let mut router = context.socket::<Router>().unwrap();
    let addr = router.bind(free_endpoint()).unwrap();
    let dealer = Socket::new(Kind::Dealer);
    dealer.set_routing_id(b"lib");
    dealer.connect(addr);
    dealer.send(&[b"hi"]).unwrap();

    let (from, received, router) = within(Duration::from_secs(5), move || {
        let (from, received) = router.recv().unwrap();
        (from, received, router)
    });
    assert_eq!(from, id("lib"));
    assert_eq!(received, Message::from("hi"));
    let mut router = router;
    assert_eq!(router.send(&from, "back"), Ok(()));
    assert_eq!(dealer.recv().unwrap(), [b"back".to_vec()]);
}

#[test]
fn router_keeps_the_envelope_for_the_application() {
    // A REQ peer prefixes an empty delimiter; ROUTER hands it over intact.
    let context = Context::new().unwrap();
    let mut router = context.socket::<Router>().unwrap();
    let addr = router.bind(free_endpoint()).unwrap();
    let req = Socket::new(Kind::Req);
    req.set_routing_id(b"client");
    req.connect(addr);
    req.send(&[b"question"]).unwrap();

    let (from, request, mut router) = within(Duration::from_secs(5), move || {
        let (from, request) = router.recv().unwrap();
        (from, request, router)
    });
    assert_eq!(request, message(&[b"", b"question"]));
    router.send(&from, message(&[b"", b"answer"])).unwrap();
    assert_eq!(req.recv().unwrap(), [b"answer".to_vec()]);
}

#[test]
fn router_generates_routing_ids_for_anonymous_peers() {
    let context = Context::new().unwrap();
    let mut router = context.socket::<Router>().unwrap();
    let addr = router.bind(free_endpoint()).unwrap();
    let dealers: Vec<Socket> = (0..2)
        .map(|i| {
            let dealer = Socket::new(Kind::Dealer);
            dealer.connect(addr.clone());
            dealer.send(&[format!("from {i}").as_bytes()]).unwrap();
            dealer
        })
        .collect();
    let (received, mut router) = within(Duration::from_secs(5), move || {
        let received: Vec<(RoutingId, Message)> = (0..2).map(|_| router.recv().unwrap()).collect();
        (received, router)
    });
    for (from, _) in &received {
        assert_eq!(from.as_bytes().len(), 5, "{from:?}");
        assert_eq!(from.as_bytes()[0], 0, "generated ids start with zero");
    }
    assert_ne!(received[0].0, received[1].0);
    for (from, sent) in &received {
        router.send(from, sent.clone()).unwrap();
    }
    for (i, dealer) in dealers.iter().enumerate() {
        assert_eq!(
            dealer.recv().unwrap(),
            [format!("from {i}").into_bytes()],
            "each reply reaches its own peer"
        );
    }
}

#[test]
fn router_drops_what_it_cannot_route_without_blocking() {
    let context = Context::new().unwrap();
    let mut router = context.socket::<Router>().unwrap();
    router.bind(free_endpoint()).unwrap();
    assert_eq!(
        router.send(&id("nobody"), "lost"),
        Err(SendError::UnknownPeer(Message::from("lost")))
    );
}

#[test]
fn router_ignores_a_peer_reusing_an_identity() {
    let context = Context::new().unwrap();
    let mut router = context.socket::<Router>().unwrap();
    let addr = router.bind(free_endpoint()).unwrap();
    let first = Socket::new(Kind::Dealer);
    first.set_routing_id(b"same");
    first.connect(addr.clone());
    first.send(&[b"first"]).unwrap();
    let (from, received, router) = within(Duration::from_secs(5), move || {
        let (from, received) = router.recv().unwrap();
        (from, received, router)
    });
    assert_eq!((from, received), (id("same"), Message::from("first")));

    let second = Socket::new(Kind::Dealer);
    second.set_routing_id(b"same");
    second.connect(addr);
    second.send(&[b"second"]).unwrap();
    thread::sleep(Duration::from_millis(300));
    let mut router = router;
    assert_eq!(
        router.try_recv().unwrap(),
        None,
        "the duplicate's messages are dropped"
    );
    router.send(&id("same"), "to the first").unwrap();
    assert_eq!(first.recv().unwrap(), [b"to the first".to_vec()]);
}

#[test]
fn dealer_load_balances_and_fair_queues() {
    let routers: Vec<Socket> = (0..2).map(|_| Socket::new(Kind::Router)).collect();
    let context = Context::new().unwrap();
    let mut dealer = context.socket_with::<Dealer>(identity("lb")).unwrap();
    for router in &routers {
        dealer
            .connect(format!("tcp://{}", router.bind_loopback()))
            .unwrap();
    }
    for i in 0..4 {
        dealer.send(format!("{i}")).unwrap();
    }
    for (r, router) in routers.iter().enumerate() {
        for k in 0..2 {
            assert_eq!(
                router.recv().unwrap(),
                [b"lb".to_vec(), format!("{}", k * 2 + r).into_bytes()]
            );
        }
        router
            .send(&[b"lb", format!("reply {r}").as_bytes()])
            .unwrap();
    }
    let mut replies = within(Duration::from_secs(5), move || {
        vec![dealer.recv().unwrap(), dealer.recv().unwrap()]
    });
    replies.sort_by_key(|m| m.get(0).unwrap().to_vec());
    assert_eq!(
        replies,
        [Message::from("reply 0"), Message::from("reply 1")]
    );
}

#[test]
fn our_router_and_dealer_talk_to_each_other() {
    let context = Context::new().unwrap();
    let mut router = context.socket::<Router>().unwrap();
    let addr = router.bind(free_endpoint()).unwrap();
    let mut dealer = context.socket_with::<Dealer>(identity("ours")).unwrap();
    dealer.connect(&addr).unwrap();
    dealer.send("ping").unwrap();
    let (from, ping, mut router) = within(Duration::from_secs(5), move || {
        let (from, ping) = router.recv().unwrap();
        (from, ping, router)
    });
    assert_eq!((&from, ping), (&id("ours"), Message::from("ping")));
    router.send(&from, "pong").unwrap();
    assert_eq!(
        within(Duration::from_secs(5), move || dealer.recv().unwrap()),
        Message::from("pong")
    );
}

#[test]
fn a_connecting_router_routes_once_the_peer_is_known() {
    let dealer = Socket::new(Kind::Dealer);
    dealer.set_routing_id(b"srv");
    let addr = dealer.bind_loopback();
    let context = Context::new().unwrap();
    let mut router = context.socket::<Router>().unwrap();
    router.connect(format!("tcp://{addr}")).unwrap();
    dealer.send(&[b"hello router"]).unwrap();
    let (from, hello, mut router) = within(Duration::from_secs(5), move || {
        let (from, hello) = router.recv().unwrap();
        (from, hello, router)
    });
    assert_eq!((&from, hello), (&id("srv"), Message::from("hello router")));
    assert_eq!(router.send(&from, "hello dealer"), Ok(()));
    assert_eq!(dealer.recv().unwrap(), [b"hello dealer".to_vec()]);
}

#[test]
fn plain_secured_dealer_and_router() {
    use zmq::{Credential, PlainCredentials, Security, ZapCredentials, ZapReply};
    use zmq_test_zap::ZapHandler;

    let expected = PlainCredentials {
        username: Credential::new("admin").unwrap(),
        password: Credential::new("hunter2").unwrap(),
    };
    let check = expected.clone();
    let context = Context::new().unwrap();
    let _handler = ZapHandler::serve(&context, move |request| {
        if request.credentials == ZapCredentials::Plain(check.clone()) {
            ZapReply::Ok {
                user_id: Frame::from("admin"),
                metadata: zmtp::Metadata::new(),
            }
        } else {
            ZapReply::AuthenticationFailure
        }
    });
    let mut router = context
        .socket_with::<Router>(SocketOptions::new().security(Security::PlainServer))
        .unwrap();
    let addr = router.bind(free_endpoint()).unwrap();
    let mut dealer = context
        .socket_with::<Dealer>(identity("secure").security(Security::PlainClient(expected)))
        .unwrap();
    dealer.connect(&addr).unwrap();
    dealer.send("over plain").unwrap();
    let (from, received) = within(Duration::from_secs(5), move || router.recv().unwrap());
    assert_eq!(
        (from, received),
        (id("secure"), Message::from("over plain"))
    );
}

#[test]
fn router_with_handover_lets_a_libzmq_dealer_take_an_identity_over() {
    let context = Context::new().unwrap();
    let mut router = context.socket::<Router>().unwrap();
    router.set_handover(true);
    let addr = router.bind(free_endpoint()).unwrap();
    let first = Socket::new(Kind::Dealer);
    first.set_routing_id(b"same");
    first.connect(addr.clone());
    first.send(&[b"first"]).unwrap();
    let router = within(Duration::from_secs(5), move || {
        assert_eq!(router.recv().unwrap(), (id("same"), Message::from("first")));
        router
    });

    let second = Socket::new(Kind::Dealer);
    second.set_routing_id(b"same");
    second.connect(addr);
    second.send(&[b"second"]).unwrap();
    let mut router = within(Duration::from_secs(5), move || {
        let mut router = router;
        assert_eq!(
            router.recv().unwrap(),
            (id("same"), Message::from("second"))
        );
        router
    });
    router.send(&id("same"), "to the second").unwrap();
    assert_eq!(second.recv().unwrap(), [b"to the second".to_vec()]);
}

#[test]
fn a_probing_libzmq_dealer_is_known_to_our_router_at_once() {
    let context = Context::new().unwrap();
    let mut router = context.socket::<Router>().unwrap();
    let addr = router.bind(free_endpoint()).unwrap();
    let dealer = Socket::new(Kind::Dealer);
    dealer.set_routing_id(b"prober");
    dealer.set_probe_router();
    dealer.connect(addr);
    let received = within(Duration::from_secs(5), move || router.recv().unwrap());
    assert_eq!(received, (id("prober"), Message::new(Frame::new())));
}

#[test]
fn our_probing_dealer_is_known_to_a_libzmq_router_at_once() {
    let router = Socket::new(Kind::Router);
    let addr = router.bind_loopback();
    let context = Context::new().unwrap();
    let mut dealer = context.socket_with::<Dealer>(identity("prober")).unwrap();
    dealer.set_probe(true);
    dealer.connect(format!("tcp://{addr}")).unwrap();
    assert_eq!(router.recv().unwrap(), [b"prober".to_vec(), Vec::new()]);
}

#[test]
fn our_probing_router_greets_a_libzmq_router_it_connects_to() {
    let listener = Socket::new(Kind::Router);
    let addr = listener.bind_loopback();
    let context = Context::new().unwrap();
    let mut router = context.socket_with::<Router>(identity("caller")).unwrap();
    router.set_probe(true);
    router.connect(format!("tcp://{addr}")).unwrap();
    assert_eq!(listener.recv().unwrap(), [b"caller".to_vec(), Vec::new()]);
}

#[test]
fn a_probing_libzmq_router_greets_our_dealer() {
    let router = Socket::new(Kind::Router);
    router.set_probe_router();
    let addr = router.bind_loopback();
    let context = Context::new().unwrap();
    let mut dealer = context.socket::<Dealer>().unwrap();
    dealer.connect(format!("tcp://{addr}")).unwrap();
    let (done, received) = mpsc::channel();
    thread::spawn(move || done.send(dealer.recv().unwrap()));
    // libzmq writes the probe once its socket attaches the new pipe, which
    // it does only while the application calls into it.
    router.set_receive_timeout(Duration::from_millis(50));
    let received = (0..100)
        .find_map(|_| {
            let _ = router.recv();
            received.try_recv().ok()
        })
        .expect("probed within 5 s");
    assert_eq!(received, Message::new(Frame::new()));
}

#[test]
fn libzmq_announces_an_identity_starting_with_a_zero_octet() {
    let context = Context::new().unwrap();
    let mut router = context.socket::<Router>().unwrap();
    let addr = router.bind(free_endpoint()).unwrap();
    let dealer = Socket::new(Kind::Dealer);
    dealer.set_routing_id(b"\0lib");
    dealer.connect(addr);
    dealer.send(&[b"hello"]).unwrap();
    let (from, message) = within(Duration::from_secs(5), move || router.recv().unwrap());
    assert_eq!(from.as_bytes(), b"\0lib");
    assert_eq!(message, Message::from("hello"));
}

#[test]
fn we_announce_an_identity_starting_with_a_zero_octet() {
    let router = Socket::new(Kind::Router);
    let addr = router.bind_loopback();
    let context = Context::new().unwrap();
    let identity = Identity::new(&b"\0ours"[..]).expect("as libzmq takes it");
    let mut dealer = context
        .socket_with::<Dealer>(SocketOptions::new().identity(identity))
        .unwrap();
    dealer.connect(format!("tcp://{addr}")).unwrap();
    dealer.send("hello").unwrap();
    assert_eq!(router.recv().unwrap(), [&b"\0ours"[..], b"hello"]);
}

/// libzmq aborts here (`Assertion failed: ok`, `socket_base.cpp:2113`,
/// measured 2026-12-15 in a child process): its ROUTER gives the third
/// peer the id the second announced. Ours gives it the next one free.
#[test]
fn our_router_passes_over_a_generated_id_that_a_peer_announced() {
    let context = Context::new().unwrap();
    let mut router = context.socket::<Router>().unwrap();
    let addr = router.bind(free_endpoint()).unwrap();
    let five = Duration::from_secs(5);

    let anonymous = Socket::new(Kind::Dealer);
    anonymous.connect(addr.clone());
    anonymous.send(&[b"first"]).unwrap();
    let (generated, _) = router.recv_timeout(five).unwrap().expect("the first");
    let counter = u32::from_be_bytes(generated.as_bytes()[1..].try_into().unwrap());
    let next = [&[0][..], &counter.wrapping_add(1).to_be_bytes()].concat();

    let announcing = Socket::new(Kind::Dealer);
    announcing.set_routing_id(&next);
    announcing.connect(addr.clone());
    announcing.send(&[b"second"]).unwrap();
    let (announced, _) = router.recv_timeout(five).unwrap().expect("the second");
    assert_eq!(announced.as_bytes(), next);

    let newcomer = Socket::new(Kind::Dealer);
    newcomer.connect(addr);
    newcomer.send(&[b"third"]).unwrap();
    let (after, message) = router.recv_timeout(five).unwrap().expect("the third");
    assert_eq!(message, Message::from("third"));
    let after_next = [&[0][..], &counter.wrapping_add(2).to_be_bytes()].concat();
    assert_eq!(after.as_bytes(), after_next);

    router.send(&after, "to the third").unwrap();
    router.send(&announced, "to the second").unwrap();
    assert_eq!(newcomer.recv().unwrap(), [b"to the third"]);
    assert_eq!(announcing.recv().unwrap(), [b"to the second"]);
}

/// Whether a ROUTER's peer has room, compared with libzmq's draft
/// `zmq_socket_get_peer_state`.
#[cfg(feature = "draft")]
mod peer_state {
    use zmq::Hwm;
    use zmq_interop::Peer;
    use zmq_interop::libzmq::{self, option};
    use zmtp::SocketType;

    use super::*;

    const FIVE: Duration = Duration::from_secs(5);
    /// Enough to fill what the system holds for a connection whose peer
    /// reads nothing.
    const BODY: usize = 256 * 1024;
    const SENDS: usize = 256;
    const POLLOUT: i32 = 2;

    /// Whether the peer `X` has room: before there is one, once it is
    /// connected and the socket has not been used since, once the socket
    /// has been, and once the peer has been sent more than it will read.
    type Rooms = [Option<bool>; 4];

    /// Long enough for a handshake over loopback.
    const SETTLE: Duration = Duration::from_millis(300);

    /// Asks until the peer is known, as its handshake takes a moment.
    fn once_known(mut room: impl FnMut() -> Option<bool>) -> Option<bool> {
        let started = std::time::Instant::now();
        loop {
            let known = room();
            if known.is_some() || started.elapsed() > FIVE {
                return known;
            }
            thread::sleep(Duration::from_millis(5));
        }
    }

    fn theirs() -> Rooms {
        let router = Socket::new(Kind::Router);
        router.set_hwm(1, 1);
        router.set(option::ROUTER_MANDATORY, 1);
        let addr = router.bind_loopback();
        let room = || match router.peer_state(b"X") {
            Ok(state) => Some(state & POLLOUT != 0),
            Err(err) => {
                assert_eq!(libzmq::errno(&err), Some(libzmq::EHOSTUNREACH), "{err}");
                None
            }
        };
        let before = room();
        let _idle = Peer::connect(addr, SocketType::Dealer, b"X").unwrap();
        thread::sleep(SETTLE);
        let unused = room();
        let connected = once_known(|| {
            // Any call that has the socket look at what has happened.
            let _ = router.events();
            room()
        });
        let body = vec![0u8; BODY];
        let filled = (0..SENDS).any(|_| router.send_now(&[b"X", &body]).is_err());
        assert!(filled, "libzmq's ROUTER never filled up");
        [before, unused, connected, room()]
    }

    fn ours() -> Rooms {
        let context = Context::new().unwrap();
        let options = SocketOptions::new().send_hwm(Hwm::from(1));
        let mut router = context.socket_with::<Router>(options).unwrap();
        let addr = router
            .bind("tcp://127.0.0.1:*")
            .unwrap()
            .tcp_addr()
            .unwrap();
        let x = RoutingId::new("X").unwrap();
        let before = router.peer_has_room(&x);
        let _idle = Peer::connect(addr, SocketType::Dealer, b"X").unwrap();
        thread::sleep(SETTLE);
        let unused = router.peer_has_room(&x);
        let connected = once_known(|| {
            let _ = router.try_recv();
            router.peer_has_room(&x)
        });
        let body = Frame::from(vec![0u8; BODY]);
        let filled = (0..SENDS).any(|_| {
            matches!(
                router.try_send(&x, Message::new(body.clone())),
                Err(SendError::Full(_))
            )
        });
        assert!(filled, "our ROUTER never filled up");
        [before, unused, connected, router.peer_has_room(&x)]
    }

    #[test]
    fn a_router_tells_whether_a_peer_has_room_as_libzmq_tells_it() {
        let expected = [None, None, Some(true), Some(false)];
        assert_eq!(theirs(), expected, "libzmq");
        assert_eq!(ours(), expected, "zmq-rs");
    }
}
