//! Options libzmq takes on more socket types than its documentation
//! names, and where a socket last went, compared with libzmq's:
//! `ZMQ_PROBE_ROUTER` on a REQ, `ZMQ_XPUB_WELCOME_MSG` on a PUB,
//! `ZMQ_XPUB_NODROP` on a RADIO, and `ZMQ_LAST_ENDPOINT` after a connect.

use std::net::TcpListener;
use std::time::Duration;

use zmq::{Context, Dealer, Linger, Message, Pub, Rep, Req, SocketOptions};
use zmq_interop::libzmq::{Kind, Socket};
use zmq_interop::{Peer, Security};
use zmq_test_ports::free_port;
use zmtp::{Identity, SocketType};

/// Long enough for what is not to come.
const QUIET: Duration = Duration::from_millis(300);
const FIVE: Duration = Duration::from_secs(5);

fn no_linger() -> SocketOptions {
    SocketOptions::new().linger(Linger::For(Duration::ZERO))
}

/// The first message a peer of `socket_type` is sent within [`QUIET`].
fn first(mut peer: Peer) -> Option<Vec<Vec<u8>>> {
    peer.set_read_timeout(QUIET);
    let message = peer.recv_message().ok()?;
    Some(message.iter().map(|frame| frame.to_vec()).collect())
}

fn router(listener: &TcpListener) -> Peer {
    Peer::accept(
        listener,
        SocketType::Router,
        Identity::default(),
        Security::Null,
    )
    .unwrap()
}

fn their_req_sends_first(probe: bool) -> Option<Vec<Vec<u8>>> {
    let listener = TcpListener::bind(free_port()).unwrap();
    let req = Socket::new(Kind::Req);
    if probe {
        req.set_probe_router();
    }
    req.connect(listener.local_addr().unwrap());
    first(router(&listener))
}

fn our_req_sends_first(probe: bool) -> Option<Vec<Vec<u8>>> {
    let listener = TcpListener::bind(free_port()).unwrap();
    let context = Context::new().unwrap();
    let mut req = context.socket_with::<Req>(no_linger()).unwrap();
    req.set_probe(probe);
    req.connect(format!("tcp://{}", listener.local_addr().unwrap()))
        .unwrap();
    first(router(&listener))
}

#[test]
fn a_req_that_probes_sends_its_router_an_empty_message_first_in_both() {
    for probe in [false, true] {
        let expected = probe.then(|| vec![Vec::new()]);
        assert_eq!(their_req_sends_first(probe), expected, "libzmq");
        assert_eq!(our_req_sends_first(probe), expected, "zmq-rs");
    }
}

/// The reply `req` is given within [`FIVE`].
fn reply(req: &mut zmq::Socket<Req>) -> Option<Message> {
    let started = std::time::Instant::now();
    while started.elapsed() < FIVE {
        if let Some(reply) = req.try_recv().unwrap() {
            return Some(reply);
        }
        std::thread::sleep(Duration::from_millis(1));
    }
    None
}

#[test]
fn their_rep_takes_our_probe_for_no_request() {
    let rep = Socket::new(Kind::Rep);
    rep.set_receive_timeout(FIVE);
    let addr = rep.bind_loopback();
    let context = Context::new().unwrap();
    let mut req = context.socket_with::<Req>(no_linger()).unwrap();
    req.set_probe(true);
    req.connect(format!("tcp://{addr}")).unwrap();
    req.send("ping").unwrap();
    assert_eq!(rep.recv().unwrap(), [b"ping".to_vec()]);
    rep.send(&[b"pong"]).unwrap();
    assert_eq!(reply(&mut req), Some(Message::from("pong")));
}

#[test]
fn our_rep_takes_their_probe_for_no_request() {
    let context = Context::new().unwrap();
    let mut rep = context.socket_with::<Rep>(no_linger()).unwrap();
    let bound = rep.bind("tcp://127.0.0.1:*").unwrap();
    let req = Socket::new(Kind::Req);
    req.set_probe_router();
    req.set_receive_timeout(FIVE);
    req.connect(bound);
    req.send(&[b"ping"]).unwrap();
    let request = rep.recv().unwrap();
    assert_eq!(request.body(), &Message::from("ping"));
    request.reply("pong").unwrap();
    assert_eq!(req.recv().unwrap(), [b"pong".to_vec()]);
}

/// How many calls a publisher is given to take its subscriber in.
const TAKES: usize = 10;

fn subscriber(addr: std::net::SocketAddr) -> Peer {
    Peer::connect(addr, SocketType::Sub, b"").unwrap()
}

fn their_pub_sends_first(welcome: bool) -> Option<Vec<Vec<u8>>> {
    let publisher = Socket::new(Kind::Pub);
    if welcome {
        publisher.set_xpub_welcome(b"welcome");
    }
    let peer = subscriber(publisher.bind_loopback());
    // A socket takes a connection it accepted when it is next called. No
    // one has subscribed to what it sends here.
    for _ in 0..TAKES {
        publisher.send(&[b"unasked"]).unwrap();
        std::thread::sleep(Duration::from_millis(10));
    }
    first(peer)
}

fn our_pub_sends_first(welcome: bool) -> Option<Vec<Vec<u8>>> {
    let context = Context::new().unwrap();
    let mut publisher = context.socket_with::<Pub>(no_linger()).unwrap();
    publisher.set_welcome(welcome.then(|| Message::from("welcome")));
    let bound = publisher.bind("tcp://127.0.0.1:*").unwrap();
    let peer = subscriber(bound.tcp_addr().unwrap());
    for _ in 0..TAKES {
        publisher.send("unasked").unwrap();
        std::thread::sleep(Duration::from_millis(10));
    }
    first(peer)
}

#[test]
fn a_pub_with_a_welcome_sends_it_to_each_subscriber_first_in_both() {
    for welcome in [false, true] {
        let expected = welcome.then(|| vec![b"welcome".to_vec()]);
        assert_eq!(their_pub_sends_first(welcome), expected, "libzmq");
        assert_eq!(our_pub_sends_first(welcome), expected, "zmq-rs");
    }
}

/// Where a DEALER last went after each of `steps`: a bind to an address,
/// or a connect to an endpoint as written.
enum Step {
    Bind,
    Connect(String),
}

fn theirs_after(steps: &[Step]) -> Vec<String> {
    let dealer = Socket::new(Kind::Dealer);
    steps
        .iter()
        .map(|step| {
            match step {
                Step::Bind => drop(dealer.bind_loopback()),
                Step::Connect(endpoint) => dealer.connect_str(endpoint),
            }
            dealer.last_endpoint()
        })
        .collect()
}

fn ours_after(steps: &[Step]) -> Vec<String> {
    let context = Context::new().unwrap();
    let mut dealer = context.socket_with::<Dealer>(no_linger()).unwrap();
    assert_eq!(dealer.last_endpoint(), None);
    steps
        .iter()
        .map(|step| {
            match step {
                Step::Bind => drop(dealer.bind("tcp://127.0.0.1:*").unwrap()),
                Step::Connect(endpoint) => dealer.connect(endpoint.as_str()).unwrap(),
            }
            dealer.last_endpoint().expect("one").to_owned()
        })
        .collect()
}

#[test]
fn a_socket_s_last_endpoint_is_what_it_last_connected_to_as_written_in_both() {
    let port = free_port().port();
    let written = [
        format!("tcp://127.0.0.1:{port}"),
        format!("tcp://localhost:{port}"),
        format!("tcp://127.0.0.1:0;127.0.0.1:{port}"),
        "inproc://nowhere".to_owned(),
        #[cfg(unix)]
        format!("ipc:///tmp/zmq-rs-last-endpoint-{port}"),
        #[cfg(target_os = "linux")]
        format!("ipc://@zmq-rs-last-endpoint-{port}"),
    ];
    let steps: Vec<Step> = written.iter().cloned().map(Step::Connect).collect();
    assert_eq!(theirs_after(&steps), written, "libzmq");
    assert_eq!(ours_after(&steps), written, "zmq-rs");
}

#[test]
fn a_connect_that_does_nothing_leaves_the_last_endpoint_in_both() {
    let again = format!("tcp://127.0.0.1:{}", free_port().port());
    let steps = [
        Step::Connect(again.clone()),
        Step::Bind,
        // A DEALER connects to an endpoint once.
        Step::Connect(again.clone()),
    ];
    for (who, last) in [
        ("libzmq", theirs_after(&steps)),
        ("zmq-rs", ours_after(&steps)),
    ] {
        assert_eq!(last[0], again, "{who}");
        assert!(last[1].starts_with("tcp://127.0.0.1:"), "{who}: {last:?}");
        assert_eq!(last[2], last[1], "{who}");
    }
}

#[cfg(feature = "draft")]
mod radio {
    use zmq::{Group, Radio};
    use zmq_interop::libzmq::option;
    use zmtp::Command;

    use super::*;

    /// Enough to fill what the system holds for a connection whose peer
    /// reads nothing.
    const BODY: usize = 256 * 1024;
    const SENDS: usize = 256;

    /// A dish that has joined `group` and reads nothing.
    fn idle_dish(addr: std::net::SocketAddr) -> Peer {
        let mut dish = Peer::connect(addr, SocketType::Dish, b"").unwrap();
        dish.send_command(&Command::Join(Group::new("news").unwrap()))
            .unwrap();
        dish
    }

    /// Whether a send is refused before [`SENDS`] of them are made.
    fn theirs_is_refused(nodrop: bool) -> bool {
        let radio = Socket::new(Kind::Radio);
        radio.set_hwm(1, 1);
        radio.set(option::SNDTIMEO, 100);
        radio.set(option::XPUB_NODROP, i32::from(nodrop));
        let _dish = idle_dish(radio.bind_loopback());
        std::thread::sleep(QUIET);
        let body = vec![0u8; BODY];
        (0..SENDS).any(|_| radio.send_to_group("news", &body).is_err())
    }

    fn ours_is_refused(nodrop: bool) -> bool {
        let context = Context::new().unwrap();
        let options = no_linger().send_hwm(zmq::Hwm::from(1));
        let mut radio = context.socket_with::<Radio>(options).unwrap();
        let bound = radio.bind("tcp://127.0.0.1:*").unwrap();
        let _dish = idle_dish(bound.tcp_addr().unwrap());
        std::thread::sleep(QUIET);
        let group = Group::new("news").unwrap();
        let body = zmq::Frame::from(vec![0u8; BODY]);
        (0..SENDS).any(|_| {
            if nodrop {
                radio
                    .send_all_timeout(&group, body.clone(), Duration::from_millis(100))
                    .is_err()
            } else {
                radio.send(&group, body.clone()).is_err()
            }
        })
    }

    #[test]
    fn a_radio_told_not_to_drop_refuses_a_send_a_dish_has_no_room_for_in_both() {
        for nodrop in [false, true] {
            assert_eq!(theirs_is_refused(nodrop), nodrop, "libzmq");
            assert_eq!(ours_is_refused(nodrop), nodrop, "zmq-rs");
        }
    }
}
