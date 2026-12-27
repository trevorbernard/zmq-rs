//! `zmq_poller_fd`, compared with a socket's descriptor of ours. libzmq
//! has one only for a poller that holds a thread-safe socket, such as a
//! CLIENT, which has no `ZMQ_FD`; every socket of ours has
//! `Socket::fd`. What libzmq's tells of a CLIENT, ours tells step for
//! step, `Socket::events` standing for `zmq_poller_wait`.
#![cfg(feature = "draft")]

use std::os::fd::{AsFd, BorrowedFd};
use std::time::Duration;

use zmq::{Client, Context, Dealer, Frame, PollItem, Server};
use zmq_interop::libzmq::{self, Kind, Poller, Socket};
use zmq_test_ports::free_endpoint;

const FIVE: Duration = Duration::from_secs(5);
const BRIEFLY: Duration = Duration::from_millis(200);

fn readable_within(fd: BorrowedFd<'_>, timeout: Duration) -> bool {
    let item = PollItem::fd_readable(fd).unwrap();
    zmq::poll_timeout([item], timeout).unwrap().is_some()
}

fn signalled(fd: BorrowedFd<'_>) -> bool {
    readable_within(fd, FIVE)
}

fn quiet(fd: BorrowedFd<'_>) -> bool {
    !readable_within(fd, BRIEFLY)
}

#[test]
fn libzmq_has_a_descriptor_only_for_a_poller_with_a_thread_safe_socket_and_we_for_any_socket() {
    if !libzmq::has_drafts() {
        return;
    }
    let refused = |poller: &Poller<'_>| {
        let err = poller.fd().expect_err("no descriptor");
        assert_eq!(libzmq::errno(&err), Some(libzmq::EINVAL));
    };
    refused(&Poller::new());
    let dealer = Socket::new(Kind::Dealer);
    let mut poller = Poller::new();
    poller.add(&dealer, libzmq::POLLIN);
    refused(&poller);
    let client = Socket::new(Kind::Client);
    let mut poller = Poller::new();
    poller.add(&client, libzmq::POLLIN);
    poller.fd().expect("a descriptor");

    let context = Context::new().unwrap();
    context.socket::<Dealer>().unwrap().fd().unwrap();
    context.socket::<Client>().unwrap().fd().unwrap();
}

#[test]
fn libzmq_makes_its_poller_s_descriptor_readable_when_the_events_change() {
    if !libzmq::has_drafts() {
        return;
    }
    let endpoint = free_endpoint();
    let server = Socket::new(Kind::Server);
    server.set_receive_timeout(FIVE);
    server.bind(&endpoint);
    let client = Socket::new(Kind::Client);
    client.set_receive_timeout(Duration::ZERO);
    client.connect_str(&endpoint);
    let mut poller = Poller::new();
    poller.add(&client, libzmq::POLLIN);
    let fd = poller.fd().unwrap();
    let readable = || poller.wait(Duration::ZERO) == Some(libzmq::POLLIN);

    client.send(&[b"ping"]).unwrap();
    let (id, _ping) = server.recv_routed().unwrap();
    // Looked at until the connection is made and nothing is left to say.
    // The first look is not for the descriptor to ask for: what reached
    // the socket before a wait found nothing may not have signalled it.
    assert!(!readable());
    while !quiet(fd) {
        assert!(!readable());
    }

    server.send_routed(id, b"first").unwrap();
    assert!(signalled(fd));
    assert!(readable());
    // Readable was reported, so another message is not news.
    server.send_routed(id, b"second").unwrap();
    assert!(quiet(fd));

    assert_eq!(client.recv().unwrap(), [b"first"]);
    assert_eq!(client.recv().unwrap(), [b"second"]);
    assert!(client.recv().is_err(), "nothing more");
    assert!(!readable());
    assert!(quiet(fd));

    server.send_routed(id, b"third").unwrap();
    assert!(signalled(fd));
    assert!(readable());
}

#[test]
fn we_make_a_client_s_descriptor_readable_when_the_events_change() {
    let context = Context::new().unwrap();
    let mut server = context.socket::<Server>().unwrap();
    let endpoint = server.bind(free_endpoint()).unwrap().to_string();
    let mut client = context.socket::<Client>().unwrap();
    client.connect(&endpoint).unwrap();
    let handle = client.fd().unwrap();
    let fd = handle.as_fd();

    client.send("ping").unwrap();
    let (id, _ping) = server.recv_timeout(FIVE).unwrap().expect("the ping");
    // Looked at until the connection is made and nothing is left to say.
    while !quiet(fd) {
        assert!(!client.events().unwrap().readable);
    }

    server.send(id, "first").unwrap();
    assert!(signalled(fd));
    assert!(client.events().unwrap().readable);
    // Readable was reported, so another message is not news.
    server.send(id, "second").unwrap();
    assert!(quiet(fd));

    assert_eq!(client.try_recv().unwrap(), Some(Frame::from("first")));
    assert_eq!(client.try_recv().unwrap(), Some(Frame::from("second")));
    assert_eq!(client.try_recv().unwrap(), None, "nothing more");
    assert!(!client.events().unwrap().readable);
    assert!(quiet(fd));

    server.send(id, "third").unwrap();
    assert!(signalled(fd));
    assert!(client.events().unwrap().readable);
}
