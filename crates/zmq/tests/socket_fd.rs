//! A socket's file descriptor and events, as libzmq's `ZMQ_FD` and
//! `ZMQ_EVENTS`: edge-triggered, and readable when the events may have
//! changed.

use std::future::Future;
use std::os::fd::{AsFd, AsRawFd};
use std::time::Duration;

use zmq::{
    Context, Dealer, Events, Hwm, Message, PollItem, Pub, Pull, Push, Rep, Req, RequestError,
    Router, Socket, SocketFd, SocketOptions, Sub, Terminated,
};

const FIVE: Duration = Duration::from_secs(5);
const BRIEFLY: Duration = Duration::from_millis(100);

const NOTHING: Events = Events {
    readable: false,
    writable: false,
};
const READABLE: Events = Events {
    readable: true,
    writable: false,
};
const WRITABLE: Events = Events {
    readable: false,
    writable: true,
};

/// A PULL bound at `name` and a PUSH connected to it.
fn pipeline(context: &Context, name: &str) -> (zmq::Socket<Push>, zmq::Socket<Pull>) {
    let mut pull = context.socket::<Pull>().unwrap();
    pull.bind(format!("inproc://socket-fd-{name}")).unwrap();
    let mut push = context.socket::<Push>().unwrap();
    push.connect(format!("inproc://socket-fd-{name}")).unwrap();
    (push, pull)
}

/// Whether `fd` turns readable within `timeout`, as an event loop would
/// find it.
fn readable_within(fd: &SocketFd, timeout: Duration) -> bool {
    let item = PollItem::fd_readable(fd.as_fd()).unwrap();
    zmq::poll_timeout([item], timeout).unwrap().is_some()
}

fn signalled(fd: &SocketFd) -> bool {
    readable_within(fd, FIVE)
}

fn quiet(fd: &SocketFd) -> bool {
    !readable_within(fd, BRIEFLY)
}

#[test]
fn a_new_descriptor_is_readable_until_the_socket_is_looked_at() {
    let context = Context::new().unwrap();
    let (_push, mut pull) = pipeline(&context, "new");
    let fd = pull.fd().unwrap();
    assert!(signalled(&fd));
    assert_eq!(pull.events().unwrap(), NOTHING);
    assert!(quiet(&fd));
}

#[test]
fn every_call_returns_the_same_descriptor() {
    let context = Context::new().unwrap();
    let (_push, mut pull) = pipeline(&context, "same");
    let fd = pull.fd().unwrap();
    assert_eq!(pull.fd().unwrap().as_raw_fd(), fd.as_raw_fd());
}

#[test]
fn a_message_makes_the_descriptor_readable() {
    let context = Context::new().unwrap();
    let (mut push, mut pull) = pipeline(&context, "message");
    let fd = pull.fd().unwrap();
    assert_eq!(pull.events().unwrap(), NOTHING);
    assert!(quiet(&fd));

    push.send("job").unwrap();
    assert!(signalled(&fd));
    assert_eq!(pull.events().unwrap(), READABLE);
    assert_eq!(pull.try_recv().unwrap(), Some(Message::from("job")));
}

#[test]
fn the_descriptor_is_quiet_until_the_socket_is_found_empty() {
    let context = Context::new().unwrap();
    let (mut push, mut pull) = pipeline(&context, "edge");
    let fd = pull.fd().unwrap();
    assert_eq!(pull.events().unwrap(), NOTHING);

    push.send("first").unwrap();
    assert!(signalled(&fd));
    assert_eq!(pull.events().unwrap(), READABLE);
    // Readable was reported, so more messages are not news.
    push.send("second").unwrap();
    assert!(quiet(&fd));

    assert_eq!(pull.try_recv().unwrap(), Some(Message::from("first")));
    assert_eq!(pull.try_recv().unwrap(), Some(Message::from("second")));
    assert_eq!(pull.try_recv().unwrap(), None);
    assert!(quiet(&fd));
    push.send("third").unwrap();
    assert!(signalled(&fd));
}

#[test]
fn receiving_until_there_is_no_more_needs_no_look_at_the_events() {
    let context = Context::new().unwrap();
    let (mut push, mut pull) = pipeline(&context, "drain");
    let fd = pull.fd().unwrap();
    for round in 0..3 {
        assert!(signalled(&fd), "round {round}");
        while pull.try_recv().unwrap().is_some() {}
        assert!(quiet(&fd), "round {round}");
        push.send("job").unwrap();
        push.send("job").unwrap();
    }
}

#[test]
fn a_blocking_receive_leaves_the_descriptor_to_the_next_look() {
    let context = Context::new().unwrap();
    let (mut push, mut pull) = pipeline(&context, "blocking");
    let fd = pull.fd().unwrap();
    assert_eq!(pull.events().unwrap(), NOTHING);
    push.send("job").unwrap();
    assert_eq!(pull.recv().unwrap(), Message::from("job"));

    assert_eq!(pull.events().unwrap(), NOTHING);
    assert!(quiet(&fd));
    push.send("job").unwrap();
    assert!(signalled(&fd));
}

#[test]
fn room_to_send_makes_the_descriptor_readable() {
    let one = Hwm::from(1);
    let context = Context::new().unwrap();
    let mut push = context
        .socket_with::<Push>(SocketOptions::new().send_hwm(one))
        .unwrap();
    let fd = push.fd().unwrap();
    assert_eq!(push.events().unwrap(), NOTHING, "no peer");
    assert!(quiet(&fd));

    let mut pull = context
        .socket_with::<Pull>(SocketOptions::new().recv_hwm(one))
        .unwrap();
    pull.bind("inproc://socket-fd-room").unwrap();
    push.connect("inproc://socket-fd-room").unwrap();
    assert_eq!(push.events().unwrap(), WRITABLE);

    while push.try_send("fill").is_ok() {}
    assert!(quiet(&fd), "full");
    pull.recv().unwrap();
    assert!(signalled(&fd));
    assert_eq!(push.events().unwrap(), WRITABLE);
    assert!(push.try_send("fits").is_ok());
}

#[test]
fn a_socket_that_sends_and_receives_reports_both() {
    let context = Context::new().unwrap();
    let mut a = context.socket::<Dealer>().unwrap();
    a.bind("inproc://socket-fd-both").unwrap();
    let fd = a.fd().unwrap();
    assert_eq!(a.events().unwrap(), NOTHING, "no peer");
    assert!(quiet(&fd));

    let mut b = context.socket::<Dealer>().unwrap();
    b.connect("inproc://socket-fd-both").unwrap();
    assert!(signalled(&fd));
    assert_eq!(a.events().unwrap(), WRITABLE);
    assert!(quiet(&fd));

    b.send("hello").unwrap();
    assert!(signalled(&fd));
    assert_eq!(
        a.events().unwrap(),
        Events {
            readable: true,
            writable: true
        }
    );
}

#[test]
fn a_type_says_what_it_never_or_always_is() {
    let context = Context::new().unwrap();
    let (mut push, mut pull) = pipeline(&context, "types");
    push.send("job").unwrap();
    assert_eq!(pull.events().unwrap(), READABLE, "a PULL never sends");
    assert_eq!(push.events().unwrap(), WRITABLE, "a PUSH never receives");
    let mut router = context.socket::<Router>().unwrap();
    assert_eq!(
        router.events().unwrap(),
        WRITABLE,
        "a ROUTER's sends never wait"
    );
}

#[test]
fn events_need_no_descriptor() {
    let context = Context::new().unwrap();
    let (mut push, mut pull) = pipeline(&context, "no-fd");
    assert_eq!(pull.events().unwrap(), NOTHING);
    push.send("job").unwrap();
    assert_eq!(pull.events().unwrap(), READABLE);
    assert_eq!(pull.try_recv().unwrap(), Some(Message::from("job")));
    assert_eq!(pull.events().unwrap(), NOTHING);
}

#[test]
fn a_shutdown_makes_the_descriptor_readable_and_the_events_fail() {
    let context = Context::new().unwrap();
    let (_push, mut pull) = pipeline(&context, "shutdown");
    let fd = pull.fd().unwrap();
    assert_eq!(pull.events().unwrap(), NOTHING);
    assert!(quiet(&fd));

    context.shutdown(FIVE).unwrap();
    assert!(signalled(&fd));
    assert_eq!(pull.events(), Err(Terminated));
}

#[test]
fn a_shutdown_makes_readable_a_descriptor_quieted_by_a_receive() {
    let context = Context::new().unwrap();
    let (_push, mut pull) = pipeline(&context, "shutdown-recv");
    let fd = pull.fd().unwrap();
    assert_eq!(pull.try_recv().unwrap(), None);
    assert!(quiet(&fd));

    context.shutdown(FIVE).unwrap();
    assert!(signalled(&fd));
    assert_eq!(pull.try_recv(), Err(Terminated));
}

#[cfg(feature = "draft")]
#[test]
fn draft_sockets_report_events_too() {
    use zmq::{Client, Server};

    let context = Context::new().unwrap();
    let mut server = context.socket::<Server>().unwrap();
    server.bind("inproc://socket-fd-draft").unwrap();
    let fd = server.fd().unwrap();
    assert_eq!(
        server.events().unwrap(),
        WRITABLE,
        "a SERVER's sends never wait"
    );
    assert!(quiet(&fd));

    let mut client = context.socket::<Client>().unwrap();
    client.connect("inproc://socket-fd-draft").unwrap();
    assert_eq!(client.events().unwrap(), WRITABLE);
    client.send("hello").unwrap();
    assert!(signalled(&fd));
    assert!(server.events().unwrap().readable);
}

const BOTH: Events = Events {
    readable: true,
    writable: true,
};

/// A REQ connected to a REP bound at `name`.
fn lockstep(context: &Context, name: &str) -> (Socket<Req>, Socket<Rep>) {
    let mut rep = context.socket::<Rep>().unwrap();
    rep.bind(format!("inproc://socket-fd-{name}")).unwrap();
    let mut req = context.socket::<Req>().unwrap();
    req.connect(format!("inproc://socket-fd-{name}")).unwrap();
    (req, rep)
}

fn answer(rep: &mut Socket<Rep>) {
    let request = rep.recv_timeout(FIVE).unwrap().expect("a request");
    request.reply("answer").unwrap();
}

#[test]
fn a_req_reports_room_for_a_request_and_then_its_reply() {
    let context = Context::new().unwrap();
    let mut req = context.socket::<Req>().unwrap();
    let fd = req.fd().unwrap();
    assert_eq!(req.events().unwrap(), NOTHING, "no peer");
    assert!(quiet(&fd));

    let mut rep = context.socket::<Rep>().unwrap();
    rep.bind("inproc://socket-fd-req").unwrap();
    req.connect("inproc://socket-fd-req").unwrap();
    assert_eq!(req.events().unwrap(), WRITABLE);

    req.try_send("ask").unwrap();
    // Always relaxed, it may ask again while it awaits the reply.
    assert_eq!(req.events().unwrap(), WRITABLE);
    assert!(quiet(&fd));

    answer(&mut rep);
    assert!(signalled(&fd));
    assert_eq!(req.events().unwrap(), BOTH);
    assert_eq!(req.try_recv(), Ok(Some(Message::from("answer"))));
    assert_eq!(req.events().unwrap(), WRITABLE);
    assert!(quiet(&fd));
}

/// Before the request there is no reply to wait for, so nothing the socket
/// was seen to be then can have the reply make the descriptor readable:
/// the send has to. libzmq's descriptor turns readable here too.
#[test]
fn a_reply_makes_the_descriptor_readable_though_nothing_looked_since_the_send() {
    type Send = fn(&mut Socket<Req>);
    let sends: [(&str, Send); 4] = [
        ("try_send", |req| req.try_send("ask").unwrap()),
        ("send", |req| req.send("ask").unwrap()),
        ("send_timeout", |req| req.send_timeout("ask", FIVE).unwrap()),
        ("send_async", |req| {
            let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
            let sent = std::pin::pin!(req.send_async("ask")).poll(&mut cx);
            assert_eq!(sent, std::task::Poll::Ready(Ok(())));
        }),
    ];
    for (name, send) in sends {
        let context = Context::new().unwrap();
        let (mut req, mut rep) = lockstep(&context, name);
        let fd = req.fd().unwrap();
        assert_eq!(req.events().unwrap(), WRITABLE, "{name}");
        assert_eq!(req.try_recv(), Ok(None), "{name}");
        assert!(quiet(&fd), "{name}");

        send(&mut req);
        assert!(quiet(&fd), "{name}: not answered");
        answer(&mut rep);
        assert!(signalled(&fd), "{name}");
        assert_eq!(req.try_recv(), Ok(Some(Message::from("answer"))), "{name}");
    }
}

#[test]
fn a_req_s_descriptor_is_quiet_once_its_reply_is_found_missing() {
    let context = Context::new().unwrap();
    let (mut req, mut rep) = lockstep(&context, "req-edge");
    let fd = req.fd().unwrap();
    for round in 0..3 {
        req.try_send("ask").unwrap();
        answer(&mut rep);
        assert!(signalled(&fd), "round {round}");
        assert_eq!(req.try_recv(), Ok(Some(Message::from("answer"))));
        assert_eq!(req.try_recv(), Ok(None));
        assert!(quiet(&fd), "round {round}");
    }
}

#[test]
fn a_peer_that_leaves_before_replying_makes_the_descriptor_readable() {
    let context = Context::new().unwrap();
    let (mut req, rep) = lockstep(&context, "req-gone");
    let fd = req.fd().unwrap();
    req.try_send("ask").unwrap();
    assert_eq!(req.try_recv(), Ok(None));
    assert!(quiet(&fd));

    drop(rep);
    assert!(signalled(&fd));
    assert_eq!(req.try_recv(), Err(RequestError::PeerGone));
}

/// libzmq's PUB is always writable and never readable. Its descriptor
/// also turns readable for a subscriber's arrival, which changes neither.
#[test]
fn a_pub_is_always_writable_and_never_readable() {
    let context = Context::new().unwrap();
    let mut publisher = context.socket::<Pub>().unwrap();
    let fd = publisher.fd().unwrap();
    assert!(signalled(&fd), "new");
    assert_eq!(publisher.events().unwrap(), WRITABLE, "no subscriber");
    assert!(quiet(&fd));

    publisher.bind("inproc://socket-fd-pub").unwrap();
    let mut subscriber = context.socket::<Sub>().unwrap();
    subscriber.subscribe("");
    subscriber.connect("inproc://socket-fd-pub").unwrap();
    assert_eq!(publisher.send("news").unwrap(), 1);
    assert_eq!(publisher.events().unwrap(), WRITABLE, "a subscriber");
    assert!(quiet(&fd));

    context.shutdown(FIVE).unwrap();
    assert!(signalled(&fd));
    assert_eq!(publisher.events(), Err(Terminated));
}

#[cfg(feature = "draft")]
#[test]
fn a_radio_is_always_writable_and_never_readable() {
    use zmq::Radio;

    let context = Context::new().unwrap();
    let mut radio = context.socket::<Radio>().unwrap();
    let fd = radio.fd().unwrap();
    assert!(signalled(&fd), "new");
    assert_eq!(radio.events().unwrap(), WRITABLE);
    assert!(quiet(&fd));

    context.shutdown(FIVE).unwrap();
    assert!(signalled(&fd));
    assert_eq!(radio.events(), Err(Terminated));
}
