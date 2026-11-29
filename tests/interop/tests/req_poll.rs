//! A REQ whose request is sent and whose reply is taken in two calls,
//! compared with libzmq's REQ under `ZMQ_REQ_RELAXED`, which ours always
//! is: what `ZMQ_EVENTS` says of libzmq's a poll says of ours, step for
//! step. Each case runs with a REQ and a ROUTER of libzmq's and with a
//! pair of ours, and expects the same of both.

use std::os::fd::{AsFd, BorrowedFd};
use std::thread;
use std::time::{Duration, Instant};

use zmq::{Context, Hwm, Message, PollItem, Req, Router, RoutingId, SocketOptions};
use zmq_interop::libzmq::{self, Kind, Socket, option};

const FIVE: Duration = Duration::from_secs(5);
const BRIEFLY: Duration = Duration::from_millis(200);

/// libzmq's `ZMQ_POLLIN` and `ZMQ_POLLOUT`.
const POLLIN: i32 = 1;
const POLLOUT: i32 = 2;

/// What a REQ is ready for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Events {
    readable: bool,
    writable: bool,
}

const NEITHER: Events = Events {
    readable: false,
    writable: false,
};
const WRITABLE: Events = Events {
    readable: false,
    writable: true,
};
const BOTH: Events = Events {
    readable: true,
    writable: true,
};

/// A REQ with a ROUTER to serve it, over `inproc`.
trait Pair {
    /// Both sockets, the ROUTER bound, the REQ not yet connected. With
    /// `tiny`, each queues one message.
    fn new(name: &str, tiny: bool) -> Self;
    fn connect(&mut self);
    fn events(&mut self) -> Events;
    /// The REQ's events as it says them itself: `ZMQ_EVENTS`.
    fn looked_at(&mut self) -> Events;
    /// Whether the REQ's file descriptor turns readable within `timeout`.
    fn fd_readable_within(&mut self, timeout: Duration) -> bool;
    /// Sends a request if there is room for it, and says whether it did.
    fn send(&mut self, body: &str) -> bool;
    /// The reply, if the REQ has one to give.
    fn reply(&mut self) -> Option<Vec<u8>>;
    /// The next request to reach the ROUTER, without its envelope.
    fn asked(&mut self) -> Vec<u8>;
    /// Sends the REQ a reply, or what would be one had it asked.
    fn answer(&mut self, body: &str);
}

struct Theirs {
    endpoint: String,
    req: Socket,
    router: Socket,
    peer: Vec<u8>,
    _context: libzmq::Context,
}

impl Pair for Theirs {
    fn new(name: &str, tiny: bool) -> Self {
        let context = libzmq::Context::new();
        let endpoint = format!("inproc://{name}");
        let router = Socket::in_context(&context, Kind::Router);
        let req = Socket::in_context(&context, Kind::Req);
        req.set(option::REQ_RELAXED, 1);
        req.set_receive_timeout(Duration::ZERO);
        if tiny {
            router.set_hwm(1, 1);
            req.set_hwm(1, 1);
        }
        router.bind(&endpoint);
        Self {
            endpoint,
            req,
            router,
            peer: Vec::new(),
            _context: context,
        }
    }

    fn connect(&mut self) {
        self.req.connect_str(&self.endpoint);
    }

    fn events(&mut self) -> Events {
        let events = self.req.events();
        Events {
            readable: events & POLLIN != 0,
            writable: events & POLLOUT != 0,
        }
    }

    fn looked_at(&mut self) -> Events {
        self.events()
    }

    fn fd_readable_within(&mut self, timeout: Duration) -> bool {
        readable_within(self.req.fd(), timeout)
    }

    fn send(&mut self, body: &str) -> bool {
        self.req.send_now(&[body.as_bytes()]).is_ok()
    }

    /// With nothing asked, libzmq's receive fails with `EFSM`, which has
    /// no run-time form in ours: there is no reply either way.
    fn reply(&mut self) -> Option<Vec<u8>> {
        let mut reply = self.req.recv().ok()?;
        assert_eq!(reply.len(), 1, "{reply:?}");
        reply.pop()
    }

    fn asked(&mut self) -> Vec<u8> {
        let mut request = self.router.recv().unwrap();
        assert_eq!(request.len(), 3, "{request:?}");
        self.peer = request.remove(0);
        request.remove(1)
    }

    fn answer(&mut self, body: &str) {
        self.router
            .send(&[&self.peer, b"", body.as_bytes()])
            .unwrap();
    }
}

struct Ours {
    endpoint: String,
    req: zmq::Socket<Req>,
    router: zmq::Socket<Router>,
    peer: Option<RoutingId>,
    _context: Context,
}

impl Pair for Ours {
    fn new(name: &str, tiny: bool) -> Self {
        let context = Context::new().unwrap();
        let endpoint = format!("inproc://{name}");
        let options = || {
            let options = SocketOptions::new();
            if tiny {
                let one = Hwm::from(1);
                options.send_hwm(one).recv_hwm(one)
            } else {
                options
            }
        };
        let mut router = context.socket_with::<Router>(options()).unwrap();
        router.bind(&endpoint).unwrap();
        let req = context.socket_with::<Req>(options()).unwrap();
        Self {
            endpoint,
            req,
            router,
            peer: None,
            _context: context,
        }
    }

    fn connect(&mut self) {
        self.req.connect(&self.endpoint).unwrap();
    }

    fn events(&mut self) -> Events {
        let (readable, writable) = self.req.readable_and_writable();
        let [readable, writable] = zmq::poll_timeout([readable, writable], Duration::ZERO)
            .unwrap()
            .unwrap_or_default();
        Events { readable, writable }
    }

    fn looked_at(&mut self) -> Events {
        let events = self.req.events().unwrap();
        Events {
            readable: events.readable,
            writable: events.writable,
        }
    }

    fn fd_readable_within(&mut self, timeout: Duration) -> bool {
        let fd = self.req.fd().unwrap();
        readable_within(fd.as_fd(), timeout)
    }

    fn send(&mut self, body: &str) -> bool {
        self.req.try_send(body.to_owned()).is_ok()
    }

    fn reply(&mut self) -> Option<Vec<u8>> {
        let reply = self.req.try_recv().unwrap()?;
        assert_eq!(reply.len().get(), 1, "{reply:?}");
        reply.iter().next().map(|frame| frame.to_vec())
    }

    fn asked(&mut self) -> Vec<u8> {
        let (peer, request) = self.router.recv_timeout(FIVE).unwrap().expect("a request");
        let frames: Vec<_> = request.iter().map(|frame| frame.to_vec()).collect();
        assert_eq!(frames.len(), 2, "{frames:?}");
        assert!(frames[0].is_empty(), "{frames:?}");
        self.peer = Some(peer);
        frames[1].clone()
    }

    fn answer(&mut self, body: &str) {
        let peer = self.peer.as_ref().expect("asked first");
        let reply = vec![zmtp::Frame::new(), zmtp::Frame::from(body.to_owned())];
        self.router
            .send(peer, Message::try_from(reply).unwrap())
            .unwrap();
    }
}

fn readable_within(fd: BorrowedFd<'_>, timeout: Duration) -> bool {
    let item = PollItem::fd_readable(fd).unwrap();
    zmq::poll_timeout([item], timeout).unwrap().is_some()
}

/// Waits until the REQ's events are `wanted`, failing after five seconds.
#[track_caller]
fn becomes(pair: &mut impl Pair, wanted: Events, who: &str) {
    let started = Instant::now();
    loop {
        let events = pair.events();
        if events == wanted {
            return;
        }
        assert!(started.elapsed() < FIVE, "{who}: {events:?}");
        thread::sleep(Duration::from_millis(1));
    }
}

/// Fails if the REQ's events are other than `wanted` now or soon after.
#[track_caller]
fn stays(pair: &mut impl Pair, wanted: Events, who: &str) {
    let started = Instant::now();
    while started.elapsed() < BRIEFLY {
        assert_eq!(pair.events(), wanted, "{who}");
        thread::sleep(Duration::from_millis(10));
    }
}

fn each(case: impl Fn(&mut Theirs, &str), ours: impl Fn(&mut Ours, &str), name: &str, tiny: bool) {
    case(&mut Theirs::new(name, tiny), "libzmq");
    ours(&mut Ours::new(name, tiny), "ours");
}

/// Runs `$case`, generic over the pair, with libzmq's and with ours.
macro_rules! with_both {
    ($case:ident, $tiny:expr) => {
        each(
            |pair, who| $case(pair, who),
            |pair, who| $case(pair, who),
            stringify!($case),
            $tiny,
        )
    };
}

#[test]
fn a_req_says_when_to_send_and_when_its_reply_is_in() {
    fn case(pair: &mut impl Pair, who: &str) {
        stays(pair, NEITHER, who);
        assert!(!pair.send("unsent"), "{who}: no peer");
        pair.connect();
        becomes(pair, WRITABLE, who);
        assert_eq!(pair.reply(), None, "{who}: nothing asked");

        assert!(pair.send("ask"), "{who}");
        // Relaxed, it may ask again while it awaits the reply.
        stays(pair, WRITABLE, who);
        assert_eq!(pair.reply(), None, "{who}: not answered");

        assert_eq!(pair.asked(), b"ask", "{who}");
        pair.answer("reply");
        becomes(pair, BOTH, who);
        assert_eq!(pair.reply().as_deref(), Some(&b"reply"[..]), "{who}");
        stays(pair, WRITABLE, who);
        assert_eq!(pair.reply(), None, "{who}: taken");
    }
    with_both!(case, false);
}

#[test]
fn a_req_asking_again_awaits_the_reply_to_its_last_request() {
    fn case(pair: &mut impl Pair, who: &str) {
        pair.connect();
        assert!(pair.send("one"), "{who}");
        assert_eq!(pair.asked(), b"one", "{who}");
        pair.answer("to one");
        becomes(pair, BOTH, who);

        // The reply to the first request is there, and is not the
        // second's.
        assert!(pair.send("two"), "{who}");
        stays(pair, WRITABLE, who);
        assert_eq!(pair.reply(), None, "{who}");
        assert_eq!(pair.asked(), b"two", "{who}");
        pair.answer("to two");
        becomes(pair, BOTH, who);
        assert_eq!(pair.reply().as_deref(), Some(&b"to two"[..]), "{who}");
    }
    with_both!(case, false);
}

#[test]
fn what_a_peer_sent_before_a_request_does_not_answer_it() {
    fn case(pair: &mut impl Pair, who: &str) {
        pair.connect();
        assert!(pair.send("first"), "{who}");
        assert_eq!(pair.asked(), b"first", "{who}");
        pair.answer("one");
        becomes(pair, BOTH, who);
        assert_eq!(pair.reply().as_deref(), Some(&b"one"[..]), "{who}");

        pair.answer("unasked");
        stays(pair, WRITABLE, who);
        assert!(pair.send("second"), "{who}");
        stays(pair, WRITABLE, who);
        assert_eq!(pair.asked(), b"second", "{who}");
        pair.answer("two");
        becomes(pair, BOTH, who);
        assert_eq!(pair.reply().as_deref(), Some(&b"two"[..]), "{who}");
    }
    with_both!(case, false);
}

/// The ROUTER reads one request and no more, so that the REQ's later ones
/// fill its queue. The send that finds it full is refused, and the request
/// before it is abandoned all the same: its reply is not taken.
#[test]
fn a_send_refused_for_want_of_room_abandons_the_request_before_it() {
    fn case(pair: &mut impl Pair, who: &str) {
        pair.connect();
        assert!(pair.send("read"), "{who}");
        assert_eq!(pair.asked(), b"read", "{who}");
        let mut unread = 0;
        // libzmq's REQ learns late of what its peer has read, so a refused
        // send is the last only once the socket is not writable either.
        loop {
            if pair.send("unread") {
                unread += 1;
                assert!(unread < 100, "{who}: never full");
            } else if !pair.events().writable {
                break;
            }
        }
        assert!(unread > 0, "{who}");

        pair.answer("reply");
        stays(pair, NEITHER, who);
        assert_eq!(pair.reply(), None, "{who}");
    }
    with_both!(case, true);
}

/// The REQ's file descriptor, `ZMQ_FD`, waited on as an event loop does.
/// The reply makes it readable though the REQ's events were not looked at
/// since the request was sent.
#[test]
fn a_req_s_descriptor_turns_readable_for_its_reply() {
    fn case(pair: &mut impl Pair, who: &str) {
        pair.connect();
        // Looked at until the connection is made and nothing is left to
        // say.
        while pair.fd_readable_within(BRIEFLY) {
            pair.looked_at();
        }
        assert_eq!(pair.looked_at(), WRITABLE, "{who}");

        assert!(pair.send("ask"), "{who}");
        assert!(!pair.fd_readable_within(BRIEFLY), "{who}: not answered");
        assert_eq!(pair.asked(), b"ask", "{who}");
        pair.answer("reply");
        assert!(pair.fd_readable_within(FIVE), "{who}");
        assert_eq!(pair.looked_at(), BOTH, "{who}");
        assert_eq!(pair.reply().as_deref(), Some(&b"reply"[..]), "{who}");
        assert_eq!(pair.looked_at(), WRITABLE, "{who}");
        assert!(!pair.fd_readable_within(BRIEFLY), "{who}: taken");
    }
    with_both!(case, false);
}
