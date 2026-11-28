//! A REQ's request sent and its reply taken in two calls, so that the
//! socket is polled among others in between, as libzmq's REQ is given to
//! `zmq_poll`.

use std::future::Future;
use std::pin::pin;
use std::task::{Context as TaskContext, Poll, Waker};
use std::thread;
use std::time::{Duration, Instant};

use zmq::{
    Context, Dealer, Frame, Hwm, Message, Rep, Req, RequestError, Router, Socket, SocketOptions,
    TrySendError,
};

const FIVE: Duration = Duration::from_secs(5);
const BRIEFLY: Duration = Duration::from_millis(100);

/// A REQ connected to a REP bound at `name`.
fn pair(context: &Context, name: &str) -> (Socket<Req>, Socket<Rep>) {
    let mut rep = context.socket::<Rep>().unwrap();
    rep.bind(format!("inproc://{name}")).unwrap();
    let mut req = context.socket::<Req>().unwrap();
    req.connect(format!("inproc://{name}")).unwrap();
    (req, rep)
}

/// Answers the next request with `reply`, and returns what was asked.
fn answer(rep: &mut Socket<Rep>, reply: &'static str) -> Message {
    let request = rep.recv_timeout(FIVE).unwrap().expect("a request");
    let asked = request.body().clone();
    request.reply(reply).unwrap();
    asked
}

fn readable(req: &mut Socket<Req>, within: Duration) -> bool {
    zmq::poll_timeout([req.readable()], within)
        .unwrap()
        .is_some()
}

fn writable(req: &mut Socket<Req>, within: Duration) -> bool {
    zmq::poll_timeout([req.writable()], within)
        .unwrap()
        .is_some()
}

fn message(frames: &[&'static str]) -> Message {
    Message::try_from(frames.iter().map(|&f| Frame::from(f)).collect::<Vec<_>>()).unwrap()
}

#[test]
fn a_req_is_readable_once_its_reply_is_in_and_not_before() {
    let context = Context::new().unwrap();
    let (mut req, mut rep) = pair(&context, "reply");
    assert!(!readable(&mut req, BRIEFLY), "nothing asked");
    assert_eq!(req.try_recv(), Ok(None), "nothing asked");

    req.send("ask").unwrap();
    assert!(!readable(&mut req, BRIEFLY), "not answered");
    assert_eq!(req.try_recv(), Ok(None), "not answered");

    assert_eq!(answer(&mut rep, "answer"), "ask");
    assert!(readable(&mut req, FIVE));
    // A reply the poll took still counts.
    assert!(readable(&mut req, Duration::ZERO));
    assert_eq!(req.try_recv(), Ok(Some(Message::from("answer"))));

    assert!(!readable(&mut req, BRIEFLY), "taken");
    assert_eq!(req.try_recv(), Ok(None), "taken");
}

#[test]
fn a_reply_is_taken_without_a_poll_too() {
    let context = Context::new().unwrap();
    let (mut req, mut rep) = pair(&context, "unpolled");
    req.send("ask").unwrap();
    answer(&mut rep, "answer");
    let started = Instant::now();
    let reply = loop {
        if let Some(reply) = req.try_recv().unwrap() {
            break reply;
        }
        assert!(started.elapsed() < FIVE, "no reply");
        thread::sleep(Duration::from_millis(1));
    };
    assert_eq!(reply, "answer");
}

#[test]
fn a_poll_serves_other_sockets_while_a_reply_is_awaited() {
    let context = Context::new().unwrap();
    let (mut req, mut rep) = pair(&context, "among-others");
    let mut jobs = context.socket::<Dealer>().unwrap();
    jobs.bind("inproc://jobs").unwrap();
    let mut boss = context.socket::<Dealer>().unwrap();
    boss.connect("inproc://jobs").unwrap();

    req.send("ask").unwrap();
    boss.send("job").unwrap();
    assert_eq!(
        zmq::poll_timeout([req.readable(), jobs.readable()], FIVE),
        Ok(Some([false, true]))
    );
    assert_eq!(jobs.try_recv().unwrap(), Some(Message::from("job")));

    answer(&mut rep, "answer");
    assert_eq!(
        zmq::poll_timeout([req.readable(), jobs.readable()], FIVE),
        Ok(Some([true, false]))
    );
    assert_eq!(req.try_recv(), Ok(Some(Message::from("answer"))));
}

#[test]
fn a_poll_wakes_for_a_reply_that_comes_later() {
    let context = Context::new().unwrap();
    let (mut req, mut rep) = pair(&context, "later");
    req.send("ask").unwrap();
    let service = thread::spawn(move || {
        thread::sleep(BRIEFLY);
        answer(&mut rep, "answer");
        rep
    });
    assert!(readable(&mut req, FIVE));
    assert_eq!(req.try_recv(), Ok(Some(Message::from("answer"))));
    service.join().unwrap();
}

/// What a peer sends unasked answers nothing, before a request or after.
#[test]
fn what_nobody_asked_for_is_no_reply() {
    let context = Context::new().unwrap();
    let mut router = context.socket::<Router>().unwrap();
    router.bind("inproc://unasked").unwrap();
    let mut req = context.socket::<Req>().unwrap();
    req.connect("inproc://unasked").unwrap();

    // The first request tells the router who the REQ is.
    req.send("first").unwrap();
    let (peer, _) = router.recv_timeout(FIVE).unwrap().expect("first");
    router.send(&peer, message(&["", "one"])).unwrap();
    assert!(readable(&mut req, FIVE));
    assert_eq!(req.try_recv(), Ok(Some(Message::from("one"))));

    router.send(&peer, message(&["", "unasked"])).unwrap();
    assert!(!readable(&mut req, BRIEFLY));
    assert_eq!(req.try_recv(), Ok(None));

    req.send("second").unwrap();
    assert!(!readable(&mut req, BRIEFLY), "sent before the request");
    router.recv_timeout(FIVE).unwrap().expect("second");
    router.send(&peer, message(&["", "two"])).unwrap();
    assert!(readable(&mut req, FIVE));
    assert_eq!(req.try_recv(), Ok(Some(Message::from("two"))));
}

#[test]
fn a_req_is_writable_with_a_peer_that_has_room_a_reply_awaited_or_not() {
    let context = Context::new().unwrap();
    let mut req = context.socket::<Req>().unwrap();
    assert!(!writable(&mut req, BRIEFLY), "no peer");
    let unsent = req.try_send("ask").unwrap_err();
    assert_eq!(unsent, TrySendError::Full(Message::from("ask")));
    let unsent = req.send_timeout("ask", BRIEFLY).unwrap_err();
    assert_eq!(unsent, TrySendError::Full(Message::from("ask")));

    let mut rep = context.socket::<Rep>().unwrap();
    rep.bind("inproc://room").unwrap();
    req.connect("inproc://room").unwrap();
    assert!(writable(&mut req, FIVE));

    req.try_send("ask").unwrap();
    assert!(writable(&mut req, FIVE), "a reply awaited");
    assert_eq!(answer(&mut rep, "answer"), "ask");
    assert!(readable(&mut req, FIVE));
    let (reply, room) = req.readable_and_writable();
    assert_eq!(zmq::poll([reply, room]), Ok([true, true]));
}

#[test]
fn every_send_starts_a_request() {
    let context = Context::new().unwrap();
    let (mut req, mut rep) = pair(&context, "sends");
    let mut cx = TaskContext::from_waker(Waker::noop());

    req.try_send("try_send").unwrap();
    assert_eq!(answer(&mut rep, "one"), "try_send");
    assert!(readable(&mut req, FIVE));
    assert_eq!(req.try_recv(), Ok(Some(Message::from("one"))));

    req.send_timeout("send_timeout", FIVE).unwrap();
    assert_eq!(answer(&mut rep, "two"), "send_timeout");
    assert!(readable(&mut req, FIVE));
    assert_eq!(req.try_recv(), Ok(Some(Message::from("two"))));

    // With room, the future is done the first time it is polled.
    assert_eq!(
        pin!(req.send_async("send_async")).poll(&mut cx),
        Poll::Ready(Ok(()))
    );
    assert_eq!(answer(&mut rep, "three"), "send_async");
    assert!(readable(&mut req, FIVE));
    assert_eq!(req.try_recv(), Ok(Some(Message::from("three"))));
}

/// With correlation, as libzmq's relaxed REQ is to be used: the reply to
/// the first request is told from the reply to the second.
#[test]
fn a_send_abandons_the_request_before_it() {
    let context = Context::new().unwrap();
    let (mut req, mut rep) = pair(&context, "abandoned");
    req.set_correlation(true);
    req.send("one").unwrap();
    req.send("two").unwrap();
    assert_eq!(answer(&mut rep, "to one"), "one");
    assert_eq!(answer(&mut rep, "to two"), "two");
    assert!(readable(&mut req, FIVE));
    assert_eq!(req.try_recv(), Ok(Some(Message::from("to two"))));
    assert!(!readable(&mut req, BRIEFLY));
}

/// The reply a poll found belongs to the request it answers: a later
/// request must not get it.
#[test]
fn a_send_abandons_a_reply_that_a_poll_found() {
    let context = Context::new().unwrap();
    let (mut req, mut rep) = pair(&context, "found");
    req.send("one").unwrap();
    answer(&mut rep, "to one");
    assert!(readable(&mut req, FIVE));

    req.send("two").unwrap();
    assert!(!readable(&mut req, BRIEFLY), "the reply to one");
    assert_eq!(req.try_recv(), Ok(None), "the reply to one");
    assert_eq!(answer(&mut rep, "to two"), "two");
    assert!(readable(&mut req, FIVE));
    assert_eq!(req.try_recv(), Ok(Some(Message::from("to two"))));
}

/// Queues of one message each way.
fn tiny() -> SocketOptions {
    let one = Hwm::from(1);
    SocketOptions::new().send_hwm(one).recv_hwm(one)
}

/// As libzmq's relaxed REQ, which leaves its receiving state before it
/// looks for a peer with room.
#[test]
fn a_send_that_finds_no_room_abandons_the_request_before_it_too() {
    let context = Context::new().unwrap();
    let mut router = context.socket_with::<Router>(tiny()).unwrap();
    router.bind("inproc://full").unwrap();
    let mut req = context.socket_with::<Req>(tiny()).unwrap();
    req.connect("inproc://full").unwrap();

    req.send("answered").unwrap();
    let (peer, _) = router.recv_timeout(FIVE).unwrap().expect("answered");
    // The router reads no more, so requests fill its queue.
    let mut last = 0;
    while req.try_send(format!("unread {last}")).is_ok() {
        last += 1;
        assert!(last < 100, "never full");
    }
    assert!(last > 0);
    // The refused send abandoned the last request, whose reply this would
    // have been.
    router.send(&peer, message(&["", "reply"])).unwrap();
    assert!(!readable(&mut req, BRIEFLY));
    assert_eq!(req.try_recv(), Ok(None));
}

fn finished<T>(future: impl Future<Output = T>) -> T {
    let mut cx = TaskContext::from_waker(Waker::noop());
    let mut future = pin!(future);
    let started = Instant::now();
    loop {
        if let Poll::Ready(output) = future.as_mut().poll(&mut cx) {
            return output;
        }
        assert!(started.elapsed() < FIVE, "never finished");
        thread::sleep(Duration::from_millis(1));
    }
}

/// A request sent and one made with `request` are one after the other, on
/// one socket: the reply to the first is not the second's to leave lying.
#[test]
fn every_request_abandons_one_that_was_sent() {
    type Ask = fn(&mut Socket<Req>) -> Result<Message, RequestError>;
    let asks: [(&str, Ask); 3] = [
        ("request", |req| req.request("two")),
        ("request_timeout", |req| req.request_timeout("two", FIVE)),
        ("request_async", |req| finished(req.request_async("two"))),
    ];
    for (name, ask) in asks {
        let context = Context::new().unwrap();
        let (mut req, mut rep) = pair(&context, name);
        req.send("one").unwrap();
        answer(&mut rep, "to one");
        assert!(readable(&mut req, FIVE), "{name}");

        let service = thread::spawn(move || {
            answer(&mut rep, "to two");
            rep
        });
        assert_eq!(ask(&mut req), Ok(Message::from("to two")), "{name}");
        assert_eq!(req.try_recv(), Ok(None), "{name}");
        assert!(!readable(&mut req, BRIEFLY), "{name}");
        service.join().unwrap();
    }
}

/// libzmq's REQ waits forever here; `request` fails with `PeerGone`, and
/// so does the reply's receive, which a poll must then be woken for.
#[test]
fn a_req_whose_peer_left_is_readable_and_its_receive_says_why() {
    let context = Context::new().unwrap();
    let (mut req, rep) = pair(&context, "gone");
    req.send("ask").unwrap();
    drop(rep);
    assert!(readable(&mut req, FIVE));
    assert_eq!(req.try_recv(), Err(RequestError::PeerGone));
    // The request is over.
    assert!(!readable(&mut req, BRIEFLY));
    assert_eq!(req.try_recv(), Ok(None));
}

#[test]
fn a_shutdown_ends_a_poll_of_a_req_and_fails_its_calls() {
    let context = Context::new().unwrap();
    let (mut req, _rep) = pair(&context, "shutdown");
    req.send("ask").unwrap();
    let shutting_down = thread::spawn({
        let context = context.clone();
        move || {
            thread::sleep(BRIEFLY);
            let _ = context.shutdown(Duration::ZERO);
        }
    });
    assert_eq!(
        zmq::poll_timeout([req.readable()], FIVE),
        Err(zmq::Terminated)
    );
    assert_eq!(req.try_recv(), Err(RequestError::Terminated));
    assert!(matches!(
        req.try_send("ask"),
        Err(TrySendError::Terminated(_))
    ));
    shutting_down.join().unwrap();
}
