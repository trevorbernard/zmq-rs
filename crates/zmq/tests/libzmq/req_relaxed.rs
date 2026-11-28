//! libzmq's `tests/test_req_relaxed.cpp`: `ZMQ_REQ_RELAXED` with
//! `ZMQ_REQ_CORRELATE`, a REQ that sends a new request without waiting for
//! the last one's reply, and drops that reply when it comes.
//!
//! A zmq-rs REQ is always relaxed. libzmq's blocking receive of a reply is
//! a poll of the REQ and a `try_recv`, and its `ZMQ_EVENTS` what a poll
//! that does not wait reports.

use std::time::Duration;

use zmq::{Context, Message, Rep, Req, Router, Socket};
use zmq_test_ports::free_endpoint;

use crate::support::{FIVE, msg, settle};

const SERVICES: usize = 5;

/// libzmq's `ZMQ_POLLOUT` alone: `[readable, writable]`.
const POLLOUT: [bool; 2] = [false, true];

/// libzmq's `get_events`.
fn events(req: &mut Socket<Req>) -> [bool; 2] {
    let (readable, writable) = req.readable_and_writable();
    zmq::poll_timeout([readable, writable], Duration::ZERO)
        .unwrap()
        .unwrap_or_default()
}

/// libzmq's `s_recv_seq` on the REQ.
fn reply(req: &mut Socket<Req>) -> Message {
    let polled = zmq::poll_timeout([req.readable()], FIVE).unwrap();
    assert!(polled.is_some(), "no reply");
    req.try_recv().unwrap().expect("readable")
}

/// libzmq's `s_recv_seq` on a REP, which is then to be answered.
fn request<'a>(rep: &'a mut Socket<Rep>, expected: &[&str]) -> zmq::Request<'a> {
    let request = rep.recv_timeout(FIVE).unwrap().expect("a request");
    assert_eq!(request.body(), &msg(expected));
    request
}

/// A relaxed, correlating REQ bound to TCP, and five REPs connected to it
/// in turn, each connection settling before the next so that requests go
/// to them in order.
fn set_up(context: &Context) -> (Socket<Req>, [Socket<Rep>; SERVICES]) {
    let mut req = context.socket::<Req>().unwrap();
    req.set_correlation(true);
    let endpoint = req.bind(free_endpoint()).unwrap().to_string();
    let rep = [(); SERVICES].map(|()| {
        let mut rep = context.socket::<Rep>().unwrap();
        rep.connect(&endpoint).unwrap();
        settle();
        rep
    });
    (req, rep)
}

/// Case 1: a second send before a reply arrives in a pipe.
fn case_1(req: &mut Socket<Req>, rep: &mut [Socket<Rep>; SERVICES]) {
    let [rep0, rep1, rep2, ..] = rep;
    assert_eq!(events(req), POLLOUT);

    // Send a request, ensure it arrives, don't send a reply.
    req.send(msg(&["A", "B"])).unwrap();
    let unanswered = request(rep0, &["A", "B"]);
    assert_eq!(events(req), POLLOUT);

    // Send another request on the REQ socket.
    req.send(msg(&["C", "D"])).unwrap();
    let expected = request(rep1, &["C", "D"]);
    assert_eq!(events(req), POLLOUT);

    // Send a reply to the first request, which the REQ discards, and then
    // the expected reply.
    unanswered.reply("WRONG").unwrap();
    expected.reply("OK").unwrap();
    assert_eq!(reply(req), msg(&["OK"]));

    // Another standard req-rep cycle, just to check.
    req.send("E").unwrap();
    request(rep2, &["E"]).reply(msg(&["F", "G"])).unwrap();
    assert_eq!(reply(req), msg(&["F", "G"]));
}

/// Case 2: a second send after a reply is already in a pipe on the REQ.
fn case_2(req: &mut Socket<Req>, rep: &mut [Socket<Rep>; SERVICES]) {
    case_1(req, rep);
    let [_, _, _, rep3, rep4] = rep;

    // Send a request, ensure it arrives, send a reply.
    req.send("H").unwrap();
    request(rep3, &["H"]).reply("BAD").unwrap();

    // Wait for the message to be there.
    settle();

    // Without receiving that reply, send another request on the REQ
    // socket.
    req.send("I").unwrap();
    request(rep4, &["I"]).reply("GOOD").unwrap();
    assert_eq!(reply(req), msg(&["GOOD"]));
}

#[test]
fn case_1_second_send_before_a_reply() {
    let context = Context::new().unwrap();
    let (mut req, mut rep) = set_up(&context);
    case_1(&mut req, &mut rep);
}

#[test]
fn case_2_second_send_with_a_reply_waiting() {
    let context = Context::new().unwrap();
    let (mut req, mut rep) = set_up(&context);
    case_2(&mut req, &mut rep);
}

/// Case 3, libzmq's issue #1690: two sends in a row must not close the
/// pipe to the peer of the first, so rep0 is next to receive.
#[test]
fn case_3_two_sends_in_a_row_keep_the_pipes() {
    let context = Context::new().unwrap();
    let (mut req, mut rep) = set_up(&context);
    case_2(&mut req, &mut rep);
    req.send("J").unwrap();
    let _unanswered = request(&mut rep[0], &["J"]);
}

/// Case 4, libzmq's issue #1695: requests may pile up before a responder
/// is there, and replies to all but the last sent are discarded.
#[test]
fn case_4_replies_to_earlier_requests_are_discarded() {
    let endpoint = free_endpoint();
    let context = Context::new().unwrap();
    let mut req = context.socket::<Req>().unwrap();
    req.set_correlation(true);
    req.connect(&endpoint).unwrap();
    // The router is not bound just yet.
    let mut router = context.socket::<Router>().unwrap();

    // Send two requests.
    req.send("TO_BE_DISCARDED").unwrap();
    req.send("TO_BE_ANSWERED").unwrap();

    // Bind the router, allowing it to receive them, and send both back as
    // they are.
    router.bind(&endpoint).unwrap();
    for _ in 0..2 {
        let (from, request) = router.recv_timeout(FIVE).unwrap().expect("a request");
        router.send(&from, request).unwrap();
    }

    // Correlation takes the reply to the second request.
    assert_eq!(reply(&mut req), msg(&["TO_BE_ANSWERED"]));
}
