//! Our proxy between libzmq clients and workers.

use std::thread;
use std::time::Duration;

use zmq::{Context, Dealer, Proxy, Rep, Router};
use zmq_interop::libzmq::{self, Kind, Socket};
use zmq_test_ports::free_endpoint;

const FIVE: Duration = Duration::from_secs(5);

/// Terminates the proxy when dropped, so a failing test stops it instead
/// of waiting on it forever.
struct StopOnDrop(zmq::ProxyControl);

impl Drop for StopOnDrop {
    fn drop(&mut self) {
        self.0.terminate();
    }
}

#[test]
fn libzmq_clients_reach_libzmq_workers_through_our_proxy() {
    let context = Context::new().unwrap();
    let mut frontend = context.socket::<Router>().unwrap();
    let clients_at = frontend.bind(free_endpoint()).unwrap();
    let mut backend = context.socket::<Dealer>().unwrap();
    let workers_at = backend.bind(free_endpoint()).unwrap();
    let mut proxy = Proxy::new(&mut frontend, &mut backend);
    let control = proxy.control();

    let worker = Socket::new(Kind::Rep);
    worker.set_receive_timeout(FIVE);
    worker.connect(workers_at);
    let serving = thread::spawn(move || {
        for _ in 0..3 {
            let request = worker.recv().unwrap();
            let mut reply = b"re: ".to_vec();
            reply.extend_from_slice(&request[0]);
            worker.send(&[&reply]).unwrap();
        }
    });

    thread::scope(|scope| {
        let running = scope.spawn(|| proxy.run());
        let _stop = StopOnDrop(control.clone());
        for n in 0..3 {
            let client = Socket::new(Kind::Req);
            client.set_receive_timeout(FIVE);
            client.connect(clients_at.clone());
            let request = format!("request {n}");
            client.send(&[request.as_bytes()]).unwrap();
            assert_eq!(
                client.recv().unwrap(),
                [format!("re: request {n}").into_bytes()]
            );
        }
        control.terminate();
        let statistics = running.join().unwrap();
        assert_eq!(statistics.frontend.received.messages, 9);
        assert_eq!(statistics.frontend.sent.messages, 9);
    });
    serving.join().unwrap();
}

/// A libzmq REQ that asks each of `requests` at `addr` and gives the
/// replies, each awaited for at most [`FIVE`].
fn ask(addr: std::net::SocketAddr, requests: &[&str]) -> Vec<String> {
    let client = Socket::new(Kind::Req);
    client.set_receive_timeout(FIVE);
    client.connect(addr);
    requests
        .iter()
        .map(|request| {
            client.send(&[request.as_bytes()]).unwrap();
            let reply = client.recv().expect("a reply");
            assert_eq!(reply.len(), 1, "{reply:?}");
            String::from_utf8(reply[0].clone()).unwrap()
        })
        .collect()
}

/// What a client is answered by libzmq's proxy with one REP as both ends.
fn their_rep_alone(requests: &[&str]) -> Vec<String> {
    let context = libzmq::Context::new();
    let rep = Socket::in_context(&context, Kind::Rep);
    let addr = rep.bind_loopback();
    let running = thread::spawn(move || libzmq::proxy(&rep, None));
    let replies = ask(addr, requests);
    context.shutdown();
    running.join().unwrap();
    replies
}

fn our_rep_alone(requests: &[&str]) -> Vec<String> {
    let context = Context::new().unwrap();
    let mut rep = context.socket::<Rep>().unwrap();
    let addr = rep.bind("tcp://127.0.0.1:*").unwrap().tcp_addr().unwrap();
    let mut proxy = Proxy::single(&mut rep);
    let control = proxy.control();
    thread::scope(|scope| {
        scope.spawn(|| proxy.run());
        let _stop = StopOnDrop(control);
        ask(addr, requests)
    })
}

#[test]
fn a_proxy_of_one_rep_answers_each_request_with_itself_in_both() {
    let requests = ["msg1", "msg22", ""];
    assert_eq!(their_rep_alone(&requests), requests, "libzmq");
    assert_eq!(our_rep_alone(&requests), requests, "zmq-rs");
}

/// Why a REP is not offered as one end of two: libzmq takes one, hands its
/// request on without the envelope, and never brings the reply back.
#[test]
fn libzmq_s_proxy_from_a_rep_to_another_socket_never_returns_the_reply() {
    for backend in [Kind::Dealer, Kind::Pair] {
        let context = libzmq::Context::new();
        let frontend = Socket::in_context(&context, Kind::Rep);
        let clients_at = frontend.bind_loopback();
        let behind = Socket::in_context(&context, backend);
        let workers_at = behind.bind_loopback();
        let running = thread::spawn(move || libzmq::proxy(&frontend, Some(&behind)));

        let worker = Socket::new(backend);
        worker.set_receive_timeout(FIVE);
        worker.connect(workers_at);
        let client = Socket::new(Kind::Req);
        client.set_receive_timeout(Duration::from_secs(1));
        client.connect(clients_at);
        client.send(&[b"one"]).unwrap();
        assert_eq!(worker.recv().unwrap(), [b"one".to_vec()], "{backend:?}");
        worker.send(&[b"re: one"]).unwrap();
        assert!(
            client.recv().is_err(),
            "{backend:?}: libzmq returned the reply, so a REP can be an end of two"
        );
        context.shutdown();
        running.join().unwrap();
    }
}
