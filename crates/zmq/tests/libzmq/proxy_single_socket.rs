//! libzmq's `tests/test_proxy_single_socket.cpp`: a proxy with one REP
//! socket as both its frontend and its backend, which so answers each
//! request with the request.
//!
//! libzmq stops `zmq_proxy` by terminating its context; here it is stopped
//! through its `ProxyControl`.

use std::sync::mpsc;
use std::thread;

use zmq::{Context, Message, Proxy, Rep, Req};
use zmq_test_ports::free_endpoint;

use crate::support::{FIVE, within};

#[test]
fn proxy_single_socket() {
    let context = Context::new().unwrap();
    let (endpoints, endpoint) = mpsc::channel();
    let (controls, control) = mpsc::channel();
    // This is our server task.
    // It runs a proxy with a single REP socket as both frontend and backend.
    let server = thread::spawn({
        let context = context.clone();
        move || {
            let mut rep = context.socket::<Rep>().unwrap();
            let bound = rep.bind(free_endpoint()).unwrap();
            endpoints.send(bound.to_string()).unwrap();

            // Use rep as both frontend and backend
            let mut proxy = Proxy::single(&mut rep);
            controls.send(proxy.control()).unwrap();
            proxy.run()
        }
    });
    let endpoint = endpoint.recv().unwrap();
    let control = control.recv().unwrap();

    // client socket pings proxy over tcp
    let mut req = context.socket::<Req>().unwrap();
    req.connect(&endpoint).unwrap();

    let (reply, mut req) = within(FIVE, move || (req.request("msg1").unwrap(), req));
    assert_eq!(reply, Message::from("msg1"));

    let reply = within(FIVE, move || req.request("msg22").unwrap());
    assert_eq!(reply, Message::from("msg22"));

    control.terminate();
    let statistics = within(FIVE, move || server.join().unwrap());
    // As libzmq counts a proxy of one socket.
    assert_eq!(statistics.frontend.received.messages, 2);
    assert_eq!(statistics.backend.sent.messages, 2);
    assert_eq!(statistics.backend.received.messages, 0);
    assert_eq!(statistics.frontend.sent.messages, 0);
}
