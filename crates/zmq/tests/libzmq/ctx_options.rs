//! libzmq's `tests/test_ctx_options.cpp`: a context's options, of which
//! zmq-rs has `ZMQ_IPV6`, off at first and the default of the sockets made
//! once it is set.
//!
//! zmq-rs reads no option back from a socket, so where libzmq's
//! `test_ctx_option_blocky` reads `ZMQ_IPV6` from one, this binds every
//! interface and looks at the family of the address. That test's other
//! half reads the socket's linger, and is not ported, with the cases of
//! the options zmq-rs has yet to have: the limits on sockets, the thread
//! options, `ZMQ_ZERO_COPY_RECV`, `ZMQ_MSG_T_SIZE` and `ZMQ_BLOCKY`. Nor
//! is `test_ctx_option_io_threads`, which reads a count that
//! `Context::with_io_threads` only sets, or `test_ctx_option_invalid`,
//! whose option numbers have no counterpart.

use std::net::TcpListener;

use zmq::{Context, Router};

#[test]
fn ctx_option_ipv6() {
    assert!(!Context::new().unwrap().ipv6());
}

#[test]
fn ctx_option_ipv6_set() {
    let context = Context::new().unwrap();
    context.set_ipv6(true);
    assert!(context.ipv6());
}

#[test]
fn ctx_option_blocky() {
    if TcpListener::bind("[::1]:0").is_err() {
        eprintln!("ipv6 is not available");
        return;
    }
    let context = Context::new().unwrap();
    context.set_ipv6(true);
    let mut router = context.socket::<Router>().unwrap();
    let bound = router.bind("tcp://*:*").unwrap().to_string();
    assert!(bound.starts_with("tcp://[::]:"), "{bound}");
}
