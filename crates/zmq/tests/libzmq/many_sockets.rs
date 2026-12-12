//! libzmq's `tests/test_many_sockets.cpp`: a context makes sockets up to
//! its limit, `ZMQ_MAX_SOCKETS`, and then no more.
//!
//! libzmq's socket holds a descriptor, so its `test_system_max` may stop
//! short of the limit it asks for; a zmq-rs socket holds none until it
//! binds or connects, and reaches the limit.

use std::num::NonZeroUsize;

use zmq::{Context, Error, Pair, Socket};

/// Makes sockets until the context refuses one, as the C tests' loops.
fn sockets_until_refused(context: &Context) -> Vec<Socket<Pair>> {
    std::iter::from_fn(|| context.socket::<Pair>().ok()).collect()
}

fn assert_no_more(context: &Context) {
    for _ in 0..10 {
        assert!(matches!(
            context.socket::<Pair>(),
            Err(Error::TooManySockets)
        ));
    }
}

#[test]
fn system_max() {
    const NO_OF_SOCKETS: usize = 2 * 65536;
    let context = Context::new().unwrap();
    context.set_max_sockets(NonZeroUsize::new(NO_OF_SOCKETS).unwrap());
    let sockets = sockets_until_refused(&context);
    assert!(sockets.len() <= NO_OF_SOCKETS, "{}", sockets.len());
    assert_no_more(&context);
}

#[test]
fn zmq_default_max() {
    /// libzmq's `ZMQ_MAX_SOCKETS_DFLT`.
    const MAX_SOCKETS_DFLT: usize = 1023;
    let context = Context::new().unwrap();
    let sockets = sockets_until_refused(&context);
    assert!(sockets.len() <= MAX_SOCKETS_DFLT, "{}", sockets.len());
    assert_no_more(&context);
}
