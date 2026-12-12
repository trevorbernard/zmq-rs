//! libzmq's `tests/test_system.cpp`: the machine has local networking.
//!
//! `test_max_sockets` is not ported: it opens 1000 sockets of the
//! system's, not the library's, to check the machine's limit on
//! descriptors.

use zmq::{Context, Dealer};

#[test]
fn localhost() {
    let context = Context::new().unwrap();
    let mut dealer = context.socket::<Dealer>().unwrap();
    dealer
        .bind("tcp://127.0.0.1:*")
        .expect("this system has local networking");
}
