//! Interoperability tests against the reference libzmq.
//!
//! [`libzmq`] drives a real libzmq socket; [`Peer`] talks to it using only
//! the `zmtp` crate. The tests live in `tests/`.

use std::env;
use std::thread;

use zmq_core::ConnectionConfig;
use zmtp::{SocketType, ZapReply, ZapRequest};

pub mod libzmq;
pub mod link;
mod peer;

pub use peer::{ConnectError, Peer, Security};

/// Set by the Nix dev shell and CI, which provide everything the tests
/// need: a test that would skip fails instead.
const STRICT: &str = "ZMQ_INTEROP_STRICT";

/// Says why a test cannot run here and lets it pass, or fails it when
/// [`STRICT`] is set.
pub fn skip(reason: &str) {
    assert!(
        env::var_os(STRICT).is_none(),
        "{reason}, and {STRICT} is set"
    );
    eprintln!("skipped: {reason}");
}

/// Serves a `zmq-core` context's ZAP handler (RFC 27), for the tests that
/// have connections and no sockets: the ROUTER end of
/// `inproc://zeromq.zap.01`, answering each connection's request with what
/// `decide` says of it. Bound before returning, and until the context
/// goes.
pub fn serve_zap(
    context: &zmq_core::Context,
    mut decide: impl FnMut(&ZapRequest) -> ZapReply + Send + 'static,
) {
    let mut asking = context
        .bind_inproc("zeromq.zap.01", ConnectionConfig::new(SocketType::Router))
        .expect("no other ZAP handler");
    thread::spawn(move || {
        while let Some(mut server) = asking.accept_blocking() {
            let Some(message) = server.rx.recv_blocking() else {
                continue;
            };
            let request = ZapRequest::try_from(&message).expect("a ZAP request");
            // The server may have given up on its client meanwhile.
            let _ = server.tx.send_blocking(request.reply(decide(&request)));
        }
    });
}
