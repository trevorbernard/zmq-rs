//! libzmq's `tests/test_security_no_zap_handler.cpp`: a NULL socket with a
//! ZAP domain but no ZAP handler. The domain is ignored, unless
//! `ZMQ_ZAP_ENFORCE_DOMAIN` is set: then every peer is refused.

use zmq::{Context, Dealer, Socket, SocketOptions, ZapDomain};
use zmq_test_ports::free_endpoint;

use crate::support::{SETTLE, bounce_content, bounce_dealer, zero_linger};

/// Client and server over TCP, the server with `options`.
fn pair(context: &Context, options: SocketOptions) -> (Socket<Dealer>, Socket<Dealer>) {
    let mut server = context.socket_with::<Dealer>(options).unwrap();
    let endpoint = server.bind(free_endpoint()).unwrap().to_string();
    let mut client = context.socket_with::<Dealer>(zero_linger()).unwrap();
    client.connect(&endpoint).unwrap();
    (server, client)
}

fn in_domain() -> SocketOptions {
    zero_linger().zap_domain(ZapDomain::new("TEST").unwrap())
}

#[test]
fn no_zap_handler() {
    let context = Context::new().unwrap();
    let (mut server, mut client) = pair(&context, in_domain());
    bounce_dealer(&mut server, &mut client);
}

#[test]
fn no_zap_handler_enforce_domain() {
    let context = Context::new().unwrap();
    let (mut server, mut client) = pair(&context, in_domain().zap_enforce_domain(true));
    let _ = client.try_send(bounce_content());
    assert_eq!(server.recv_timeout(SETTLE).unwrap(), None);
    let _ = server.try_send(bounce_content());
    assert_eq!(client.recv_timeout(SETTLE).unwrap(), None);
}
