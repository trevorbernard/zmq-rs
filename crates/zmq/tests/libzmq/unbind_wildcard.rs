//! libzmq's `tests/test_unbind_wildcard.cpp`: a socket bound to a wildcard
//! address or port is unbound by the endpoint the bind reported, and a peer
//! connected to that endpoint disconnects from it, with `ZMQ_IPV6` and
//! without.
//!
//! As in libzmq's, the cases with `ZMQ_IPV6` set it only where the IPv6
//! loopback can be bound, and so repeat the others where it cannot.

use std::net::TcpListener;

use zmq::{Context, Rep, Req, SocketOptions};

use crate::support::bounce_req_rep;

/// Whether this host can bind the IPv6 loopback, as libzmq's
/// `is_ipv6_available`.
fn ipv6_available() -> bool {
    TcpListener::bind("[::1]:0").is_ok()
}

/// Binds `bind`, connects to the endpoint it reports, bounces a request,
/// then disconnects and unbinds by that endpoint. Both sockets have
/// `ZMQ_IPV6` as `ipv6`. Returns the endpoint.
fn round_trip_then_unbind(bind: &str, ipv6: bool) -> String {
    let context = Context::new().unwrap();
    let options = SocketOptions::new().ipv6(ipv6);
    let mut server = context.socket_with::<Rep>(options.clone()).unwrap();
    let mut client = context.socket_with::<Req>(options).unwrap();
    let endpoint = server.bind(bind).unwrap().to_string();
    client.connect(&endpoint).unwrap();
    let mut client = bounce_req_rep(&mut server, client);
    client.disconnect(&endpoint).unwrap();
    server.unbind(&endpoint).unwrap();
    endpoint
}

#[test]
fn address_wildcard_ipv4() {
    let endpoint = round_trip_then_unbind("tcp://*:*", false);
    assert!(endpoint.starts_with("tcp://0.0.0.0:"), "{endpoint}");
}

#[test]
fn address_wildcard_ipv6() {
    let ipv6 = ipv6_available();
    let endpoint = round_trip_then_unbind("tcp://*:*", ipv6);
    if ipv6 {
        assert!(endpoint.starts_with("tcp://[::]:"), "{endpoint}");
    }
}

#[test]
fn port_wildcard_ipv4_address() {
    let endpoint = round_trip_then_unbind("tcp://127.0.0.1:*", false);
    assert!(endpoint.starts_with("tcp://127.0.0.1:"), "{endpoint}");
}

#[test]
fn port_wildcard_ipv4_address_ipv6() {
    let ipv6 = ipv6_available();
    let endpoint = round_trip_then_unbind("tcp://127.0.0.1:*", ipv6);
    if ipv6 {
        assert!(
            endpoint.starts_with("tcp://[::ffff:127.0.0.1]:"),
            "{endpoint}"
        );
    }
}

#[test]
fn port_wildcard_ipv6_address() {
    if !ipv6_available() {
        eprintln!("ipv6 is not available");
        return;
    }
    round_trip_then_unbind("tcp://[::1]:*", true);
}
