//! libzmq's `tests/test_security_null.cpp`: NULL security, with and
//! without ZAP, which a NULL socket asks only when it has a ZAP domain.

use std::io::Write;
use std::net::TcpStream;
use std::sync::mpsc;
use std::time::Duration;

use zmq::{
    Context, Dealer, Frame, Metadata, Socket, ZapCredentials, ZapDomain, ZapReply, ZapRequest,
};
use zmq_test_ports::free_endpoint;
use zmq_test_zap::ZapHandler;

use crate::support::{FIVE, SETTLE, bounce_content, bounce_dealer, zero_linger};

/// Neither direction gets through, as libzmq's `expect_bounce_fail`.
fn expect_bounce_fail(server: &mut Socket<Dealer>, client: &mut Socket<Dealer>) {
    let _ = client.try_send(bounce_content());
    assert_eq!(server.recv_timeout(SETTLE).unwrap(), None);
    let _ = server.try_send(bounce_content());
    assert_eq!(client.recv_timeout(SETTLE).unwrap(), None);
}

/// libzmq's test handler, which accepts only the domain "TEST". Each
/// request goes to the returned receiver.
fn zap_handler(context: &Context) -> (ZapHandler, mpsc::Receiver<ZapRequest>) {
    let (seen, requests) = mpsc::channel();
    let handler = ZapHandler::serve(context, move |request| {
        let _ = seen.send(request.clone());
        if request.domain == "TEST" {
            ZapReply::Ok {
                user_id: Frame::from("anonymous"),
                metadata: Metadata::new(),
            }
        } else {
            ZapReply::AuthenticationFailure
        }
    });
    (handler, requests)
}

/// A server authenticating NULL peers in `domain`.
fn server_in_domain(context: &Context, domain: &'static str) -> Socket<Dealer> {
    context
        .socket_with::<Dealer>(zero_linger().zap_domain(ZapDomain::new(domain).unwrap()))
        .unwrap()
}

fn connected_client(context: &Context, server: &mut Socket<Dealer>) -> Socket<Dealer> {
    let endpoint = server.bind(free_endpoint()).unwrap().to_string();
    let mut client = context.socket_with::<Dealer>(zero_linger()).unwrap();
    client.connect(&endpoint).unwrap();
    client
}

/// Without a ZAP domain the handler is not asked, and the connection
/// succeeds.
#[test]
fn no_domain() {
    let context = Context::new().unwrap();
    let (_handler, requests) = zap_handler(&context);
    let mut server = context.socket_with::<Dealer>(zero_linger()).unwrap();
    let mut client = connected_client(&context, &mut server);
    bounce_dealer(&mut server, &mut client);
    assert!(requests.try_recv().is_err(), "ZAP was asked");
}

#[test]
fn wrong_domain_fails() {
    let context = Context::new().unwrap();
    let (_handler, requests) = zap_handler(&context);
    let mut server = server_in_domain(&context, "WRONG");
    let mut client = connected_client(&context, &mut server);
    expect_bounce_fail(&mut server, &mut client);
    let request = requests.recv_timeout(FIVE).unwrap();
    assert_eq!(request.credentials, ZapCredentials::Null);
}

#[test]
fn success() {
    let context = Context::new().unwrap();
    let (_handler, requests) = zap_handler(&context);
    let mut server = server_in_domain(&context, "TEST");
    let mut client = connected_client(&context, &mut server);
    bounce_dealer(&mut server, &mut client);
    let request = requests.recv_timeout(FIVE).unwrap();
    assert_eq!(request.credentials, ZapCredentials::Null);
    assert_eq!(request.credentials.mechanism(), "NULL");
}

/// Messages from a ZMTP 1.0 peer, which has no handshake to authenticate,
/// never reach a socket that requires ZAP.
#[test]
fn vanilla_socket() {
    let context = Context::new().unwrap();
    let (_handler, _requests) = zap_handler(&context);
    let mut server = server_in_domain(&context, "WRONG");
    let endpoint = server.bind(free_endpoint()).unwrap().to_string();
    let mut stream = TcpStream::connect(endpoint.trim_start_matches("tcp://")).unwrap();
    // An anonymous ZMTP 1.0 greeting, then a sneaky message.
    stream.write_all(b"\x01\x00").unwrap();
    stream.write_all(b"\x08\x00sneaky\0").unwrap();
    assert_eq!(
        server.recv_timeout(Duration::from_millis(250)).unwrap(),
        None
    );
}
