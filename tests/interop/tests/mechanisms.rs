//! PLAIN and CURVE between our sockets and libzmq's: either as the server,
//! with either binding, over every transport. Whichever is the server asks
//! its ZAP handler, which must see what the client offered.

use std::sync::mpsc;
use std::time::Duration;

use zmq::{
    Context, Credential, Frame, Keypair, Message, Metadata, Pair, PlainCredentials, Security,
    SocketOptions, ZapCredentials, ZapDomain, ZapReply,
};
use zmq_interop::libzmq::{self, Kind, Socket, zap_handler};
use zmq_interop::link::{Link, links};
use zmq_test_zap::ZapHandler;

const FIVE: Duration = Duration::from_secs(5);

fn credentials() -> PlainCredentials {
    PlainCredentials {
        username: Credential::new("admin").unwrap(),
        password: Credential::new("hunter2").unwrap(),
    }
}

/// A ZAP handler of ours that accepts everyone, and what it was shown.
fn accept_all(context: &Context) -> (ZapHandler, mpsc::Receiver<ZapCredentials>) {
    let (seen, shown) = mpsc::channel();
    let handler = ZapHandler::serve(context, move |request| {
        let _ = seen.send(request.credentials.clone());
        ZapReply::Ok {
            user_id: Frame::from("someone"),
            metadata: Metadata::new(),
        }
    });
    (handler, shown)
}

/// A server of ours in the domain libzmq's servers here are in.
fn serving(security: Security) -> SocketOptions {
    SocketOptions::new()
        .security(security)
        .zap_domain(ZapDomain::new("global").unwrap())
}

/// Joins a PAIR of ours in `context` with `options` to `theirs`, and has
/// each send the other a message.
fn exchange(link: Link, context: &Context, options: SocketOptions, theirs: &Socket) {
    let mut ours = context.socket_with::<Pair>(options).unwrap();
    link.join(&mut ours, theirs);
    ours.send("from ours").unwrap();
    assert_eq!(theirs.recv().unwrap(), [b"from ours"], "{link:?}");
    theirs.send(&[b"from libzmq"]).unwrap();
    assert_eq!(
        ours.recv_timeout(FIVE).unwrap(),
        Some(Message::from("from libzmq")),
        "{link:?}"
    );
}

/// The mechanism and credentials frames of the request libzmq's ZAP
/// handler was sent (RFC 27).
fn offered(request: &[Vec<u8>]) -> &[Vec<u8>] {
    &request[5..]
}

#[test]
fn plain_with_ours_as_the_server() {
    let links = links();
    for link in links.iter() {
        let context = Context::new().unwrap();
        let (_handler, shown) = accept_all(&context);
        let theirs = link.theirs(Kind::Pair);
        theirs.set_plain_client(b"admin", b"hunter2");
        exchange(link, &context, serving(Security::PlainServer), &theirs);
        assert_eq!(
            shown.try_recv(),
            Ok(ZapCredentials::Plain(credentials())),
            "{link:?}"
        );
    }
}

#[test]
fn plain_with_libzmq_as_the_server() {
    let links = links();
    for link in links.iter() {
        let context = libzmq::Context::new();
        let zap = zap_handler(&context, "200", "someone");
        let theirs = link.theirs_in(&context, Kind::Pair);
        theirs.set_plain_server();
        theirs.set_zap_domain(b"global");
        let client = SocketOptions::new().security(Security::PlainClient(credentials()));
        exchange(link, &Context::new().unwrap(), client, &theirs);
        assert_eq!(
            offered(&zap.join().unwrap()),
            [&b"PLAIN"[..], b"admin", b"hunter2"],
            "{link:?}"
        );
    }
}

#[test]
fn curve_with_ours_as_the_server() {
    let links = links();
    for link in links.iter() {
        let (server, client) = (Keypair::generate(), Keypair::generate());
        let context = Context::new().unwrap();
        let (_handler, shown) = accept_all(&context);
        let theirs = link.theirs(Kind::Pair);
        theirs.set_curve_client(
            client.public().as_bytes(),
            client.secret().expose(),
            server.public().as_bytes(),
        );
        let ours = serving(Security::curve_server(server));
        exchange(link, &context, ours, &theirs);
        assert_eq!(
            shown.try_recv(),
            Ok(ZapCredentials::Curve(client.public())),
            "{link:?}"
        );
    }
}

#[test]
fn curve_with_libzmq_as_the_server() {
    let links = links();
    for link in links.iter() {
        let (server, client) = (Keypair::generate(), Keypair::generate());
        let client_key = client.public();
        let context = libzmq::Context::new();
        let zap = zap_handler(&context, "200", "someone");
        let theirs = link.theirs_in(&context, Kind::Pair);
        theirs.set_curve_server(server.secret().expose());
        theirs.set_zap_domain(b"global");
        let client = SocketOptions::new().security(Security::curve_client(client, server.public()));
        exchange(link, &Context::new().unwrap(), client, &theirs);
        assert_eq!(
            offered(&zap.join().unwrap()),
            [&b"CURVE"[..], client_key.as_bytes()],
            "{link:?}"
        );
    }
}
