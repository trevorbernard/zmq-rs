//! Connection metadata (`zmq_msg_gets`) between our sockets and libzmq's:
//! what each reads from the properties the other announces.

use std::net::TcpListener;
use std::time::Duration;

use zmq::{Context, Dealer, Identity, SocketOptions};
use zmq_interop::libzmq::{self, Kind, Msg, Socket};
use zmq_interop::{Peer, Security};
use zmq_test_ports::{free_endpoint, free_port};
use zmtp::SocketType;

const FIVE: Duration = Duration::from_secs(5);

#[test]
fn we_read_what_a_libzmq_peer_announces() {
    let context = Context::new().unwrap();
    let mut ours = context.socket::<Dealer>().unwrap();
    let endpoint = ours.bind(free_endpoint()).unwrap();
    let theirs = Socket::new(Kind::Dealer);
    theirs.set_routing_id(b"theirs");
    theirs.set_metadata("X-Hello", "World");
    theirs.connect(endpoint);
    theirs.send(&[b"hi"]).unwrap();

    let message = ours.recv_timeout(FIVE).unwrap().expect("their message");
    assert_eq!(message.property("Socket-Type"), Some(b"DEALER".as_slice()));
    assert_eq!(message.property("Identity"), Some(b"theirs".as_slice()));
    assert_eq!(message.property("X-Hello"), Some(b"World".as_slice()));
    assert_eq!(
        message.property("Peer-Address"),
        Some(b"127.0.0.1".as_slice())
    );
}

/// The same lookups through libzmq's own `zmq_msg_gets`, on a message we
/// sent, give what ours give.
#[test]
fn libzmq_reads_what_we_announce_as_we_would() {
    let theirs = Socket::new(Kind::Dealer);
    let addr = theirs.bind_loopback();
    let context = Context::new().unwrap();
    let mut ours = context
        .socket_with::<Dealer>(SocketOptions::new().identity(Identity::new("ours").unwrap()))
        .unwrap();
    ours.connect(format!("tcp://{addr}")).unwrap();
    ours.send_timeout("hi", FIVE).expect("sent");

    let mut msg = Msg::new();
    theirs.recv_msg(&mut msg).expect("our message");
    assert_eq!(msg.gets("Socket-Type").as_deref(), Some("DEALER"));
    assert_eq!(msg.gets("Identity").as_deref(), Some("ours"));
    assert_eq!(msg.gets("Peer-Address").as_deref(), Some("127.0.0.1"));
    assert_eq!(msg.gets("socket-type"), None, "matched exactly");
    assert_eq!(msg.gets("Routing-Id"), None, "no alias this way round");
}

/// Each connection's messages carry that connection's metadata: after the
/// peer comes back with other properties, the new messages say so.
#[test]
fn messages_after_a_reconnect_carry_the_new_connections_metadata() {
    let first = Socket::new(Kind::Push);
    first.set_metadata("X-Run", "1");
    let addr = free_port();
    first.bind(&format!("tcp://{addr}"));
    let context = Context::new().unwrap();
    let mut ours = context
        .socket_with::<zmq::Pull>(SocketOptions::new().reconnect(zmq::Reconnect::Fixed {
            interval: Duration::from_millis(10),
        }))
        .unwrap();
    ours.connect(format!("tcp://{addr}")).unwrap();
    first.send(&[b"one"]).unwrap();
    let message = ours
        .recv_timeout(FIVE)
        .unwrap()
        .expect("from the first run");
    assert_eq!(message.property("X-Run"), Some(b"1".as_slice()));
    drop(first);

    let second = Socket::new(Kind::Push);
    second.set_metadata("X-Run", "2");
    second.bind(&format!("tcp://{addr}"));
    second.send(&[b"two"]).unwrap();
    let message = ours
        .recv_timeout(FIVE)
        .unwrap()
        .expect("from the second run");
    assert_eq!(message, zmq::Message::from("two"));
    assert_eq!(message.property("X-Run"), Some(b"2".as_slice()));
}

/// `ZMQ_METADATA` on our side: libzmq reads the application's properties we
/// announce after our own.
#[cfg(feature = "draft")]
#[test]
fn libzmq_reads_the_application_properties_we_announce() {
    let theirs = Socket::new(Kind::Dealer);
    let addr = theirs.bind_loopback();
    let context = Context::new().unwrap();
    let mut ours = context.socket::<Dealer>().unwrap();
    ours.add_metadata("X-Hello", "World").unwrap();
    ours.add_metadata("X-bin", "009c6").unwrap();
    ours.connect(format!("tcp://{addr}")).unwrap();
    ours.send_timeout("hi", FIVE).expect("sent");

    let mut msg = Msg::new();
    theirs.recv_msg(&mut msg).expect("our message");
    assert_eq!(msg.gets("X-Hello").as_deref(), Some("World"));
    assert_eq!(msg.gets("X-bin").as_deref(), Some("009c6"));
    assert_eq!(msg.gets("Socket-Type").as_deref(), Some("DEALER"));
    assert_eq!(msg.gets("X-foobar"), None);
}

/// The names of the READY properties `peer` was sent, in order.
fn announced(peer: &Peer) -> Vec<String> {
    peer.established
        .metadata
        .iter()
        .map(|(name, _)| String::from_utf8_lossy(name.as_bytes()).into_owned())
        .collect()
}

fn accept(listener: &TcpListener) -> Peer {
    Peer::accept(
        listener,
        SocketType::Pull,
        zmtp::Identity::default(),
        Security::Null,
    )
    .unwrap()
}

#[test]
fn libzmq_announces_application_metadata_sorted_by_name() {
    let listener = TcpListener::bind(free_port()).unwrap();
    let theirs = Socket::new(Kind::Push);
    for name in ["X-b", "X-c", "X-a"] {
        theirs.set_metadata(name, "1");
    }
    theirs.connect(listener.local_addr().unwrap());
    assert_eq!(
        announced(&accept(&listener)),
        ["Socket-Type", "X-a", "X-b", "X-c"]
    );
}

#[cfg(feature = "draft")]
#[test]
fn we_announce_application_metadata_sorted_by_name() {
    let listener = TcpListener::bind(free_port()).unwrap();
    let context = Context::new().unwrap();
    let mut ours = context.socket::<zmq::Push>().unwrap();
    for name in ["X-b", "X-c", "X-a"] {
        ours.add_metadata(name, "1").unwrap();
    }
    ours.connect(format!("tcp://{}", listener.local_addr().unwrap()))
        .unwrap();
    assert_eq!(
        announced(&accept(&listener)),
        ["Socket-Type", "X-a", "X-b", "X-c"]
    );
}

/// What a DEALER says of the connection a message came on.
#[derive(Debug, PartialEq)]
struct Source {
    /// `Peer-Address`.
    address: Option<String>,
    /// The private property `__fd`.
    property: Option<String>,
    /// `ZMQ_SRCFD`, or -1.
    fd: i32,
}

fn theirs_source(endpoint: &str) -> Source {
    let context = libzmq::Context::new();
    let receiver = Socket::in_context(&context, Kind::Dealer);
    receiver.set_receive_timeout(FIVE);
    receiver.bind(endpoint);
    let sender = Socket::in_context(&context, Kind::Dealer);
    sender.connect_str(&receiver.last_endpoint());
    sender.send(&[b"hi"]).unwrap();
    let mut msg = Msg::new();
    receiver.recv_msg(&mut msg).expect("its message");
    Source {
        address: msg.gets("Peer-Address"),
        property: msg.gets("__fd"),
        fd: msg.source_fd(),
    }
}

fn ours_source(endpoint: &str) -> Source {
    let context = Context::new().unwrap();
    let mut receiver = context.socket::<Dealer>().unwrap();
    let bound = receiver.bind(endpoint).unwrap();
    let mut sender = context.socket::<Dealer>().unwrap();
    sender.connect(bound).unwrap();
    sender.send_timeout("hi", FIVE).expect("sent");
    let message = receiver.recv_timeout(FIVE).unwrap().expect("its message");
    let text = |name| {
        message
            .property(name)
            .map(|value| String::from_utf8(value.to_vec()).unwrap())
    };
    Source {
        address: text("Peer-Address"),
        property: text("__fd"),
        fd: message.source_fd().unwrap_or(-1),
    }
}

/// The source in each library, which reads `fd` while the connection is
/// still up.
fn sources(endpoint: &str) -> [(&'static str, Source); 2] {
    [
        ("libzmq", theirs_source(endpoint)),
        ("zmq-rs", ours_source(endpoint)),
    ]
}

#[test]
fn a_message_over_tcp_names_the_descriptor_it_came_on_in_both() {
    let endpoint = format!("tcp://127.0.0.1:{}", free_port().port());
    for (who, source) in sources(&endpoint) {
        assert_eq!(source.address.as_deref(), Some("127.0.0.1"), "{who}");
        assert!(source.fd >= 0, "{who}: {source:?}");
        assert_eq!(source.property, Some(source.fd.to_string()), "{who}");
    }
}

/// The address is of the peer's process, which here is this one.
#[cfg(target_os = "linux")]
#[test]
fn a_message_over_ipc_names_its_peer_s_user_group_and_process_in_both() {
    let path = std::env::temp_dir().join(format!("zmq-interop-source-{}", std::process::id()));
    let [(_, theirs), (_, ours)] = sources(&format!("ipc://{}", path.display()));
    let address = theirs.address.clone().expect("libzmq gives one");
    let fields: Vec<&str> = address.split(':').collect();
    assert_eq!(fields.len(), 4, "{address}");
    assert_eq!(fields[0], "localhost");
    assert_eq!(fields[3], std::process::id().to_string());
    assert_eq!(ours.address, theirs.address);
    for (who, source) in [("libzmq", theirs), ("zmq-rs", ours)] {
        assert!(source.fd >= 0, "{who}: {source:?}");
        assert_eq!(source.property, Some(source.fd.to_string()), "{who}");
    }
}

#[test]
fn a_message_over_inproc_names_no_address_and_no_descriptor_in_both() {
    for (who, source) in sources("inproc://source") {
        let none = Source {
            address: None,
            property: None,
            fd: -1,
        };
        assert_eq!(source, none, "{who}");
    }
}
