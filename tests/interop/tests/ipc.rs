//! `ipc://` against libzmq, including PLAIN over a Unix domain socket.
#![cfg(unix)]

use std::path::PathBuf;
use std::sync::mpsc;
use std::thread;
use std::time::Duration;

use zmq::{
    Context, Credential, Endpoint, Frame, Message, PlainCredentials, Pull, Push, Security,
    SocketOptions, ZapReply,
};
use zmq_interop::libzmq::{Kind, Socket};
use zmq_test_zap::ZapHandler;

const FIVE: Duration = Duration::from_secs(5);

/// Runs `f` on another thread and fails the test if it takes longer than
/// `limit`, so a lost wakeup fails instead of hanging the suite.
fn within<T: Send + 'static>(limit: Duration, f: impl FnOnce() -> T + Send + 'static) -> T {
    let (done, result) = mpsc::channel();
    thread::spawn(move || {
        let _ = done.send(f());
    });
    result
        .recv_timeout(limit)
        .unwrap_or_else(|_| panic!("timed out after {limit:?}"))
}

fn socket_path(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("zmq-interop-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join(name);
    let _ = std::fs::remove_file(&path);
    path
}

#[test]
fn our_push_reaches_a_libzmq_pull_over_ipc() {
    let path = socket_path("to-libzmq");
    let pull = Socket::new(Kind::Pull);
    pull.set_receive_timeout(FIVE);
    pull.bind(&format!("ipc://{}", path.display()));
    let context = Context::new().unwrap();
    let mut push = context.socket::<Push>().unwrap();
    push.connect(format!("ipc://{}", path.display())).unwrap();
    push.send("hello libzmq").unwrap();
    assert_eq!(pull.recv().unwrap(), [b"hello libzmq"]);
}

#[test]
fn a_libzmq_push_reaches_our_pull_over_ipc() {
    let path = socket_path("from-libzmq");
    let context = Context::new().unwrap();
    let mut pull = context.socket::<Pull>().unwrap();
    let bound = pull.bind(format!("ipc://{}", path.display())).unwrap();
    let push = Socket::new(Kind::Push);
    push.connect(bound);
    push.send(&[b"hello us"]).unwrap();
    assert_eq!(
        within(FIVE, move || pull.recv().unwrap()),
        Message::from("hello us")
    );
}

#[test]
fn a_libzmq_push_finds_our_wildcard_path() {
    let context = Context::new().unwrap();
    let mut pull = context.socket::<Pull>().unwrap();
    let bound = pull.bind("ipc://*").unwrap();
    assert!(matches!(bound, Endpoint::Ipc(_)));
    let push = Socket::new(Kind::Push);
    push.connect(bound);
    push.send(&[b"found"]).unwrap();
    assert_eq!(
        within(FIVE, move || pull.recv().unwrap()),
        Message::from("found")
    );
}

#[cfg(target_os = "linux")]
#[test]
fn a_zap_handler_is_told_an_ipc_client_s_user_group_and_process_in_both() {
    let theirs = their_zap_address(&socket_path("their-plain"));
    let fields: Vec<&str> = theirs.split(':').collect();
    assert_eq!(fields.len(), 4, "{theirs}");
    assert_eq!(fields[0], "localhost");
    assert_eq!(
        fields[3],
        std::process::id().to_string(),
        "the client is here"
    );

    let path = socket_path("plain");
    let (seen, address) = mpsc::channel();
    let context = Context::new().unwrap();
    let _handler = ZapHandler::serve(&context, move |request| {
        let _ = seen.send(request.address.clone());
        ZapReply::Ok {
            user_id: Frame::from("user"),
            metadata: zmtp::Metadata::new(),
        }
    });
    let server = SocketOptions::new().security(Security::PlainServer);
    let mut pull = context.socket_with::<Pull>(server).unwrap();
    pull.bind(format!("ipc://{}", path.display())).unwrap();
    let client = SocketOptions::new().security(Security::PlainClient(PlainCredentials {
        username: Credential::new("user").unwrap(),
        password: Credential::new("secret").unwrap(),
    }));
    let mut push = context.socket_with::<Push>(client).unwrap();
    push.connect(format!("ipc://{}", path.display())).unwrap();
    push.send("authenticated").unwrap();
    assert_eq!(
        within(FIVE, move || pull.recv().unwrap()),
        Message::from("authenticated")
    );
    assert_eq!(address.recv_timeout(FIVE).unwrap(), theirs);
}

/// The address libzmq gives its ZAP handler for a PLAIN client of its own
/// over `ipc://`.
#[cfg(target_os = "linux")]
fn their_zap_address(path: &std::path::Path) -> String {
    let context = zmq_interop::libzmq::Context::new();
    let handler = Socket::in_context(&context, Kind::Rep);
    handler.set_receive_timeout(FIVE);
    handler.bind(zmq_test_zap::ENDPOINT);
    let server = Socket::in_context(&context, Kind::Pull);
    server.set_plain_server();
    server.set_zap_domain(b"global");
    server.bind(&format!("ipc://{}", path.display()));
    let client = Socket::new(Kind::Push);
    client.set_plain_client(b"user", b"secret");
    client.connect_str(&format!("ipc://{}", path.display()));
    let request = handler.recv().expect("asked");
    String::from_utf8(request[3].clone()).unwrap()
}

#[cfg(any(target_os = "linux", target_os = "android"))]
#[test]
fn our_push_reaches_a_libzmq_pull_over_an_abstract_name() {
    let endpoint = format!("ipc://@zmq-interop-{}-to-libzmq", std::process::id());
    let pull = Socket::new(Kind::Pull);
    pull.set_receive_timeout(FIVE);
    pull.bind(&endpoint);
    let context = Context::new().unwrap();
    let mut push = context.socket::<Push>().unwrap();
    push.connect(&endpoint).unwrap();
    push.send("hello abstract libzmq").unwrap();
    assert_eq!(pull.recv().unwrap(), [b"hello abstract libzmq"]);
}

#[cfg(any(target_os = "linux", target_os = "android"))]
#[test]
fn a_libzmq_push_reaches_our_pull_over_an_abstract_name() {
    let endpoint = format!("ipc://@zmq-interop-{}-from-libzmq", std::process::id());
    let context = Context::new().unwrap();
    let mut pull = context.socket::<Pull>().unwrap();
    let bound = pull.bind(&endpoint).unwrap();
    assert!(matches!(bound, Endpoint::IpcAbstract(_)));
    let push = Socket::new(Kind::Push);
    push.connect(bound);
    push.send(&[b"hello abstract us"]).unwrap();
    assert_eq!(
        within(FIVE, move || pull.recv().unwrap()),
        Message::from("hello abstract us")
    );
}

/// Whether `path` is gone within a second.
fn removed(path: &std::path::Path) -> bool {
    let started = std::time::Instant::now();
    while path.exists() {
        if started.elapsed() > Duration::from_secs(1) {
            return false;
        }
        thread::sleep(Duration::from_millis(10));
    }
    true
}

/// libzmq removes the file of an `ipc://*` bind when its listener closes,
/// and no other.
#[test]
fn libzmq_leaves_the_socket_file_of_a_path_it_was_given() {
    let path = socket_path("left-by-libzmq");
    let pull = Socket::new(Kind::Pull);
    pull.bind(&format!("ipc://{}", path.display()));
    assert!(path.exists());
    // Its context goes with it, and so its listener.
    drop(pull);
    assert!(!removed(&path));
    std::fs::remove_file(path).unwrap();
}

#[test]
fn we_remove_the_socket_file_of_a_path_we_were_given() {
    let path = socket_path("removed-by-us");
    let context = Context::new().unwrap();
    let mut pull = context.socket::<Pull>().unwrap();
    pull.bind(format!("ipc://{}", path.display())).unwrap();
    assert!(path.exists());
    drop(pull);
    assert!(removed(&path));
}
