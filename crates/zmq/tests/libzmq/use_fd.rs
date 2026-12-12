//! libzmq's `tests/test_use_fd.cpp`: a socket bound with a listener the
//! application made, over TCP and over IPC. `ZMQ_USE_FD` names the
//! listener's descriptor before `zmq_bind`; here the listener is handed to
//! `bind_tcp_listener` or `bind_unix_listener`.
//!
//! The SNDMORE sends of `test_client_server` have no port: a CLIENT's and a
//! SERVER's `send` take one `Frame`.
#![cfg(unix)]

use std::net::TcpListener;
use std::os::unix::net::UnixListener;
use std::path::PathBuf;

use zmq::{Context, Endpoint, Pair, Rep, Req, Socket, SocketType};

use crate::support::{bounce_pair, bounce_req_rep};

/// What makes the listener and binds `socket` with it, as the C test's
/// `pre_allocate_sock_fun_t`. Also where an IPC listener left its file.
type PreAllocate<T> = fn(&mut Socket<T>) -> (Endpoint, Option<PathBuf>);

fn pre_allocate_sock_tcp<T: SocketType>(socket: &mut Socket<T>) -> (Endpoint, Option<PathBuf>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    (socket.bind_tcp_listener(listener).unwrap(), None)
}

fn pre_allocate_sock_ipc<T: SocketType>(socket: &mut Socket<T>) -> (Endpoint, Option<PathBuf>) {
    let dir = std::env::temp_dir().join(format!(
        "zmq-use-fd-{}-{:?}",
        std::process::id(),
        std::thread::current().id()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("socket");
    let listener = UnixListener::bind(&path).unwrap();
    (socket.bind_unix_listener(listener).unwrap(), Some(path))
}

/// As the C test's `unlink (ipc_endpoint)`, which must succeed: the file
/// is the application's to remove.
fn unlink(left: Option<PathBuf>) {
    if let Some(path) = left {
        std::fs::remove_file(&path).expect("the listener's file is still there");
        std::fs::remove_dir(path.parent().unwrap()).unwrap();
    }
}

fn test_req_rep(pre_allocate: PreAllocate<Rep>) {
    let context = Context::new().unwrap();
    let mut sb = context.socket::<Rep>().unwrap();
    let (endpoint, left) = pre_allocate(&mut sb);
    let mut sc = context.socket::<Req>().unwrap();
    sc.connect(endpoint).unwrap();

    let sc = bounce_req_rep(&mut sb, sc);

    drop((sc, sb));
    unlink(left);
}

fn test_pair(pre_allocate: PreAllocate<Pair>) {
    let context = Context::new().unwrap();
    let mut sb = context.socket::<Pair>().unwrap();
    let (endpoint, left) = pre_allocate(&mut sb);
    let mut sc = context.socket::<Pair>().unwrap();
    sc.connect(endpoint).unwrap();

    bounce_pair(&mut sb, &mut sc);

    drop((sc, sb));
    unlink(left);
}

#[cfg(feature = "draft")]
fn test_client_server(pre_allocate: PreAllocate<zmq::Server>) {
    use zmq::Frame;

    use crate::support::{FIVE, within};

    let context = Context::new().unwrap();
    let mut sb = context.socket::<zmq::Server>().unwrap();
    let (endpoint, left) = pre_allocate(&mut sb);
    let mut sc = context.socket::<zmq::Client>().unwrap();
    sc.connect(endpoint).unwrap();

    sc.send(vec![1]).unwrap();
    let (routing_id, frame, mut sb) = within(FIVE, move || {
        let (id, frame) = sb.recv().unwrap();
        (id, frame, sb)
    });
    assert_eq!(frame, Frame::from(vec![1]));

    sb.send(routing_id, vec![2]).unwrap();
    let (frame, sc) = within(FIVE, move || (sc.recv().unwrap(), sc));
    assert_eq!(frame, Frame::from(vec![2]));

    drop((sc, sb));
    unlink(left);
}

#[test]
fn req_rep_tcp() {
    test_req_rep(pre_allocate_sock_tcp);
}

#[test]
fn pair_tcp() {
    test_pair(pre_allocate_sock_tcp);
}

#[cfg(feature = "draft")]
#[test]
fn client_server_tcp() {
    test_client_server(pre_allocate_sock_tcp);
}

#[test]
fn req_rep_ipc() {
    test_req_rep(pre_allocate_sock_ipc);
}

#[test]
fn pair_ipc() {
    test_pair(pre_allocate_sock_ipc);
}

#[cfg(feature = "draft")]
#[test]
fn client_server_ipc() {
    test_client_server(pre_allocate_sock_ipc);
}
