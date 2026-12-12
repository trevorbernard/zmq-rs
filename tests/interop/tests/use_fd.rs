//! A socket bound with a listener the application made, compared with
//! libzmq's `ZMQ_USE_FD`: where each says it is bound, that peers reach
//! it, that unbinding closes the listener, and that an IPC listener's
//! file is left for the application.
#![cfg(unix)]

use std::net::{SocketAddr, TcpListener, TcpStream};
use std::os::fd::IntoRawFd;
use std::os::unix::net::UnixListener;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use zmq::{Context, Pull, Push};
use zmq_interop::libzmq::{Kind, Socket, option};

const FIVE: Duration = Duration::from_secs(5);

/// What became of a listener a PULL was bound with.
#[derive(Debug, PartialEq)]
struct Bound {
    /// `ZMQ_LAST_ENDPOINT` after the bind.
    endpoint: String,
    /// Whether a PUSH of the other library reached it.
    reached: bool,
    /// Whether the listener was closed once unbound.
    closed: bool,
}

/// Whether nothing listens at `addr` any more, within [`FIVE`].
fn refuses(addr: SocketAddr) -> bool {
    let started = Instant::now();
    while started.elapsed() < FIVE {
        if TcpStream::connect(addr).is_err() {
            return true;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    false
}

fn theirs_tcp(listener: TcpListener) -> Bound {
    let addr = listener.local_addr().unwrap();
    let pull = Socket::new(Kind::Pull);
    pull.set_receive_timeout(FIVE);
    // libzmq takes the descriptor over, and closes it.
    pull.set(option::USE_FD, listener.into_raw_fd());
    // Its address is not used: the descriptor's is.
    pull.bind("tcp://127.0.0.1:*");
    let endpoint = pull.last_endpoint();

    let context = Context::new().unwrap();
    let mut push = context.socket::<Push>().unwrap();
    push.connect(format!("tcp://{addr}")).unwrap();
    push.send("job").unwrap();
    let reached = pull.recv().is_ok_and(|job| job == [b"job".to_vec()]);
    drop(push);

    pull.unbind(&endpoint);
    Bound {
        endpoint,
        reached,
        closed: refuses(addr),
    }
}

fn ours_tcp(listener: TcpListener) -> Bound {
    let addr = listener.local_addr().unwrap();
    let context = Context::new().unwrap();
    let mut pull = context.socket::<Pull>().unwrap();
    let bound = pull.bind_tcp_listener(listener).unwrap();
    let endpoint = pull.last_endpoint().unwrap().to_owned();
    assert_eq!(bound.to_string(), endpoint);

    let push = Socket::new(Kind::Push);
    push.connect(addr);
    push.send(&[b"job"]).unwrap();
    let reached = pull.recv_timeout(FIVE).unwrap() == Some(zmq::Message::from("job"));
    drop(push);

    pull.unbind(bound).unwrap();
    Bound {
        endpoint,
        reached,
        closed: refuses(addr),
    }
}

#[test]
fn a_socket_bound_with_a_tcp_listener_serves_it_and_closes_it_in_both() {
    for (who, bind) in [
        ("libzmq", theirs_tcp as fn(TcpListener) -> Bound),
        ("zmq-rs", ours_tcp),
    ] {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let expected = Bound {
            endpoint: format!("tcp://{}", listener.local_addr().unwrap()),
            reached: true,
            closed: true,
        };
        assert_eq!(bind(listener), expected, "{who}");
    }
}

fn socket_file(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("zmq-interop-use-fd-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    dir.join(name)
}

/// Whether a PUSH of the other library reached a PULL bound with a
/// listener at `path`, and whether the file was left once the PULL closed.
fn theirs_ipc(path: &Path) -> (bool, bool) {
    let listener = UnixListener::bind(path).unwrap();
    let pull = Socket::new(Kind::Pull);
    pull.set_receive_timeout(FIVE);
    pull.set(option::USE_FD, listener.into_raw_fd());
    pull.bind(&format!("ipc://{}", path.display()));

    let context = Context::new().unwrap();
    let mut push = context.socket::<Push>().unwrap();
    push.connect(format!("ipc://{}", path.display())).unwrap();
    push.send("job").unwrap();
    let reached = pull.recv().is_ok_and(|job| job == [b"job".to_vec()]);
    drop((push, pull));
    (reached, path.exists())
}

fn ours_ipc(path: &Path) -> (bool, bool) {
    let listener = UnixListener::bind(path).unwrap();
    let context = Context::new().unwrap();
    let mut pull = context.socket::<Pull>().unwrap();
    let bound = pull.bind_unix_listener(listener).unwrap();
    assert_eq!(bound.to_string(), format!("ipc://{}", path.display()));

    let push = Socket::new(Kind::Push);
    push.connect(bound);
    push.send(&[b"job"]).unwrap();
    let reached = pull.recv_timeout(FIVE).unwrap() == Some(zmq::Message::from("job"));
    drop((push, pull, context));
    (reached, path.exists())
}

#[test]
fn a_socket_bound_with_a_unix_listener_leaves_its_file_in_both() {
    let theirs = socket_file("theirs");
    assert_eq!(theirs_ipc(&theirs), (true, true), "libzmq");
    let ours = socket_file("ours");
    assert_eq!(ours_ipc(&ours), (true, true), "zmq-rs");
    for path in [theirs, ours] {
        std::fs::remove_file(path).unwrap();
    }
}
