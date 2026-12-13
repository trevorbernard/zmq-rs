//! `zmq_poll` over a file descriptor, compared with libzmq's: which of
//! `ZMQ_POLLIN` and `ZMQ_POLLPRI` each reports of a TCP connection that is
//! quiet, has ordinary data, or has urgent data.
#![cfg(unix)]

use std::io::Write;
use std::net::{TcpListener, TcpStream};
use std::os::fd::AsFd;
use std::time::Duration;

use zmq::PollItem;
use zmq_interop::libzmq;

const BRIEFLY: Duration = Duration::from_millis(200);

/// macOS's `poll(2)` reports no urgent data, to either library:
/// measured on macOS 15, 2026-12-13, where `recv` with `MSG_OOB` had the
/// octet and `POLLPRI` and `POLLRDBAND` were never set.
const URGENT_IS_TOLD: bool = !cfg!(target_os = "macos");

/// A TCP connection to ourselves: what is written to the first is read
/// from the second.
fn tcp_pair() -> (TcpStream, TcpStream) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let ours = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
    let (theirs, _) = listener.accept().unwrap();
    (ours, theirs)
}

/// Whether `stream` is readable and whether it is a priority.
fn theirs(stream: &TcpStream) -> [bool; 2] {
    let events = libzmq::poll_fd(stream.as_fd(), libzmq::POLLIN | libzmq::POLLPRI, BRIEFLY);
    [events & libzmq::POLLIN != 0, events & libzmq::POLLPRI != 0]
}

fn ours(stream: &TcpStream) -> [bool; 2] {
    zmq::poll_timeout(
        [
            PollItem::fd_readable(stream.as_fd()).unwrap(),
            PollItem::fd_priority(stream.as_fd()).unwrap(),
        ],
        BRIEFLY,
    )
    .unwrap()
    .unwrap_or([false; 2])
}

#[test]
fn a_descriptor_is_a_priority_only_for_urgent_data_in_both() {
    let (mut sender, receiver) = tcp_pair();
    assert_eq!(theirs(&receiver), [false, false], "libzmq, quiet");
    assert_eq!(ours(&receiver), [false, false], "zmq-rs, quiet");

    libzmq::send_urgent(&sender, b'!');
    // Loopback delivers before the send returns on Linux; elsewhere it
    // may take a moment, which the wait covers.
    assert_eq!(theirs(&receiver), [false, URGENT_IS_TOLD], "libzmq, urgent");
    assert_eq!(ours(&receiver), [false, URGENT_IS_TOLD], "zmq-rs, urgent");

    let (mut sender_too, ordinary) = tcp_pair();
    sender_too.write_all(b"ordinary").unwrap();
    assert_eq!(theirs(&ordinary), [true, false], "libzmq, ordinary");
    assert_eq!(ours(&ordinary), [true, false], "zmq-rs, ordinary");

    sender.write_all(b"both").unwrap();
    assert_eq!(theirs(&receiver), [true, URGENT_IS_TOLD], "libzmq, both");
    assert_eq!(ours(&receiver), [true, URGENT_IS_TOLD], "zmq-rs, both");
}
