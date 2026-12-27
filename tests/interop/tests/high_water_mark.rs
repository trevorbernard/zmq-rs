//! How many messages a pipe takes before it is full, and when it has
//! room again, compared with libzmq over `inproc`, where a pipe's mark is
//! the sender's and the receiver's added together and nothing waits
//! anywhere else.

use std::time::Duration;

use zmq::{Context, Hwm, Pull, Push, SocketOptions};
use zmq_interop::libzmq::{self, Kind, Socket};

const FIVE: Duration = Duration::from_secs(5);

/// A step of a script run against a PUSH and a PULL joined over `inproc`.
#[derive(Debug, Clone, Copy)]
enum Step {
    /// Read this many messages.
    Read(usize),
    /// Set the PUSH's `ZMQ_SNDHWM`.
    SendMark(i32),
    /// Set the PULL's `ZMQ_RCVHWM`.
    RecvMark(i32),
}

/// How many messages libzmq's PUSH takes at once to begin with, and after
/// each of `steps`.
fn theirs(send: i32, recv: i32, steps: &[Step]) -> Vec<usize> {
    let context = libzmq::Context::new();
    let push = Socket::in_context(&context, Kind::Push);
    let pull = Socket::in_context(&context, Kind::Pull);
    push.set_hwm(send, send);
    pull.set_hwm(recv, recv);
    push.bind("inproc://marks");
    pull.connect_str("inproc://marks");
    let fill = || {
        // libzmq's socket hears from its peer only inside a call.
        let _ = push.events();
        std::iter::from_fn(|| push.send_now(&[b"x"]).ok()).count()
    };
    let mut taken = vec![fill()];
    for step in steps {
        match *step {
            Step::Read(count) => (0..count).for_each(|_| drop(pull.recv().expect("queued"))),
            Step::SendMark(mark) => push.set_hwm(mark, mark),
            Step::RecvMark(mark) => pull.set_hwm(mark, mark),
        }
        taken.push(fill());
    }
    taken
}

fn mark(mark: i32) -> Hwm {
    Hwm::from(usize::try_from(mark).unwrap())
}

/// As [`theirs`], of our PUSH.
fn ours(send: i32, recv: i32, steps: &[Step]) -> Vec<usize> {
    let context = Context::new().unwrap();
    let mut push = context
        .socket_with::<Push>(SocketOptions::new().send_hwm(mark(send)))
        .unwrap();
    let mut pull = context
        .socket_with::<Pull>(SocketOptions::new().recv_hwm(mark(recv)))
        .unwrap();
    push.bind("inproc://marks").unwrap();
    pull.connect("inproc://marks").unwrap();
    let fill =
        |push: &mut zmq::Socket<Push>| std::iter::from_fn(|| push.try_send("x").ok()).count();
    let mut taken = vec![fill(&mut push)];
    for step in steps {
        match *step {
            Step::Read(count) => (0..count).for_each(|_| {
                pull.recv_timeout(FIVE).unwrap().expect("queued");
            }),
            Step::SendMark(to) => push.set_send_hwm(mark(to)),
            Step::RecvMark(to) => pull.set_recv_hwm(mark(to)),
        }
        taken.push(fill(&mut push));
    }
    taken
}

/// A reader tells its writer how far it has got once in every half mark
/// of messages, so a full pipe has no room after one is read.
#[test]
fn a_full_pipe_has_room_again_once_half_its_mark_is_read_in_both() {
    let one_at_a_time = [Step::Read(1); 6];
    for (send, recv, expected) in [
        (1, 1, vec![2, 1, 1, 1, 1, 1, 1]),
        (2, 2, vec![4, 0, 2, 0, 2, 0, 2]),
        (3, 3, vec![6, 0, 0, 3, 0, 0, 3]),
        (4, 1, vec![5, 0, 0, 3, 0, 0, 3]),
    ] {
        assert_eq!(
            theirs(send, recv, &one_at_a_time),
            expected,
            "libzmq {send}+{recv}"
        );
        assert_eq!(
            ours(send, recv, &one_at_a_time),
            expected,
            "zmq-rs {send}+{recv}"
        );
    }
}

/// A mark lowered while messages are queued keeps them, and the pipe is
/// full until enough are read.
#[test]
fn a_mark_lowered_on_a_live_pipe_keeps_what_is_queued_in_both() {
    let one_at_a_time = [Step::Read(1); 5];
    let lowered_when_full = [&[Step::RecvMark(1)][..], &one_at_a_time].concat();
    let expected = [6, 0, 0, 0, 0, 2, 0];
    assert_eq!(theirs(3, 3, &lowered_when_full), expected, "libzmq");
    assert_eq!(ours(3, 3, &lowered_when_full), expected, "zmq-rs");

    let lowered_when_empty =
        [&[Step::Read(8), Step::SendMark(1)][..], &one_at_a_time[..4]].concat();
    let expected = [8, 8, 0, 0, 0, 0, 1];
    assert_eq!(theirs(4, 4, &lowered_when_empty), expected, "libzmq");
    assert_eq!(ours(4, 4, &lowered_when_empty), expected, "zmq-rs");
}

/// A Divergence, recorded in `docs/libzmq-compatibility.md`: libzmq's
/// pipe, once full, takes nothing more until its reader next says how
/// far it has got, whatever the mark has become since. Ours has the room
/// the new mark gives at once. What each then takes as messages are read
/// differs too.
#[test]
fn a_mark_raised_on_a_full_pipe_gives_room_at_once_where_libzmq_s_waits_for_a_read() {
    let raised = [Step::SendMark(3), Step::Read(1)];
    assert_eq!(theirs(1, 1, &raised), [2, 0, 3], "libzmq");
    assert_eq!(ours(1, 1, &raised), [2, 2, 0], "zmq-rs");
}

/// Part of the same Divergence. A PULL that raises its mark on a full
/// pipe moves the count at which libzmq's reader next says how far it has
/// got: here to 7, with 6 queued. So libzmq's pipe, emptied, takes
/// nothing ever again. Ours, emptied, has room.
#[test]
fn a_pipe_full_when_its_reader_raises_the_mark_stays_shut_once_emptied_in_libzmq_s_alone() {
    let raised_and_emptied = [Step::RecvMark(10), Step::Read(6)];
    assert_eq!(theirs(3, 3, &raised_and_emptied), [6, 0, 0], "libzmq");
    let raised_and_emptied = [Step::RecvMark(10), Step::Read(6), Step::Read(7)];
    assert_eq!(ours(3, 3, &raised_and_emptied), [6, 7, 0, 7], "zmq-rs");
}
