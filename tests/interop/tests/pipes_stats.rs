//! What a socket's monitor is told of its pipes when asked, compared with
//! libzmq's draft `zmq_socket_monitor_pipes_stats` and
//! `ZMQ_EVENT_PIPES_STATS`: when the question is refused, and what is
//! counted towards a peer and from it.
#![cfg(feature = "draft")]

use std::net::TcpListener;
use std::thread;
use std::time::Duration;

use zmq::{
    Context, EventKind, EventMask, Hwm, Monitor, PipesStatsError, Pull, Push, SocketOptions,
    SocketType,
};
use zmq_interop::libzmq::{self, EVENT_PIPES_STATS, Kind, MonitorV2, Socket};

const FIVE: Duration = Duration::from_secs(5);
/// Long enough for a handshake, or a question and its answer, over
/// loopback.
const SETTLE: Duration = Duration::from_millis(300);

/// What one `PIPES_STATS` event says, with an accepted peer's port left
/// out.
#[derive(Debug, PartialEq)]
struct Stats {
    local: String,
    remote: String,
    outbound: u64,
    inbound: u64,
}

impl Stats {
    fn new(local: &str, remote: &str, outbound: u64, inbound: u64) -> Self {
        Self {
            local: local.to_owned(),
            remote: remote.to_owned(),
            outbound,
            inbound,
        }
    }

    /// As [`new`](Self::new), of a peer accepted from loopback.
    fn accepted(local: &str, outbound: u64, inbound: u64) -> Self {
        Self::new(local, "tcp://127.0.0.1:*", outbound, inbound)
    }

    /// Leaves out the port of a `remote` that is not `known`.
    fn seen(local: String, remote: String, known: &str, outbound: u64, inbound: u64) -> Self {
        let remote = match remote.strip_prefix("tcp://127.0.0.1:") {
            Some(_) if remote != known => "tcp://127.0.0.1:*".to_owned(),
            _ => remote,
        };
        Self {
            local,
            remote,
            outbound,
            inbound,
        }
    }
}

/// Asks libzmq's `socket`, and collects what its monitor is told.
fn theirs_asked(socket: &Socket, monitor: &MonitorV2, known: &str) -> Vec<Stats> {
    // libzmq's socket acts on what its I/O thread tells it only inside a
    // call, such as this one.
    let _ = socket.events();
    socket.monitor_pipes_stats().expect("libzmq is asked");
    thread::sleep(SETTLE);
    let _ = socket.events();
    monitor
        .pipes_stats_until_quiet(SETTLE)
        .into_iter()
        .map(|stats| {
            Stats::seen(
                stats.local,
                stats.remote,
                known,
                stats.outbound,
                stats.inbound,
            )
        })
        .collect()
}

/// Asks our `socket`, and collects what its monitor is told.
fn ours_asked<T: SocketType>(
    socket: &mut zmq::Socket<T>,
    monitor: &mut Monitor,
    known: &str,
) -> Vec<Stats> {
    socket.monitor_pipes_stats().expect("zmq-rs is asked");
    let mut all = Vec::new();
    while let Some(event) = monitor.recv_timeout(SETTLE).unwrap() {
        let EventKind::PipesStats { outbound, inbound } = event.kind else {
            panic!("only pipes statistics were asked for: {event:?}");
        };
        all.push(Stats::seen(
            event.local.unwrap_or_default(),
            event.remote.unwrap_or_default(),
            known,
            outbound,
            inbound,
        ));
    }
    all
}

/// Why each library would not ask: with no monitor, with a monitor of
/// other events, and with a monitor of these but no pipes.
#[test]
fn the_question_is_refused_without_a_monitor_of_it_or_without_pipes_in_both() {
    let refusal = |socket: &Socket| {
        let err = socket.monitor_pipes_stats().expect_err("refused");
        match libzmq::errno(&err) {
            Some(libzmq::EINVAL) => PipesStatsError::NotMonitored,
            Some(libzmq::EAGAIN) => PipesStatsError::NoPipes,
            other => panic!("libzmq refused with {other:?}"),
        }
    };
    let unmonitored = Socket::new(Kind::Push);
    let others = Socket::new(Kind::Push);
    let _connects = others.monitor_v2_of(0x0001);
    let asked = Socket::new(Kind::Push);
    let _stats = asked.monitor_v2_of(EVENT_PIPES_STATS);
    let theirs = [refusal(&unmonitored), refusal(&others), refusal(&asked)];

    let context = Context::new().unwrap();
    let mut unmonitored = context.socket::<Push>().unwrap();
    let mut others = context.socket::<Push>().unwrap();
    let _connects = others.monitor_of(EventMask::CONNECTED);
    let mut asked = context.socket::<Push>().unwrap();
    let _stats = asked.monitor_of(EventMask::PIPES_STATS);
    let ours = [&mut unmonitored, &mut others, &mut asked]
        .map(|socket| socket.monitor_pipes_stats().expect_err("refused"));

    let expected = [
        PipesStatsError::NotMonitored,
        PipesStatsError::NotMonitored,
        PipesStatsError::NoPipes,
    ];
    assert_eq!(theirs, expected, "libzmq");
    assert_eq!(ours, expected, "zmq-rs");
}

/// An address on loopback where nothing listens.
fn nowhere() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    format!("tcp://{}", listener.local_addr().unwrap())
}

/// A connection not yet made has a pipe, which holds what was sent, and
/// no local address.
#[test]
fn a_connection_not_yet_made_reports_what_waits_for_it_in_both() {
    let endpoint = nowhere();
    let push = Socket::new(Kind::Push);
    push.set_hwm(4, 4);
    let monitor = push.monitor_v2_of(EVENT_PIPES_STATS);
    push.connect_str(&endpoint);
    for _ in 0..3 {
        push.send_now(&[b"waits"]).unwrap();
    }
    let theirs = theirs_asked(&push, &monitor, &endpoint);

    let endpoint_of_ours = nowhere();
    let context = Context::new().unwrap();
    let options = SocketOptions::new()
        .send_hwm(Hwm::from(4))
        .linger(zmq::Linger::For(Duration::ZERO));
    let mut push = context.socket_with::<Push>(options).unwrap();
    let mut monitor = push.monitor_of(EventMask::PIPES_STATS);
    push.connect(endpoint_of_ours.as_str()).unwrap();
    for _ in 0..3 {
        push.try_send("waits").unwrap();
    }
    let ours = ours_asked(&mut push, &mut monitor, &endpoint_of_ours);

    assert_eq!(theirs, [Stats::new("", &endpoint, 3, 0)], "libzmq");
    assert_eq!(ours, [Stats::new("", &endpoint_of_ours, 3, 0)], "zmq-rs");
}

/// What a PULL holds from its peer: counted from the last time its reader
/// passed half the high-water mark, so that reading one of three leaves
/// three, and reading two leaves one.
#[test]
fn what_waits_to_be_read_is_counted_from_the_last_low_water_mark_in_both() {
    let context = Context::new().unwrap();

    let pull = Socket::new(Kind::Pull);
    pull.set_hwm(4, 4);
    let monitor = pull.monitor_v2_of(EVENT_PIPES_STATS);
    let addr = pull.bind_loopback();
    let local = format!("tcp://{addr}");
    let mut push = context.socket::<Push>().unwrap();
    push.connect(local.as_str()).unwrap();
    for _ in 0..3 {
        push.send("job").unwrap();
    }
    pull.recv().expect("the first job");
    thread::sleep(SETTLE);
    let mut theirs = theirs_asked(&pull, &monitor, &local);
    pull.recv().expect("the second job");
    theirs.extend(theirs_asked(&pull, &monitor, &local));
    assert_eq!(
        theirs,
        [Stats::accepted(&local, 0, 3), Stats::accepted(&local, 0, 1)],
        "libzmq"
    );

    let options = SocketOptions::new().recv_hwm(Hwm::from(4));
    let mut pull = context.socket_with::<Pull>(options).unwrap();
    let mut monitor = pull.monitor_of(EventMask::PIPES_STATS);
    let local = pull.bind("tcp://127.0.0.1:*").unwrap().to_string();
    let push = Socket::new(Kind::Push);
    push.connect_str(&local);
    for _ in 0..3 {
        push.send(&[b"job"]).unwrap();
    }
    pull.recv_timeout(FIVE).unwrap().expect("the first job");
    thread::sleep(SETTLE);
    let mut ours = ours_asked(&mut pull, &mut monitor, &local);
    pull.recv_timeout(FIVE).unwrap().expect("the second job");
    ours.extend(ours_asked(&mut pull, &mut monitor, &local));
    assert_eq!(
        ours,
        [Stats::accepted(&local, 0, 3), Stats::accepted(&local, 0, 1)],
        "zmq-rs"
    );
}

/// Without a high-water mark the reader never says how far it has got,
/// so everything ever sent is counted, delivered or not.
#[test]
fn without_a_high_water_mark_everything_ever_sent_is_counted_in_both() {
    let context = Context::new().unwrap();

    let push = Socket::new(Kind::Push);
    push.set_hwm(0, 0);
    let monitor = push.monitor_v2_of(EVENT_PIPES_STATS);
    let addr = push.bind_loopback();
    let local = format!("tcp://{addr}");
    let mut pull = context.socket::<Pull>().unwrap();
    pull.connect(local.as_str()).unwrap();
    for _ in 0..5 {
        push.send(&[b"job"]).unwrap();
        pull.recv_timeout(FIVE).unwrap().expect("delivered");
    }
    let theirs = theirs_asked(&push, &monitor, &local);
    assert_eq!(theirs, [Stats::accepted(&local, 5, 0)], "libzmq");

    let options = SocketOptions::new().send_hwm(Hwm::from(0));
    let mut push = context.socket_with::<Push>(options).unwrap();
    let mut monitor = push.monitor_of(EventMask::PIPES_STATS);
    let local = push.bind("tcp://127.0.0.1:*").unwrap().to_string();
    let pull = Socket::new(Kind::Pull);
    pull.connect_str(&local);
    for _ in 0..5 {
        push.send_timeout("job", FIVE).unwrap();
        pull.recv().expect("delivered");
    }
    let ours = ours_asked(&mut push, &mut monitor, &local);
    assert_eq!(ours, [Stats::accepted(&local, 5, 0)], "zmq-rs");
}

/// A Gap, recorded in `docs/libzmq-compatibility.md`: libzmq reports an
/// `inproc` pipe too, with no addresses, and zmq-rs reports nothing for
/// one.
#[test]
fn libzmq_reports_an_inproc_pipe_and_zmq_rs_does_not() {
    let context = libzmq::Context::new();
    let push = Socket::in_context(&context, Kind::Push);
    let monitor = push.monitor_v2_of(EVENT_PIPES_STATS);
    push.bind("inproc://pipes-stats");
    let pull = Socket::in_context(&context, Kind::Pull);
    pull.connect_str("inproc://pipes-stats");
    for _ in 0..2 {
        push.send_now(&[b"job"]).unwrap();
    }
    push.monitor_pipes_stats().expect("libzmq is asked");
    // The PULL's thread answers for the pipe, inside a call.
    let _ = pull.events();
    assert_eq!(
        theirs_asked(&push, &monitor, ""),
        [Stats::new("", "", 2, 0)],
        "libzmq"
    );

    let context = Context::new().unwrap();
    let mut push = context.socket::<Push>().unwrap();
    let mut monitor = push.monitor_of(EventMask::PIPES_STATS);
    push.bind("inproc://pipes-stats").unwrap();
    let mut pull = context.socket::<Pull>().unwrap();
    pull.connect("inproc://pipes-stats").unwrap();
    for _ in 0..2 {
        push.try_send("job").unwrap();
    }
    assert_eq!(ours_asked(&mut push, &mut monitor, ""), [], "zmq-rs");
}
