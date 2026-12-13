//! What a TCP socket is given, compared with libzmq: the kernel's buffers
//! (`ZMQ_SNDBUF`, `ZMQ_RCVBUF`), read back with `ss`, and how long a
//! connect may go unanswered (`ZMQ_CONNECT_TIMEOUT`), through both
//! libraries' monitors.
//!
//! Linux only: `ss` reads the buffers, and no other system here leaves
//! a connect to a full listener unanswered.
#![cfg(target_os = "linux")]

use std::time::{Duration, Instant};

use zmq::{Context, Linger, Monitor, Push, Reconnect, SocketOptions};
use zmq_interop::libzmq::{self, Kind, Socket, option};
use zmq_test_ports::Unanswering;

const TIMEOUT: Duration = Duration::from_millis(150);
/// Long enough to tell a retry from the attempt before it.
const RETRY: Duration = Duration::from_millis(700);
/// The system gives up a connect only after minutes.
const WELL_PAST_THE_TIMEOUT: Duration = Duration::from_millis(600);

fn unanswering() -> Option<Unanswering> {
    let unanswering = Unanswering::new();
    if unanswering.is_none() {
        zmq_interop::skip("the system answers a connect to a full listener");
    }
    unanswering
}

fn millis(duration: Duration) -> i32 {
    i32::try_from(duration.as_millis()).unwrap()
}

/// A libzmq PUSH connecting to `endpoint`, with `timeout` if any, and its
/// monitor.
fn their_push(
    endpoint: &str,
    timeout: Option<Duration>,
    proxy: Option<&str>,
) -> (Socket, libzmq::Monitor) {
    let push = Socket::new(Kind::Push);
    push.set_reconnect(millis(RETRY), 0);
    if let Some(timeout) = timeout {
        push.set(option::CONNECT_TIMEOUT, millis(timeout));
    }
    if let Some(proxy) = proxy {
        push.set_bytes_option(option::SOCKS_PROXY, proxy.as_bytes());
    }
    let monitor = push.monitor();
    push.connect_str(endpoint);
    (push, monitor)
}

fn our_push(
    endpoint: &str,
    timeout: Option<Duration>,
    proxy: Option<&str>,
) -> (zmq::Socket<Push>, Monitor) {
    let mut options = SocketOptions::new()
        .linger(Linger::For(Duration::ZERO))
        .reconnect(Reconnect::Fixed { interval: RETRY });
    if let Some(timeout) = timeout {
        options = options.connect_timeout(timeout);
    }
    if let Some(proxy) = proxy {
        options = options.socks_proxy(zmq::SocksProxy::new(proxy).unwrap());
    }
    let mut push = Context::new()
        .unwrap()
        .socket_with::<Push>(options)
        .unwrap();
    let monitor = push.monitor();
    push.connect(endpoint).unwrap();
    (push, monitor)
}

/// What became of one attempt to connect: the events up to the retry
/// that ends it, as libzmq numbers them, or all that came within the
/// window; and when it was given up, if it was.
#[derive(Debug, PartialEq)]
struct Attempt {
    events: Vec<u16>,
    given_up_after: Option<Duration>,
}

impl Attempt {
    fn of(mut next: impl FnMut(Duration) -> Option<u16>, window: Duration) -> Self {
        let started = Instant::now();
        let mut attempt = Self {
            events: Vec::new(),
            given_up_after: None,
        };
        while let Some(left) = window.checked_sub(started.elapsed()) {
            let Some(event) = next(left.max(Duration::from_millis(1))) else {
                break;
            };
            attempt.events.push(event);
            match event {
                libzmq::EVENT_CLOSED => attempt.given_up_after = Some(started.elapsed()),
                libzmq::EVENT_CONNECT_RETRIED => break,
                _ => {}
            }
        }
        attempt
    }

    fn theirs(monitor: &libzmq::Monitor, window: Duration) -> Self {
        Self::of(
            |left| monitor.recv_timeout(left).map(|(event, _)| event),
            window,
        )
    }

    fn ours(monitor: &mut Monitor, window: Duration) -> Self {
        Self::of(
            |left| {
                let event = monitor.recv_timeout(left).unwrap()?;
                Some(zmq_interop::event_number(&event.kind))
            },
            window,
        )
    }
}

#[test]
fn both_give_up_an_unanswered_connect_after_the_timeout() {
    let Some(unanswering) = unanswering() else {
        return;
    };
    let endpoint = unanswering.endpoint();
    let (_theirs, their_monitor) = their_push(&endpoint, Some(TIMEOUT), None);
    let theirs = Attempt::theirs(&their_monitor, Duration::from_secs(5));
    let (_ours, mut our_monitor) = our_push(&endpoint, Some(TIMEOUT), None);
    let ours = Attempt::ours(&mut our_monitor, Duration::from_secs(5));
    assert_eq!(ours.events, theirs.events);
    assert_eq!(
        theirs.events,
        [
            libzmq::EVENT_CONNECT_DELAYED,
            libzmq::EVENT_CLOSED,
            libzmq::EVENT_CONNECT_RETRIED
        ]
    );
    for (who, attempt) in [("libzmq", theirs), ("we", ours)] {
        let after = attempt.given_up_after.unwrap();
        assert!(
            (TIMEOUT..TIMEOUT * 3).contains(&after),
            "{who} gave up after {after:?}"
        );
    }
}

/// Under way is all either says of it.
fn left_to_the_system() -> Attempt {
    Attempt {
        events: vec![libzmq::EVENT_CONNECT_DELAYED],
        given_up_after: None,
    }
}

#[test]
fn both_leave_an_unanswered_connect_to_the_system_without_a_timeout() {
    let Some(unanswering) = unanswering() else {
        return;
    };
    let endpoint = unanswering.endpoint();
    for timeout in [None, Some(Duration::ZERO)] {
        let (_theirs, their_monitor) = their_push(&endpoint, timeout, None);
        let (_ours, mut our_monitor) = our_push(&endpoint, timeout, None);
        let theirs = Attempt::theirs(&their_monitor, WELL_PAST_THE_TIMEOUT);
        let ours = Attempt::ours(&mut our_monitor, WELL_PAST_THE_TIMEOUT);
        assert_eq!(theirs, left_to_the_system());
        assert_eq!(ours, left_to_the_system());
    }
}

/// libzmq's SOCKS connecter has no connect timer.
#[test]
fn neither_times_a_connect_to_a_socks_proxy() {
    let Some(unanswering) = unanswering() else {
        return;
    };
    let proxy = unanswering.addr().to_string();
    let endpoint = "tcp://127.0.0.1:5555";
    let (_theirs, their_monitor) = their_push(endpoint, Some(TIMEOUT), Some(&proxy));
    let (_ours, mut our_monitor) = our_push(endpoint, Some(TIMEOUT), Some(&proxy));
    let theirs = Attempt::theirs(&their_monitor, WELL_PAST_THE_TIMEOUT);
    let ours = Attempt::ours(&mut our_monitor, WELL_PAST_THE_TIMEOUT);
    assert_eq!(theirs, left_to_the_system());
    assert_eq!(ours, left_to_the_system());
}

mod buffers {
    use std::process::Command;
    use std::time::{Duration, Instant};

    use zmq::{Context, Pull, Push, SocketOptions};
    use zmq_interop::libzmq::{Kind, Socket, option};

    const SEND: usize = 24 * 1024;
    const RECV: usize = 40 * 1024;

    /// The receive and send buffers, `ss`'s `rb` and `tb`, of each TCP
    /// socket `ss` lists for `args`.
    fn buffers(args: &[&str]) -> Vec<(u32, u32)> {
        let output = Command::new("ss").args(args).output().expect("ss");
        let text = String::from_utf8(output.stdout).expect("text");
        text.lines()
            .filter_map(|line| line.trim().strip_prefix("skmem:("))
            .map(|memory| {
                let field = |name: &str| {
                    memory
                        .split(',')
                        .find_map(|field| field.strip_prefix(name)?.parse().ok())
                        .unwrap_or_else(|| panic!("{name} in {memory}"))
                };
                (field("rb"), field("tb"))
            })
            .collect()
    }

    /// The buffers of the listener on `port`, of the connection it
    /// accepted and of the connection made to it, once there is one.
    fn observed(port: u16) -> [(u32, u32); 3] {
        let (from, to) = (format!("sport = :{port}"), format!("dport = :{port}"));
        let until = Instant::now() + Duration::from_secs(5);
        loop {
            let listener = buffers(&["-ltnmH", &from]);
            let accepted = buffers(&["-tnmH", "state", "established", &from]);
            let connected = buffers(&["-tnmH", "state", "established", &to]);
            if let ([listener], [accepted], [connected]) =
                (&listener[..], &accepted[..], &connected[..])
            {
                return [*listener, *accepted, *connected];
            }
            assert!(
                Instant::now() < until,
                "{listener:?} {accepted:?} {connected:?}"
            );
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    fn have_ss() -> bool {
        let have = Command::new("ss").arg("-V").output().is_ok();
        if !have {
            zmq_interop::skip("no `ss` to read a socket's buffers with");
        }
        have
    }

    fn theirs(sizes: Option<(usize, usize)>) -> [(u32, u32); 3] {
        let (pull, push) = (Socket::new(Kind::Pull), Socket::new(Kind::Push));
        if let Some((send, recv)) = sizes {
            for socket in [&pull, &push] {
                socket.set(option::SNDBUF, i32::try_from(send).unwrap());
                socket.set(option::RCVBUF, i32::try_from(recv).unwrap());
            }
        }
        let addr = pull.bind_loopback();
        push.connect_str(&format!("tcp://{addr}"));
        push.send(&[b"hello"]).unwrap();
        pull.recv().unwrap();
        observed(addr.port())
    }

    fn ours(sizes: Option<(usize, usize)>) -> [(u32, u32); 3] {
        let options = || match sizes {
            Some((send, recv)) => SocketOptions::new().send_buffer(send).recv_buffer(recv),
            None => SocketOptions::new(),
        };
        let context = Context::new().unwrap();
        let mut pull = context.socket_with::<Pull>(options()).unwrap();
        let mut push = context.socket_with::<Push>(options()).unwrap();
        let bound = pull.bind("tcp://127.0.0.1:*").unwrap();
        push.connect(&bound).unwrap();
        push.send("hello").unwrap();
        pull.recv().unwrap();
        observed(bound.tcp_addr().unwrap().port())
    }

    #[test]
    fn a_socket_s_buffers_are_those_libzmq_gives_it() {
        if !have_ss() {
            return;
        }
        let [theirs_tuned, ours_tuned] = [theirs(Some((SEND, RECV))), ours(Some((SEND, RECV)))];
        assert_eq!(ours_tuned, theirs_tuned);
        // The listener's are told from the system's, which a connection's
        // do not hold still to be compared with.
        let [theirs_plain, ours_plain] = [theirs(None), ours(None)];
        assert_eq!(ours_plain[0], theirs_plain[0]);
        assert_ne!(ours_tuned[0].0, ours_plain[0].0);
        assert_ne!(ours_tuned[0].1, ours_plain[0].1);
        // Each is its own, and the accepted connection has its listener's.
        assert_ne!(ours_tuned[0].0, ours_tuned[0].1);
        assert_eq!(ours_tuned[1], ours_tuned[0]);
        assert_eq!(ours_tuned[2], ours_tuned[0]);
    }

    #[test]
    fn buffers_set_on_a_socket_are_for_binds_made_after() {
        if !have_ss() {
            return;
        }
        let context = Context::new().unwrap();
        let mut pull = context.socket::<Pull>().unwrap();
        let port = |pull: &mut zmq::Socket<Pull>| {
            pull.bind("tcp://127.0.0.1:*")
                .unwrap()
                .tcp_addr()
                .unwrap()
                .port()
        };
        let listener = |port: u16| buffers(&["-ltnmH", &format!("sport = :{port}")])[0];
        let plain = listener(port(&mut pull));
        pull.set_send_buffer(Some(SEND));
        pull.set_recv_buffer(Some(RECV));
        let tuned = listener(port(&mut pull));
        assert_ne!(tuned.0, plain.0);
        assert_ne!(tuned.1, plain.1);
        assert_eq!(listener(port(&mut pull)), tuned, "kept until changed");
        pull.set_send_buffer(None);
        pull.set_recv_buffer(None);
        assert_eq!(listener(port(&mut pull)), plain, "the system's again");
    }
}
