//! Options put back to their default on a live socket, compared with
//! libzmq's: the maximum message size (`ZMQ_MAXMSGSIZE` of -1),
//! heartbeats (`ZMQ_HEARTBEAT_IVL` of 0), keepalive probes
//! (`ZMQ_TCP_KEEPALIVE` of -1), the interface (`ZMQ_BINDTODEVICE` of nothing)
//! and the SOCKS proxy (`ZMQ_SOCKS_PROXY` of
//! nothing). Each is
//! tried with and without the reset, so that the reset is what is seen.

use std::net::TcpListener;
use std::thread;
use std::time::Duration;

use zmq::{Context, Dealer, Heartbeat, Linger, Pull, Push, SocketOptions, SocksProxy, Ttl};
use zmq_interop::libzmq::{Kind, Socket, option};
use zmq_interop::{Peer, Security};
use zmq_test_ports::free_port;
use zmtp::{Identity, Incoming, SocketType};

/// Long enough for what is not to come.
const QUIET: Duration = Duration::from_millis(300);

fn no_linger() -> SocketOptions {
    SocketOptions::new().linger(Linger::For(Duration::ZERO))
}

fn their_pull_takes_what_is_over_the_limit(reset: bool) -> bool {
    let pull = Socket::new(Kind::Pull);
    pull.set_max_message_size(10);
    if reset {
        pull.set_max_message_size(-1);
    }
    let push = Socket::new(Kind::Push);
    push.connect(pull.bind_loopback());
    push.send(&[&[0u8; 100]]).unwrap();
    pull.set_receive_timeout(QUIET);
    pull.recv().is_ok()
}

fn our_pull_takes_what_is_over_the_limit(reset: bool) -> bool {
    let context = Context::new().unwrap();
    let mut pull = context.socket_with::<Pull>(no_linger()).unwrap();
    pull.set_max_message_size(Some(10));
    if reset {
        pull.set_max_message_size(None);
    }
    let mut push = context.socket_with::<Push>(no_linger()).unwrap();
    push.connect(pull.bind("tcp://127.0.0.1:*").unwrap())
        .unwrap();
    push.send(vec![0u8; 100]).unwrap();
    pull.recv_timeout(QUIET).unwrap().is_some()
}

#[test]
fn a_maximum_message_size_can_be_taken_away_again_in_both() {
    for reset in [false, true] {
        assert_eq!(their_pull_takes_what_is_over_the_limit(reset), reset);
        assert_eq!(our_pull_takes_what_is_over_the_limit(reset), reset);
    }
}

fn accept(listener: &TcpListener) -> Peer {
    Peer::accept(
        listener,
        SocketType::Router,
        Identity::default(),
        Security::Null,
    )
    .unwrap()
}

const BEAT: Duration = Duration::from_millis(50);

/// Whether a PING comes before the first message, sent well after one
/// was due.
fn their_dealer_pings(reset: bool) -> bool {
    let listener = TcpListener::bind(free_port()).unwrap();
    let dealer = Socket::new(Kind::Dealer);
    dealer.set_heartbeat(BEAT, Duration::ZERO, Duration::ZERO);
    if reset {
        dealer.set_heartbeat(Duration::ZERO, Duration::ZERO, Duration::ZERO);
    }
    dealer.connect(listener.local_addr().unwrap());
    let mut peer = accept(&listener);
    thread::sleep(QUIET);
    dealer.send(&[b"first"]).unwrap();
    matches!(peer.recv().unwrap(), Incoming::Command(_))
}

fn our_dealer_pings(reset: bool) -> bool {
    let listener = TcpListener::bind(free_port()).unwrap();
    let context = Context::new().unwrap();
    let mut dealer = context.socket_with::<Dealer>(no_linger()).unwrap();
    dealer.set_heartbeat(Some(Heartbeat {
        interval: BEAT,
        timeout: Duration::ZERO,
        ttl: Ttl::ZERO,
    }));
    if reset {
        dealer.set_heartbeat(None);
    }
    dealer
        .connect(format!("tcp://{}", listener.local_addr().unwrap()))
        .unwrap();
    let mut peer = accept(&listener);
    thread::sleep(QUIET);
    dealer.send("first").unwrap();
    matches!(peer.recv().unwrap(), Incoming::Command(_))
}

#[test]
fn heartbeats_can_be_turned_off_again_in_both() {
    for reset in [false, true] {
        assert_eq!(their_dealer_pings(reset), !reset);
        assert_eq!(our_dealer_pings(reset), !reset);
    }
}

/// Whether what a PUSH sends arrives, by way of a proxy that never
/// answers unless that is taken away. A proxy that refuses the connection
/// is not tried: libzmq 4.3.5 aborts on one (`epoll.cpp:86`).
fn their_push_connects(reset: bool) -> bool {
    let silent = TcpListener::bind(free_port()).unwrap();
    let nowhere = silent.local_addr().unwrap().to_string();
    let pull = Socket::new(Kind::Pull);
    let push = Socket::new(Kind::Push);
    push.set_bytes_option(option::SOCKS_PROXY, nowhere.as_bytes());
    if reset {
        push.clear_option(option::SOCKS_PROXY);
    }
    push.connect(pull.bind_loopback());
    push.send(&[b"hello"]).unwrap();
    pull.set_receive_timeout(QUIET);
    pull.recv().is_ok()
}

fn our_push_connects(reset: bool) -> bool {
    let silent = TcpListener::bind(free_port()).unwrap();
    let nowhere = silent.local_addr().unwrap().to_string();
    let context = Context::new().unwrap();
    let mut pull = context.socket_with::<Pull>(no_linger()).unwrap();
    let mut push = context.socket_with::<Push>(no_linger()).unwrap();
    push.set_socks_proxy(Some(SocksProxy::new(&nowhere).unwrap()));
    if reset {
        push.set_socks_proxy(None);
    }
    push.connect(pull.bind("tcp://127.0.0.1:*").unwrap())
        .unwrap();
    push.send("hello").unwrap();
    pull.recv_timeout(QUIET).unwrap().is_some()
}

#[test]
fn a_socks_proxy_can_be_taken_away_again_in_both() {
    for reset in [false, true] {
        assert_eq!(their_push_connects(reset), reset);
        assert_eq!(our_push_connects(reset), reset);
    }
}

#[cfg(target_os = "linux")]
mod kernel {
    use std::process::Command;
    use std::time::Instant;

    use zmq::TcpKeepalive;

    use super::*;

    fn have_ss() -> bool {
        let have = Command::new("ss").arg("-V").output().is_ok();
        if !have {
            zmq_interop::skip("no `ss` to read a socket's options with");
        }
        have
    }

    /// The one line `ss` has for `args`, once it has one.
    fn listed(args: &[&str]) -> String {
        let until = Instant::now() + Duration::from_secs(5);
        loop {
            let output = Command::new("ss").args(args).output().expect("ss");
            let text = String::from_utf8(output.stdout).expect("text");
            if let [line] = text.lines().collect::<Vec<_>>()[..] {
                return line.to_owned();
            }
            assert!(Instant::now() < until, "{args:?}: {text:?}");
            thread::sleep(Duration::from_millis(20));
        }
    }

    /// Whether the connection made to `port` has a keepalive timer, once
    /// what it sent is acknowledged: until then `ss` shows the timer
    /// for sending it again.
    fn probes(port: u16) -> bool {
        let to = format!("dport = :{port}");
        let until = Instant::now() + Duration::from_secs(5);
        loop {
            let line = listed(&["-tnoH", "state", "established", &to]);
            if !line.contains("timer:(on,") {
                return line.contains("timer:(keepalive");
            }
            assert!(Instant::now() < until, "{line}");
            thread::sleep(Duration::from_millis(20));
        }
    }

    fn their_connection_is_probed(reset: bool) -> bool {
        let pull = Socket::new(Kind::Pull);
        let push = Socket::new(Kind::Push);
        push.set(option::TCP_KEEPALIVE, 1);
        if reset {
            push.set(option::TCP_KEEPALIVE, -1);
        }
        let addr = pull.bind_loopback();
        push.connect(addr);
        push.send(&[b"hello"]).unwrap();
        pull.recv().unwrap();
        probes(addr.port())
    }

    fn our_connection_is_probed(reset: bool) -> bool {
        let context = Context::new().unwrap();
        let mut pull = context.socket_with::<Pull>(no_linger()).unwrap();
        let mut push = context.socket_with::<Push>(no_linger()).unwrap();
        push.set_tcp_keepalive(Some(TcpKeepalive::default()));
        if reset {
            push.set_tcp_keepalive(None);
        }
        let bound = pull.bind("tcp://127.0.0.1:*").unwrap().to_string();
        push.connect(&bound).unwrap();
        push.send("hello").unwrap();
        pull.recv().unwrap();
        probes(bound.rsplit_once(':').unwrap().1.parse().unwrap())
    }

    #[test]
    fn keepalive_probes_can_be_left_to_the_system_again_in_both() {
        if !have_ss() {
            return;
        }
        for reset in [false, true] {
            assert_eq!(their_connection_is_probed(reset), !reset);
            assert_eq!(our_connection_is_probed(reset), !reset);
        }
    }

    /// An interface that is not there, which neither library can bind
    /// to: the libzmq of the dev shell binds to none at all.
    const NO_DEVICE: &str = "nosuchdev0";

    fn their_bind_is_made(reset: bool) -> bool {
        let pull = Socket::new(Kind::Pull);
        pull.set_bytes_option(option::BINDTODEVICE, NO_DEVICE.as_bytes());
        if reset {
            pull.clear_option(option::BINDTODEVICE);
        }
        pull.try_bind(&format!("tcp://{}", free_port())).is_ok()
    }

    fn our_bind_is_made(reset: bool) -> bool {
        let context = Context::new().unwrap();
        let mut pull = context.socket_with::<Pull>(no_linger()).unwrap();
        pull.set_bind_to_device(Some(NO_DEVICE));
        if reset {
            pull.set_bind_to_device(None);
        }
        pull.bind("tcp://127.0.0.1:*").is_ok()
    }

    #[test]
    fn an_interface_can_be_taken_away_again_in_both() {
        for reset in [false, true] {
            assert_eq!(their_bind_is_made(reset), reset);
            assert_eq!(our_bind_is_made(reset), reset);
        }
    }
}
