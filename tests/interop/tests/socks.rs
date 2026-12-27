//! What each library makes of a SOCKS5 proxy that does not connect it to
//! the peer: the peer was never reached, so nothing connected.

use std::io::{Read, Write};
use std::net::TcpListener;
use std::thread;
use std::time::Duration;

use zmq::{Context, EventKind, Push, Reconnect, SocketOptions, SocksProxy};
use zmq_interop::event_number;
use zmq_interop::libzmq::{self, Kind, Socket, option};

const FIVE: Duration = Duration::from_secs(5);
const MS: fn(u64) -> Duration = Duration::from_millis;
/// The proxy is asked for it and never connects to it.
const ENDPOINT: &str = "tcp://127.0.0.1:9";

/// Where a proxy lets each client down.
#[derive(Debug, Clone, Copy)]
enum Proxy {
    /// It has no method the client offers.
    TakesNoMethod,
    /// It answers that the peer refused the connection.
    Refuses,
    /// It closes without an answer.
    Leaves,
}

const PROXIES: [Proxy; 3] = [Proxy::TakesNoMethod, Proxy::Refuses, Proxy::Leaves];

impl Proxy {
    /// Its address. It serves until the process ends.
    fn start(self) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap().to_string();
        thread::spawn(move || {
            for client in listener.incoming() {
                let mut client = client.unwrap();
                // The client may be gone, its socket closed: not ours to
                // report.
                let mut serve = || {
                    client.read_exact(&mut [0; 3])?;
                    if let Self::TakesNoMethod = self {
                        return client.write_all(&[5, 0xff]);
                    }
                    client.write_all(&[5, 0])?;
                    client.read_exact(&mut [0; 10])?;
                    if let Self::Refuses = self {
                        client.write_all(&[5, 5, 0, 1, 0, 0, 0, 0, 0, 0])?;
                    }
                    Ok(())
                };
                let _: std::io::Result<()> = serve();
            }
        });
        address
    }
}

/// An event's number, and for a retry its interval in milliseconds.
type Seen = (u16, Option<u128>);

/// Three attempts and the retry that follows each.
const EVENTS: usize = 9;

/// libzmq removes its descriptor twice, and aborts, when a socket is closed
/// while it waits to try the proxy again: this one is left open.
fn theirs(proxy: Proxy, stop: i32) -> Vec<Seen> {
    let push = Socket::new(Kind::Push);
    push.set_bytes_option(option::SOCKS_PROXY, proxy.start().as_bytes());
    push.set_reconnect(20, 80);
    if stop != 0 {
        push.set_reconnect_stop(stop);
    }
    let monitor = push.monitor();
    push.connect_str(ENDPOINT);
    let seen = std::iter::from_fn(|| monitor.recv_timeout(FIVE))
        .take(EVENTS)
        .map(|(event, value)| {
            let retry = event == libzmq::EVENT_CONNECT_RETRIED;
            (event, retry.then_some(value.into()))
        })
        .collect();
    std::mem::forget((push, monitor));
    seen
}

fn ours(proxy: Proxy, set: impl FnOnce(&mut zmq::Socket<Push>)) -> Vec<Seen> {
    let context = Context::new().unwrap();
    let options = SocketOptions::new()
        .socks_proxy(SocksProxy::new(&proxy.start()).unwrap())
        .reconnect(Reconnect::Backoff {
            initial: MS(20),
            max: MS(80),
        });
    let mut push = context.socket_with::<Push>(options).unwrap();
    set(&mut push);
    let mut monitor = push.monitor();
    push.connect(ENDPOINT).unwrap();
    std::iter::from_fn(|| monitor.recv_timeout(FIVE).unwrap())
        .take(EVENTS)
        .map(|event| {
            let interval = match event.kind {
                EventKind::ConnectRetried { interval } => Some(interval.as_millis()),
                _ => None,
            };
            (event_number(&event.kind), interval)
        })
        .collect()
}

/// Each attempt closes, unconnected, and the retries back off.
#[test]
fn a_connection_the_proxy_does_not_make_is_never_told_of_as_connected() {
    let expected: Vec<Seen> = [20, 40, 80]
        .into_iter()
        .flat_map(|interval| {
            [
                (libzmq::EVENT_CONNECT_DELAYED, None),
                (libzmq::EVENT_CLOSED, None),
                (libzmq::EVENT_CONNECT_RETRIED, Some(interval)),
            ]
        })
        .collect();
    for proxy in PROXIES {
        assert_eq!(theirs(proxy, 0), expected, "libzmq, {proxy:?}");
        assert_eq!(ours(proxy, |_| {}), expected, "zmq-rs, {proxy:?}");
    }
}

/// No handshake was begun, so none has failed.
#[cfg(feature = "draft")]
#[test]
fn a_connection_the_proxy_does_not_make_is_tried_again_where_a_failed_handshake_is_not() {
    const HANDSHAKE_FAILED: i32 = 0x2;
    if !libzmq::has_drafts() {
        return;
    }
    for proxy in PROXIES {
        let retries = |seen: Vec<Seen>| seen.iter().filter(|seen| seen.1.is_some()).count();
        assert_eq!(
            retries(theirs(proxy, HANDSHAKE_FAILED)),
            3,
            "libzmq, {proxy:?}"
        );
        let ours = ours(proxy, |push| {
            push.set_reconnect_stop(zmq::ReconnectStop::default().handshake_failed(true));
        });
        assert_eq!(retries(ours), 3, "zmq-rs, {proxy:?}");
    }
}
