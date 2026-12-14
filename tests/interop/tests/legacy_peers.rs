//! Our sockets against real old libzmqs: 2.2, which speaks ZMTP 1.0, 3.2,
//! which speaks ZMTP 2.0, and 4.1, which speaks ZMTP 3.0, so we speak each
//! protocol with the implementation that defined it. What a monitor hears
//! of each is compared with what libzmq 4.3's hears.
//!
//! Each runs as a process, `tests/interop/legacy/peer.c`, as two libzmqs
//! cannot share one. The Nix dev shell sets `ZMQ_LEGACY_PEER_2`,
//! `ZMQ_LEGACY_PEER_3` and `ZMQ_LEGACY_PEER_4` to them; without those,
//! the tests skip, or fail under `ZMQ_INTEROP_STRICT`.

use std::env;
use std::io::{BufRead, BufReader, Write};
use std::process::{Child, ChildStdin, Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, mpsc};
use std::thread;
use std::time::{Duration, Instant};

use zmq::{
    Context, Credential, Dealer, Identity, Keypair, Message, PlainCredentials, Pub, Pull, Push,
    Rep, Req, Router, RoutingId, Security, SocketOptions, Sub, XPub, XPubEvent, ZapCredentials,
    ZapReply,
};
use zmq_interop::libzmq as lib;
use zmq_test_ports::free_endpoint;
use zmq_test_zap::ZapHandler;

const FIVE: Duration = Duration::from_secs(5);

/// An old libzmq, by the release the peer was built against.
#[derive(Debug, Clone, Copy)]
enum Libzmq {
    /// libzmq 2.2, speaking ZMTP 1.0.
    V2,
    /// libzmq 3.2, speaking ZMTP 2.0.
    V3,
    /// libzmq 4.1, speaking ZMTP 3.0.
    V4,
}

impl Libzmq {
    fn variable(self) -> &'static str {
        match self {
            Self::V2 => "ZMQ_LEGACY_PEER_2",
            Self::V3 => "ZMQ_LEGACY_PEER_3",
            Self::V4 => "ZMQ_LEGACY_PEER_4",
        }
    }
}

/// A socket of an old libzmq in its own process, driven a line at a time.
struct Peer {
    child: Child,
    stdin: ChildStdin,
    lines: mpsc::Receiver<String>,
}

impl Peer {
    /// A `kind` socket of `libzmq` that binds or connects `endpoint`,
    /// with `options` such as `--identity <hex>`. `None`, saying so, if
    /// that peer was not built.
    fn start(
        libzmq: Libzmq,
        kind: &str,
        how: &str,
        endpoint: &str,
        options: &[&str],
    ) -> Option<Self> {
        let Some(path) = env::var_os(libzmq.variable()) else {
            zmq_interop::skip(&format!(
                "{} is not set; the Nix dev shell sets it",
                libzmq.variable()
            ));
            return None;
        };
        let mut child = Command::new(path)
            .args([kind, how, endpoint])
            .args(options)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .expect("the legacy peer starts");
        let stdin = child.stdin.take().expect("piped");
        let stdout = child.stdout.take().expect("piped");
        let (send, lines) = mpsc::channel();
        thread::spawn(move || {
            for line in BufReader::new(stdout).lines() {
                let Ok(line) = line else { break };
                if send.send(line).is_err() {
                    break;
                }
            }
        });
        let mut peer = Self {
            child,
            stdin,
            lines,
        };
        assert_eq!(peer.line(), "ready");
        Some(peer)
    }

    fn line(&mut self) -> String {
        let line = self
            .lines
            .recv_timeout(Duration::from_secs(10))
            .expect("the legacy peer answers");
        assert!(!line.starts_with("error"), "legacy peer: {line}");
        line
    }

    fn command(&mut self, command: &str) -> String {
        writeln!(self.stdin, "{command}").expect("the legacy peer reads");
        self.line()
    }

    fn send(&mut self, frames: &[&[u8]]) {
        let hex: Vec<String> = frames.iter().map(|frame| hex(frame)).collect();
        assert_eq!(self.command(&format!("send {}", hex.join(" "))), "sent");
    }

    /// The next message, or `None` after the peer's five-second timeout.
    fn recv(&mut self) -> Option<Message> {
        let line = self.command("recv");
        if line == "timeout" {
            return None;
        }
        let frames = line.strip_prefix("msg ").expect("a message");
        let frames: Vec<zmq::Frame> = frames.split(' ').map(unhex).map(zmq::Frame::from).collect();
        Some(Message::try_from(frames).expect("at least one frame"))
    }
}

impl Drop for Peer {
    fn drop(&mut self) {
        let _ = writeln!(self.stdin, "quit");
        let started = Instant::now();
        while started.elapsed() < Duration::from_secs(2) {
            if let Ok(Some(_)) = self.child.try_wait() {
                return;
            }
            thread::sleep(Duration::from_millis(10));
        }
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn hex(frame: &[u8]) -> String {
    if frame.is_empty() {
        return "-".to_owned();
    }
    frame.iter().map(|octet| format!("{octet:02x}")).collect()
}

fn unhex(hex: &str) -> Vec<u8> {
    if hex == "-" {
        return Vec::new();
    }
    (0..hex.len())
        .step_by(2)
        .map(|at| u8::from_str_radix(&hex[at..at + 2], 16).expect("hex"))
        .collect()
}

fn named(identity: &'static str) -> SocketOptions {
    SocketOptions::new().identity(Identity::new(identity).unwrap())
}

fn message(frames: &[&'static str]) -> Message {
    let frames: Vec<zmq::Frame> = frames
        .iter()
        .map(|&frame| zmq::Frame::from(frame))
        .collect();
    Message::try_from(frames).unwrap()
}

/// Runs each case against every old libzmq.
macro_rules! against_each {
    ($($case:ident),* $(,)?) => {
        mod libzmq2 {
            $(#[test] fn $case() { super::$case(super::Libzmq::V2) })*
        }
        mod libzmq3 {
            $(#[test] fn $case() { super::$case(super::Libzmq::V3) })*
        }
        mod libzmq4 {
            $(#[test] fn $case() { super::$case(super::Libzmq::V4) })*
        }
    };
}

against_each!(
    we_pull_from_an_old_push,
    an_old_pull_takes_from_our_push,
    our_req_asks_an_old_rep,
    an_old_req_asks_our_rep,
    our_router_answers_an_old_dealer_by_its_identity,
    an_old_router_answers_our_dealer_by_its_identity,
    an_old_sub_gets_only_its_topic_from_our_pub,
    our_sub_gets_only_its_topic_from_an_old_pub,
    an_old_peer_is_refused_where_we_require_security,
    heartbeats_reach_only_a_zmtp_3_0_application,
    a_monitor_hears_of_an_old_peer_it_accepted_as_libzmq_s_does,
    a_monitor_hears_of_an_old_peer_it_connected_to_as_libzmq_s_does,
);

/// A ZMTP 1.0 SUB never sends its subscriptions, so it is subscribed to
/// everything as it connects, and an XPUB waiting for subscriptions hears
/// that at once. Only libzmq 2.2 speaks ZMTP 1.0.
#[test]
fn our_xpub_hears_an_old_sub_subscribe_to_everything() {
    let endpoint = free_endpoint();
    let Some(_sub) = Peer::start(
        Libzmq::V2,
        "SUB",
        "bind",
        &endpoint,
        &["--subscribe", &hex(b"news")],
    ) else {
        return;
    };
    let context = Context::new().unwrap();
    let mut xpub = context.socket::<XPub>().unwrap();
    xpub.connect(&endpoint).unwrap();
    let (heard, event) = mpsc::channel();
    thread::spawn(move || heard.send(xpub.recv().unwrap()));
    assert_eq!(
        event.recv_timeout(FIVE).unwrap(),
        XPubEvent::Subscribe(zmq::Frame::new())
    );
}

/// Messages, multipart ones included, reach us, over a connection that
/// announced its socket type only if it speaks ZMTP 3.0: there is no READY
/// before it.
fn we_pull_from_an_old_push(libzmq: Libzmq) {
    let context = Context::new().unwrap();
    let mut pull = context.socket::<Pull>().unwrap();
    let endpoint = pull.bind(free_endpoint()).unwrap().to_string();
    let Some(mut push) = Peer::start(libzmq, "PUSH", "connect", &endpoint, &[]) else {
        return;
    };
    push.send(&[b"one"]);
    push.send(&[b"two", b"", b"parts"]);
    let first = pull.recv_timeout(FIVE).unwrap().expect("the first message");
    assert_eq!(first, message(&["one"]));
    let announced = match libzmq {
        Libzmq::V2 | Libzmq::V3 => None,
        Libzmq::V4 => Some(b"PUSH".as_slice()),
    };
    assert_eq!(first.property("Socket-Type"), announced);
    assert_eq!(
        first.property("Peer-Address"),
        Some(b"127.0.0.1".as_slice())
    );
    assert_eq!(
        pull.recv_timeout(FIVE).unwrap(),
        Some(message(&["two", "", "parts"]))
    );
}

fn an_old_pull_takes_from_our_push(libzmq: Libzmq) {
    let endpoint = free_endpoint();
    let Some(mut pull) = Peer::start(libzmq, "PULL", "bind", &endpoint, &[]) else {
        return;
    };
    let context = Context::new().unwrap();
    let mut push = context.socket::<Push>().unwrap();
    push.connect(&endpoint).unwrap();
    push.send("one").unwrap();
    push.send(message(&["two", "", "parts"])).unwrap();
    assert_eq!(pull.recv(), Some(message(&["one"])));
    assert_eq!(pull.recv(), Some(message(&["two", "", "parts"])));
}

fn our_req_asks_an_old_rep(libzmq: Libzmq) {
    let endpoint = free_endpoint();
    let Some(mut rep) = Peer::start(libzmq, "REP", "bind", &endpoint, &[]) else {
        return;
    };
    let context = Context::new().unwrap();
    let mut req = context.socket::<Req>().unwrap();
    req.connect(&endpoint).unwrap();
    let asking = thread::spawn(move || req.request("question"));
    assert_eq!(rep.recv(), Some(message(&["question"])));
    rep.send(&[b"answer"]);
    let reply = asking.join().unwrap().expect("a reply");
    assert_eq!(reply, message(&["answer"]));
}

fn an_old_req_asks_our_rep(libzmq: Libzmq) {
    let context = Context::new().unwrap();
    let mut rep = context.socket::<Rep>().unwrap();
    let endpoint = rep.bind(free_endpoint()).unwrap().to_string();
    let Some(mut req) = Peer::start(libzmq, "REQ", "connect", &endpoint, &[]) else {
        return;
    };
    req.send(&[b"question"]);
    let request = rep.recv_timeout(FIVE).unwrap().expect("the request");
    assert_eq!(request.body(), &message(&["question"]));
    request.reply("answer").unwrap();
    assert_eq!(req.recv(), Some(message(&["answer"])));
}

/// ZMTP 1.0 and 2.0 carry the identity in the greeting's first frame.
fn our_router_answers_an_old_dealer_by_its_identity(libzmq: Libzmq) {
    let context = Context::new().unwrap();
    let mut router = context.socket::<Router>().unwrap();
    let endpoint = router.bind(free_endpoint()).unwrap().to_string();
    let Some(mut dealer) = Peer::start(
        libzmq,
        "DEALER",
        "connect",
        &endpoint,
        &["--identity", &hex(b"old")],
    ) else {
        return;
    };
    dealer.send(&[b"hello"]);
    let (from, request) = router
        .recv_timeout(FIVE)
        .unwrap()
        .expect("the dealer's message");
    assert_eq!(from.as_bytes(), b"old");
    assert_eq!(request, message(&["hello"]));
    router
        .send(&RoutingId::new("old").unwrap(), "welcome")
        .unwrap();
    assert_eq!(dealer.recv(), Some(message(&["welcome"])));
}

fn an_old_router_answers_our_dealer_by_its_identity(libzmq: Libzmq) {
    let endpoint = free_endpoint();
    let Some(mut router) = Peer::start(libzmq, "ROUTER", "bind", &endpoint, &[]) else {
        return;
    };
    let context = Context::new().unwrap();
    let mut dealer = context.socket_with::<Dealer>(named("ours")).unwrap();
    dealer.connect(&endpoint).unwrap();
    dealer.send("hello").unwrap();
    assert_eq!(router.recv(), Some(message(&["ours", "hello"])));
    router.send(&[b"ours", b"welcome"]);
    assert_eq!(
        dealer.recv_timeout(FIVE).unwrap(),
        Some(message(&["welcome"]))
    );
}

/// Over ZMTP 1.0 the subscriber filters for itself, as it never tells us
/// what it wants; over 2.0 it sends its subscriptions and we filter.
/// Either way it gets only its topic.
fn an_old_sub_gets_only_its_topic_from_our_pub(libzmq: Libzmq) {
    let context = Context::new().unwrap();
    let mut publisher = context.socket::<Pub>().unwrap();
    let endpoint = publisher.bind(free_endpoint()).unwrap().to_string();
    let Some(mut sub) = Peer::start(
        libzmq,
        "SUB",
        "connect",
        &endpoint,
        &["--subscribe", &hex(b"news")],
    ) else {
        return;
    };
    let done = Arc::new(AtomicBool::new(false));
    let publishing = thread::spawn({
        let done = Arc::clone(&done);
        move || {
            let started = Instant::now();
            while !done.load(Ordering::Relaxed) && started.elapsed() < FIVE {
                publisher.send("sports: skipped").unwrap();
                publisher.send("news: wanted").unwrap();
                thread::sleep(Duration::from_millis(5));
            }
        }
    });
    for _ in 0..5 {
        assert_eq!(sub.recv(), Some(message(&["news: wanted"])));
    }
    done.store(true, Ordering::Relaxed);
    drop(sub);
    publishing.join().unwrap();
}

fn our_sub_gets_only_its_topic_from_an_old_pub(libzmq: Libzmq) {
    let endpoint = free_endpoint();
    let Some(mut publisher) = Peer::start(libzmq, "PUB", "bind", &endpoint, &[]) else {
        return;
    };
    let context = Context::new().unwrap();
    let mut sub = context.socket::<Sub>().unwrap();
    sub.subscribe("news");
    sub.connect(&endpoint).unwrap();
    let mut received = Vec::new();
    let started = Instant::now();
    while received.len() < 5 {
        assert!(started.elapsed() < FIVE, "got {received:?}");
        publisher.send(&[b"sports: skipped"]);
        publisher.send(&[b"news: wanted"]);
        if let Some(message) = sub.recv_timeout(Duration::from_millis(10)).unwrap() {
            received.push(message);
        }
    }
    assert!(received.iter().all(|m| *m == message(&["news: wanted"])));
}

/// RFC 37: a peer speaking ZMTP 1.0 or 2.0 has no security handshake, so
/// where a mechanism other than NULL is required its connection MUST be
/// closed, as that of a ZMTP 3.0 peer that offers NULL is. Nothing it
/// sends arrives.
fn an_old_peer_is_refused_where_we_require_security(libzmq: Libzmq) {
    let context = Context::new().unwrap();
    let _handler = ZapHandler::accepting(&context, "anyone");
    let mut pull = context
        .socket_with::<Pull>(SocketOptions::new().security(Security::PlainServer))
        .unwrap();
    let endpoint = pull.bind(free_endpoint()).unwrap().to_string();
    let Some(mut push) = Peer::start(libzmq, "PUSH", "connect", &endpoint, &[]) else {
        return;
    };
    push.send(&[b"unauthenticated"]);
    assert_eq!(pull.recv_timeout(Duration::from_millis(500)).unwrap(), None);
}

const HANDSHAKE_FAILED_NO_DETAIL: u16 = 0x0800;
const QUIET: Duration = Duration::from_millis(300);

/// What `events` say of a handshake and of a connection's end.
fn of_the_handshake(events: impl IntoIterator<Item = u16>) -> Vec<u16> {
    events
        .into_iter()
        .filter(|event| {
            matches!(
                *event,
                HANDSHAKE_FAILED_NO_DETAIL
                    | lib::EVENT_HANDSHAKE_SUCCEEDED
                    | 0x2000
                    | 0x4000
                    | lib::EVENT_DISCONNECTED
            )
        })
        .collect()
}

fn ours_during(monitor: &mut zmq::Monitor, window: Duration) -> Vec<u16> {
    let until = Instant::now() + window;
    let events = std::iter::from_fn(|| {
        let left = until.checked_duration_since(Instant::now())?;
        monitor.recv_timeout(left).ok()?
    })
    .map(|event| zmq_interop::event_number(&event.kind));
    of_the_handshake(events.collect::<Vec<_>>())
}

fn theirs_during(monitor: &lib::Monitor, window: Duration) -> Vec<u16> {
    of_the_handshake(monitor.during(window).into_iter().map(|(event, _)| event))
}

/// As [`ours_during`], until the connection's end is told or five
/// seconds pass.
fn ours_until_gone(monitor: &mut zmq::Monitor) -> Vec<u16> {
    let until = Instant::now() + FIVE;
    let mut gone = false;
    let events = std::iter::from_fn(|| {
        let left = until.checked_duration_since(Instant::now())?;
        let event = (!gone).then(|| monitor.recv_timeout(left).ok()?)??;
        gone = event.kind == zmq::EventKind::Disconnected;
        Some(zmq_interop::event_number(&event.kind))
    });
    of_the_handshake(events.collect::<Vec<_>>())
}

/// As [`theirs_during`], until the connection's end is told or five
/// seconds pass.
fn theirs_until_gone(monitor: &lib::Monitor) -> Vec<u16> {
    let until = Instant::now() + FIVE;
    let mut gone = false;
    let events = std::iter::from_fn(|| {
        let left = until.checked_duration_since(Instant::now())?;
        let (event, _) = (!gone).then(|| monitor.recv_timeout(left))??;
        gone = event == lib::EVENT_DISCONNECTED;
        Some(event)
    });
    of_the_handshake(events.collect::<Vec<_>>())
}

/// What a monitor hears of a peer's handshake while its messages flow,
/// and then once it has gone: libzmq tells of a security handshake, which
/// ZMTP 1.0 and 2.0 have none of, so an old peer's never succeeds and has
/// failed when the peer leaves.
fn told_of(libzmq: Libzmq) -> [Vec<u16>; 2] {
    match libzmq {
        Libzmq::V2 | Libzmq::V3 => [
            vec![],
            vec![HANDSHAKE_FAILED_NO_DETAIL, lib::EVENT_DISCONNECTED],
        ],
        Libzmq::V4 => [
            vec![lib::EVENT_HANDSHAKE_SUCCEEDED],
            vec![lib::EVENT_DISCONNECTED],
        ],
    }
}

fn a_monitor_hears_of_an_old_peer_it_accepted_as_libzmq_s_does(libzmq: Libzmq) {
    let endpoint = free_endpoint();
    let pull = lib::Socket::new(lib::Kind::Pull);
    pull.set_receive_timeout(FIVE);
    let monitor = pull.monitor();
    pull.bind(&endpoint);
    let Some(mut push) = Peer::start(libzmq, "PUSH", "connect", &endpoint, &[]) else {
        return;
    };
    push.send(&[b"one"]);
    assert_eq!(pull.recv().unwrap(), [b"one"]);
    let flowing = theirs_during(&monitor, QUIET);
    drop(push);
    let theirs = [flowing, theirs_until_gone(&monitor)];

    let context = Context::new().unwrap();
    let mut pull = context.socket::<Pull>().unwrap();
    let mut monitor = pull.monitor();
    let endpoint = pull.bind(free_endpoint()).unwrap().to_string();
    let mut push = Peer::start(libzmq, "PUSH", "connect", &endpoint, &[]).expect("as before");
    push.send(&[b"one"]);
    assert_eq!(pull.recv_timeout(FIVE).unwrap(), Some(message(&["one"])));
    let flowing = ours_during(&mut monitor, QUIET);
    drop(push);
    let ours = [flowing, ours_until_gone(&mut monitor)];

    assert_eq!(theirs, told_of(libzmq), "libzmq");
    assert_eq!(ours, told_of(libzmq), "zmq-rs");
}

fn a_monitor_hears_of_an_old_peer_it_connected_to_as_libzmq_s_does(libzmq: Libzmq) {
    let endpoint = free_endpoint();
    let Some(mut pull) = Peer::start(libzmq, "PULL", "bind", &endpoint, &[]) else {
        return;
    };
    let push = lib::Socket::new(lib::Kind::Push);
    let monitor = push.monitor();
    push.connect_str(&endpoint);
    push.send(&[b"one"]).unwrap();
    assert_eq!(pull.recv(), Some(message(&["one"])));
    let flowing = theirs_during(&monitor, QUIET);
    drop(pull);
    let theirs = [flowing, theirs_until_gone(&monitor)];

    let endpoint = free_endpoint();
    let mut pull = Peer::start(libzmq, "PULL", "bind", &endpoint, &[]).expect("as before");
    let context = Context::new().unwrap();
    let mut push = context.socket::<Push>().unwrap();
    let mut monitor = push.monitor();
    push.connect(&endpoint).unwrap();
    push.send("one").unwrap();
    assert_eq!(pull.recv(), Some(message(&["one"])));
    let flowing = ours_during(&mut monitor, QUIET);
    drop(pull);
    let ours = [flowing, ours_until_gone(&mut monitor)];

    assert_eq!(theirs, told_of(libzmq), "libzmq");
    assert_eq!(ours, told_of(libzmq), "zmq-rs");
}

/// No protocol before ZMTP 3.1 has PING. libzmq sends none to a ZMTP 1.0
/// or 2.0 peer, but does to a ZMTP 3.0 one, whose application is handed
/// each as a message; and so do we. Either way our own messages arrive.
fn heartbeats_reach_only_a_zmtp_3_0_application(libzmq: Libzmq) {
    let beat = Duration::from_millis(20);
    let heartbeat = zmq::Heartbeat {
        interval: beat,
        timeout: beat * 5,
        ttl: zmq::Ttl::try_from(beat * 10).unwrap(),
    };
    for ours in [false, true] {
        let endpoint = free_endpoint();
        let Some(mut pull) = Peer::start(libzmq, "PULL", "bind", &endpoint, &[]) else {
            return;
        };
        let context = Context::new().unwrap();
        let mut send: Box<dyn FnMut(&'static str)> = if ours {
            let mut push = context
                .socket_with::<Push>(SocketOptions::new().heartbeat(heartbeat))
                .unwrap();
            push.connect(&endpoint).unwrap();
            Box::new(move |body| push.send(body).unwrap())
        } else {
            let push = zmq_interop::libzmq::Socket::new(zmq_interop::libzmq::Kind::Push);
            push.set_heartbeat(heartbeat.interval, heartbeat.timeout, beat * 10);
            push.connect_str(&endpoint);
            Box::new(move |body| push.send(&[body.as_bytes()]).unwrap())
        };
        send("before");
        // Long enough for several heartbeats.
        thread::sleep(beat * 4);
        send("after");
        let mut pings = 0;
        let mut bodies = Vec::new();
        while bodies.len() < 2 {
            let received = pull.recv().expect("a message or a PING");
            if received == [&b"\x04PING\x00\x02"[..]] {
                pings += 1;
            } else {
                bodies.push(received);
            }
        }
        assert_eq!(bodies, [message(&["before"]), message(&["after"])]);
        assert_eq!(
            pings > 0,
            matches!(libzmq, Libzmq::V4),
            "{pings} PINGs from {}",
            if ours { "us" } else { "libzmq" }
        );
    }
}

/// A ZMTP 3.0 SUB sends its subscriptions as messages, having no
/// SUBSCRIBE command, and takes ours the same way.
#[test]
fn subscriptions_cross_zmtp_3_0_as_messages() {
    let context = Context::new().unwrap();
    let mut xpub = context.socket::<XPub>().unwrap();
    let endpoint = xpub.bind(free_endpoint()).unwrap().to_string();
    let Some(_sub) = Peer::start(
        Libzmq::V4,
        "SUB",
        "connect",
        &endpoint,
        &["--subscribe", &hex(b"news")],
    ) else {
        return;
    };
    assert_eq!(
        xpub.recv_timeout(FIVE).unwrap(),
        Some(XPubEvent::Subscribe(zmq::Frame::from("news")))
    );

    let endpoint = free_endpoint();
    let mut old_xpub = Peer::start(Libzmq::V4, "XPUB", "bind", &endpoint, &[]).unwrap();
    let mut sub = context.socket::<Sub>().unwrap();
    sub.subscribe("news");
    sub.connect(&endpoint).unwrap();
    assert_eq!(old_xpub.recv(), Some(Message::from(&b"\x01news"[..])));
}

/// A ZAP handler of ours that accepts everyone as `user_id`, and what it
/// was shown.
fn accept_all(
    context: &Context,
    user_id: &'static str,
) -> (ZapHandler, mpsc::Receiver<ZapCredentials>) {
    let (seen, shown) = mpsc::channel();
    let handler = ZapHandler::serve(context, move |request| {
        let _ = seen.send(request.credentials.clone());
        ZapReply::Ok {
            user_id: zmq::Frame::from(user_id),
            metadata: zmq::Metadata::new(),
        }
    });
    (handler, shown)
}

fn admin() -> PlainCredentials {
    PlainCredentials {
        username: Credential::new("admin").unwrap(),
        password: Credential::new("hunter2").unwrap(),
    }
}

#[test]
fn plain_over_zmtp_3_0() {
    // Ours is the client.
    let endpoint = free_endpoint();
    let Some(mut pull) = Peer::start(
        Libzmq::V4,
        "PULL",
        "bind",
        &endpoint,
        &["--plain-server", "01"],
    ) else {
        return;
    };
    let context = Context::new().unwrap();
    let mut push = context
        .socket_with::<Push>(SocketOptions::new().security(Security::PlainClient(admin())))
        .unwrap();
    push.connect(&endpoint).unwrap();
    push.send("to the old server").unwrap();
    assert_eq!(pull.recv(), Some(message(&["to the old server"])));

    // Ours is the server.
    let (_handler, shown) = accept_all(&context, "admin");
    let mut pull = context
        .socket_with::<Pull>(SocketOptions::new().security(Security::PlainServer))
        .unwrap();
    let endpoint = pull.bind(free_endpoint()).unwrap().to_string();
    let mut push = Peer::start(
        Libzmq::V4,
        "PUSH",
        "connect",
        &endpoint,
        &[
            "--plain-username",
            &hex(b"admin"),
            "--plain-password",
            &hex(b"hunter2"),
        ],
    )
    .unwrap();
    push.send(&[b"from the old client"]);
    assert_eq!(
        pull.recv_timeout(FIVE).unwrap(),
        Some(message(&["from the old client"]))
    );
    assert_eq!(shown.try_recv(), Ok(ZapCredentials::Plain(admin())));
}

#[test]
fn curve_over_zmtp_3_0() {
    let (server, client) = (Keypair::generate(), Keypair::generate());
    let (server_key, client_key) = (server.public(), client.public());

    // Ours is the client.
    let endpoint = free_endpoint();
    let Some(mut pull) = Peer::start(
        Libzmq::V4,
        "PULL",
        "bind",
        &endpoint,
        &[
            "--curve-server",
            "01",
            "--curve-secretkey",
            &hex(server.secret().expose()),
        ],
    ) else {
        return;
    };
    let context = Context::new().unwrap();
    let ours = Security::curve_client(Keypair::generate(), server_key);
    let mut push = context
        .socket_with::<Push>(SocketOptions::new().security(ours))
        .unwrap();
    push.connect(&endpoint).unwrap();
    push.send("to the old server").unwrap();
    assert_eq!(pull.recv(), Some(message(&["to the old server"])));

    // Ours is the server.
    let (_handler, shown) = accept_all(&context, "old");
    let secret = hex(client.secret().expose());
    let ours = Security::curve_server(server);
    let mut pull = context
        .socket_with::<Pull>(SocketOptions::new().security(ours))
        .unwrap();
    let endpoint = pull.bind(free_endpoint()).unwrap().to_string();
    let mut push = Peer::start(
        Libzmq::V4,
        "PUSH",
        "connect",
        &endpoint,
        &[
            "--curve-publickey",
            &hex(client_key.as_bytes()),
            "--curve-secretkey",
            &secret,
            "--curve-serverkey",
            &hex(server_key.as_bytes()),
        ],
    )
    .unwrap();
    push.send(&[b"from the old client"]);
    assert_eq!(
        pull.recv_timeout(FIVE).unwrap(),
        Some(message(&["from the old client"]))
    );
    assert_eq!(shown.try_recv(), Ok(ZapCredentials::Curve(client_key)));
}
