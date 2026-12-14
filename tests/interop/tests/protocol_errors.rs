//! What a monitor is told of a peer that breaks the protocol, compared
//! with libzmq's: `ZMQ_EVENT_HANDSHAKE_FAILED_PROTOCOL` and its
//! `ZMQ_PROTOCOL_ERROR_*` value, or no event at all. A peer made of
//! `zmtp` runs the handshake and spoils one command of it, or one message
//! after it, and each library's socket is asked what it heard.

use std::io::Write;
use std::net::{SocketAddr, TcpStream};
use std::thread;
use std::time::{Duration, Instant};

use zmq::{
    Context, Credential, EventKind, HandshakeFailure, Keypair, Linger, Metadata, Monitor,
    PlainCredentials, Pull, SocketOptions, ZapReply,
};
use zmq_interop::libzmq::{self, Kind, Socket};
use zmq_interop::{Peer, Security, Tamper};
use zmq_test_zap::ZapHandler;
use zmtp::{Frame, Message, SecretKey, SocketType};

const SUCCEEDED: u16 = 0x1000;
const NO_DETAIL: u16 = 0x0800;
const PROTOCOL: u16 = 0x2000;
const AUTH: u16 = 0x4000;
const DISCONNECTED: u16 = 0x0200;

const UNEXPECTED: u32 = 0x1000_0001;
const SEQUENCE: u32 = 0x1000_0002;
const MALFORMED: u32 = 0x1000_0011;
const MALFORMED_MESSAGE: u32 = 0x1000_0012;
const MALFORMED_HELLO: u32 = 0x1000_0013;
const MALFORMED_INITIATE: u32 = 0x1000_0014;
const MALFORMED_ERROR: u32 = 0x1000_0015;
const MALFORMED_READY: u32 = 0x1000_0016;
const MALFORMED_WELCOME: u32 = 0x1000_0017;
const METADATA: u32 = 0x1000_0018;
const CRYPTOGRAPHIC: u32 = 0x1100_0001;
const MISMATCH: u32 = 0x1100_0002;

/// How long a socket is given to say how a handshake ended, and how long
/// one that has nothing to say is listened to.
const PATIENCE: Duration = Duration::from_secs(2);
const QUIET: Duration = Duration::from_millis(300);
/// How long a peer keeps its connection: past any wait for what its
/// socket says of it.
const HELD: Duration = Duration::from_secs(10);

/// The mechanism of the socket that is asked, and its side of it.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Asked {
    Null,
    PlainServer,
    PlainClient,
    CurveServer,
    CurveClient,
}

const SERVER: [u8; 32] = [7; 32];
const CLIENT: [u8; 32] = [9; 32];

fn keys(secret: [u8; 32]) -> Keypair {
    Keypair::from_secret(SecretKey::from_bytes(secret))
}

fn accepted() -> ZapReply {
    ZapReply::Ok {
        user_id: Frame::from("anyone"),
        metadata: Metadata::new(),
    }
}

fn credentials() -> PlainCredentials {
    PlainCredentials {
        username: Credential::new("admin").unwrap(),
        password: Credential::new("secret").unwrap(),
    }
}

/// The other side of `asked`'s mechanism.
fn counterpart(asked: Asked) -> Security {
    match asked {
        Asked::Null => Security::Null,
        Asked::PlainServer => Security::PlainClient(credentials()),
        Asked::PlainClient => Security::PlainServer {
            domain: Frame::new(),
            authenticate: Box::new(|_| accepted()),
        },
        Asked::CurveServer => Security::CurveClient {
            keypair: keys(CLIENT),
            server_key: keys(SERVER).public(),
        },
        Asked::CurveClient => Security::CurveServer {
            keypair: keys(SERVER),
            authenticate: Box::new(|_| accepted()),
        },
    }
}

/// What the peer does to the socket bound at the address it is given.
type Misdeed = Box<dyn FnOnce(SocketAddr) + Send>;

/// A handshake as `security`, of a `socket_type`, that `tamper` spoils.
fn handshake(security: fn() -> Security, socket_type: SocketType, tamper: Tamper) -> Misdeed {
    Box::new(move |addr| {
        // Kept until the socket has closed it or the handshake's time is up.
        let _ = Peer::connect_tampering(addr, socket_type, security(), tamper);
        thread::sleep(HELD);
    })
}

/// A whole handshake, then `message` as `tamper` leaves it, `times` over.
fn message_after(asked: Asked, times: usize, tamper: fn(&mut Vec<u8>)) -> Misdeed {
    Box::new(move |addr| {
        let untouched: Tamper = Box::new(|_, _| {});
        let mut peer =
            Peer::connect_tampering(addr, SocketType::Push, counterpart(asked), untouched)
                .expect("a handshake");
        let mut sent = Vec::new();
        peer.send_tampered(&Message::from("hello"), |out| {
            tamper(out);
            sent.clone_from(out);
        })
        .unwrap();
        for _ in 1..times {
            let _ = peer.send_tampered(&Message::from("hello"), |out| out.clone_from(&sent));
        }
        thread::sleep(HELD);
    })
}

/// These octets, and then the end of the connection.
fn octets(octets: Vec<u8>) -> Misdeed {
    Box::new(move |addr| {
        let mut stream = TcpStream::connect(addr).unwrap();
        stream.write_all(&octets).unwrap();
    })
}

/// These octets, and the end of the connection only once a handshake
/// has had time to complete.
fn lasting(octets: Vec<u8>) -> Misdeed {
    Box::new(move |addr| {
        let mut stream = TcpStream::connect(addr).unwrap();
        stream.write_all(&octets).unwrap();
        thread::sleep(QUIET);
    })
}

/// How a connection's handshake went, as the events that say so: each
/// one's `ZMQ_EVENT_*` number and its value, which is the protocol error
/// or the ZAP status. `after` is for a peer that completes its handshake
/// first, of which only what follows is kept.
struct Hearing {
    after: bool,
    heard: Vec<(u16, u32)>,
    until: Instant,
}

impl Hearing {
    fn new(after: bool) -> Self {
        Self {
            after,
            heard: Vec::new(),
            until: Instant::now() + PATIENCE,
        }
    }

    /// How long to wait for the next event.
    fn wait(&self) -> Duration {
        self.until.saturating_duration_since(Instant::now())
    }

    /// Takes an event, and says whether it is the last to wait for.
    fn hear(&mut self, event: u16, value: u32) -> bool {
        match event {
            SUCCEEDED if self.after => {
                // What a peer does after its handshake is not answered at once.
                self.until = Instant::now() + QUIET;
                false
            }
            SUCCEEDED => {
                self.heard.push((event, 0));
                true
            }
            NO_DETAIL => {
                self.heard.push((event, 0));
                false
            }
            PROTOCOL | AUTH => {
                self.heard.push((event, value));
                self.after
            }
            DISCONNECTED => true,
            _ => false,
        }
    }
}

fn theirs(asked: Asked, after: bool, misdeed: Misdeed) -> Vec<(u16, u32)> {
    let context = libzmq::Context::new();
    let _zap = (asked == Asked::PlainServer).then(|| libzmq::zap_handler(&context, "200", ""));
    let pull = Socket::in_context(&context, Kind::Pull);
    match asked {
        Asked::Null => {}
        Asked::PlainServer => pull.set_plain_server(),
        Asked::PlainClient => pull.set_plain_client(b"admin", b"secret"),
        Asked::CurveServer => pull.set_curve_server(keys(SERVER).secret().expose()),
        Asked::CurveClient => pull.set_curve_client(
            keys(CLIENT).public().as_bytes(),
            keys(CLIENT).secret().expose(),
            keys(SERVER).public().as_bytes(),
        ),
    }
    let monitor = pull.monitor();
    let addr = pull.bind_loopback();
    thread::spawn(move || misdeed(addr));
    let mut hearing = Hearing::new(after);
    while let Some((event, value)) = monitor.recv_timeout(hearing.wait()) {
        if hearing.hear(event, value) {
            break;
        }
    }
    hearing.heard
}

fn value(kind: &EventKind) -> u32 {
    match kind {
        EventKind::HandshakeFailed(HandshakeFailure::Protocol(error)) => error.code().number(),
        EventKind::HandshakeFailed(HandshakeFailure::Authentication { status }) => {
            u32::from(*status)
        }
        _ => 0,
    }
}

fn ours(asked: Asked, after: bool, misdeed: Misdeed) -> Vec<(u16, u32)> {
    let security = match asked {
        Asked::Null => zmq::Security::Null,
        Asked::PlainServer => zmq::Security::PlainServer,
        Asked::PlainClient => zmq::Security::PlainClient(credentials()),
        Asked::CurveServer => zmq::Security::curve_server(keys(SERVER)),
        Asked::CurveClient => zmq::Security::curve_client(keys(CLIENT), keys(SERVER).public()),
    };
    let context = Context::new().unwrap();
    let _zap = (asked == Asked::PlainServer).then(|| ZapHandler::serve(&context, |_| accepted()));
    let options = SocketOptions::new()
        .security(security)
        .linger(Linger::For(Duration::ZERO));
    let mut pull = context.socket_with::<Pull>(options).unwrap();
    let mut monitor: Monitor = pull.monitor();
    let bound = pull.bind("tcp://127.0.0.1:*").unwrap().to_string();
    let addr = bound.strip_prefix("tcp://").unwrap().parse().unwrap();
    thread::spawn(move || misdeed(addr));
    let mut hearing = Hearing::new(after);
    while let Ok(Some(event)) = monitor.recv_timeout(hearing.wait()) {
        let number = match event.kind {
            EventKind::Listening | EventKind::Accepted => continue,
            EventKind::Disconnected => DISCONNECTED,
            ref kind => zmq_interop::event_number(kind),
        };
        if hearing.hear(number, value(&event.kind)) {
            break;
        }
    }
    hearing.heard
}

/// Where the body of the first frame in `out` starts.
fn body(out: &[u8]) -> usize {
    if out[0] & 0x02 == 0 { 2 } else { 9 }
}

/// Makes the first frame's body its first `len` octets, or as many more
/// zeros as it lacks.
fn resize(out: &mut Vec<u8>, len: usize) {
    let start = body(out);
    out.resize(start + len, 0);
    if start == 2 {
        out[1] = u8::try_from(len).expect("a short frame");
    } else {
        out[1..9].copy_from_slice(&(len as u64).to_be_bytes());
    }
}

/// A short frame of `flags` that holds `content`.
fn frame(flags: u8, content: &[u8]) -> Vec<u8> {
    let mut out = vec![flags, u8::try_from(content.len()).expect("a short frame")];
    out.extend_from_slice(content);
    out
}

const COMMAND: u8 = 0x04;

/// Changes what the handshake's step `step` sends.
fn at(step: usize, change: impl Fn(&mut Vec<u8>) + Send + 'static) -> Tamper {
    Box::new(move |sent, out| {
        if sent == step {
            change(out);
        }
    })
}

fn untouched() -> Tamper {
    Box::new(|_, _| {})
}

/// The command by another name.
fn renamed(step: usize) -> Tamper {
    at(step, |out| {
        let name = body(out) + 1;
        out[name] = b'X';
    })
}

/// The command as a message frame.
fn as_message(step: usize) -> Tamper {
    at(step, |out| out[0] &= !COMMAND)
}

/// A name said to be longer than the command.
fn long_name(step: usize) -> Tamper {
    at(step, |out| {
        let start = body(out);
        out[start] = 0xff;
    })
}

/// The command's body cut, or filled with zeros, to `len` octets.
fn of_length(step: usize, len: usize) -> Tamper {
    at(step, move |out| resize(out, len))
}

fn shorter(step: usize, by: usize) -> Tamper {
    at(step, move |out| {
        let len = out.len() - body(out) - by;
        resize(out, len);
    })
}

fn longer(step: usize, by: usize) -> Tamper {
    at(step, move |out| {
        let len = out.len() - body(out) + by;
        resize(out, len);
    })
}

/// The last octet, which is of a box where there is one, changed.
fn flipped(step: usize) -> Tamper {
    at(step, |out| *out.last_mut().unwrap() ^= 1)
}

/// A ZMTP 3.1 greeting that names `mechanism`.
fn greeting(mechanism: &[u8]) -> Vec<u8> {
    let mut greeting = vec![0xff, 0, 0, 0, 0, 0, 0, 0, 1, 0x7f, 3, 1];
    greeting.extend_from_slice(mechanism);
    greeting.resize(64, 0);
    greeting
}

/// The greeting of a ZMTP 2.0 PUSH, and its identity.
fn zmtp2() -> Vec<u8> {
    vec![0xff, 0, 0, 0, 0, 0, 0, 0, 1, 0x7f, 1, 8, 0, 0]
}

/// This command in place of the step's.
fn instead(step: usize, command: &'static [u8]) -> Tamper {
    at(step, move |out| *out = frame(COMMAND, command))
}

struct Case {
    name: &'static str,
    asked: Asked,
    /// Whether the peer completes its handshake first.
    after: bool,
    misdeed: fn() -> Misdeed,
    theirs: Vec<(u16, u32)>,
    ours: Vec<(u16, u32)>,
}

/// A case both libraries answer alike.
fn case(name: &'static str, asked: Asked, misdeed: fn() -> Misdeed, both: &[(u16, u32)]) -> Case {
    Case {
        name,
        asked,
        after: false,
        misdeed,
        theirs: both.to_vec(),
        ours: both.to_vec(),
    }
}

/// A case they answer differently, which `docs/libzmq-compatibility.md`
/// lists.
fn differs(
    name: &'static str,
    asked: Asked,
    misdeed: fn() -> Misdeed,
    theirs: &[(u16, u32)],
    ours: &[(u16, u32)],
) -> Case {
    Case {
        ours: ours.to_vec(),
        ..case(name, asked, misdeed, theirs)
    }
}

const NOTHING: &[(u16, u32)] = &[];
const DONE: &[(u16, u32)] = &[(SUCCEEDED, 0)];

fn protocol(code: u32) -> [(u16, u32); 1] {
    [(PROTOCOL, code)]
}

/// Asks both libraries of every case at once, and holds each to what the
/// case says of it.
fn check(cases: Vec<Case>) {
    let answers: Vec<_> = thread::scope(|scope| {
        let asking: Vec<_> = cases
            .iter()
            .map(|case| {
                scope.spawn(|| {
                    (
                        theirs(case.asked, case.after, (case.misdeed)()),
                        ours(case.asked, case.after, (case.misdeed)()),
                    )
                })
            })
            .collect();
        asking
            .into_iter()
            .map(|asked| asked.join().unwrap())
            .collect()
    });
    let wrong: Vec<String> = cases
        .iter()
        .zip(answers)
        .filter(|(case, (theirs, ours))| *theirs != case.theirs || *ours != case.ours)
        .map(|(case, (theirs, ours))| {
            format!(
                "{}: libzmq {theirs:x?}, not {:x?}; zmq-rs {ours:x?}, not {:x?}",
                case.name, case.theirs, case.ours
            )
        })
        .collect();
    assert!(wrong.is_empty(), "{wrong:#?}");
}

macro_rules! peer {
    ($asked:expr, $socket_type:ident, $tamper:expr) => {
        || handshake(|| counterpart($asked), SocketType::$socket_type, $tamper)
    };
}

#[test]
fn a_null_peer_s_mistakes_are_told_as_libzmq_tells_them() {
    const NULL: Asked = Asked::Null;
    check(vec![
        case("a handshake", NULL, peer!(NULL, Push, untouched()), DONE),
        case(
            "READY by another name",
            NULL,
            peer!(NULL, Push, renamed(0)),
            &protocol(UNEXPECTED),
        ),
        case(
            "a name longer than the command",
            NULL,
            peer!(NULL, Push, long_name(0)),
            &protocol(UNEXPECTED),
        ),
        case(
            "a command of one octet",
            NULL,
            peer!(NULL, Push, instead(0, b"\x05")),
            &protocol(UNEXPECTED),
        ),
        case(
            "a command of none",
            NULL,
            peer!(NULL, Push, instead(0, b"")),
            &protocol(UNEXPECTED),
        ),
        case(
            "a command with no name",
            NULL,
            peer!(NULL, Push, instead(0, b"\x00abc")),
            &protocol(UNEXPECTED),
        ),
        case(
            "ERROR without a reason",
            NULL,
            peer!(NULL, Push, instead(0, b"\x05ERROR")),
            &protocol(MALFORMED_ERROR),
        ),
        case(
            "ERROR with half a reason",
            NULL,
            peer!(NULL, Push, instead(0, b"\x05ERROR\x09abc")),
            &protocol(MALFORMED_ERROR),
        ),
        case(
            "ERROR with a reason",
            NULL,
            peer!(NULL, Push, instead(0, b"\x05ERROR\x03abc")),
            NOTHING,
        ),
        case(
            "ERROR with a ZAP status",
            NULL,
            peer!(NULL, Push, instead(0, b"\x05ERROR\x03400")),
            &[(AUTH, 400)],
        ),
        case(
            "READY with half a property",
            NULL,
            peer!(NULL, Push, instead(0, b"\x05READY\x0bSocket-Type\x00\x00")),
            NOTHING,
        ),
        case(
            "READY without a socket type",
            NULL,
            peer!(NULL, Push, instead(0, b"\x05READY")),
            DONE,
        ),
        case(
            "a socket type that does not fit",
            NULL,
            peer!(NULL, Pull, untouched()),
            NOTHING,
        ),
        case(
            "a frame of 2^64 - 1 octets",
            NULL,
            peer!(
                NULL,
                Push,
                at(0, |out| *out =
                    vec![0x06, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff])
            ),
            NOTHING,
        ),
        case(
            "a PLAIN client",
            NULL,
            || octets(greeting(b"PLAIN")),
            &protocol(MISMATCH),
        ),
        case(
            "no ZMTP at all",
            NULL,
            || octets(b"GET / HTTP/1.1\r\nHost: x\r\n\r\n".to_vec()),
            &[(NO_DETAIL, 0)],
        ),
        case(
            "a ZMTP 2.0 peer that leaves at once",
            NULL,
            || octets(zmtp2()),
            &[(NO_DETAIL, 0)],
        ),
        // ZMTP 1.0 and 2.0 have no handshake for libzmq to tell of: such a
        // peer's never succeeds, and has failed when it leaves.
        case(
            "a ZMTP 2.0 peer that stays a while",
            NULL,
            || lasting(zmtp2()),
            &[(NO_DETAIL, 0)],
        ),
        case(
            "a ZMTP 1.0 peer that stays a while",
            NULL,
            || lasting(vec![0x01, 0x00]),
            &[(NO_DETAIL, 0)],
        ),
        differs(
            "READY with a property of no name",
            NULL,
            peer!(NULL, Push, instead(0, b"\x05READY\x00\x00\x00\x00\x00")),
            DONE,
            NOTHING,
        ),
        differs(
            "READY as a message",
            NULL,
            peer!(NULL, Push, as_message(0)),
            DONE,
            &protocol(UNEXPECTED),
        ),
    ]);
}

#[test]
fn a_plain_client_s_mistakes_are_told_as_libzmq_tells_them() {
    const PLAIN: Asked = Asked::PlainServer;
    check(vec![
        case("a handshake", PLAIN, peer!(PLAIN, Push, untouched()), DONE),
        case(
            "HELLO by another name",
            PLAIN,
            peer!(PLAIN, Push, renamed(0)),
            &protocol(UNEXPECTED),
        ),
        case(
            "HELLO an octet short",
            PLAIN,
            peer!(PLAIN, Push, shorter(0, 1)),
            &protocol(MALFORMED_HELLO),
        ),
        case(
            "HELLO an octet long",
            PLAIN,
            peer!(PLAIN, Push, longer(0, 1)),
            &protocol(MALFORMED_HELLO),
        ),
        case(
            "HELLO and no more",
            PLAIN,
            peer!(PLAIN, Push, instead(0, b"\x05HELLO")),
            &protocol(MALFORMED_HELLO),
        ),
        case(
            "HELLO with half a user name",
            PLAIN,
            peer!(PLAIN, Push, instead(0, b"\x05HELLO\x09ab")),
            &protocol(MALFORMED_HELLO),
        ),
        case(
            "HELLO without a password",
            PLAIN,
            peer!(PLAIN, Push, instead(0, b"\x05HELLO\x02ab")),
            &protocol(MALFORMED_HELLO),
        ),
        case(
            "a name longer than the command",
            PLAIN,
            peer!(PLAIN, Push, long_name(0)),
            &protocol(MALFORMED),
        ),
        case(
            "a command of one octet",
            PLAIN,
            peer!(PLAIN, Push, instead(0, b"\x05")),
            &protocol(MALFORMED),
        ),
        case(
            "INITIATE by another name",
            PLAIN,
            peer!(PLAIN, Push, renamed(1)),
            &protocol(UNEXPECTED),
        ),
        case(
            "HELLO again for INITIATE",
            PLAIN,
            peer!(PLAIN, Push, instead(1, b"\x05HELLO\x05admin\x06secret")),
            &protocol(UNEXPECTED),
        ),
        case(
            "INITIATE with half a property",
            PLAIN,
            peer!(
                PLAIN,
                Push,
                instead(1, b"\x08INITIATE\x0bSocket-Type\x00\x00")
            ),
            NOTHING,
        ),
        case(
            "a socket type that does not fit",
            PLAIN,
            peer!(PLAIN, Pull, untouched()),
            NOTHING,
        ),
        case(
            "a command with no name",
            PLAIN,
            peer!(PLAIN, Push, instead(0, b"\x00abc")),
            &protocol(UNEXPECTED),
        ),
        case("a ZMTP 2.0 peer", PLAIN, || octets(zmtp2()), NOTHING),
        differs(
            "HELLO as a message",
            PLAIN,
            peer!(PLAIN, Push, as_message(0)),
            DONE,
            &protocol(UNEXPECTED),
        ),
    ]);
}

#[test]
fn a_plain_server_s_mistakes_are_told_as_libzmq_tells_them() {
    const PLAIN: Asked = Asked::PlainClient;
    check(vec![
        case("a handshake", PLAIN, peer!(PLAIN, Push, untouched()), DONE),
        case(
            "WELCOME by another name",
            PLAIN,
            peer!(PLAIN, Push, renamed(0)),
            &protocol(UNEXPECTED),
        ),
        case(
            "WELCOME an octet long",
            PLAIN,
            peer!(PLAIN, Push, longer(0, 1)),
            &protocol(MALFORMED_WELCOME),
        ),
        case(
            "READY for WELCOME",
            PLAIN,
            peer!(PLAIN, Push, instead(0, b"\x05READY")),
            &protocol(UNEXPECTED),
        ),
        case(
            "a name longer than the command",
            PLAIN,
            peer!(PLAIN, Push, long_name(0)),
            &protocol(UNEXPECTED),
        ),
        case(
            "READY by another name",
            PLAIN,
            peer!(PLAIN, Push, renamed(1)),
            &protocol(UNEXPECTED),
        ),
        case(
            "READY with half a property",
            PLAIN,
            peer!(PLAIN, Push, instead(1, b"\x05READY\x0bSocket-Type\x00\x00")),
            &protocol(METADATA),
        ),
        case(
            "READY of a socket type that does not fit",
            PLAIN,
            peer!(
                PLAIN,
                Push,
                instead(1, b"\x05READY\x0bSocket-Type\x00\x00\x00\x04PULL")
            ),
            &protocol(METADATA),
        ),
        differs(
            "READY with a property of no name",
            PLAIN,
            peer!(PLAIN, Push, instead(1, b"\x05READY\x00\x00\x00\x00\x00")),
            DONE,
            &protocol(METADATA),
        ),
        differs(
            "WELCOME as a message",
            PLAIN,
            peer!(PLAIN, Push, as_message(0)),
            DONE,
            &protocol(UNEXPECTED),
        ),
        differs(
            "ERROR without a reason",
            PLAIN,
            peer!(PLAIN, Push, instead(0, b"\x05ERROR")),
            &protocol(UNEXPECTED),
            &protocol(MALFORMED_ERROR),
        ),
        differs(
            "ERROR with a reason",
            PLAIN,
            peer!(PLAIN, Push, instead(0, b"\x05ERROR\x03abc")),
            &protocol(UNEXPECTED),
            NOTHING,
        ),
        differs(
            "ERROR with a ZAP status",
            PLAIN,
            peer!(PLAIN, Push, instead(0, b"\x05ERROR\x03400")),
            &protocol(UNEXPECTED),
            &[(AUTH, 400)],
        ),
        case(
            "ERROR as libzmq spells it, without a reason",
            PLAIN,
            peer!(PLAIN, Push, instead(0, b"^RROR")),
            &protocol(MALFORMED_ERROR),
        ),
        case(
            "ERROR as libzmq spells it, with a reason",
            PLAIN,
            peer!(PLAIN, Push, instead(0, b"^RROR\x03abc")),
            NOTHING,
        ),
        case(
            "ERROR as libzmq spells it, with a ZAP status",
            PLAIN,
            peer!(PLAIN, Push, instead(0, b"^RROR\x03400")),
            &[(AUTH, 400)],
        ),
    ]);
}

#[test]
fn a_curve_client_s_mistakes_are_told_as_libzmq_tells_them() {
    const CURVE: Asked = Asked::CurveServer;
    check(vec![
        case("a handshake", CURVE, peer!(CURVE, Push, untouched()), DONE),
        case(
            "HELLO by another name",
            CURVE,
            peer!(CURVE, Push, renamed(0)),
            &protocol(UNEXPECTED),
        ),
        case(
            "HELLO an octet short",
            CURVE,
            peer!(CURVE, Push, shorter(0, 1)),
            &protocol(MALFORMED_HELLO),
        ),
        case(
            "HELLO an octet long",
            CURVE,
            peer!(CURVE, Push, longer(0, 1)),
            &protocol(MALFORMED_HELLO),
        ),
        case(
            "HELLO of another version",
            CURVE,
            peer!(
                CURVE,
                Push,
                at(0, |out| {
                    let version = body(out) + 6;
                    out[version] = 2;
                })
            ),
            &protocol(MALFORMED_HELLO),
        ),
        case(
            "HELLO with a box that does not open",
            CURVE,
            peer!(CURVE, Push, flipped(0)),
            &protocol(CRYPTOGRAPHIC),
        ),
        case(
            "a name longer than the command",
            CURVE,
            peer!(CURVE, Push, long_name(0)),
            &protocol(MALFORMED),
        ),
        case(
            "a command of one octet",
            CURVE,
            peer!(CURVE, Push, instead(0, b"\x05")),
            &protocol(MALFORMED),
        ),
        case(
            "INITIATE by another name",
            CURVE,
            peer!(CURVE, Push, renamed(1)),
            &protocol(UNEXPECTED),
        ),
        case(
            "HELLO again for INITIATE",
            CURVE,
            peer!(
                CURVE,
                Push,
                at(1, |out| {
                    let start = body(out);
                    out[start..start + 9].copy_from_slice(b"\x05HELLOxxx");
                })
            ),
            &protocol(UNEXPECTED),
        ),
        case(
            "INITIATE too short for its boxes",
            CURVE,
            peer!(CURVE, Push, shorter(1, 150)),
            &protocol(MALFORMED_INITIATE),
        ),
        case(
            "INITIATE with a box that does not open",
            CURVE,
            peer!(CURVE, Push, flipped(1)),
            &protocol(CRYPTOGRAPHIC),
        ),
        case(
            "INITIATE with a cookie that does not open",
            CURVE,
            peer!(
                CURVE,
                Push,
                at(1, |out| {
                    let cookie = body(out) + 9 + 20;
                    out[cookie] ^= 1;
                })
            ),
            &protocol(CRYPTOGRAPHIC),
        ),
        case(
            "a socket type that does not fit",
            CURVE,
            peer!(CURVE, Pull, untouched()),
            NOTHING,
        ),
        case(
            "a NULL peer",
            CURVE,
            || octets(greeting(b"NULL")),
            &protocol(MISMATCH),
        ),
        case(
            "a command with no name",
            CURVE,
            peer!(CURVE, Push, instead(0, b"\x00abc")),
            &protocol(UNEXPECTED),
        ),
        case("a ZMTP 2.0 peer", CURVE, || octets(zmtp2()), NOTHING),
        differs(
            "HELLO as a message",
            CURVE,
            peer!(CURVE, Push, as_message(0)),
            DONE,
            &protocol(UNEXPECTED),
        ),
    ]);
}

#[test]
fn a_curve_server_s_mistakes_are_told_as_libzmq_tells_them() {
    const CURVE: Asked = Asked::CurveClient;
    check(vec![
        case("a handshake", CURVE, peer!(CURVE, Push, untouched()), DONE),
        case(
            "WELCOME by another name",
            CURVE,
            peer!(CURVE, Push, renamed(0)),
            &protocol(UNEXPECTED),
        ),
        case(
            "WELCOME an octet short",
            CURVE,
            peer!(CURVE, Push, shorter(0, 1)),
            &protocol(CRYPTOGRAPHIC),
        ),
        case(
            "WELCOME an octet long",
            CURVE,
            peer!(CURVE, Push, longer(0, 1)),
            &protocol(CRYPTOGRAPHIC),
        ),
        case(
            "WELCOME with a box that does not open",
            CURVE,
            peer!(CURVE, Push, flipped(0)),
            &protocol(CRYPTOGRAPHIC),
        ),
        case(
            "a name longer than the command",
            CURVE,
            peer!(CURVE, Push, long_name(0)),
            &protocol(UNEXPECTED),
        ),
        case(
            "READY for WELCOME, too short for a box",
            CURVE,
            peer!(CURVE, Push, instead(0, b"\x05READY")),
            &protocol(MALFORMED_READY),
        ),
        case(
            "READY for WELCOME, long enough for one",
            CURVE,
            peer!(
                CURVE,
                Push,
                instead(0, b"\x05READY-------------------------")
            ),
            &protocol(CRYPTOGRAPHIC),
        ),
        case(
            "ERROR without a reason",
            CURVE,
            peer!(CURVE, Push, instead(0, b"\x05ERROR")),
            &protocol(MALFORMED_ERROR),
        ),
        case(
            "ERROR with half a reason",
            CURVE,
            peer!(CURVE, Push, instead(0, b"\x05ERROR\x09abc")),
            &protocol(MALFORMED_ERROR),
        ),
        case(
            "ERROR with a ZAP status",
            CURVE,
            peer!(CURVE, Push, instead(0, b"\x05ERROR\x03400")),
            &[(AUTH, 400)],
        ),
        case(
            "READY by another name",
            CURVE,
            peer!(CURVE, Push, renamed(1)),
            &protocol(UNEXPECTED),
        ),
        case(
            "READY an octet too short for a box",
            CURVE,
            peer!(CURVE, Push, of_length(1, 29)),
            &protocol(MALFORMED_READY),
        ),
        case(
            "READY just long enough for a box",
            CURVE,
            peer!(CURVE, Push, of_length(1, 31)),
            &protocol(CRYPTOGRAPHIC),
        ),
        case(
            "READY with a box that does not open",
            CURVE,
            peer!(CURVE, Push, flipped(1)),
            &protocol(CRYPTOGRAPHIC),
        ),
        case(
            "ERROR with a reason for READY",
            CURVE,
            peer!(CURVE, Push, instead(1, b"\x05ERROR\x03abc")),
            NOTHING,
        ),
        case(
            "a server of a socket type that does not fit",
            CURVE,
            peer!(CURVE, Pull, untouched()),
            NOTHING,
        ),
        differs(
            "WELCOME as a message",
            CURVE,
            peer!(CURVE, Push, as_message(0)),
            DONE,
            &protocol(UNEXPECTED),
        ),
    ]);
}

/// A case for a peer that completes its handshake, then sends a message
/// it has spoilt.
fn after(name: &'static str, asked: Asked, misdeed: fn() -> Misdeed, both: &[(u16, u32)]) -> Case {
    Case {
        after: true,
        ..case(name, asked, misdeed, both)
    }
}

macro_rules! message {
    ($asked:expr, $times:expr, $tamper:expr) => {
        || message_after($asked, $times, $tamper)
    };
}

fn curve_messages(asked: Asked, cases: &mut Vec<Case>) {
    macro_rules! each {
        ($name:expr, $times:expr, $tamper:expr, $both:expr) => {
            cases.push(match asked {
                Asked::CurveServer => after(
                    $name,
                    asked,
                    message!(Asked::CurveServer, $times, $tamper),
                    $both,
                ),
                _ => after(
                    $name,
                    asked,
                    message!(Asked::CurveClient, $times, $tamper),
                    $both,
                ),
            })
        };
    }
    each!("a message", 1, |_| {}, NOTHING);
    each!(
        "a message without the command flag",
        1,
        |out| out[0] &= !COMMAND,
        NOTHING
    );
    each!(
        "a box that does not open",
        1,
        |out| *out.last_mut().unwrap() ^= 1,
        &protocol(CRYPTOGRAPHIC)
    );
    each!(
        "MESSAGE by another name",
        1,
        |out| {
            let name = body(out) + 1;
            out[name] = b'X';
        },
        &protocol(UNEXPECTED)
    );
    each!(
        "another command",
        1,
        |out| *out = frame(COMMAND, b"\x04PING"),
        &protocol(UNEXPECTED)
    );
    each!("the same message twice", 2, |_| {}, &protocol(SEQUENCE));
    each!(
        "MESSAGE too short for a box",
        1,
        |out| resize(out, 20),
        &protocol(MALFORMED_MESSAGE)
    );
    each!(
        "a frame that is no command",
        1,
        |out| *out = frame(0, b"hello"),
        &protocol(MALFORMED)
    );
}

#[test]
fn a_curve_peer_s_mistakes_after_its_handshake_are_told_as_libzmq_tells_them() {
    let mut cases = Vec::new();
    curve_messages(Asked::CurveServer, &mut cases);
    curve_messages(Asked::CurveClient, &mut cases);
    check(cases);
}
