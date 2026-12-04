//! The ZAP handler socket at `inproc://zeromq.zap.01`, compared with
//! libzmq's: what a server sends its handler, and when each mechanism
//! asks one, with a handler bound or none, a domain or none, enforced or
//! not. Each case runs with libzmq's sockets and with ours, and the same
//! is expected of both.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use zmq::{
    Context, Credential, Identity, Keypair, Linger, Message, PlainCredentials, Pull, Push, Rep,
    Security, SocketOptions, ZapDomain, ZapReply,
};
use zmq_interop::libzmq::{self, Kind, Socket};
use zmq_test_ports::free_endpoint;
use zmq_test_zap::{ENDPOINT, ZapHandler};

/// libzmq's `ZMQ_ZAP_ENFORCE_DOMAIN`.
const ZMQ_ZAP_ENFORCE_DOMAIN: i32 = 93;

/// How long a client that should be refused is given to get through.
const BRIEFLY: Duration = Duration::from_millis(400);
const FIVE: Duration = Duration::from_secs(5);

const DOMAIN: &str = "global";
const USERNAME: &str = "admin";
const PASSWORD: &str = "secret";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Mechanism {
    Null,
    Plain,
    Curve,
}

/// A server's configuration and its context's handler.
#[derive(Debug, Clone, Copy)]
struct Case {
    mechanism: Mechanism,
    /// Whether a handler is bound, and if so whether it accepts.
    handler: Option<bool>,
    domain: bool,
    enforce: bool,
}

/// What came of a client connecting and sending a message.
#[derive(Debug, PartialEq, Eq)]
struct Outcome {
    /// The handler was sent a request.
    asked: bool,
    /// The client's message reached the server.
    through: bool,
}

impl Case {
    /// libzmq's rules, from `null_mechanism.cpp`, `plain_server.cpp` and
    /// `curve_server.cpp`.
    fn expected(self) -> Outcome {
        let wants_handler = match self.mechanism {
            Mechanism::Null => self.domain,
            Mechanism::Plain => true,
            Mechanism::Curve => self.domain || !self.enforce,
        };
        let refused_without = match self.mechanism {
            Mechanism::Null | Mechanism::Curve => self.enforce,
            Mechanism::Plain => true,
        };
        match (wants_handler, self.handler) {
            (false, _) => Outcome {
                asked: false,
                through: true,
            },
            (true, Some(accepts)) => Outcome {
                asked: true,
                through: accepts,
            },
            (true, None) => Outcome {
                asked: false,
                through: !refused_without,
            },
        }
    }
}

/// Keys both implementations are configured with.
struct Keys {
    server: Keypair,
    client: Keypair,
}

impl Keys {
    fn generate() -> Self {
        Self {
            server: Keypair::generate(),
            client: Keypair::generate(),
        }
    }
}

fn copy(keys: &Keypair) -> Keypair {
    Keypair::from_secret(zmq::SecretKey::from_bytes(*keys.secret().expose()))
}

/// libzmq's handler: a REP socket answering 200 or 400 until stopped.
struct TheirHandler {
    stop: Arc<AtomicBool>,
    asked: Arc<AtomicUsize>,
    thread: Option<JoinHandle<()>>,
}

impl TheirHandler {
    fn serve(context: &libzmq::Context, accepts: bool) -> Self {
        let handler = Socket::in_context(context, Kind::Rep);
        handler.set_receive_timeout(Duration::from_millis(10));
        handler.bind(ENDPOINT);
        let stop = Arc::new(AtomicBool::new(false));
        let asked = Arc::new(AtomicUsize::new(0));
        let (stopped, count) = (Arc::clone(&stop), Arc::clone(&asked));
        let thread = thread::spawn(move || {
            while !stopped.load(Ordering::Acquire) {
                let Ok(request) = handler.recv() else {
                    continue;
                };
                count.fetch_add(1, Ordering::AcqRel);
                let status: &[u8] = if accepts { b"200" } else { b"400" };
                handler
                    .send(&[b"1.0", &request[1], status, b"", b"anyone", b""])
                    .expect("a ZAP reply");
            }
        });
        Self {
            stop,
            asked,
            thread: Some(thread),
        }
    }
}

impl Drop for TheirHandler {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        if let Some(thread) = self.thread.take() {
            thread.join().expect("the handler's thread");
        }
    }
}

fn their_server(context: &libzmq::Context, case: Case, keys: &Keys) -> Socket {
    let server = Socket::in_context(context, Kind::Pull);
    match case.mechanism {
        Mechanism::Null => {}
        Mechanism::Plain => server.set_plain_server(),
        Mechanism::Curve => server.set_curve_server(keys.server.secret().expose()),
    }
    if case.domain {
        server.set_zap_domain(DOMAIN.as_bytes());
    }
    server.set(ZMQ_ZAP_ENFORCE_DOMAIN, i32::from(case.enforce));
    server
}

fn their_client(mechanism: Mechanism, keys: &Keys) -> Socket {
    let client = Socket::new(Kind::Push);
    match mechanism {
        Mechanism::Null => {}
        Mechanism::Plain => client.set_plain_client(USERNAME.as_bytes(), PASSWORD.as_bytes()),
        Mechanism::Curve => client.set_curve_client(
            keys.client.public().as_bytes(),
            keys.client.secret().expose(),
            keys.server.public().as_bytes(),
        ),
    }
    client
}

fn theirs(case: Case) -> Outcome {
    let keys = Keys::generate();
    let context = libzmq::Context::new();
    let handler = case
        .handler
        .map(|accepts| TheirHandler::serve(&context, accepts));
    let server = their_server(&context, case, &keys);
    let addr = server.bind_loopback();
    let client = their_client(case.mechanism, &keys);
    client.connect_str(&format!("tcp://{addr}"));
    let _ = client.send_now(&[b"hello"]);
    server.set_receive_timeout(if case.expected().through {
        FIVE
    } else {
        BRIEFLY
    });
    let through = server.recv().is_ok();
    let asked = handler.is_some_and(|handler| handler.asked.load(Ordering::Acquire) > 0);
    Outcome { asked, through }
}

fn our_server(case: Case, keys: &Keys) -> SocketOptions {
    let security = match case.mechanism {
        Mechanism::Null => Security::Null,
        Mechanism::Plain => Security::PlainServer,
        Mechanism::Curve => Security::curve_server(copy(&keys.server)),
    };
    let domain = if case.domain { DOMAIN } else { "" };
    SocketOptions::new()
        .linger(Linger::For(Duration::ZERO))
        .security(security)
        .zap_domain(ZapDomain::new(domain).unwrap())
        .zap_enforce_domain(case.enforce)
}

fn our_client(mechanism: Mechanism, keys: &Keys) -> SocketOptions {
    let security = match mechanism {
        Mechanism::Null => Security::Null,
        Mechanism::Plain => Security::PlainClient(PlainCredentials {
            username: Credential::new(USERNAME).unwrap(),
            password: Credential::new(PASSWORD).unwrap(),
        }),
        Mechanism::Curve => Security::curve_client(copy(&keys.client), keys.server.public()),
    };
    SocketOptions::new()
        .linger(Linger::For(Duration::ZERO))
        .security(security)
}

fn ours(case: Case) -> Outcome {
    let keys = Keys::generate();
    let context = Context::new().unwrap();
    let asked = Arc::new(AtomicUsize::new(0));
    let count = Arc::clone(&asked);
    let _handler = case.handler.map(|accepts| {
        ZapHandler::serve(&context, move |_| {
            count.fetch_add(1, Ordering::AcqRel);
            if accepts {
                ZapReply::Ok {
                    user_id: "anyone".into(),
                    metadata: zmq::Metadata::new(),
                }
            } else {
                ZapReply::AuthenticationFailure
            }
        })
    });
    let mut server = context
        .socket_with::<Pull>(our_server(case, &keys))
        .unwrap();
    let endpoint = server.bind(free_endpoint()).unwrap().to_string();
    let mut client = Context::new()
        .unwrap()
        .socket_with::<Push>(our_client(case.mechanism, &keys))
        .unwrap();
    client.connect(&endpoint).unwrap();
    let _ = client.try_send("hello");
    let wait = if case.expected().through {
        FIVE
    } else {
        BRIEFLY
    };
    let through = server.recv_timeout(wait).unwrap().is_some();
    let asked = asked.load(Ordering::Acquire) > 0;
    Outcome { asked, through }
}

/// Every case of `mechanism`, with libzmq's sockets and with ours.
fn asks_as_libzmq_does(mechanism: Mechanism) {
    for handler in [None, Some(true), Some(false)] {
        for domain in [false, true] {
            for enforce in [false, true] {
                // libzmq asserts, and so aborts, on a PLAIN server
                // enforcing a domain it does not have.
                if mechanism == Mechanism::Plain && enforce && !domain {
                    continue;
                }
                let case = Case {
                    mechanism,
                    handler,
                    domain,
                    enforce,
                };
                assert_eq!(theirs(case), case.expected(), "libzmq, {case:?}");
                assert_eq!(ours(case), case.expected(), "ours, {case:?}");
            }
        }
    }
}

#[test]
fn a_null_socket_asks_its_handler_when_libzmq_s_does() {
    asks_as_libzmq_does(Mechanism::Null);
}

#[test]
fn a_plain_server_asks_its_handler_when_libzmq_s_does() {
    asks_as_libzmq_does(Mechanism::Plain);
}

#[test]
fn a_curve_server_asks_its_handler_when_libzmq_s_does() {
    asks_as_libzmq_does(Mechanism::Curve);
}

/// The Exception: where libzmq aborts, we ask the handler as a PLAIN
/// server without enforcing does.
#[test]
fn a_plain_server_enforcing_no_domain_asks_its_handler() {
    for (handler, through) in [(Some(true), true), (Some(false), false), (None, false)] {
        let case = Case {
            mechanism: Mechanism::Plain,
            handler,
            domain: false,
            enforce: true,
        };
        let asked = handler.is_some();
        assert_eq!(ours(case), Outcome { asked, through }, "{case:?}");
    }
}

/// The request a handler reads, frame for frame, from a server named
/// `server` in the domain `global`.
fn their_request(mechanism: Mechanism, keys: &Keys) -> Vec<Vec<u8>> {
    let context = libzmq::Context::new();
    let handler = Socket::in_context(&context, Kind::Rep);
    handler.bind(ENDPOINT);
    let case = Case {
        mechanism,
        handler: Some(true),
        domain: true,
        enforce: false,
    };
    let server = their_server(&context, case, keys);
    server.set_routing_id(b"server");
    let addr = server.bind_loopback();
    let client = their_client(mechanism, keys);
    client.connect_str(&format!("tcp://{addr}"));
    handler.recv().expect("a ZAP request")
}

fn our_request(mechanism: Mechanism, keys: &Keys) -> Vec<Vec<u8>> {
    let context = Context::new().unwrap();
    let mut handler = context.socket::<Rep>().unwrap();
    handler.bind(ENDPOINT).unwrap();
    let case = Case {
        mechanism,
        handler: Some(true),
        domain: true,
        enforce: false,
    };
    let mut server = context
        .socket_with::<Pull>(our_server(case, keys).identity(Identity::new("server").unwrap()))
        .unwrap();
    let endpoint = server.bind(free_endpoint()).unwrap().to_string();
    let mut client = Context::new()
        .unwrap()
        .socket_with::<Push>(our_client(mechanism, keys))
        .unwrap();
    client.connect(&endpoint).unwrap();
    let request = handler.recv_timeout(FIVE).unwrap().expect("a ZAP request");
    request.body().iter().map(|frame| frame.to_vec()).collect()
}

#[test]
fn a_server_sends_its_handler_the_request_libzmq_s_sends() {
    for mechanism in [Mechanism::Null, Mechanism::Plain, Mechanism::Curve] {
        let keys = Keys::generate();
        let mut expected: Vec<Vec<u8>> = vec![
            b"1.0".into(),
            b"1".into(),
            DOMAIN.into(),
            b"127.0.0.1".into(),
            b"server".into(),
        ];
        match mechanism {
            Mechanism::Null => expected.push(b"NULL".into()),
            Mechanism::Plain => {
                expected.extend([b"PLAIN".into(), USERNAME.into(), PASSWORD.into()])
            }
            Mechanism::Curve => {
                expected.extend([b"CURVE".into(), keys.client.public().as_bytes().to_vec()]);
            }
        }
        assert_eq!(
            their_request(mechanism, &keys),
            expected,
            "libzmq, {mechanism:?}"
        );
        assert_eq!(
            our_request(mechanism, &keys),
            expected,
            "ours, {mechanism:?}"
        );
    }
}

/// The reply a handler makes with `ZapRequest` is one libzmq's server
/// takes, and libzmq's reply one ours takes: each handler serves the
/// other implementation's frames.
#[test]
fn a_reply_made_from_a_parsed_request_is_one_libzmq_takes() {
    let keys = Keys::generate();
    let context = libzmq::Context::new();
    let handler = Socket::in_context(&context, Kind::Rep);
    handler.bind(ENDPOINT);
    let case = Case {
        mechanism: Mechanism::Plain,
        handler: Some(true),
        domain: true,
        enforce: false,
    };
    let server = their_server(&context, case, &keys);
    let addr = server.bind_loopback();
    let client = their_client(Mechanism::Plain, &keys);
    client.connect_str(&format!("tcp://{addr}"));
    client.send(&[b"hello"]).unwrap();

    let frames = handler.recv().expect("a ZAP request");
    let mut frames = frames.into_iter();
    let mut message = Message::new(frames.next().unwrap());
    message.extend(frames.map(zmq::Frame::from));
    let request = zmq::ZapRequest::try_from(&message).unwrap();
    assert_eq!(request.domain, DOMAIN);
    assert_eq!(request.credentials.mechanism(), "PLAIN");
    let reply: Vec<Vec<u8>> = request
        .accept("admin")
        .iter()
        .map(|frame| frame.to_vec())
        .collect();
    let reply: Vec<&[u8]> = reply.iter().map(Vec::as_slice).collect();
    handler.send(&reply).unwrap();

    assert_eq!(server.recv().unwrap(), [b"hello"]);
}

/// libzmq takes a SERVER bound there for a handler, and a SERVER drops a
/// message of several frames, as a request is: the client is left
/// waiting, where with no handler a CURVE server lets it in.
#[cfg(feature = "draft")]
#[test]
fn a_server_socket_bound_there_never_answers_as_libzmq_s_does_not() {
    if !libzmq::has_drafts() {
        return;
    }
    let case = Case {
        mechanism: Mechanism::Curve,
        handler: None,
        domain: false,
        enforce: false,
    };
    assert!(case.expected().through, "let in with nothing bound there");

    let keys = Keys::generate();
    let context = libzmq::Context::new();
    let deaf = Socket::in_context(&context, Kind::Server);
    deaf.bind(ENDPOINT);
    let server = their_server(&context, case, &keys);
    let addr = server.bind_loopback();
    let client = their_client(case.mechanism, &keys);
    client.connect_str(&format!("tcp://{addr}"));
    let _ = client.send_now(&[b"hello"]);
    server.set_receive_timeout(BRIEFLY);
    assert!(server.recv().is_err(), "libzmq let the client in");

    let context = Context::new().unwrap();
    let mut deaf = context.socket::<zmq::Server>().unwrap();
    deaf.bind(ENDPOINT).unwrap();
    let mut server = context
        .socket_with::<Pull>(our_server(case, &keys))
        .unwrap();
    let endpoint = server.bind(free_endpoint()).unwrap().to_string();
    let mut client = Context::new()
        .unwrap()
        .socket_with::<Push>(our_client(case.mechanism, &keys))
        .unwrap();
    client.connect(&endpoint).unwrap();
    let _ = client.try_send("hello");
    assert_eq!(server.recv_timeout(BRIEFLY).unwrap(), None);
}
