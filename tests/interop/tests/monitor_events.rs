//! What a socket's monitor is told, compared event for event with
//! libzmq's: which events, in which order, about which endpoint
//! (`zmq_socket_monitor`), about which local and remote address
//! (`zmq_socket_monitor_versioned`, a draft), and only those in the mask
//! it was made with.

use std::net::TcpListener;
use std::time::Duration;

use zmq::{Context, EventMask, Linger, Monitor, Pull, Push, SocketOptions};
use zmq_interop::event_number;
use zmq_interop::libzmq::{self, Kind, Socket};

/// Longer than anything the scenario waits for.
const QUIET: Duration = Duration::from_millis(300);

/// A bind and how its port or path is connected to.
#[derive(Debug, Clone, Copy)]
struct Case {
    bind: &'static str,
    /// The host to connect to at the bound port, or `None` to connect to
    /// the endpoint as it is bound.
    host: Option<&'static str>,
    ipv6: bool,
}

const CASES: [Case; 5] = [
    Case {
        bind: "tcp://*:*",
        host: Some("127.0.0.1"),
        ipv6: false,
    },
    Case {
        bind: "tcp://*:*",
        host: Some("localhost"),
        ipv6: false,
    },
    Case {
        bind: "tcp://127.0.0.1:*",
        host: None,
        ipv6: false,
    },
    Case {
        bind: "tcp://[::1]:*",
        host: None,
        ipv6: true,
    },
    Case {
        bind: "ipc://*",
        host: None,
        ipv6: false,
    },
];

impl Case {
    fn runs_here(self) -> bool {
        let runs = !self.ipv6 || TcpListener::bind("[::1]:0").is_ok();
        if !runs {
            zmq_interop::skip("ipv6 is not available");
        }
        runs
    }

    /// What to connect to, for a server bound at `bound`.
    fn connect(self, bound: &str) -> String {
        match self.host {
            Some(host) => format!("tcp://{host}:{}", bound.rsplit_once(':').unwrap().1),
            None => bound.to_owned(),
        }
    }
}

/// An event: its number, and the endpoints it names, with what differs
/// from run to run taken out.
type Seen = (u16, Vec<String>);

/// What the monitors of a server and of a client heard, at each step.
#[derive(Debug, PartialEq)]
struct Heard {
    /// Once a message has crossed.
    server: Vec<Seen>,
    client: Vec<Seen>,
    /// The server's, once it has unbound.
    unbound: Vec<Seen>,
    /// The server's, once the client has closed.
    left: Vec<Seen>,
}

/// `endpoint` with the server's port named, any other port as the
/// client's, and an `ipc` path as one.
fn normal(endpoint: &str, bound: &str) -> String {
    let port_of = |endpoint: &str| endpoint.rsplit_once(':')?.1.parse::<u16>().ok();
    if let Some(path) = endpoint.strip_prefix("ipc://") {
        return format!("ipc://{}", if path.is_empty() { "" } else { "PATH" });
    }
    match (endpoint.rsplit_once(':'), port_of(endpoint)) {
        (Some((host, _)), Some(port)) if Some(port) == port_of(bound) => format!("{host}:SERVER"),
        (Some((host, _)), Some(_)) => format!("{host}:CLIENT"),
        _ => endpoint.to_owned(),
    }
}

/// Which endpoints an event is compared by.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Version {
    /// The one endpoint of `zmq_socket_monitor`.
    One,
    /// The local and remote address of `zmq_socket_monitor_versioned`.
    Two,
}

enum TheirMonitor {
    One(libzmq::Monitor),
    Two(libzmq::MonitorV2),
}

impl TheirMonitor {
    fn of(socket: &Socket, version: Version) -> Self {
        match version {
            Version::One => Self::One(socket.monitor()),
            Version::Two => Self::Two(socket.monitor_v2()),
        }
    }

    fn heard(&self, bound: &str) -> Vec<Seen> {
        match self {
            Self::One(monitor) => monitor
                .named_until_quiet(QUIET)
                .into_iter()
                .map(|(event, endpoint)| (event, vec![normal(&endpoint, bound)]))
                .collect(),
            Self::Two(monitor) => monitor
                .until_quiet(QUIET)
                .into_iter()
                .map(|(event, local, remote)| {
                    (event, vec![normal(&local, bound), normal(&remote, bound)])
                })
                .collect(),
        }
    }
}

fn theirs(case: Case, version: Version) -> Heard {
    let server = Socket::new(Kind::Pull);
    let client = Socket::new(Kind::Push);
    if case.ipv6 {
        server.set_ipv6();
        client.set_ipv6();
    }
    let server_monitor = TheirMonitor::of(&server, version);
    let client_monitor = TheirMonitor::of(&client, version);
    server.bind(case.bind);
    let bound = server.last_endpoint();
    client.connect_str(&case.connect(&bound));
    client.send(&[b"hello"]).unwrap();
    server.recv().unwrap();
    let first = (server_monitor.heard(&bound), client_monitor.heard(&bound));
    server.unbind(&bound);
    let unbound = server_monitor.heard(&bound);
    // libzmq ends the connections an unbound listener accepted only when
    // the socket is next called, as ours end in the unbind: until then
    // one that breaks is still reported.
    server.events();
    drop(client);
    Heard {
        server: first.0,
        client: first.1,
        unbound,
        left: server_monitor.heard(&bound),
    }
}

fn our_events(monitor: &mut Monitor, version: Version, bound: &str) -> Vec<Seen> {
    std::iter::from_fn(|| monitor.recv_timeout(QUIET).unwrap())
        .map(|event| {
            let end = |end: Option<String>| normal(&end.unwrap_or_default(), bound);
            let named = match version {
                Version::One => vec![normal(&event.endpoint, bound)],
                Version::Two => vec![end(event.local), end(event.remote)],
            };
            (event_number(&event.kind), named)
        })
        .collect()
}

fn ours(case: Case, version: Version) -> Heard {
    let context = Context::new().unwrap();
    let options = SocketOptions::new()
        .linger(Linger::For(Duration::ZERO))
        .ipv6(case.ipv6);
    let mut server = context.socket_with::<Pull>(options.clone()).unwrap();
    let mut client = context.socket_with::<Push>(options).unwrap();
    let mut server_monitor = server.monitor();
    let mut client_monitor = client.monitor();
    let bound = server.bind(case.bind).unwrap().to_string();
    client.connect(case.connect(&bound)).unwrap();
    client.send("hello").unwrap();
    server.recv().unwrap();
    let first = (
        our_events(&mut server_monitor, version, &bound),
        our_events(&mut client_monitor, version, &bound),
    );
    server.unbind(&bound).unwrap();
    let unbound = our_events(&mut server_monitor, version, &bound);
    drop(client);
    Heard {
        server: first.0,
        client: first.1,
        unbound,
        left: our_events(&mut server_monitor, version, &bound),
    }
}

fn seen(event: u16, named: &[&str]) -> Seen {
    (event, named.iter().map(|&end| end.to_owned()).collect())
}

#[test]
fn a_connection_s_events_name_the_endpoint_libzmq_s_name() {
    for case in CASES.into_iter().filter(|case| case.runs_here()) {
        let theirs = theirs(case, Version::One);
        assert_eq!(ours(case, Version::One), theirs, "{case:?}");
        // What is compared is what was expected.
        assert_eq!(theirs.server.len(), 3, "{case:?}: {theirs:?}");
        assert_eq!(theirs.unbound.len(), 1, "{case:?}: {theirs:?}");
        assert_eq!(theirs.left, [], "{case:?}: {theirs:?}");
    }
}

/// A listener on every interface is told the address each peer came to,
/// which is not the one it is bound at.
#[test]
fn libzmq_names_an_accepted_connection_by_the_address_it_came_to() {
    let theirs = theirs(CASES[0], Version::One);
    assert_eq!(
        theirs.server,
        [
            seen(libzmq::EVENT_LISTENING, &["tcp://0.0.0.0:SERVER"]),
            seen(libzmq::EVENT_ACCEPTED, &["tcp://127.0.0.1:SERVER"]),
            seen(
                libzmq::EVENT_HANDSHAKE_SUCCEEDED,
                &["tcp://127.0.0.1:SERVER"]
            ),
        ]
    );
    assert_eq!(
        theirs.client,
        [
            seen(libzmq::EVENT_CONNECT_DELAYED, &["tcp://127.0.0.1:SERVER"]),
            seen(libzmq::EVENT_CONNECTED, &["tcp://127.0.0.1:SERVER"]),
            seen(
                libzmq::EVENT_HANDSHAKE_SUCCEEDED,
                &["tcp://127.0.0.1:SERVER"]
            ),
        ]
    );
}

#[test]
fn a_connection_s_events_name_the_two_ends_libzmq_s_name() {
    if !libzmq::has_drafts() {
        return;
    }
    for case in CASES.into_iter().filter(|case| case.runs_here()) {
        assert_eq!(
            ours(case, Version::Two),
            theirs(case, Version::Two),
            "{case:?}"
        );
    }
}

/// A connection is told of by its own address at one end, and at the
/// other by what was connected to, as it was written.
#[test]
fn libzmq_names_a_connection_s_own_address_and_what_it_connected_to() {
    if !libzmq::has_drafts() {
        return;
    }
    let theirs = theirs(CASES[1], Version::Two);
    assert_eq!(
        theirs.client,
        [
            seen(
                libzmq::EVENT_CONNECT_DELAYED,
                &["", "tcp://localhost:SERVER"]
            ),
            seen(
                libzmq::EVENT_CONNECTED,
                &["tcp://127.0.0.1:CLIENT", "tcp://localhost:SERVER"]
            ),
            seen(
                libzmq::EVENT_HANDSHAKE_SUCCEEDED,
                &["tcp://127.0.0.1:CLIENT", "tcp://localhost:SERVER"]
            ),
        ]
    );
    assert_eq!(
        theirs.server[1],
        seen(
            libzmq::EVENT_ACCEPTED,
            &["tcp://127.0.0.1:SERVER", "tcp://127.0.0.1:CLIENT"]
        )
    );
}

#[test]
fn a_monitor_is_told_only_of_the_kinds_in_its_mask() {
    let wanted = [libzmq::EVENT_CONNECTED, libzmq::EVENT_HANDSHAKE_SUCCEEDED];

    let server = Socket::new(Kind::Pull);
    let client = Socket::new(Kind::Push);
    let their_monitor = client.monitor_events(wanted[0] | wanted[1]);
    client.connect(server.bind_loopback());
    client.send(&[b"hello"]).unwrap();
    server.recv().unwrap();
    let theirs: Vec<u16> = their_monitor
        .until_quiet(QUIET)
        .into_iter()
        .map(|(event, _)| event)
        .collect();

    let context = Context::new().unwrap();
    let mut pull = context.socket::<Pull>().unwrap();
    let mut push = context.socket::<Push>().unwrap();
    let mut our_monitor = push.monitor_of(EventMask::CONNECTED | EventMask::HANDSHAKE_SUCCEEDED);
    let mut everything = push.monitor();
    push.connect(pull.bind("tcp://127.0.0.1:*").unwrap())
        .unwrap();
    push.send("hello").unwrap();
    pull.recv().unwrap();
    let ours: Vec<u16> = our_events(&mut our_monitor, Version::One, "")
        .into_iter()
        .map(|(event, _)| event)
        .collect();

    assert_eq!(theirs, wanted);
    assert_eq!(ours, wanted);
    // Without the mask there is more to be told.
    assert_eq!(our_events(&mut everything, Version::One, "").len(), 3);
}

#[cfg(unix)]
mod ipc {
    use super::*;

    /// What a listener's monitor hears when the listener closes after its
    /// file was removed, and the value of libzmq's last event.
    fn their_close(bind: &str) -> (Vec<u16>, u32) {
        let server = Socket::new(Kind::Pull);
        let monitor = server.monitor();
        server.bind(bind);
        let bound = server.last_endpoint();
        std::fs::remove_file(bound.strip_prefix("ipc://").unwrap()).unwrap();
        server.unbind(&bound);
        let events = monitor.until_quiet(QUIET);
        // Its close failed before it removed the directory it made.
        let path = std::path::Path::new(bound.strip_prefix("ipc://").unwrap());
        if path.ends_with("socket") {
            drop(std::fs::remove_dir(path.parent().unwrap()));
        }
        let value = events.last().expect("an event").1;
        (events.into_iter().map(|(event, _)| event).collect(), value)
    }

    fn our_close(bind: &str) -> Vec<zmq::EventKind> {
        let context = Context::new().unwrap();
        let mut server = context.socket::<Pull>().unwrap();
        let mut monitor = server.monitor();
        let bound = server.bind(bind).unwrap().to_string();
        std::fs::remove_file(bound.strip_prefix("ipc://").unwrap()).unwrap();
        server.unbind(&bound).unwrap();
        std::iter::from_fn(|| monitor.recv_timeout(QUIET).unwrap())
            .map(|event| event.kind)
            .collect()
    }

    fn numbers(kinds: &[zmq::EventKind]) -> Vec<u16> {
        kinds.iter().map(event_number).collect()
    }

    /// libzmq made the file and its directory, and says so when it cannot
    /// remove them.
    #[cfg(target_os = "linux")]
    #[test]
    fn a_wildcard_listener_whose_file_is_gone_fails_to_close_for_both() {
        let (theirs, errno) = their_close("ipc://*");
        let ours = our_close("ipc://*");
        assert_eq!(
            theirs,
            [libzmq::EVENT_LISTENING, libzmq::EVENT_CLOSE_FAILED]
        );
        assert_eq!(numbers(&ours), theirs);
        assert_eq!(errno, libc::ENOENT as u32);
        assert_eq!(
            ours[1],
            zmq::EventKind::CloseFailed(std::io::ErrorKind::NotFound)
        );
    }

    /// libzmq as nixpkgs builds it for macOS, with CMake, finds no
    /// `mkdtemp`: its wildcard is a file with no directory of its own,
    /// which it never removes, and so never fails to. zmq-rs does there
    /// as libzmq does with `mkdtemp`.
    #[cfg(target_os = "macos")]
    #[test]
    fn libzmq_without_mkdtemp_never_fails_to_close_a_wildcard_listener() {
        let (theirs, _) = their_close("ipc://*");
        let ours = our_close("ipc://*");
        assert_eq!(theirs, [libzmq::EVENT_LISTENING, libzmq::EVENT_CLOSED]);
        assert_eq!(
            numbers(&ours),
            [libzmq::EVENT_LISTENING, libzmq::EVENT_CLOSE_FAILED]
        );
    }

    /// A file at a path it was given is not libzmq's to miss.
    #[test]
    fn a_named_listener_whose_file_is_gone_closes_for_both() {
        let path = std::env::temp_dir().join(format!("zmq-interop-gone-{}", std::process::id()));
        let theirs = their_close(&format!("ipc://{}-theirs", path.display())).0;
        let ours = our_close(&format!("ipc://{}-ours", path.display()));
        assert_eq!(theirs, [libzmq::EVENT_LISTENING, libzmq::EVENT_CLOSED]);
        assert_eq!(numbers(&ours), theirs);
    }
}
