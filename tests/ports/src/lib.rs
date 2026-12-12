//! TCP ports for tests to bind later, which nothing else takes meanwhile.
//!
//! A port got by binding port 0 and letting go is in the ephemeral range:
//! another test's bind to port 0 can be given it, so that test's socket
//! answers for this one, or this one's bind fails with `AddrInUse`. Use
//! these instead for any port a test names without holding it open: one
//! nobody listens on, one bound after connecting, or one bound again.
//!
//! And an address that answers no connect at all: [`Unanswering`].

use std::env;
use std::fs::{self, File};
use std::io;
use std::net::{Ipv4Addr, SocketAddr, TcpListener, TcpStream};
use std::process;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{LazyLock, Mutex, PoisonError};
use std::time::Duration;

/// Below the ephemeral range, so that no bind to port 0 or outgoing
/// connection takes a port while a test waits to use it.
const FIRST: u16 = 20000;
const COUNT: u16 = 12000;

/// The file whose lock claims `port`.
fn claim_path(port: u16) -> std::path::PathBuf {
    env::temp_dir()
        .join("zmq-rs-test-ports")
        .join(port.to_string())
}

/// A loopback address whose port nothing is listening on. The port is this
/// process's until it exits, and no other caller is given it, in this
/// process or any other: the lock on its claim goes with the process, so a
/// crashed test leaves nothing to clean up.
pub fn free_port() -> SocketAddr {
    // nextest runs each test in a process of its own: from the process id,
    // they rarely try the same ports.
    static NEXT: LazyLock<AtomicU32> = LazyLock::new(|| AtomicU32::new(process::id()));
    static CLAIMS: Mutex<Vec<File>> = Mutex::new(Vec::new());

    for _ in 0..COUNT {
        let port = FIRST + (NEXT.fetch_add(1, Ordering::Relaxed) % u32::from(COUNT)) as u16;
        let path = claim_path(port);
        fs::create_dir_all(path.parent().expect("in a directory")).expect("a claims directory");
        let Ok(claim) = File::create(path) else {
            continue;
        };
        if claim.try_lock().is_ok() && TcpListener::bind((Ipv4Addr::UNSPECIFIED, port)).is_ok() {
            CLAIMS
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push(claim);
            return SocketAddr::from((Ipv4Addr::LOCALHOST, port));
        }
    }
    panic!("every port from {FIRST} on is claimed or in use");
}

/// [`free_port`] as a `tcp://` endpoint.
pub fn free_endpoint() -> String {
    format!("tcp://{}", free_port())
}

/// A loopback address at which a connect is never answered: it stays
/// under way until the system gives it up, minutes later. The address
/// answers nothing for as long as this is held.
///
/// It is a listener whose queue of connections not yet accepted is full,
/// so that the system drops the next one's opening segment.
#[derive(Debug)]
pub struct Unanswering {
    listener: socket2::Socket,
    _queued: Vec<TcpStream>,
}

impl Unanswering {
    /// `None` where the system answers a connect to a full listener, or
    /// refuses it.
    pub fn new() -> Option<Self> {
        let listener = socket2::Socket::new(
            socket2::Domain::IPV4,
            socket2::Type::STREAM,
            Some(socket2::Protocol::TCP),
        )
        .ok()?;
        listener
            .bind(&SocketAddr::from((Ipv4Addr::LOCALHOST, 0)).into())
            .ok()?;
        listener.listen(0).ok()?;
        let addr = listener.local_addr().ok()?.as_socket()?;
        let mut queued = Vec::new();
        // Systems differ in how many a queue of none holds.
        for _ in 0..16 {
            match TcpStream::connect_timeout(&addr, Duration::from_millis(300)) {
                Ok(stream) => queued.push(stream),
                Err(err) if err.kind() == io::ErrorKind::TimedOut => {
                    return Some(Self {
                        listener,
                        _queued: queued,
                    });
                }
                Err(_) => return None,
            }
        }
        None
    }

    /// The address that answers nothing.
    pub fn addr(&self) -> SocketAddr {
        self.listener
            .local_addr()
            .ok()
            .and_then(|addr| addr.as_socket())
            .expect("bound to an IPv4 address")
    }

    /// [`addr`](Self::addr) as a `tcp://` endpoint.
    pub fn endpoint(&self) -> String {
        format!("tcp://{}", self.addr())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_connect_to_an_unanswering_address_stays_under_way() {
        let Some(unanswering) = Unanswering::new() else {
            return; // the system answers or refuses
        };
        let err = TcpStream::connect_timeout(&unanswering.addr(), Duration::from_millis(300))
            .expect_err("no answer");
        assert_eq!(err.kind(), io::ErrorKind::TimedOut);
        assert!(unanswering.endpoint().starts_with("tcp://127.0.0.1:"));
    }

    #[test]
    fn ports_are_in_range_bindable_and_distinct() {
        let [first, second] = [free_port(), free_port()];
        assert_ne!(first, second);
        for address in [first, second] {
            assert!((FIRST..FIRST + COUNT).contains(&address.port()));
            TcpListener::bind(address).unwrap();
        }
    }

    #[test]
    fn a_port_stays_claimed() {
        let port = free_port().port();
        let other = File::create(claim_path(port)).unwrap();
        assert!(other.try_lock().is_err(), "another process could take it");
    }

    #[test]
    fn an_endpoint_names_a_claimed_port() {
        let endpoint = free_endpoint();
        let port: u16 = endpoint.rsplit(':').next().unwrap().parse().unwrap();
        assert!(File::create(claim_path(port)).unwrap().try_lock().is_err());
    }
}
