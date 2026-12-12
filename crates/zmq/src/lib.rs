//! Idiomatic, type-safe ZeroMQ for Rust.
//!
//! Socket types expose only the operations their pattern allows, so invalid
//! states such as receiving on a PUB socket or replying twice on REP are
//! compile errors rather than runtime `EFSM`/`ENOTSUP` errors.
//!
//! ```
//! use zmq::{Context, Pull, Push};
//!
//! let context = Context::new()?;
//! let mut pull = context.socket::<Pull>()?;
//! let bound = pull.bind("tcp://127.0.0.1:*")?;
//! let mut push = context.socket::<Push>()?;
//! push.connect(&bound)?;
//! push.send("hello")?;
//! assert_eq!(pull.recv()?, "hello");
//! # Ok::<(), Box<dyn std::error::Error>>(())
//! ```
//!
//! A PUSH socket cannot receive:
//!
//! ```compile_fail,E0599
//! let context = zmq::Context::new().unwrap();
//! let mut push = context.socket::<zmq::Push>().unwrap();
//! push.recv();
//! ```
//!
//! A REP socket answers one request at a time: it cannot receive another
//! while one is unanswered,
//!
//! ```compile_fail,E0499
//! let context = zmq::Context::new().unwrap();
//! let mut rep = context.socket::<zmq::Rep>().unwrap();
//! let first = rep.recv().unwrap();
//! let second = rep.recv().unwrap();
//! first.reply("a").unwrap();
//! ```
//!
//! and cannot answer a request twice:
//!
//! ```compile_fail,E0382
//! let context = zmq::Context::new().unwrap();
//! let mut rep = context.socket::<zmq::Rep>().unwrap();
//! let request = rep.recv().unwrap();
//! request.reply("a").unwrap();
//! request.reply("b").unwrap();
//! ```
//!
//! A PUB socket cannot receive, and a SUB socket cannot send:
//!
//! ```compile_fail,E0599
//! let context = zmq::Context::new().unwrap();
//! let mut publisher = context.socket::<zmq::Pub>().unwrap();
//! publisher.recv();
//! ```
//!
//! ```compile_fail,E0599
//! let context = zmq::Context::new().unwrap();
//! let mut subscriber = context.socket::<zmq::Sub>().unwrap();
//! subscriber.send("upstream");
//! ```
//!
//! A proxy's capture socket must be able to send, as libzmq requires, so a
//! SUB cannot capture:
//!
//! ```compile_fail,E0277
//! let context = zmq::Context::new().unwrap();
//! let mut frontend = context.socket::<zmq::Router>().unwrap();
//! let mut backend = context.socket::<zmq::Dealer>().unwrap();
//! let mut capture = context.socket::<zmq::Sub>().unwrap();
//! zmq::Proxy::new(&mut frontend, &mut backend).capture(&mut capture);
//! ```
//!
//! and a REQ cannot be proxied, nor a REP unless it is
//! [both ends](Proxy::single), as libzmq's proxy never returns a reply to
//! a REP that is one end of two:
//!
//! ```compile_fail,E0277
//! let context = zmq::Context::new().unwrap();
//! let mut frontend = context.socket::<zmq::Req>().unwrap();
//! let mut backend = context.socket::<zmq::Dealer>().unwrap();
//! zmq::Proxy::new(&mut frontend, &mut backend);
//! ```
//!
//! ```compile_fail,E0277
//! let context = zmq::Context::new().unwrap();
//! let mut frontend = context.socket::<zmq::Rep>().unwrap();
//! let mut backend = context.socket::<zmq::Dealer>().unwrap();
//! zmq::Proxy::new(&mut frontend, &mut backend);
//! ```
//!
//! Only PUSH, PULL, PUB, SUB and DEALER can conflate:
//!
//! ```compile_fail,E0599
//! let context = zmq::Context::new().unwrap();
//! let mut router = context.socket::<zmq::Router>().unwrap();
//! router.set_conflate(true);
//! ```
//!
//! A ROUTER cannot send without saying to whom:
//!
//! ```compile_fail,E0061
//! let context = zmq::Context::new().unwrap();
//! let mut router = context.socket::<zmq::Router>().unwrap();
//! router.send("to nobody in particular");
//! ```
//!
//! # Features
//!
//! Both are off by default.
//!
//! - `draft`: libzmq's draft socket types and options, as its
//!   `--enable-drafts`.
//! - `bytes`: [`Frame`] converts to and from `bytes::Bytes`, sharing a
//!   payload's buffer instead of copying it.
//!
//! # Stability
//!
//! Types marked `#[non_exhaustive]` may gain variants or fields in a minor
//! release: the errors, [`Endpoint`], [`Event`] and [`EventKind`],
//! [`Reconnect`], [`Security`], the ZAP types
//! [`ZapRequest`], [`ZapCredentials`] and [`ZapReply`], [`ShutdownTimedOut`]
//! and a proxy's statistics. Match them with a wildcard arm, which for an
//! ZAP handler should deny.
//!
//! The crates this one is built on, `zmq-core`, `zmq-pipe` and `zmtp`, are
//! internals with no stability promise. A type of theirs re-exported here
//! is stable under its name in this crate only.
//!
//! Everything behind the `draft` feature follows libzmq's draft API, whose
//! RFCs are drafts, and may change in any release.

#[cfg(doctest)]
#[doc = include_str!("../../../README.md")]
struct ReadmeDoctests;

#[cfg(feature = "draft")]
mod draft;
mod endpoint;
mod events;
mod monitor;
mod options;
mod polling;
mod proxy;
mod socket;
mod wait;
mod wake_fd;

use std::io;
use std::num::NonZeroUsize;
use std::time::Duration;

#[cfg(feature = "draft")]
pub use draft::{Channel, Client, ClientId, Dish, Gather, Peer, PeerId, Radio, Scatter, Server};
pub use endpoint::{Endpoint, Error, ToEndpoint};
pub use events::{Events, ReportsEvents, SocketFd};
pub use monitor::Monitor;
pub use options::{ContextOptions, InvalidRoutingId, RoutingId, SocketOptions, SocksProxy};
pub use polling::{PollItem, PollItems, poll, poll_timeout};
pub use proxy::{
    Capture, Count, Proxy, ProxyAlone, ProxyControl, ProxyEnd, ProxyStatistics, SideStatistics,
};
#[doc(hidden)]
pub use socket::Routing;
pub use socket::{
    Conflatable, Dealer, ManualXPub, Pair, Pub, Publishes, Pull, Push, Receives, Rep, Req, Request,
    RequestError, Router, Socket, SocketType, Sub, SubscriptionRequest, Terminated, TrySendError,
    WaitsForRoom, XPub, XSub,
};
#[cfg(feature = "draft")]
pub use socket::{HearsDisconnects, HearsHiccups, SendsHello};
#[doc(inline)]
pub use zmq_core::{
    Event, EventKind, EventMask, HandshakeFailure, Heartbeat, Linger, MessageProperties,
    MonitorStopped, PipesStatsError, ProtocolCode, ProtocolError, ProtocolErrorKind, Reconnect,
    ReplyError, Security, SendError, ShutdownTimedOut, TcpKeepalive, Verbosity, XPubEvent,
};
#[cfg(feature = "draft")]
#[doc(inline)]
pub use zmq_core::{InvalidMetadata, ReconnectStop, RouterNotify};
#[doc(inline)]
pub use zmq_pipe::Hwm;
#[doc(inline)]
pub use zmtp::z85::Z85Error;
#[doc(inline)]
pub use zmtp::{
    Credential, EmptyMessage, Frame, Identity, InvalidIdentity, InvalidName, InvalidZapReply,
    InvalidZapRequest, KeyError, Keypair, Message, MessageMetadata, Metadata, PlainCredentials,
    PropertyName, PublicKey, SecretKey, TooLong, Ttl, TtlTooLong, ZapCredentials, ZapDomain,
    ZapReply, ZapRequest, Zeroizing,
};
#[cfg(feature = "draft")]
#[doc(inline)]
pub use zmtp::{Group, InvalidGroup};

/// Z85 (RFC 32): binary data as printable text, four octets to five
/// characters, as libzmq's `zmq_z85_encode` and `zmq_z85_decode`.
///
/// ```
/// let text = zmq::z85::encode(&[0x86, 0x4F, 0xD2, 0x6F, 0xB5, 0x59, 0xF7, 0x5B]).unwrap();
/// assert_eq!(text, "HelloWorld");
/// assert_eq!(zmq::z85::decode("HelloWorld").unwrap().len(), 8);
/// ```
pub mod z85 {
    #[doc(inline)]
    pub use zmtp::z85::{Z85Error, decode, encode};
}

/// Whether this library has `capability`, as libzmq's `zmq_has`: `ipc`
/// on Unix, `curve` always, and `draft` if built with the `draft`
/// feature. Anything else is not had, as in libzmq, which knows names
/// only as it writes them: `IPC` is none.
///
/// ```
/// assert!(zmq::has("curve"));
/// assert!(!zmq::has("pgm"));
/// ```
#[must_use]
pub fn has(capability: &str) -> bool {
    capability == "curve"
        || (cfg!(unix) && capability == "ipc")
        || (cfg!(feature = "draft") && capability == "draft")
}

/// This library's version, as libzmq's `zmq_version` is libzmq's:
/// major, minor and patch. It is not the version of a libzmq.
#[must_use]
pub fn version() -> (u32, u32, u32) {
    let part = |text: &str| text.parse().expect("cargo gives a number");
    (
        part(env!("CARGO_PKG_VERSION_MAJOR")),
        part(env!("CARGO_PKG_VERSION_MINOR")),
        part(env!("CARGO_PKG_VERSION_PATCH")),
    )
}

/// The iterators over a [`Message`]'s frames.
pub mod message {
    #[doc(inline)]
    pub use zmtp::{IntoIter, Iter};
}

/// Owns the I/O threads sockets run on. Cloning shares them.
///
/// Once the last clone and every socket are dropped, the drop blocks until
/// each socket's queued messages are delivered or its
/// [`linger`](SocketOptions::linger) runs out, as libzmq's `zmq_ctx_term`.
#[derive(Debug, Clone)]
pub struct Context {
    core: zmq_core::Context,
}

impl Context {
    /// A context with one I/O thread, like libzmq's default.
    pub fn new() -> io::Result<Self> {
        Ok(Self {
            core: zmq_core::Context::new()?,
        })
    }

    /// A context with `threads` I/O threads (`ZMQ_IO_THREADS`). Each
    /// connection runs on one of them, chosen round robin, so more threads
    /// help when many connections are busy at once. With 0, as in libzmq,
    /// the context serves `inproc` alone: binding or connecting over
    /// `tcp` or `ipc` fails with [`Error::NoIoThread`].
    pub fn with_io_threads(threads: usize) -> io::Result<Self> {
        Ok(Self {
            core: zmq_core::Context::with_io_threads(threads)?,
        })
    }

    /// A context made as `options` say. Fails with `InvalidInput` for a
    /// thread name prefix that is empty or longer than 16 octets, as
    /// libzmq refuses it (`EINVAL`).
    pub fn with_options(options: ContextOptions) -> io::Result<Self> {
        let core = zmq_core::Context::with_threads(options.io_threads, &options.threads)?;
        if let Some(max) = options.max_sockets {
            core.set_max_sockets(max);
        }
        core.set_blocky(options.blocky);
        core.set_ipv6(options.ipv6);
        Ok(Self { core })
    }

    /// The most sockets libzmq says a context can be told to hold
    /// (`zmq_ctx_get` of `ZMQ_SOCKET_LIMIT`), where it polls with `epoll`
    /// or `kqueue`. As libzmq does there,
    /// [`set_max_sockets`](Self::set_max_sockets) takes more.
    pub const SOCKET_LIMIT: usize = 65_535;

    /// Sets how many sockets may be open at once (`zmq_ctx_set` of
    /// `ZMQ_MAX_SOCKETS`): 1023 at first, as in libzmq. One more fails
    /// with [`Error::TooManySockets`] until one is dropped. As in libzmq,
    /// it is the limit only if set before the context's first socket is
    /// made; set later it is kept, and changes nothing. Affects every
    /// clone.
    ///
    /// ```
    /// use std::num::NonZeroUsize;
    /// use zmq::{Context, Error, Push};
    ///
    /// let context = Context::new()?;
    /// context.set_max_sockets(NonZeroUsize::new(1).unwrap());
    /// let only = context.socket::<Push>()?;
    /// assert!(matches!(context.socket::<Push>(), Err(Error::TooManySockets)));
    /// drop(only);
    /// context.socket::<Push>()?;
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn set_max_sockets(&self, max: NonZeroUsize) {
        self.core.set_max_sockets(max);
    }

    /// What [`set_max_sockets`](Self::set_max_sockets) was last given
    /// (`zmq_ctx_get` of `ZMQ_MAX_SOCKETS`).
    pub fn max_sockets(&self) -> usize {
        self.core.max_sockets()
    }

    /// Sets whether sockets made from now on linger unless their options
    /// [say otherwise](SocketOptions::linger) (`zmq_ctx_set` of
    /// `ZMQ_BLOCKY`). On at first, as in libzmq: a socket that is closed
    /// keeps what it has queued until it is delivered, and dropping the
    /// context waits for that. Off, a socket's linger starts at zero, so
    /// that the context never blocks. Affects every clone; sockets
    /// already made keep what they had.
    pub fn set_blocky(&self, blocky: bool) {
        self.core.set_blocky(blocky);
    }

    /// Whether sockets made now linger (`zmq_ctx_get` of `ZMQ_BLOCKY`).
    pub fn blocky(&self) -> bool {
        self.core.blocky()
    }

    /// Sets whether sockets made from now on resolve `tcp` endpoints to
    /// IPv6 (`zmq_ctx_set` of `ZMQ_IPV6`), unless their options
    /// [say otherwise](SocketOptions::ipv6). Off at first, as in libzmq.
    /// Affects every clone; sockets already made keep what they had.
    pub fn set_ipv6(&self, ipv6: bool) {
        self.core.set_ipv6(ipv6);
    }

    /// Whether sockets made now resolve to IPv6 (`zmq_ctx_get` of
    /// `ZMQ_IPV6`).
    pub fn ipv6(&self) -> bool {
        self.core.ipv6()
    }

    /// Shuts the context down, as libzmq's `zmq_ctx_shutdown` followed by
    /// `zmq_ctx_term` with a deadline. Affects every clone.
    ///
    /// At once, every send and receive on its sockets fails with
    /// [`Terminated`], and those waiting are woken to fail, so that threads
    /// blocked on a socket can stop; no socket can be made from then on.
    /// Then every listener and connection is
    /// closed, each connection delivering what it had queued for up to
    /// `timeout` (or less, by its [`linger`](SocketOptions::linger)), and
    /// the I/O threads stop. Fails if connections were cut off with
    /// messages undelivered.
    ///
    /// ```
    /// use std::time::Duration;
    /// use zmq::{Context, Pull, Terminated};
    ///
    /// let context = Context::new()?;
    /// let mut jobs = context.socket::<Pull>()?;
    /// jobs.bind("inproc://jobs")?;
    /// let worker = std::thread::spawn(move || {
    ///     while let Ok(job) = jobs.recv() {
    ///         drop(job);
    ///     }
    /// });
    /// context.shutdown(Duration::from_secs(1))?;
    /// worker.join().unwrap();
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn shutdown(&self, timeout: Duration) -> Result<(), ShutdownTimedOut> {
        self.core.shutdown(timeout)
    }

    /// Whether [`shutdown`](Self::shutdown) has been called on any clone.
    pub fn is_terminated(&self) -> bool {
        self.core.is_terminated()
    }

    /// A new socket of type `T` with libzmq's default options. Fails with
    /// [`Error::Terminated`] once the context is shut down, as libzmq's
    /// `zmq_socket` does (`ETERM`), and with [`Error::TooManySockets`]
    /// while as many are open as [may be](Self::set_max_sockets)
    /// (`EMFILE`).
    pub fn socket<T: SocketType>(&self) -> Result<Socket<T>, Error> {
        self.socket_with(SocketOptions::default())
    }

    /// A new socket of type `T` with `options`. Fails as
    /// [`socket`](Self::socket) does.
    pub fn socket_with<T: SocketType>(&self, options: SocketOptions) -> Result<Socket<T>, Error> {
        if self.core.is_terminated() {
            return Err(Error::Terminated);
        }
        let slot = self.core.open_socket().ok_or(Error::TooManySockets)?;
        Ok(Socket::new(self.core.clone(), options, slot))
    }
}
