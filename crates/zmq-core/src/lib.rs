//! ZeroMQ engine internals.
//!
//! I/O threads, transports (tcp, ipc, inproc), sessions, routing strategies
//! (load balancing, fair queuing, distribution, subscription tries) and the
//! per-socket-type patterns from RFC 28-31, 41, 48, 49, 51 and 52.
//!
//! See `docs/architecture.md` for how the pieces fit together.
//!
//! # Stability
//!
//! This crate is an internal of [`zmq`](https://docs.rs/zmq) and makes no
//! stability promise: any release may break its API. Depend on `zmq`, which
//! re-exports what applications need.

mod accept_queue;
mod context;
mod engine;
mod fair_queue;
mod io_thread;
mod load_balancer;
mod monitor;
mod output;
mod pair;
mod peers;
mod pubsub;
#[cfg(feature = "draft")]
mod radiodish;
mod reconnect;
mod reqrep;
mod router_table;
mod security;
#[cfg(feature = "draft")]
mod server_table;
mod socks;
#[cfg(test)]
mod test_support;
mod transport;

#[cfg(any(target_os = "linux", target_os = "android"))]
pub use context::IpcAbstractListener;
#[cfg(unix)]
pub use context::IpcListener;
pub use context::{
    Connection, ConnectionConfig, Context, Heartbeat, Inbound, InprocListener, InvalidMetadata,
    Linger, Listener, MessageProperties, RouterNotify, SharedLinger, ShutdownTimedOut, SocketSlot,
    TcpKeepalive, ZapHandler,
};
pub use fair_queue::FairQueue;
pub use io_thread::ThreadOptions;
pub use load_balancer::LoadBalancer;
pub use monitor::{
    Event, EventKind, EventMask, HandshakeFailure, Monitor, MonitorSink, MonitorStopped,
    PipesStatsError, ProtocolCode, ProtocolError, ProtocolErrorKind,
};
pub use pair::Pair;
pub use peers::{EndpointId, Peer, PeerKey, PeerList, Peers, noop_context};
pub(crate) use pubsub::Topics;
pub use pubsub::{Publisher, Subscriber, Verbosity, XPubEvent};
#[cfg(feature = "draft")]
pub use radiodish::{Dish, Radio};
pub use reconnect::{Reconnect, ReconnectStop};
pub use reqrep::{Envelope, Outstanding, PeerGone, Received, Replier, ReplyError, Requester};
pub use router_table::{RouterTable, SendError};
pub use security::Security;
#[cfg(feature = "draft")]
pub use server_table::ServerTable;
pub use socks::SocksProxy;
/// For the fuzz target, which plays the proxy.
#[doc(hidden)]
pub use socks::{SocksClient, SocksError};
pub use transport::{TcpTuning, interface_addr, resolve_tcp};
pub use zmq_pipe::{RecvTimeoutError, TryRecvError};
