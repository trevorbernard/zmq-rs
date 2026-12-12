//! ZeroMQ Message Transport Protocol as a sans-IO state machine.
//!
//! Greeting and version negotiation (ZMTP 1.0, 2.0, 3.0, 3.1), framing codecs,
//! typed commands and metadata, and the NULL, PLAIN and CURVE security
//! mechanisms. No I/O: bytes in, events out.
//!
//! Specs: RFC 13, 15, 23, 24, 25, 26, 27, 32, 37. See `docs/rfc-compliance.md`.
//!
//! # Stability
//!
//! This crate is an internal of [`zmq`](https://docs.rs/zmq) and makes no
//! stability promise: any release may break its API. Depend on `zmq`, which
//! re-exports what applications need.

mod codec;
mod command;
mod curve;
mod curve_keys;
mod frame;
mod greeting;
mod handshake;
mod identity;
mod mechanism;
mod membership;
mod message;
mod plain;
mod socket_type;
mod subscription;
pub mod z85;
mod zap;

pub use codec::{
    CommandsUnsupported, DecodeError, Decoder, DecoderConfig, Encoder, Incoming, ReadInto,
};
pub use command::{
    Command, CommandError, CommandName, ErrorReason, Group, InvalidGroup, InvalidName, Metadata,
    Ping, PingContext, PropertyName, TooLong, Ttl, TtlTooLong,
};
pub use curve::{
    CurveClient, CurveClientStep, CurveCodec, CurveError, CurveServer, CurveServerStep,
    PendingCurveAuthentication,
};
pub use curve_keys::{KeyError, Keypair, PublicKey, SecretKey};
pub use frame::Frame;
pub use greeting::{Feed, Greeting, GreetingConfig, GreetingError, PeerGreeting, Replay, Version};
pub use handshake::{
    Established, HandshakeError, NullHandshake, NullZapConfig, PendingNullAuthentication,
    ServerConfig,
};
pub use identity::{Identity, InvalidIdentity};
pub use mechanism::{LegacyPeers, Mechanism, Role};
pub use membership::Membership;
pub use message::{EmptyMessage, IntoIter, Iter, Message, MessageMetadata};
pub use plain::{
    PendingPlainAuthentication, PlainClient, PlainClientStep, PlainServer, PlainServerStep,
};
pub use socket_type::SocketType;
pub use subscription::Subscription;
pub use zap::{
    Authenticated, Credential, InvalidZapReply, InvalidZapRequest, PlainCredentials,
    ZapCredentials, ZapDomain, ZapFailure, ZapReply, ZapRequest,
};
#[doc(no_inline)]
pub use zeroize::Zeroizing;
