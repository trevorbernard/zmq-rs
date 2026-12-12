//! ZAP, the ZeroMQ Authentication Protocol (RFC 27).
//!
//! A server handshake hands the caller a [`ZapRequest`] and waits for a
//! [`ZapReply`]. Between them are RFC 27's frames, as libzmq sends and
//! checks them: the caller sends the request to the handler socket at
//! `inproc://zeromq.zap.01`, where a handler parses it and makes its reply.

use std::fmt;

use zeroize::Zeroizing;

use crate::command::{CommandError, MAX_SHORT, encode_metadata, parse_metadata};
use crate::{Frame, Message, Metadata, PublicKey, TooLong};

/// RFC 27's version, the only one.
const VERSION: &[u8] = b"1.0";

/// The request id libzmq sends with every request, and so do we: each
/// connection asks once, over its own pipe to the handler.
const REQUEST_ID: &[u8] = b"1";

/// What a server asks the ZAP handler about a connecting peer.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct ZapRequest {
    /// What the reply must repeat: `1` from libzmq and from us.
    pub request_id: Frame,
    /// The server's ZAP domain, possibly empty.
    pub domain: Frame,
    /// The peer's address: its IP over TCP, e.g. `127.0.0.1`; over IPC on
    /// Linux `localhost:uid:gid:pid`, the peer's user, group and process
    /// ids as the system reports them; empty otherwise.
    pub address: String,
    /// The server socket's own identity, as libzmq sends it.
    pub identity: Frame,
    /// What the peer presented.
    pub credentials: ZapCredentials,
    /// Whether it was read with its empty delimiter, as a ROUTER reads it
    /// and a REP does not: the reply is framed the same.
    delimited: bool,
}

impl ZapRequest {
    /// A request as a server would make it, to try a handler with.
    pub fn new(
        domain: impl Into<Frame>,
        address: impl Into<String>,
        identity: impl Into<Frame>,
        credentials: ZapCredentials,
    ) -> Self {
        Self {
            request_id: Frame::from(REQUEST_ID),
            domain: domain.into(),
            address: address.into(),
            identity: identity.into(),
            credentials,
            delimited: false,
        }
    }

    /// RFC 27's request as a server sends it to the handler socket: an
    /// empty delimiter, the version, the request id, the domain, the
    /// address, the identity, the mechanism and its credentials.
    pub fn to_message(&self) -> Message {
        let mut message = Message::new(Frame::new())
            .with(VERSION)
            .with(self.request_id.clone())
            .with(self.domain.clone())
            .with(self.address.clone())
            .with(self.identity.clone())
            .with(self.credentials.mechanism());
        match &self.credentials {
            ZapCredentials::Null => {}
            ZapCredentials::Plain(plain) => {
                message.push(plain.username.expose().to_vec());
                message.push(plain.password.expose().to_vec());
            }
            ZapCredentials::Curve(key) => message.push(key.as_bytes().to_vec()),
        }
        message
    }

    /// The reply to this request, for the socket it was received on: a
    /// ROUTER's begins with the delimiter its request began with, and a
    /// REP's has none, the socket adding it.
    pub fn reply(&self, reply: ZapReply) -> Message {
        let (status, text, user_id, metadata) = match reply {
            ZapReply::Ok { user_id, metadata } => {
                let mut encoded = Vec::new();
                encode_metadata(&metadata, &mut encoded);
                ("200", "OK", user_id, Frame::from(encoded))
            }
            ZapReply::TemporaryFailure => ("300", "Temporary failure", Frame::new(), Frame::new()),
            ZapReply::AuthenticationFailure => {
                ("400", "Authentication failure", Frame::new(), Frame::new())
            }
            ZapReply::InternalError => ("500", "Internal error", Frame::new(), Frame::new()),
        };
        let mut message = if self.delimited {
            Message::new(Frame::new()).with(VERSION)
        } else {
            Message::new(VERSION)
        };
        message.extend([
            self.request_id.clone(),
            Frame::from(status),
            Frame::from(text),
            user_id,
            metadata,
        ]);
        message
    }

    /// The reply that accepts the peer as `user_id`, with no metadata.
    pub fn accept(&self, user_id: impl Into<Frame>) -> Message {
        self.reply(ZapReply::Ok {
            user_id: user_id.into(),
            metadata: Metadata::new(),
        })
    }

    /// The reply that refuses the peer's credentials, status 400.
    pub fn deny(&self) -> Message {
        self.reply(ZapReply::AuthenticationFailure)
    }
}

/// Parses what a handler socket received: a REP's request body, or the
/// message a ROUTER received after the peer's identity, which begins with
/// an empty delimiter.
impl TryFrom<&Message> for ZapRequest {
    type Error = InvalidZapRequest;

    fn try_from(message: &Message) -> Result<Self, InvalidZapRequest> {
        let (first, rest) = message.split_first();
        let delimited = first.is_empty();
        let frames: Vec<&Frame> = if delimited {
            rest.iter().collect()
        } else {
            message.iter().collect()
        };
        let [
            version,
            request_id,
            domain,
            address,
            identity,
            mechanism,
            credentials @ ..,
        ] = frames.as_slice()
        else {
            return Err(InvalidZapRequest::Malformed);
        };
        if version.as_bytes() != VERSION {
            return Err(InvalidZapRequest::Version);
        }
        let credentials = match (mechanism.as_bytes(), credentials) {
            (b"NULL", []) => ZapCredentials::Null,
            (b"PLAIN", [username, password]) => {
                let credential = |frame: &Frame| {
                    Credential::new(frame.to_vec()).map_err(|_| InvalidZapRequest::Credentials)
                };
                ZapCredentials::Plain(PlainCredentials {
                    username: credential(username)?,
                    password: credential(password)?,
                })
            }
            (b"CURVE", [key]) => {
                let key = <[u8; 32]>::try_from(key.as_bytes())
                    .map_err(|_| InvalidZapRequest::Credentials)?;
                ZapCredentials::Curve(PublicKey::from_bytes(key))
            }
            (b"NULL" | b"PLAIN" | b"CURVE", _) => return Err(InvalidZapRequest::Credentials),
            _ => return Err(InvalidZapRequest::Mechanism),
        };
        Ok(Self {
            request_id: (*request_id).clone(),
            domain: (*domain).clone(),
            address: String::from_utf8(address.to_vec())
                .map_err(|_| InvalidZapRequest::Malformed)?,
            identity: (*identity).clone(),
            credentials,
            delimited,
        })
    }
}

/// Why a message a handler received is not a ZAP request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum InvalidZapRequest {
    /// Too few frames, or an address that is not text.
    Malformed,
    /// A version other than `1.0`.
    Version,
    /// A mechanism other than NULL, PLAIN and CURVE.
    Mechanism,
    /// Not the credentials its mechanism presents.
    Credentials,
}

impl fmt::Display for InvalidZapRequest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Malformed => "not framed as a ZAP request",
            Self::Version => "a ZAP version other than 1.0",
            Self::Mechanism => "a mechanism other than NULL, PLAIN and CURVE",
            Self::Credentials => "not the credentials of its mechanism",
        })
    }
}

impl std::error::Error for InvalidZapRequest {}

impl ZapReply {
    /// Parses what the handler socket sent back for the request with
    /// `request_id`, checking what libzmq checks and in its order: seven
    /// frames, an empty delimiter, the version, the request id, a status
    /// of 200, 300, 400 or 500, and metadata that parses, whatever the
    /// status.
    pub fn parse(message: &Message, request_id: &[u8]) -> Result<Self, InvalidZapReply> {
        let frames: Vec<&Frame> = message.iter().collect();
        let [delimiter, version, id, status, _text, user_id, metadata] = frames.as_slice() else {
            return Err(InvalidZapReply::Malformed);
        };
        if !delimiter.is_empty() {
            return Err(InvalidZapReply::Unspecified);
        }
        if version.as_bytes() != VERSION {
            return Err(InvalidZapReply::BadVersion);
        }
        if id.as_bytes() != request_id {
            return Err(InvalidZapReply::BadRequestId);
        }
        let failure = match status.as_bytes() {
            b"200" => None,
            b"300" => Some(Self::TemporaryFailure),
            b"400" => Some(Self::AuthenticationFailure),
            b"500" => Some(Self::InternalError),
            _ => return Err(InvalidZapReply::InvalidStatusCode),
        };
        let metadata =
            parse_metadata(metadata, "ZAP reply").map_err(InvalidZapReply::InvalidMetadata)?;
        Ok(failure.unwrap_or_else(|| Self::Ok {
            user_id: (*user_id).clone(),
            metadata,
        }))
    }
}

/// Why a handler's reply fails the handshake it was asked about: libzmq's
/// `ZMQ_PROTOCOL_ERROR_ZAP_*`.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum InvalidZapReply {
    /// Not seven frames.
    Malformed,
    /// The first frame, the delimiter, is not empty.
    Unspecified,
    /// A version other than `1.0`.
    BadVersion,
    /// Not the request's id.
    BadRequestId,
    /// A status other than 200, 300, 400 and 500.
    InvalidStatusCode,
    /// Metadata that does not parse.
    InvalidMetadata(CommandError),
}

impl fmt::Display for InvalidZapReply {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Malformed => f.write_str("a ZAP reply of other than seven frames"),
            Self::Unspecified => f.write_str("a ZAP reply that does not begin with a delimiter"),
            Self::BadVersion => f.write_str("a ZAP reply of a version other than 1.0"),
            Self::BadRequestId => f.write_str("a ZAP reply to another request"),
            Self::InvalidStatusCode => f.write_str("a ZAP status other than 200, 300, 400 and 500"),
            Self::InvalidMetadata(error) => write!(f, "ZAP metadata: {error}"),
        }
    }
}

impl std::error::Error for InvalidZapReply {}

/// A ZAP domain: at most 255 octets, as libzmq's `ZMQ_ZAP_DOMAIN`. Empty
/// by default, which is no domain.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ZapDomain(Frame);

impl ZapDomain {
    /// Validates `domain`: at most 255 octets.
    pub fn new(domain: impl Into<Frame>) -> Result<Self, TooLong> {
        let domain = domain.into();
        if domain.len() > MAX_SHORT {
            return Err(TooLong { max: MAX_SHORT });
        }
        Ok(Self(domain))
    }

    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }

    /// Whether there is none: libzmq asks nothing of a NULL socket then.
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

impl From<ZapDomain> for Frame {
    fn from(domain: ZapDomain) -> Self {
        domain.0
    }
}

/// The credentials a peer presented, by mechanism.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum ZapCredentials {
    /// NULL presents nothing.
    Null,
    /// PLAIN presents a username and password.
    Plain(PlainCredentials),
    /// CURVE presents the client's long-term public key, which the
    /// handshake has proven the client holds the secret key for.
    Curve(PublicKey),
}

/// The ZAP handler's verdict.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum ZapReply {
    /// 200: accepted, with the user id and metadata to attach to the
    /// connection.
    Ok { user_id: Frame, metadata: Metadata },
    /// 300: try again later. The connection closes without an ERROR.
    TemporaryFailure,
    /// 400: the credentials were rejected. The peer receives ERROR `400`.
    AuthenticationFailure,
    /// 500: the handler failed. The peer receives ERROR `500`.
    InternalError,
}

/// Why authentication failed, as reported by [`ZapReply`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ZapFailure {
    /// 300: try again later.
    Temporary,
    /// 400: the credentials were rejected.
    Denied,
    /// 500: the handler failed.
    Internal,
}

/// What an accepted peer is known as.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Authenticated {
    pub user_id: Frame,
    pub metadata: Metadata,
}

/// A PLAIN username and password.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlainCredentials {
    pub username: Credential,
    pub password: Credential,
}

/// A secret of at most 255 octets, zeroed when dropped and never printed.
#[derive(Clone, PartialEq, Eq, Default)]
pub struct Credential(Zeroizing<Vec<u8>>);

impl ZapCredentials {
    /// The mechanism name RFC 27 puts in the request.
    pub fn mechanism(&self) -> &'static str {
        match self {
            Self::Null => "NULL",
            Self::Plain(_) => "PLAIN",
            Self::Curve(_) => "CURVE",
        }
    }
}

impl Credential {
    /// Validates `value`: at most 255 octets.
    pub fn new(value: impl Into<Vec<u8>>) -> Result<Self, TooLong> {
        let value = Zeroizing::new(value.into());
        // PLAIN's HELLO sends each as a short string.
        if value.len() > MAX_SHORT {
            return Err(TooLong { max: MAX_SHORT });
        }
        Ok(Self(value))
    }

    /// The secret octets.
    pub fn expose(&self) -> &[u8] {
        &self.0
    }
}

impl fmt::Debug for Credential {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Credential(..)")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn credentials_hold_up_to_255_octets() {
        assert_eq!(
            Credential::new(vec![b'x'; 255]).unwrap().expose().len(),
            255
        );
        assert_eq!(Credential::new(vec![b'x'; 256]), Err(TooLong { max: 255 }));
        assert_eq!(Credential::new("").unwrap().expose(), b"");
    }

    #[test]
    fn credentials_are_never_printed() {
        let credentials = PlainCredentials {
            username: Credential::new("admin").unwrap(),
            password: Credential::new("hunter2").unwrap(),
        };
        let printed = format!("{credentials:?}");
        assert!(
            !printed.contains("admin") && !printed.contains("hunter2"),
            "{printed}"
        );
        assert!(printed.contains("Credential(..)"), "{printed}");
    }

    #[test]
    fn mechanism_names() {
        assert_eq!(ZapCredentials::Null.mechanism(), "NULL");
        let plain = ZapCredentials::Plain(PlainCredentials {
            username: Credential::default(),
            password: Credential::default(),
        });
        assert_eq!(plain.mechanism(), "PLAIN");
    }

    fn frames(frames: &[&[u8]]) -> Message {
        Message::try_from(
            frames
                .iter()
                .map(|frame| Frame::copy_from_slice(frame))
                .collect::<Vec<_>>(),
        )
        .unwrap()
    }

    fn plain() -> ZapCredentials {
        ZapCredentials::Plain(PlainCredentials {
            username: Credential::new("admin").unwrap(),
            password: Credential::new("hunter2").unwrap(),
        })
    }

    /// The frames libzmq's `zap_client_t::send_zap_request` writes.
    #[test]
    fn a_request_is_sent_as_libzmq_sends_it() {
        let request = ZapRequest::new("global", "10.0.0.1", "server", plain());
        assert_eq!(
            request.to_message(),
            frames(&[
                b"",
                b"1.0",
                b"1",
                b"global",
                b"10.0.0.1",
                b"server",
                b"PLAIN",
                b"admin",
                b"hunter2",
            ])
        );
        let null = ZapRequest::new("", "::1", "", ZapCredentials::Null);
        assert_eq!(
            null.to_message(),
            frames(&[b"", b"1.0", b"1", b"", b"::1", b"", b"NULL"])
        );
        let key = PublicKey::from_bytes([7; 32]);
        let curve = ZapRequest::new("", "::1", "", ZapCredentials::Curve(key));
        assert_eq!(curve.to_message().last().as_bytes(), [7; 32]);
    }

    /// A ROUTER reads the delimiter and a REP's body starts after it; the
    /// reply to each is framed for its socket.
    #[test]
    fn a_handler_parses_a_request_with_its_delimiter_or_without() {
        let sent = ZapRequest::new("global", "10.0.0.1", "server", plain());
        let as_router = sent.to_message();
        let as_rep =
            Message::try_from(as_router.iter().skip(1).cloned().collect::<Vec<_>>()).unwrap();

        let routed = ZapRequest::try_from(&as_router).unwrap();
        assert_eq!(routed.credentials, sent.credentials);
        assert_eq!(routed.domain, sent.domain);
        assert_eq!(routed.address, sent.address);
        assert_eq!(routed.identity, sent.identity);
        assert_eq!(
            routed.accept("alice"),
            frames(&[b"", b"1.0", b"1", b"200", b"OK", b"alice", b""])
        );

        let replied = ZapRequest::try_from(&as_rep).unwrap();
        assert_eq!(replied, sent);
        assert_eq!(
            replied.deny(),
            frames(&[b"1.0", b"1", b"400", b"Authentication failure", b"", b""])
        );
    }

    #[test]
    fn a_reply_repeats_the_request_s_id() {
        let request =
            ZapRequest::try_from(&frames(&[b"1.0", b"77", b"", b"::1", b"", b"NULL"])).unwrap();
        assert_eq!(request.request_id, Frame::from("77"));
        assert_eq!(request.deny().get(1), Some(&Frame::from("77")));
    }

    #[test]
    fn what_is_not_a_request_is_refused_by_its_fault() {
        let parse = |message: &[&[u8]]| ZapRequest::try_from(&frames(message));
        assert_eq!(
            parse(&[b"1.0", b"1", b"", b"::1", b""]),
            Err(InvalidZapRequest::Malformed)
        );
        assert_eq!(
            parse(&[b"2.0", b"1", b"", b"::1", b"", b"NULL"]),
            Err(InvalidZapRequest::Version)
        );
        assert_eq!(
            parse(&[b"1.0", b"1", b"", b"::1", b"", b"GSSAPI", b"token"]),
            Err(InvalidZapRequest::Mechanism)
        );
        assert_eq!(
            parse(&[b"1.0", b"1", b"", b"::1", b"", b"NULL", b"extra"]),
            Err(InvalidZapRequest::Credentials)
        );
        assert_eq!(
            parse(&[b"1.0", b"1", b"", b"::1", b"", b"PLAIN", b"admin"]),
            Err(InvalidZapRequest::Credentials)
        );
        assert_eq!(
            parse(&[b"1.0", b"1", b"", b"::1", b"", b"CURVE", b"short"]),
            Err(InvalidZapRequest::Credentials)
        );
        assert_eq!(
            parse(&[b"1.0", b"1", b"", b"\xff", b"", b"NULL"]),
            Err(InvalidZapRequest::Malformed)
        );
    }

    #[test]
    fn every_reply_a_handler_makes_parses_back() {
        let mut metadata = Metadata::new();
        metadata
            .insert(crate::PropertyName::new("Hello").unwrap(), "World")
            .unwrap();
        let replies = [
            ZapReply::Ok {
                user_id: Frame::from("alice"),
                metadata,
            },
            ZapReply::TemporaryFailure,
            ZapReply::AuthenticationFailure,
            ZapReply::InternalError,
        ];
        let request = ZapRequest::try_from(
            &ZapRequest::new("", "::1", "", ZapCredentials::Null).to_message(),
        )
        .unwrap();
        for reply in replies {
            let sent = request.reply(reply.clone());
            assert_eq!(ZapReply::parse(&sent, b"1"), Ok(reply));
        }
    }

    /// libzmq's `receive_and_process_zap_reply`, check by check.
    #[test]
    fn a_reply_is_checked_as_libzmq_checks_it() {
        let parse = |message: &[&[u8]]| ZapReply::parse(&frames(message), b"1");
        assert_eq!(
            parse(&[b"", b"1.0", b"1", b"200", b"OK", b""]),
            Err(InvalidZapReply::Malformed)
        );
        assert_eq!(
            parse(&[b"", b"1.0", b"1", b"200", b"OK", b"", b"", b""]),
            Err(InvalidZapReply::Malformed)
        );
        assert_eq!(
            parse(&[b"x", b"1.0", b"1", b"200", b"OK", b"", b""]),
            Err(InvalidZapReply::Unspecified)
        );
        assert_eq!(
            parse(&[b"", b"1.1", b"1", b"200", b"OK", b"", b""]),
            Err(InvalidZapReply::BadVersion)
        );
        assert_eq!(
            parse(&[b"", b"1.0", b"2", b"200", b"OK", b"", b""]),
            Err(InvalidZapReply::BadRequestId)
        );
        for status in [&b"600"[..], b"100", b"201", b"20", b"2000", b""] {
            assert_eq!(
                parse(&[b"", b"1.0", b"1", status, b"", b"", b""]),
                Err(InvalidZapReply::InvalidStatusCode),
                "{status:?}"
            );
        }
        // Metadata is parsed whatever the status.
        assert!(matches!(
            parse(&[b"", b"1.0", b"1", b"400", b"", b"", b"\x05abc"]),
            Err(InvalidZapReply::InvalidMetadata(_))
        ));
        // The status text is not looked at.
        assert_eq!(
            parse(&[b"", b"1.0", b"1", b"300", b"whatever", b"", b""]),
            Ok(ZapReply::TemporaryFailure)
        );
    }

    #[test]
    fn a_domain_holds_up_to_255_octets() {
        assert_eq!(
            ZapDomain::new(vec![b'd'; 255]).unwrap().as_bytes().len(),
            255
        );
        assert_eq!(ZapDomain::new(vec![b'd'; 256]), Err(TooLong { max: 255 }));
        assert!(ZapDomain::default().is_empty());
        assert!(!ZapDomain::new("global").unwrap().is_empty());
    }
}
