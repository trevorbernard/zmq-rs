//! Security mechanisms for connections (RFC 24, 25, 26). Who may connect is
//! the ZAP handler's to say (RFC 27): see [`ZapHandler`](crate::ZapHandler).

use std::fmt;
use std::sync::Arc;

use zmtp::{Keypair, PlainCredentials, PublicKey};

/// How a connection secures itself. Both ends must agree on the mechanism.
///
/// A server asks the context's ZAP handler, the socket bound at
/// `inproc://zeromq.zap.01`, about each client, as libzmq does:
///
/// - NULL asks only with a ZAP domain. With no handler bound, the peer is
///   accepted, unless the domain is enforced.
/// - A PLAIN server always asks, and refuses every client while no handler
///   is bound.
/// - A CURVE server asks whenever a handler is bound, and with none
///   accepts any client that knows its public key, unless a domain is
///   enforced. With enforcing set and no domain it asks nobody.
#[derive(Clone, Default)]
#[non_exhaustive]
pub enum Security {
    /// No security (the default).
    #[default]
    Null,
    /// PLAIN client: sends a username and password in clear text, so use it
    /// only on trusted networks or over a secure transport.
    PlainClient(PlainCredentials),
    /// PLAIN server: the ZAP handler is asked about each client's username
    /// and password.
    PlainServer,
    /// CURVE client: encrypts and authenticates the connection with its
    /// long-term `keypair`, to the server whose public key is `server_key`.
    CurveClient {
        /// Our long-term keys. The server's ZAP handler sees the public
        /// key.
        keypair: Arc<Keypair>,
        /// The server's long-term public key, known before connecting.
        server_key: PublicKey,
    },
    /// CURVE server with its long-term `keypair`. Clients must know its
    /// public key. The ZAP handler is asked about each client's.
    CurveServer {
        /// Our long-term keys. Clients are configured with the public key.
        keypair: Arc<Keypair>,
    },
}

impl Security {
    /// A CURVE client with its long-term `keypair`, for the server whose
    /// public key is `server_key`.
    pub fn curve_client(keypair: impl Into<Arc<Keypair>>, server_key: PublicKey) -> Self {
        Self::CurveClient {
            keypair: keypair.into(),
            server_key,
        }
    }

    /// A CURVE server with its long-term `keypair`.
    pub fn curve_server(keypair: impl Into<Arc<Keypair>>) -> Self {
        Self::CurveServer {
            keypair: keypair.into(),
        }
    }
}

impl fmt::Debug for Security {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Null => f.write_str("Null"),
            Self::PlainClient(credentials) => {
                f.debug_tuple("PlainClient").field(credentials).finish()
            }
            Self::PlainServer => f.write_str("PlainServer"),
            Self::CurveClient {
                keypair,
                server_key,
            } => f
                .debug_struct("CurveClient")
                .field("public", &keypair.public())
                .field("server_key", server_key)
                .finish(),
            Self::CurveServer { keypair } => f
                .debug_struct("CurveServer")
                .field("public", &keypair.public())
                .finish(),
        }
    }
}

#[cfg(test)]
mod tests {
    use zmtp::SecretKey;

    use super::*;

    fn keypair() -> Keypair {
        Keypair::from_secret(SecretKey::from_bytes([7; 32]))
    }

    #[test]
    fn printing_a_mechanism_shows_no_secret() {
        let public = keypair().public();
        assert_eq!(format!("{:?}", Security::Null), "Null");
        let credentials = PlainCredentials {
            username: zmtp::Credential::new("admin").unwrap(),
            password: zmtp::Credential::new("hunter2").unwrap(),
        };
        assert_eq!(
            format!("{:?}", Security::PlainClient(credentials)),
            "PlainClient(PlainCredentials { username: Credential(..), password: Credential(..) })"
        );
        assert_eq!(format!("{:?}", Security::PlainServer), "PlainServer");
        assert_eq!(
            format!("{:?}", Security::curve_client(keypair(), public)),
            format!("CurveClient {{ public: {public:?}, server_key: {public:?} }}")
        );
        assert_eq!(
            format!("{:?}", Security::curve_server(keypair())),
            format!("CurveServer {{ public: {public:?} }}")
        );
    }
}
