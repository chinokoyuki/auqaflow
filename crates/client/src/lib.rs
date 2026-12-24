mod connection;
mod startup;

pub use connection::{RpcConnection, RpcStream};
pub use startup::{ClientOptions, DaemonClient, default_daemon_path};

use std::fmt;
use std::io;

use auqaflow_protocol::{FrameError, ResponseError, RpcErrorObject};

#[derive(Debug)]
pub enum ClientError {
    Io(io::Error),
    Frame(FrameError),
    Protocol(ResponseError),
    Encode(serde_json::Error),
    Decode(String),
    Rpc(RpcErrorObject),
    Timeout(&'static str),
    ConnectionUnusable,
    TrailingResponseData,
    Disconnected,
    TruncatedFrame,
    StartupTimeout {
        timeout_ms: u64,
        detail: String,
    },
    PeerRejected(String),
    StoreIdentityMismatch {
        expected: String,
        actual: Option<String>,
    },
    InvalidConfiguration(String),
}

impl fmt::Display for ClientError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(error) => write!(f, "transport I/O error: {error}"),
            Self::Frame(error) => write!(f, "{error}"),
            Self::Protocol(error) => write!(f, "{error}"),
            Self::Encode(error) => write!(f, "failed to encode request: {error}"),
            Self::Decode(message) => write!(f, "failed to decode response: {message}"),
            Self::Rpc(error) => write!(f, "{error}"),
            Self::Timeout(context) => write!(f, "timed out during {context}"),
            Self::ConnectionUnusable => {
                f.write_str("connection is no longer usable; reconnect explicitly")
            }
            Self::TrailingResponseData => {
                f.write_str("trailing response bytes remained after matched response")
            }
            Self::Disconnected => f.write_str("daemon closed the connection"),
            Self::TruncatedFrame => f.write_str("connection closed with a partial frame"),
            Self::StartupTimeout { timeout_ms, detail } => {
                write!(
                    f,
                    "daemon startup/connect timed out after {timeout_ms} ms ({detail})"
                )
            }
            Self::PeerRejected(message) => write!(f, "daemon peer rejected: {message}"),
            Self::StoreIdentityMismatch { expected, actual } => write!(
                f,
                "daemon store identity mismatch: intended {expected}, daemon reported {actual:?}"
            ),
            Self::InvalidConfiguration(message) => {
                write!(f, "invalid client configuration: {message}")
            }
        }
    }
}

impl std::error::Error for ClientError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(error) => Some(error),
            Self::Frame(error) => Some(error),
            Self::Protocol(error) => Some(error),
            Self::Encode(error) => Some(error),
            Self::Rpc(error) => Some(error),
            _ => None,
        }
    }
}

impl From<io::Error> for ClientError {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}

impl From<FrameError> for ClientError {
    fn from(error: FrameError) -> Self {
        Self::Frame(error)
    }
}

impl From<ResponseError> for ClientError {
    fn from(error: ResponseError) -> Self {
        Self::Protocol(error)
    }
}

impl ClientError {
    pub fn is_peer_or_security_failure(&self) -> bool {
        matches!(self, Self::PeerRejected(_) | Self::StartupTimeout { .. })
            || matches!(self, Self::Io(err) if err.raw_os_error() == Some(5))
    }
}
