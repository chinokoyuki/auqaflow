use std::fmt;

use crate::{Credential, ModelRequest, ModelResponse};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProviderError {
    InvalidRequest(String),
    Authentication(String),
    RateLimited,
    Unavailable(String),
}

impl fmt::Display for ProviderError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidRequest(message) => write!(f, "invalid model request: {message}"),
            Self::Authentication(message) => write!(f, "provider authentication failed: {message}"),
            Self::RateLimited => f.write_str("provider rate limit exceeded"),
            Self::Unavailable(message) => write!(f, "provider unavailable: {message}"),
        }
    }
}

impl std::error::Error for ProviderError {}

pub trait Provider: Send + Sync {
    fn complete(
        &self,
        request: &ModelRequest,
        credential: Option<&Credential>,
    ) -> Result<ModelResponse, ProviderError>;
}
