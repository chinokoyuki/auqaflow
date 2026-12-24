use std::fmt;

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct CredentialRef(String);

impl CredentialRef {
    pub fn new(id: impl Into<String>) -> Self {
        Self(id.into())
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

pub struct Credential(String);

impl Credential {
    pub fn new(secret: impl Into<String>) -> Self {
        Self(secret.into())
    }

    pub fn expose_secret(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for Credential {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Credential(***)")
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CredentialError {
    message: String,
}

impl CredentialError {
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }
}

impl fmt::Display for CredentialError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "credential store error: {}", self.message)
    }
}

impl std::error::Error for CredentialError {}

pub trait CredentialStore: Send + Sync {
    fn set(
        &self,
        reference: &CredentialRef,
        credential: &Credential,
    ) -> Result<(), CredentialError>;
    fn resolve(&self, reference: &CredentialRef) -> Result<Option<Credential>, CredentialError>;
    fn clear(&self, reference: &CredentialRef) -> Result<(), CredentialError>;
}

#[cfg(test)]
mod tests {
    use super::{Credential, CredentialRef};

    #[test]
    fn credential_debug_output_redacts_secret() {
        let credential = Credential::new("sk-synthetic-debug-canary");
        let debug = format!("{credential:?}");
        assert!(!debug.contains("sk-synthetic-debug-canary"));
        assert_eq!(credential.expose_secret(), "sk-synthetic-debug-canary");

        let reference = CredentialRef::new("profile-ref");
        assert_eq!(reference.as_str(), "profile-ref");
    }
}
