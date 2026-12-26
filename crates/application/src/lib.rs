pub mod context;
pub mod fixtures;
pub mod profiles;
pub mod runs;

pub use auqaflow_core::BoundProfileCredential;
pub use context::{
    ConversationPreviewInput, ConversationPreviewOutcome, ConversationTurnInput,
    ConversationTurnLookup, HistoryConsentInput, StartConversationTurnOutcome,
    assemble_conversation_context,
};
pub use profiles::{
    InMemoryCredentialVault, ProfileDeleteView, ProfileImportView, ProfileService,
    ProfileUpdatePatch, ProfileView, vault_target_for,
};

pub use runs::{
    DEFAULT_LONG_POLL_WAIT_MS, DEFAULT_MOCK_STEPS, DEFAULT_PAGE_LIMIT,
    DEFAULT_RUN_OUTPUT_PAGE_BYTES, DEFAULT_STEP_DELAY_MS, DEFAULT_STREAM_BATCH_BYTES,
    DEFAULT_STREAM_FLUSH_INTERVAL_MS, HistoryConsentDetails, MAX_EVENT_PAGE_BYTES,
    MAX_LONG_POLL_WAIT_MS, MAX_MOCK_STEPS, MAX_PAGE_LIMIT, MAX_RUN_OUTPUT_PAGE_BYTES,
    MAX_STEP_DELAY_MS, MAX_STREAM_RUN_OUTPUT_BYTES, RunService, ServiceError,
    StartProfileStreamInput, StartRunInput, StreamRunConfig,
};

use std::fmt;
use std::path::{Path, PathBuf};

use auqaflow_core::{
    Credential, CredentialError, CredentialRef, CredentialStore, Message, ModelRequest,
    ModelResponse, Provider, ProviderError,
};

#[derive(Debug)]
pub enum AppError {
    InvalidRequest(&'static str),
    Workspace(String),
    MissingCredential,
    Credential(CredentialError),
    Provider(ProviderError),
}

impl fmt::Display for AppError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidRequest(message) => write!(f, "invalid application request: {message}"),
            Self::Workspace(message) => write!(f, "workspace error: {message}"),
            Self::MissingCredential => f.write_str("referenced credential was not found"),
            Self::Credential(error) => write!(f, "{error}"),
            Self::Provider(error) => write!(f, "{error}"),
        }
    }
}

impl std::error::Error for AppError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Credential(error) => Some(error),
            Self::Provider(error) => Some(error),
            _ => None,
        }
    }
}

impl From<CredentialError> for AppError {
    fn from(error: CredentialError) -> Self {
        Self::Credential(error)
    }
}

impl From<ProviderError> for AppError {
    fn from(error: ProviderError) -> Self {
        Self::Provider(error)
    }
}

pub struct WorkspaceContext {
    root: PathBuf,
    instructions: Option<String>,
}

impl WorkspaceContext {
    pub fn open(root: impl AsRef<Path>) -> Result<Self, AppError> {
        let root = root.as_ref().canonicalize().map_err(|error| {
            AppError::Workspace(format!("cannot resolve workspace root: {error}"))
        })?;
        if !root.is_dir() {
            return Err(AppError::Workspace(
                "workspace root is not a directory".to_owned(),
            ));
        }

        let instructions = match std::fs::read_to_string(root.join("AGENTS.md")) {
            Ok(text) if !text.trim().is_empty() => Some(text),
            Ok(_) => None,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
            Err(error) => {
                return Err(AppError::Workspace(format!(
                    "cannot read workspace guidance: {error}"
                )));
            }
        };

        Ok(Self { root, instructions })
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    pub fn instructions(&self) -> Option<&str> {
        self.instructions.as_deref()
    }
}

#[derive(Debug, Clone)]
pub struct SendMessage {
    pub model: String,
    pub prompt: String,
    pub credential_ref: Option<CredentialRef>,
}

pub struct Application<P, C> {
    provider: P,
    credentials: C,
    workspace: WorkspaceContext,
}

impl<P: Provider, C: CredentialStore> Application<P, C> {
    pub fn new(provider: P, credentials: C, workspace: WorkspaceContext) -> Self {
        Self {
            provider,
            credentials,
            workspace,
        }
    }

    pub fn provider(&self) -> &P {
        &self.provider
    }

    pub fn send_message(&self, command: SendMessage) -> Result<ModelResponse, AppError> {
        if command.model.trim().is_empty() {
            return Err(AppError::InvalidRequest("model must not be empty"));
        }
        if command.prompt.trim().is_empty() {
            return Err(AppError::InvalidRequest("prompt must not be empty"));
        }

        let credential: Option<Credential> = match &command.credential_ref {
            Some(reference) => Some(
                self.credentials
                    .resolve(reference)?
                    .ok_or(AppError::MissingCredential)?,
            ),
            None => None,
        };

        let mut messages = Vec::new();
        if let Some(instructions) = self.workspace.instructions() {
            messages.push(Message::system(format!(
                "Project guidance:\n{instructions}"
            )));
        }
        messages.push(Message::user(command.prompt));

        let request = ModelRequest {
            model: command.model,
            messages,
            max_output_tokens: None,
        };

        Ok(self.provider.complete(&request, credential.as_ref())?)
    }
}
