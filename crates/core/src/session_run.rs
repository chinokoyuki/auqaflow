use std::fmt;
use std::path::PathBuf;

use crate::Role;

pub const MAX_ID_BYTES: usize = 128;
pub const MAX_REQUEST_KEY_BYTES: usize = 128;
pub const MAX_PROMPT_BYTES: usize = 16 * 1024;
pub const MAX_TITLE_BYTES: usize = 256;
pub const SNAPSHOT_INLINE_TEXT_MAX_BYTES: usize = 32 * 1024;
pub const MAX_STREAM_SEGMENT_BYTES: usize = 8 * 1024;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DomainError(pub &'static str);

impl fmt::Display for DomainError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.0)
    }
}

impl std::error::Error for DomainError {}

pub fn validate_opaque_id(value: &str) -> Result<(), DomainError> {
    if value.is_empty() || value.len() > MAX_ID_BYTES {
        return Err(DomainError("opaque ID must be 1..=128 bytes"));
    }
    if !value
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
    {
        return Err(DomainError(
            "opaque ID may only contain ASCII letters, digits, '-' and '_'",
        ));
    }
    Ok(())
}

macro_rules! opaque_id {
    ($name:ident) => {
        #[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
        pub struct $name(String);

        impl $name {
            pub fn new(value: impl Into<String>) -> Result<Self, DomainError> {
                let value = value.into();
                validate_opaque_id(&value)?;
                Ok(Self(value))
            }

            pub fn as_str(&self) -> &str {
                &self.0
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(&self.0)
            }
        }
    };
}

opaque_id!(WorkspaceId);
opaque_id!(SessionId);
opaque_id!(RunId);

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Workspace {
    pub id: WorkspaceId,
    pub display_name: String,
    pub root_path: PathBuf,
    pub created_at_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Session {
    pub id: SessionId,
    pub workspace_id: WorkspaceId,
    pub title: String,
    pub created_at_ms: i64,
    pub updated_at_ms: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RunState {
    Queued,
    Running,
    Succeeded,
    Failed,
    Cancelled,
    Interrupted,
}

impl RunState {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Queued => "queued",
            Self::Running => "running",
            Self::Succeeded => "succeeded",
            Self::Failed => "failed",
            Self::Cancelled => "cancelled",
            Self::Interrupted => "interrupted",
        }
    }

    pub fn from_label(value: &str) -> Option<Self> {
        match value {
            "queued" => Some(Self::Queued),
            "running" => Some(Self::Running),
            "succeeded" => Some(Self::Succeeded),
            "failed" => Some(Self::Failed),
            "cancelled" => Some(Self::Cancelled),
            "interrupted" => Some(Self::Interrupted),
            _ => None,
        }
    }

    pub const fn is_terminal(self) -> bool {
        matches!(
            self,
            Self::Succeeded | Self::Failed | Self::Cancelled | Self::Interrupted
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunSelection {
    pub profile_id: String,
    pub protocol: String,
    pub model: String,
    pub base_url: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StreamMessageStatus {
    InProgress,
    Complete,
    Partial,
}

impl StreamMessageStatus {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::InProgress => "in_progress",
            Self::Complete => "complete",
            Self::Partial => "partial",
        }
    }

    pub fn from_label(value: &str) -> Option<Self> {
        match value {
            "in_progress" => Some(Self::InProgress),
            "complete" => Some(Self::Complete),
            "partial" => Some(Self::Partial),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Run {
    pub id: RunId,
    pub session_id: SessionId,
    pub request_key: String,
    pub request_payload: String,
    pub prompt: String,
    pub state: RunState,
    pub stop_reason: Option<String>,
    pub result_text: Option<String>,
    pub created_at_ms: i64,
    pub started_at_ms: Option<i64>,
    pub finished_at_ms: Option<i64>,
    pub last_event_seq: u64,
    pub selection: Option<RunSelection>,
    pub finish_reason: Option<String>,
    pub input_tokens: Option<u32>,
    pub output_tokens: Option<u32>,
    pub output_bytes: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredMessage {
    pub id: i64,
    pub session_id: SessionId,
    pub run_id: Option<RunId>,
    pub role: Role,
    pub content: String,
    pub created_at_ms: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RunEventKind {
    Queued,
    Running,
    Progress,
    Succeeded,
    Failed,
    Cancelled,
    Interrupted,
}

impl RunEventKind {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Queued => "run.queued",
            Self::Running => "run.running",
            Self::Progress => "run.progress",
            Self::Succeeded => "run.succeeded",
            Self::Failed => "run.failed",
            Self::Cancelled => "run.cancelled",
            Self::Interrupted => "run.interrupted",
        }
    }

    pub fn from_label(value: &str) -> Option<Self> {
        match value {
            "run.queued" => Some(Self::Queued),
            "run.running" => Some(Self::Running),
            "run.progress" => Some(Self::Progress),
            "run.succeeded" => Some(Self::Succeeded),
            "run.failed" => Some(Self::Failed),
            "run.cancelled" => Some(Self::Cancelled),
            "run.interrupted" => Some(Self::Interrupted),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DurableEvent {
    pub run_id: RunId,
    pub seq: u64,
    pub kind: RunEventKind,
    pub state: RunState,
    pub created_at_ms: i64,
    pub message_role: Option<Role>,
    pub message_content: Option<String>,
    pub detail: Option<String>,
    pub byte_offset: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EventPage {
    pub run_id: RunId,
    pub events: Vec<DurableEvent>,
    pub next_cursor: u64,
    pub tail_seq: u64,
    pub has_more: bool,
}

#[derive(Debug, Clone)]
pub struct CreateRunParams {
    pub run_id: RunId,
    pub session_id: SessionId,
    pub request_key: String,
    pub request_payload: String,
    pub prompt: String,
    pub now_ms: i64,
}

#[derive(Debug, Clone)]
pub struct StartRunRecord {
    pub run: Run,
    pub created: bool,
}

#[derive(Debug, Clone)]
pub struct CreateStreamRunParams {
    pub run_id: RunId,
    pub session_id: SessionId,
    pub request_key: String,
    pub request_payload: String,
    pub prompt: String,
    pub selection: RunSelection,
    pub now_ms: i64,
}

#[derive(Debug, Clone)]
pub struct StreamBatchCommit {
    pub run: Run,
    pub total_bytes: u64,
    pub appended: bool,
}

#[derive(Debug, Clone)]
pub struct StreamFinalizeRequest {
    pub run_id: RunId,
    pub expected: Vec<RunState>,
    pub to_state: RunState,
    pub finish_reason: Option<String>,
    pub stop_reason: String,
    pub input_tokens: Option<u32>,
    pub output_tokens: Option<u32>,
    pub tail_text: Option<String>,
    pub now_ms: i64,
}

#[derive(Debug, Clone)]
pub struct StreamOutputPage {
    pub run: Run,
    pub message_id: i64,
    pub message_status: StreamMessageStatus,
    pub text: String,
    pub byte_offset: u64,
    pub next_byte: u64,
    pub total_bytes: u64,
    pub has_more: bool,
}
