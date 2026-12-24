use std::fmt;
use std::future::Future;
use std::path::PathBuf;

use crate::{
    CreateRunParams, EventPage, Run, RunId, Session, SessionId, StartRunRecord, StoredMessage,
    Workspace, WorkspaceId,
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StorageError {
    NotFound(&'static str),
    IdempotencyConflict,
    InvalidCursor { cursor: u64, tail: u64 },
    StoreLocked,
    Busy,
    WriterUnavailable,
    Backend(String),
}

impl fmt::Display for StorageError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotFound(entity) => write!(f, "{entity} was not found"),
            Self::IdempotencyConflict => {
                f.write_str("request_key is already used for this session with a different request")
            }
            Self::InvalidCursor { cursor, tail } => write!(
                f,
                "event cursor {cursor} is ahead of current run tail {tail}"
            ),
            Self::StoreLocked => f.write_str("another live daemon already owns this store"),
            Self::Busy => f.write_str("storage is temporarily busy"),
            Self::WriterUnavailable => f.write_str("storage writer is unavailable"),
            Self::Backend(message) => write!(f, "storage backend error: {message}"),
        }
    }
}

impl std::error::Error for StorageError {}

pub trait RunStore: Send + Sync {
    fn open_workspace(
        &self,
        root_path: PathBuf,
        display_name: String,
        now_ms: i64,
    ) -> impl Future<Output = Result<Workspace, StorageError>> + Send;

    fn create_session(
        &self,
        session_id: SessionId,
        workspace_id: WorkspaceId,
        title: String,
        now_ms: i64,
    ) -> impl Future<Output = Result<Session, StorageError>> + Send;

    fn list_sessions(
        &self,
        workspace_id: Option<WorkspaceId>,
        limit: u32,
    ) -> impl Future<Output = Result<Vec<Session>, StorageError>> + Send;

    fn get_session_detail(
        &self,
        session_id: SessionId,
        runs_offset: u32,
        runs_limit: u32,
        messages_offset: u32,
        messages_limit: u32,
    ) -> impl Future<Output = Result<(Session, Vec<Run>, Vec<StoredMessage>), StorageError>> + Send;

    fn start_run_record(
        &self,
        params: CreateRunParams,
    ) -> impl Future<Output = Result<StartRunRecord, StorageError>> + Send;

    fn begin_run(
        &self,
        run_id: RunId,
        now_ms: i64,
    ) -> impl Future<Output = Result<Option<Run>, StorageError>> + Send;

    fn record_progress(
        &self,
        run_id: RunId,
        detail: String,
        now_ms: i64,
    ) -> impl Future<Output = Result<Option<Run>, StorageError>> + Send;

    fn complete_run(
        &self,
        run_id: RunId,
        assistant_text: String,
        now_ms: i64,
    ) -> impl Future<Output = Result<Option<Run>, StorageError>> + Send;

    fn fail_run(
        &self,
        run_id: RunId,
        reason: String,
        now_ms: i64,
    ) -> impl Future<Output = Result<Option<Run>, StorageError>> + Send;

    fn cancel_run(
        &self,
        run_id: RunId,
        reason: String,
        now_ms: i64,
    ) -> impl Future<Output = Result<Run, StorageError>> + Send;

    fn recover_interrupted(
        &self,
        now_ms: i64,
    ) -> impl Future<Output = Result<u32, StorageError>> + Send;

    fn get_run_with_messages(
        &self,
        run_id: RunId,
        messages_offset: u32,
        messages_limit: u32,
    ) -> impl Future<Output = Result<(Run, Vec<StoredMessage>), StorageError>> + Send;

    fn list_events_page(
        &self,
        run_id: RunId,
        after_seq: u64,
        limit: u32,
        max_bytes: usize,
    ) -> impl Future<Output = Result<EventPage, StorageError>> + Send;
}
