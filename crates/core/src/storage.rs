use std::fmt;
use std::future::Future;
use std::path::PathBuf;

use crate::{
    ChatHistoryPage, CreateRunParams, CreateStreamRunParams, CreateTurnRunParams, EventPage,
    HistoryCandidatesSnapshot, HistoryPairText, NewProfile, ProfileDuplicateMode,
    ProfileImportStorageResult, ProfileUpdateStorageResult, ProfileUpdateValues, ProviderProfile,
    Run, RunId, Session, SessionId, StartRunRecord, StoredMessage, StreamBatchCommit,
    StreamFinalizeRequest, StreamOutputPage, TurnContextRecord, TurnRunRecord, VaultJournalEntry,
    Workspace, WorkspaceId,
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StorageError {
    NotFound(&'static str),
    IdempotencyConflict,
    ProfileConflict,
    ProfileEndpointChanged,
    ProfileRevisionChanged,
    InvalidCursor { cursor: u64, tail: u64 },
    InvalidByteOffset,
    InvalidStreamSegment,
    HistoryChanged,
    ConcurrentTurn,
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
            Self::ProfileConflict => f.write_str("profile id already exists"),
            Self::ProfileEndpointChanged => {
                f.write_str("profile endpoint changed before credential binding committed")
            }
            Self::ProfileRevisionChanged => {
                f.write_str("profile revision changed before operation committed")
            }
            Self::InvalidCursor { cursor, tail } => write!(
                f,
                "event cursor {cursor} is ahead of current run tail {tail}"
            ),
            Self::InvalidByteOffset => {
                f.write_str("byte cursor is not on a UTF-8 character boundary")
            }
            Self::InvalidStreamSegment => f.write_str(
                "stream segment exceeds maximum durable event size; split into smaller batches",
            ),
            Self::HistoryChanged => f.write_str("session history changed since context snapshot"),
            Self::ConcurrentTurn => f.write_str("concurrent turn active in session"),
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

    fn get_run_by_key(
        &self,
        session_id: SessionId,
        request_key: &str,
    ) -> impl Future<Output = Result<Option<Run>, StorageError>> + Send;

    fn start_stream_run_record(
        &self,
        params: CreateStreamRunParams,
    ) -> impl Future<Output = Result<StartRunRecord, StorageError>> + Send;

    fn append_stream_batch(
        &self,
        run_id: RunId,
        byte_offset: u64,
        text: String,
        now_ms: i64,
    ) -> impl Future<Output = Result<StreamBatchCommit, StorageError>> + Send;

    fn finalize_stream_run(
        &self,
        request: StreamFinalizeRequest,
    ) -> impl Future<Output = Result<Run, StorageError>> + Send;

    fn get_stream_output_page(
        &self,
        run_id: RunId,
        after_byte: u64,
        max_bytes: usize,
    ) -> impl Future<Output = Result<StreamOutputPage, StorageError>> + Send;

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

    fn import_profile(
        &self,
        profile: NewProfile,
        duplicate: ProfileDuplicateMode,
        now_ms: i64,
    ) -> impl Future<Output = Result<ProfileImportStorageResult, StorageError>> + Send;

    fn list_profiles(
        &self,
        limit: u32,
    ) -> impl Future<Output = Result<Vec<ProviderProfile>, StorageError>> + Send;

    fn get_profile(
        &self,
        id: &str,
    ) -> impl Future<Output = Result<Option<ProviderProfile>, StorageError>> + Send;

    fn update_profile(
        &self,
        id: &str,
        values: ProfileUpdateValues,
        now_ms: i64,
    ) -> impl Future<Output = Result<ProfileUpdateStorageResult, StorageError>> + Send;

    fn delete_profile(
        &self,
        id: &str,
    ) -> impl Future<Output = Result<Option<ProviderProfile>, StorageError>> + Send;

    fn bind_profile_credential(
        &self,
        id: &str,
        expected_base_url: &str,
        expected_revision: &str,
        credential_ref: &str,
        now_ms: i64,
    ) -> impl Future<Output = Result<ProviderProfile, StorageError>> + Send;

    fn clear_profile_credential(
        &self,
        id: &str,
        now_ms: i64,
    ) -> impl Future<Output = Result<ProviderProfile, StorageError>> + Send;

    fn record_vault_ref_pending_write(
        &self,
        profile_id: &str,
        ref_suffix: &str,
        now_ms: i64,
    ) -> impl Future<Output = Result<(), StorageError>> + Send;

    fn mark_vault_ref_cleanup_pending(
        &self,
        ref_suffix: &str,
        now_ms: i64,
    ) -> impl Future<Output = Result<(), StorageError>> + Send;

    fn reconcile_vault_journal(
        &self,
        now_ms: i64,
        exclude_suffixes: &[String],
    ) -> impl Future<Output = Result<Vec<VaultJournalEntry>, StorageError>> + Send;

    fn delete_vault_journal_entries(
        &self,
        ref_suffixes: Vec<String>,
        now_ms: i64,
    ) -> impl Future<Output = Result<(), StorageError>> + Send;

    fn read_history_candidates(
        &self,
        session_id: SessionId,
        scan_limit: u32,
    ) -> impl Future<Output = Result<HistoryCandidatesSnapshot, StorageError>> + Send;

    fn read_history_pair_texts(
        &self,
        session_id: SessionId,
        expected: Vec<(String, u64, u64)>,
    ) -> impl Future<Output = Result<Vec<HistoryPairText>, StorageError>> + Send;

    fn get_turn_context(
        &self,
        run_id: RunId,
    ) -> impl Future<Output = Result<Option<TurnContextRecord>, StorageError>> + Send;

    fn start_turn_run_record(
        &self,
        params: CreateTurnRunParams,
    ) -> impl Future<Output = Result<TurnRunRecord, StorageError>> + Send;

    fn list_chat_history(
        &self,
        session_id: SessionId,
        offset: u32,
        limit: u32,
    ) -> impl Future<Output = Result<ChatHistoryPage, StorageError>> + Send;
}
