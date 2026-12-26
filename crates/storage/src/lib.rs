mod context_sql;
mod migrations;
mod profile_sql;
mod sql;

pub use migrations::{
    MIGRATION_V1_SQL, MIGRATION_V2_SQL, MIGRATION_V3_SQL, MIGRATION_V4_SQL, MIGRATION_V5_SQL,
};

use std::fs::{self, File, OpenOptions};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;

use rusqlite::Connection;
use tokio::sync::{mpsc, oneshot, watch};

use auqaflow_core::{
    ChatHistoryPage, CreateRunParams, CreateStreamRunParams, CreateTurnRunParams, EventPage,
    HistoryCandidatesSnapshot, HistoryPairText, NewProfile, ProfileDuplicateMode,
    ProfileImportStorageResult, ProfileUpdateStorageResult, ProfileUpdateValues, ProviderProfile,
    Run, RunId, RunState, RunStore, Session, SessionId, StartRunRecord, StorageError,
    StoredMessage, StreamBatchCommit, StreamFinalizeRequest, StreamOutputPage, TurnContextRecord,
    TurnRunRecord, VaultJournalEntry, Workspace, WorkspaceId,
};

const QUEUE_CAPACITY: usize = 64;
const DB_FILE_NAME: &str = "state.db";
const LOCK_FILE_NAME: &str = "store.lock";

type JobWork = Box<dyn FnOnce(&mut Connection) -> bool + Send>;

enum Job {
    Run { work: JobWork, is_write: bool },
    Shutdown { reply: oneshot::Sender<()> },
}

pub struct SqliteStore {
    sender: mpsc::Sender<Job>,
    notify_tx: watch::Sender<u64>,
    writer_thread: Arc<Mutex<Option<JoinHandle<()>>>>,
}

impl std::fmt::Debug for SqliteStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("SqliteStore")
    }
}

impl SqliteStore {
    pub async fn open(data_dir: PathBuf) -> Result<Self, StorageError> {
        let (sender, receiver) = mpsc::channel(QUEUE_CAPACITY);
        let (notify_tx, _) = watch::channel(0u64);
        let (init_tx, init_rx) = oneshot::channel();

        let worker_notify = notify_tx.clone();
        let handle = std::thread::Builder::new()
            .name("auqaflow-store-writer".to_owned())
            .spawn(move || worker_main(data_dir, receiver, worker_notify, init_tx))
            .map_err(|error| {
                StorageError::Backend(format!("cannot spawn store writer: {error}"))
            })?;

        match init_rx.await {
            Ok(Ok(())) => Ok(Self {
                sender,
                notify_tx,
                writer_thread: Arc::new(Mutex::new(Some(handle))),
            }),
            Ok(Err(error)) => {
                let _ = handle.join();
                Err(error)
            }
            Err(_) => {
                let _ = handle.join();
                Err(StorageError::WriterUnavailable)
            }
        }
    }

    pub fn commit_watch(&self) -> watch::Receiver<u64> {
        self.notify_tx.subscribe()
    }

    pub async fn shutdown(&self) -> Result<(), StorageError> {
        let (reply_tx, reply_rx) = oneshot::channel();
        self.sender
            .send(Job::Shutdown { reply: reply_tx })
            .await
            .map_err(|_| StorageError::WriterUnavailable)?;
        reply_rx
            .await
            .map_err(|_| StorageError::WriterUnavailable)?;

        let slot = Arc::clone(&self.writer_thread);
        let _ = tokio::task::spawn_blocking(move || {
            if let Ok(mut guard) = slot.lock()
                && let Some(handle) = guard.take()
            {
                let _ = handle.join();
            }
        })
        .await;
        Ok(())
    }

    async fn query_job<T, F>(&self, f: F) -> Result<T, StorageError>
    where
        F: FnOnce(&mut Connection) -> Result<T, StorageError> + Send + 'static,
        T: Send + 'static,
    {
        let (reply_tx, reply_rx) = oneshot::channel();
        let work = Box::new(move |conn: &mut Connection| {
            let result = f(conn);
            let ok = result.is_ok();
            let _ = reply_tx.send(result);
            ok
        });
        self.sender
            .send(Job::Run {
                work,
                is_write: false,
            })
            .await
            .map_err(|_| StorageError::WriterUnavailable)?;
        reply_rx
            .await
            .map_err(|_| StorageError::WriterUnavailable)?
    }

    async fn write_job<T, F>(&self, f: F) -> Result<T, StorageError>
    where
        F: FnOnce(&mut Connection) -> Result<T, StorageError> + Send + 'static,
        T: Send + 'static,
    {
        let (reply_tx, reply_rx) = oneshot::channel();
        let work = Box::new(move |conn: &mut Connection| {
            let result = f(conn);
            let ok = result.is_ok();
            let _ = reply_tx.send(result);
            ok
        });
        self.sender
            .send(Job::Run {
                work,
                is_write: true,
            })
            .await
            .map_err(|_| StorageError::WriterUnavailable)?;
        reply_rx
            .await
            .map_err(|_| StorageError::WriterUnavailable)?
    }
}

fn open_lock_file(data_dir: &PathBuf) -> Result<File, StorageError> {
    fs::create_dir_all(data_dir)
        .map_err(|error| StorageError::Backend(format!("cannot create data dir: {error}")))?;
    let lock_path = data_dir.join(LOCK_FILE_NAME);
    let mut options = OpenOptions::new();
    options.read(true).write(true).create(true);
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt;
        options.share_mode(0);
    }
    options.open(lock_path).map_err(|error| {
        let code = error.raw_os_error();
        if code == Some(32)
            || code == Some(33)
            || error.kind() == std::io::ErrorKind::PermissionDenied
        {
            StorageError::StoreLocked
        } else {
            StorageError::Backend(format!("cannot open store lock: {error}"))
        }
    })
}

fn worker_main(
    data_dir: PathBuf,
    mut receiver: mpsc::Receiver<Job>,
    notify_tx: watch::Sender<u64>,
    init_tx: oneshot::Sender<Result<(), StorageError>>,
) {
    let lock_file = match open_lock_file(&data_dir) {
        Ok(file) => file,
        Err(error) => {
            let _ = init_tx.send(Err(error));
            return;
        }
    };

    let mut connection = match Connection::open(data_dir.join(DB_FILE_NAME)) {
        Ok(conn) => conn,
        Err(error) => {
            let _ = init_tx.send(Err(migrations::db_err(error)));
            return;
        }
    };

    let setup: Result<(), StorageError> = (|| {
        connection
            .execute_batch(
                "PRAGMA journal_mode = WAL; PRAGMA foreign_keys = ON; PRAGMA synchronous = FULL; PRAGMA busy_timeout = 5000;",
            )
            .map_err(migrations::db_err)?;
        migrations::apply_migrations(&mut connection)?;
        Ok(())
    })();

    if let Err(error) = setup {
        let _ = init_tx.send(Err(error));
        drop(connection);
        drop(lock_file);
        return;
    }
    if init_tx.send(Ok(())).is_err() {
        drop(connection);
        drop(lock_file);
        return;
    }

    while let Some(job) = receiver.blocking_recv() {
        match job {
            Job::Run { work, is_write } => {
                let should_notify = work(&mut connection);
                if is_write && should_notify {
                    notify_tx.send_modify(|version| {
                        *version = version.saturating_add(1);
                    });
                }
            }
            Job::Shutdown { reply } => {
                let _ = connection.execute_batch("PRAGMA wal_checkpoint(PASSIVE);");
                drop(connection);
                drop(lock_file);
                let _ = reply.send(());
                return;
            }
        }
    }

    drop(connection);
    drop(lock_file);
}

impl RunStore for SqliteStore {
    fn open_workspace(
        &self,
        root_path: PathBuf,
        display_name: String,
        now_ms: i64,
    ) -> impl std::future::Future<Output = Result<Workspace, StorageError>> + Send {
        self.write_job(move |conn| {
            let id = format!("ws_{:016x}", next_id_counter());
            sql::open_workspace_sql(conn, id, &root_path, &display_name, now_ms)
        })
    }

    fn create_session(
        &self,
        session_id: SessionId,
        workspace_id: WorkspaceId,
        title: String,
        now_ms: i64,
    ) -> impl std::future::Future<Output = Result<Session, StorageError>> + Send {
        self.write_job(move |conn| {
            sql::create_session_sql(conn, session_id, &workspace_id, &title, now_ms)
        })
    }

    fn list_sessions(
        &self,
        workspace_id: Option<WorkspaceId>,
        limit: u32,
    ) -> impl std::future::Future<Output = Result<Vec<Session>, StorageError>> + Send {
        self.query_job(move |conn| sql::list_sessions_sql(conn, workspace_id.as_ref(), limit))
    }

    fn get_session_detail(
        &self,
        session_id: SessionId,
        runs_offset: u32,
        runs_limit: u32,
        messages_offset: u32,
        messages_limit: u32,
    ) -> impl std::future::Future<
        Output = Result<(Session, Vec<Run>, Vec<StoredMessage>), StorageError>,
    > + Send {
        self.query_job(move |conn| {
            sql::get_session_detail_sql(
                conn,
                &session_id,
                runs_offset,
                runs_limit,
                messages_offset,
                messages_limit,
            )
        })
    }

    fn start_run_record(
        &self,
        params: CreateRunParams,
    ) -> impl std::future::Future<Output = Result<StartRunRecord, StorageError>> + Send {
        self.write_job(move |conn| sql::start_run_sql(conn, &params, "run.queued"))
    }

    fn get_run_by_key(
        &self,
        session_id: SessionId,
        request_key: &str,
    ) -> impl std::future::Future<Output = Result<Option<Run>, StorageError>> + Send {
        let request_key = request_key.to_owned();
        self.query_job(move |conn| sql::get_run_by_key_sql(conn, &session_id, &request_key))
    }

    fn start_stream_run_record(
        &self,
        params: CreateStreamRunParams,
    ) -> impl std::future::Future<Output = Result<StartRunRecord, StorageError>> + Send {
        self.write_job(move |conn| sql::start_stream_run_sql(conn, &params))
    }

    fn append_stream_batch(
        &self,
        run_id: RunId,
        byte_offset: u64,
        text: String,
        now_ms: i64,
    ) -> impl std::future::Future<Output = Result<StreamBatchCommit, StorageError>> + Send {
        self.write_job(move |conn| {
            sql::append_stream_batch_sql(conn, &run_id, byte_offset, &text, now_ms)
        })
    }

    fn finalize_stream_run(
        &self,
        request: StreamFinalizeRequest,
    ) -> impl std::future::Future<Output = Result<Run, StorageError>> + Send {
        self.write_job(move |conn| sql::finalize_stream_run_sql(conn, &request))
    }

    fn get_stream_output_page(
        &self,
        run_id: RunId,
        after_byte: u64,
        max_bytes: usize,
    ) -> impl std::future::Future<Output = Result<StreamOutputPage, StorageError>> + Send {
        self.query_job(move |conn| {
            sql::get_stream_output_page_sql(conn, &run_id, after_byte, max_bytes)
        })
    }

    fn begin_run(
        &self,
        run_id: RunId,
        now_ms: i64,
    ) -> impl std::future::Future<Output = Result<Option<Run>, StorageError>> + Send {
        self.write_job(move |conn| {
            let spec = sql::TransitionSpec {
                expected: vec![RunState::Queued],
                to_state: RunState::Running,
                stop_reason: None,
                result_text: None,
                set_started: true,
                set_finished: false,
                event_type: "run.running",
                detail: None,
                message_role: None,
                message_content: None,
                insert_message: false,
                now_ms,
                stream_segment_text: None,
                stream_finish_reason: None,
                input_tokens: None,
                output_tokens: None,
            };
            sql::transition_run_sql(conn, &run_id, &spec)
        })
    }

    fn record_progress(
        &self,
        run_id: RunId,
        detail: String,
        now_ms: i64,
    ) -> impl std::future::Future<Output = Result<Option<Run>, StorageError>> + Send {
        self.write_job(move |conn| {
            let spec = sql::TransitionSpec {
                expected: vec![RunState::Running],
                to_state: RunState::Running,
                stop_reason: None,
                result_text: None,
                set_started: false,
                set_finished: false,
                event_type: "run.progress",
                detail: Some(detail),
                message_role: None,
                message_content: None,
                insert_message: false,
                now_ms,
                stream_segment_text: None,
                stream_finish_reason: None,
                input_tokens: None,
                output_tokens: None,
            };
            sql::transition_run_sql(conn, &run_id, &spec)
        })
    }

    fn complete_run(
        &self,
        run_id: RunId,
        assistant_text: String,
        now_ms: i64,
    ) -> impl std::future::Future<Output = Result<Option<Run>, StorageError>> + Send {
        self.write_job(move |conn| {
            let spec = sql::TransitionSpec {
                expected: vec![RunState::Running],
                to_state: RunState::Succeeded,
                stop_reason: Some("completed".to_owned()),
                result_text: Some(assistant_text.clone()),
                set_started: false,
                set_finished: true,
                event_type: "run.succeeded",
                detail: Some("completed".to_owned()),
                message_role: Some(auqaflow_core::Role::Assistant),
                message_content: Some(assistant_text),
                insert_message: true,
                now_ms,
                stream_segment_text: None,
                stream_finish_reason: None,
                input_tokens: None,
                output_tokens: None,
            };
            sql::transition_run_sql(conn, &run_id, &spec)
        })
    }

    fn fail_run(
        &self,
        run_id: RunId,
        reason: String,
        now_ms: i64,
    ) -> impl std::future::Future<Output = Result<Option<Run>, StorageError>> + Send {
        self.write_job(move |conn| {
            let spec = sql::TransitionSpec {
                expected: vec![RunState::Running],
                to_state: RunState::Failed,
                stop_reason: Some(reason.clone()),
                result_text: None,
                set_started: false,
                set_finished: true,
                event_type: "run.failed",
                detail: Some(reason),
                message_role: None,
                message_content: None,
                insert_message: false,
                now_ms,
                stream_segment_text: None,
                stream_finish_reason: None,
                input_tokens: None,
                output_tokens: None,
            };
            sql::transition_run_sql(conn, &run_id, &spec)
        })
    }

    fn cancel_run(
        &self,
        run_id: RunId,
        reason: String,
        now_ms: i64,
    ) -> impl std::future::Future<Output = Result<Run, StorageError>> + Send {
        self.write_job(move |conn| sql::cancel_run_sql(conn, &run_id, &reason, now_ms))
    }

    fn recover_interrupted(
        &self,
        now_ms: i64,
    ) -> impl std::future::Future<Output = Result<u32, StorageError>> + Send {
        self.write_job(move |conn| sql::recover_interrupted_sql(conn, now_ms))
    }

    fn get_run_with_messages(
        &self,
        run_id: RunId,
        messages_offset: u32,
        messages_limit: u32,
    ) -> impl std::future::Future<Output = Result<(Run, Vec<StoredMessage>), StorageError>> + Send
    {
        self.query_job(move |conn| {
            sql::get_run_detail_sql(conn, &run_id, messages_offset, messages_limit)
        })
    }

    fn list_events_page(
        &self,
        run_id: RunId,
        after_seq: u64,
        limit: u32,
        max_bytes: usize,
    ) -> impl std::future::Future<Output = Result<EventPage, StorageError>> + Send {
        self.query_job(move |conn| sql::events_page_sql(conn, &run_id, after_seq, limit, max_bytes))
    }

    fn import_profile(
        &self,
        profile: NewProfile,
        duplicate: ProfileDuplicateMode,
        now_ms: i64,
    ) -> impl std::future::Future<Output = Result<ProfileImportStorageResult, StorageError>> + Send
    {
        self.write_job(move |conn| {
            profile_sql::import_profile_sql(conn, &profile, duplicate, now_ms)
        })
    }

    fn list_profiles(
        &self,
        limit: u32,
    ) -> impl std::future::Future<Output = Result<Vec<ProviderProfile>, StorageError>> + Send {
        self.query_job(move |conn| profile_sql::list_profiles_sql(conn, limit))
    }

    fn get_profile(
        &self,
        id: &str,
    ) -> impl std::future::Future<Output = Result<Option<ProviderProfile>, StorageError>> + Send
    {
        let id = id.to_owned();
        self.query_job(move |conn| profile_sql::get_profile_sql(conn, &id))
    }

    fn update_profile(
        &self,
        id: &str,
        values: ProfileUpdateValues,
        now_ms: i64,
    ) -> impl std::future::Future<Output = Result<ProfileUpdateStorageResult, StorageError>> + Send
    {
        let id = id.to_owned();
        self.write_job(move |conn| profile_sql::update_profile_sql(conn, &id, &values, now_ms))
    }

    fn delete_profile(
        &self,
        id: &str,
    ) -> impl std::future::Future<Output = Result<Option<ProviderProfile>, StorageError>> + Send
    {
        let id = id.to_owned();
        self.write_job(move |conn| profile_sql::delete_profile_sql(conn, &id))
    }

    fn bind_profile_credential(
        &self,
        id: &str,
        expected_base_url: &str,
        expected_revision: &str,
        credential_ref: &str,
        now_ms: i64,
    ) -> impl std::future::Future<Output = Result<ProviderProfile, StorageError>> + Send {
        let id = id.to_owned();
        let expected_base_url = expected_base_url.to_owned();
        let expected_revision = expected_revision.to_owned();
        let credential_ref = credential_ref.to_owned();
        self.write_job(move |conn| {
            profile_sql::bind_profile_credential_sql(
                conn,
                &id,
                &expected_base_url,
                &expected_revision,
                &credential_ref,
                now_ms,
            )
        })
    }

    fn clear_profile_credential(
        &self,
        id: &str,
        now_ms: i64,
    ) -> impl std::future::Future<Output = Result<ProviderProfile, StorageError>> + Send {
        let id = id.to_owned();
        self.write_job(move |conn| profile_sql::clear_profile_credential_sql(conn, &id, now_ms))
    }

    fn record_vault_ref_pending_write(
        &self,
        profile_id: &str,
        ref_suffix: &str,
        now_ms: i64,
    ) -> impl std::future::Future<Output = Result<(), StorageError>> + Send {
        let profile_id = profile_id.to_owned();
        let ref_suffix = ref_suffix.to_owned();
        self.write_job(move |conn| {
            profile_sql::record_vault_ref_pending_write_sql(conn, &profile_id, &ref_suffix, now_ms)
        })
    }

    fn mark_vault_ref_cleanup_pending(
        &self,
        ref_suffix: &str,
        now_ms: i64,
    ) -> impl std::future::Future<Output = Result<(), StorageError>> + Send {
        let ref_suffix = ref_suffix.to_owned();
        self.write_job(move |conn| {
            profile_sql::mark_vault_ref_cleanup_pending_sql(conn, &ref_suffix, now_ms)
        })
    }

    fn reconcile_vault_journal(
        &self,
        now_ms: i64,
        exclude_suffixes: &[String],
    ) -> impl std::future::Future<Output = Result<Vec<VaultJournalEntry>, StorageError>> + Send
    {
        let exclude = exclude_suffixes.to_vec();
        self.write_job(move |conn| profile_sql::reconcile_vault_journal_sql(conn, now_ms, &exclude))
    }

    fn delete_vault_journal_entries(
        &self,
        ref_suffixes: Vec<String>,
        now_ms: i64,
    ) -> impl std::future::Future<Output = Result<(), StorageError>> + Send {
        self.write_job(move |conn| {
            profile_sql::delete_vault_journal_entries_sql(conn, &ref_suffixes, now_ms)
        })
    }

    fn read_history_candidates(
        &self,
        session_id: SessionId,
        scan_limit: u32,
    ) -> impl std::future::Future<Output = Result<HistoryCandidatesSnapshot, StorageError>> + Send
    {
        self.query_job(move |conn| {
            context_sql::read_history_candidates_sql(conn, &session_id, scan_limit)
        })
    }

    fn read_history_pair_texts(
        &self,
        session_id: SessionId,
        expected: Vec<(String, u64, u64)>,
    ) -> impl std::future::Future<Output = Result<Vec<HistoryPairText>, StorageError>> + Send {
        self.query_job(move |conn| {
            context_sql::read_history_pair_texts_sql(conn, &session_id, &expected)
        })
    }

    fn get_turn_context(
        &self,
        run_id: RunId,
    ) -> impl std::future::Future<Output = Result<Option<TurnContextRecord>, StorageError>> + Send
    {
        self.query_job(move |conn| context_sql::get_turn_context_sql(conn, &run_id))
    }

    fn start_turn_run_record(
        &self,
        params: CreateTurnRunParams,
    ) -> impl std::future::Future<Output = Result<TurnRunRecord, StorageError>> + Send {
        self.write_job(move |conn| context_sql::start_turn_run_sql(conn, &params))
    }

    fn list_chat_history(
        &self,
        session_id: SessionId,
        offset: u32,
        limit: u32,
    ) -> impl std::future::Future<Output = Result<ChatHistoryPage, StorageError>> + Send {
        self.query_job(move |conn| {
            context_sql::list_chat_history_sql(conn, &session_id, offset, limit)
        })
    }
}

fn next_id_counter() -> u64 {
    use std::sync::atomic::{AtomicU64, Ordering};
    static COUNTER: AtomicU64 = AtomicU64::new(1);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos() as u64);
    nanos
        ^ (COUNTER.fetch_add(1, Ordering::Relaxed).rotate_left(17))
        ^ u64::from(std::process::id()).rotate_left(33)
}
