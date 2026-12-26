use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use auqaflow_core::{
    BoundProfileCredential, Credential, CredentialError, CredentialRef, CredentialStore,
    MAX_PROFILE_IMPORT_BYTES, MAX_PROFILE_PAGE_LIMIT, ModelCapabilities, ModelCapabilityOverrides,
    NewProfile, PROFILE_FORMAT_V1, ProfileDuplicateMode, ProfileUpdateValues, ProtocolFamily,
    ProviderProfile, RunStore, ValidatedProfileSnapshot, VaultJournalEntry, normalize_base_url,
    validate_model, validate_profile_id, validate_secret_shape, validate_timeout_ms,
};
use serde::Deserialize;
use tokio::sync::{oneshot, watch};

use crate::runs::ServiceError;

const DEFAULT_PROFILE_LIST_LIMIT: u32 = 50;
const REVISION_CONFLICT_MESSAGE: &str =
    "profile endpoint or revision changed since it was displayed; reload profile and retry";
const CANCELLED_SET_MESSAGE: &str = "credential entry was cancelled before binding committed";
const DRAIN_FALLBACK_SLEEP: Duration = Duration::from_millis(50);

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProfileView {
    pub id: String,
    pub protocol: ProtocolFamily,
    pub base_url: String,
    pub model: String,
    pub timeout_ms: u64,
    pub capabilities: ModelCapabilities,
    pub credential_configured: bool,
    pub credential_cleanup_pending: bool,
    pub revision: String,
    pub adapter_implemented: bool,
    pub created_at_ms: i64,
    pub updated_at_ms: i64,
}

fn profile_view(profile: ProviderProfile, cleanup_pending: bool) -> ProfileView {
    let capabilities = profile.resolved_capabilities();
    let credential_configured = profile.credential_bound();
    ProfileView {
        id: profile.id,
        protocol: profile.protocol,
        base_url: profile.base_url,
        model: profile.model,
        timeout_ms: profile.timeout_ms,
        capabilities,
        credential_configured,
        credential_cleanup_pending: cleanup_pending,
        revision: profile.revision,
        adapter_implemented: profile.protocol.adapter_implemented(),
        created_at_ms: profile.created_at_ms,
        updated_at_ms: profile.updated_at_ms,
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProfileImportView {
    pub profile: ProfileView,
    pub created: bool,
    pub replaced: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProfileDeleteView {
    pub id: String,
    pub deleted: bool,
    pub credential_cleanup_pending: bool,
    pub pending_cleanup_count: u32,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ProfileUpdatePatch {
    pub protocol: Option<ProtocolFamily>,
    pub base_url: Option<String>,
    pub model: Option<String>,
    pub timeout_ms: Option<u64>,
    /// When `Some`, replaces the whole capability override set (None fields use protocol defaults).
    pub capability_overrides: Option<ModelCapabilityOverrides>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ProfileImportDocument {
    format: String,
    id: String,
    protocol: String,
    base_url: String,
    model: String,
    timeout_ms: u64,
    #[serde(default)]
    capabilities: Option<CapabilityOverridesDocument>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CapabilityOverridesDocument {
    #[serde(default)]
    streaming: Option<bool>,
    #[serde(default)]
    tool_use: Option<bool>,
    #[serde(default)]
    parallel_tool_calls: Option<bool>,
    #[serde(default)]
    model_discovery: Option<bool>,
    #[serde(default)]
    usage: Option<bool>,
}

impl From<CapabilityOverridesDocument> for ModelCapabilityOverrides {
    fn from(doc: CapabilityOverridesDocument) -> Self {
        Self {
            streaming: doc.streaming,
            tool_use: doc.tool_use,
            parallel_tool_calls: doc.parallel_tool_calls,
            model_discovery: doc.model_discovery,
            usage: doc.usage,
        }
    }
}

pub fn vault_target_for(store_key: &str, profile_id: &str, credential_ref: &str) -> String {
    format!("auqaflow/v2/store={store_key}/profile={profile_id}/ref={credential_ref}")
}

struct MutationGate {
    shutting_down: bool,
    active_tasks: usize,
    in_flight_refs: HashSet<String>,
    cancel_flags: HashMap<u64, Arc<AtomicBool>>,
    next_seq: u64,
}

struct ProfileInner<S: RunStore> {
    store: Arc<S>,
    vault: Arc<dyn CredentialStore>,
    store_key: String,
    op_lock: tokio::sync::Mutex<()>,
    gate: Mutex<MutationGate>,
    gate_watch_tx: watch::Sender<usize>,
}

fn lock_gate<S: RunStore>(inner: &ProfileInner<S>) -> MutexGuard<'_, MutationGate> {
    inner.gate.lock().unwrap_or_else(PoisonError::into_inner)
}

struct InnerTaskGuard<S: RunStore> {
    inner: Arc<ProfileInner<S>>,
    seq: u64,
    ref_suffix: String,
}

impl<S: RunStore> Drop for InnerTaskGuard<S> {
    fn drop(&mut self) {
        let mut gate = lock_gate(&self.inner);
        gate.cancel_flags.remove(&self.seq);
        gate.in_flight_refs.remove(&self.ref_suffix);
        gate.active_tasks = gate.active_tasks.saturating_sub(1);
        let count = gate.active_tasks;
        self.inner.gate_watch_tx.send_replace(count);
    }
}

struct CancelOnDrop {
    flag: Arc<AtomicBool>,
}

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        self.flag.store(true, Ordering::SeqCst);
    }
}

pub struct ProfileService<S: RunStore> {
    inner: Arc<ProfileInner<S>>,
}

impl<S: RunStore + 'static> ProfileInner<S> {
    fn in_flight_snapshot(&self) -> Vec<String> {
        lock_gate(self).in_flight_refs.iter().cloned().collect()
    }

    fn remove_in_flight_ref(&self, ref_suffix: &str) {
        lock_gate(self).in_flight_refs.remove(ref_suffix);
    }

    async fn run_vault_cleanup_pass(&self) -> Result<Vec<VaultJournalEntry>, ServiceError> {
        let excluded = self.in_flight_snapshot();
        let pending = self
            .store
            .reconcile_vault_journal(now_ms(), &excluded)
            .await
            .map_err(ServiceError::from)?;
        if pending.is_empty() {
            return Ok(Vec::new());
        }

        let mut cleared = Vec::new();
        for entry in &pending {
            let target = vault_target_for(&self.store_key, &entry.profile_id, &entry.ref_suffix);
            let vault = Arc::clone(&self.vault);
            let result =
                tokio::task::spawn_blocking(move || vault.clear(&CredentialRef::new(target))).await;
            if matches!(result, Ok(Ok(()))) {
                cleared.push(entry.ref_suffix.clone());
            }
        }

        if !cleared.is_empty() {
            let _ = self
                .store
                .delete_vault_journal_entries(cleared, now_ms())
                .await;
        }

        self.store
            .reconcile_vault_journal(now_ms(), &self.in_flight_snapshot())
            .await
            .map_err(ServiceError::from)
    }

    async fn cleanup_pending_for(&self, profile_id: &str) -> bool {
        match self.run_vault_cleanup_pass().await {
            Ok(remaining) => remaining.iter().any(|entry| entry.profile_id == profile_id),
            Err(_) => true,
        }
    }

    async fn resolve_profile_vault_credential(
        &self,
        profile: &ProviderProfile,
    ) -> Result<Option<Credential>, ServiceError> {
        if !profile.credential_bound() {
            return Ok(None);
        }
        let Some(credential_ref) = &profile.credential_ref else {
            return Ok(None);
        };
        let target = vault_target_for(&self.store_key, &profile.id, credential_ref);
        let vault = Arc::clone(&self.vault);
        match tokio::task::spawn_blocking(move || vault.resolve(&CredentialRef::new(target))).await
        {
            Ok(Ok(resolved)) => Ok(resolved),
            Ok(Err(_)) | Err(_) => Err(ServiceError::VaultUnavailable),
        }
    }
}

impl<S: RunStore + 'static> ProfileService<S> {
    pub fn new(store: Arc<S>, vault: Arc<dyn CredentialStore>, store_key: String) -> Self {
        let (gate_watch_tx, _) = watch::channel(0usize);
        Self {
            inner: Arc::new(ProfileInner {
                store,
                vault,
                store_key,
                op_lock: tokio::sync::Mutex::new(()),
                gate: Mutex::new(MutationGate {
                    shutting_down: false,
                    active_tasks: 0,
                    in_flight_refs: HashSet::new(),
                    cancel_flags: HashMap::new(),
                    next_seq: 1,
                }),
                gate_watch_tx,
            }),
        }
    }

    pub fn store_key(&self) -> &str {
        &self.inner.store_key
    }

    pub fn vault_reference(&self, profile_id: &str, credential_ref: &str) -> CredentialRef {
        CredentialRef::new(vault_target_for(
            &self.inner.store_key,
            profile_id,
            credential_ref,
        ))
    }

    pub async fn import_json(
        &self,
        raw_json: &str,
        duplicate: ProfileDuplicateMode,
    ) -> Result<ProfileImportView, ServiceError> {
        let new_profile = parse_import_document(raw_json)?;
        let _guard = self.inner.op_lock.lock().await;
        let result = self
            .inner
            .store
            .import_profile(new_profile, duplicate, now_ms())
            .await
            .map_err(ServiceError::from)?;

        let cleanup_pending = self.inner.cleanup_pending_for(&result.profile.id).await;
        Ok(ProfileImportView {
            profile: profile_view(result.profile, cleanup_pending),
            created: result.created,
            replaced: result.replaced,
        })
    }

    pub async fn list_profiles(
        &self,
        limit: Option<u32>,
    ) -> Result<Vec<ProfileView>, ServiceError> {
        let limit = check_profile_limit(limit)?;
        let _guard = self.inner.op_lock.lock().await;
        let remaining = self.inner.run_vault_cleanup_pass().await?;
        let rows = self
            .inner
            .store
            .list_profiles(limit)
            .await
            .map_err(ServiceError::from)?;
        Ok(rows
            .into_iter()
            .map(|profile| {
                let pending = remaining.iter().any(|entry| entry.profile_id == profile.id);
                profile_view(profile, pending)
            })
            .collect())
    }

    pub async fn find_profile_view(&self, id: &str) -> Result<Option<ProfileView>, ServiceError> {
        validate_profile_id(id).map_err(|e| ServiceError::InvalidInput(e.0))?;
        let _guard = self.inner.op_lock.lock().await;
        let row = self
            .inner
            .store
            .get_profile(id)
            .await
            .map_err(ServiceError::from)?;
        match row {
            Some(profile) => {
                let pending = self.inner.cleanup_pending_for(&profile.id).await;
                Ok(Some(profile_view(profile, pending)))
            }
            None => Ok(None),
        }
    }

    pub async fn update_profile(
        &self,
        id: &str,
        patch: ProfileUpdatePatch,
    ) -> Result<ProfileView, ServiceError> {
        validate_profile_id(id).map_err(|e| ServiceError::InvalidInput(e.0))?;
        let _guard = self.inner.op_lock.lock().await;

        let current = self
            .inner
            .store
            .get_profile(id)
            .await
            .map_err(ServiceError::from)?
            .ok_or(ServiceError::NotFound("profile"))?;

        let protocol = patch.protocol.unwrap_or(current.protocol);
        let base_url = match &patch.base_url {
            Some(raw) => normalize_base_url(raw).map_err(|e| ServiceError::InvalidInput(e.0))?,
            None => current.base_url.clone(),
        };
        let model = patch.model.unwrap_or_else(|| current.model.clone());
        validate_model(&model).map_err(|e| ServiceError::InvalidInput(e.0))?;
        let timeout_ms = patch.timeout_ms.unwrap_or(current.timeout_ms);
        validate_timeout_ms(timeout_ms).map_err(|e| ServiceError::InvalidInput(e.0))?;
        let capability_overrides = patch
            .capability_overrides
            .unwrap_or(current.capability_overrides);

        let updated = self
            .inner
            .store
            .update_profile(
                id,
                ProfileUpdateValues {
                    protocol,
                    base_url,
                    model,
                    timeout_ms,
                    capability_overrides,
                },
                now_ms(),
            )
            .await
            .map_err(ServiceError::from)?;

        let cleanup_pending = self.inner.cleanup_pending_for(&updated.profile.id).await;
        Ok(profile_view(updated.profile, cleanup_pending))
    }

    pub async fn delete_profile(&self, id: &str) -> Result<ProfileDeleteView, ServiceError> {
        validate_profile_id(id).map_err(|e| ServiceError::InvalidInput(e.0))?;
        let _guard = self.inner.op_lock.lock().await;

        let deleted_row = self
            .inner
            .store
            .delete_profile(id)
            .await
            .map_err(ServiceError::from)?;

        let remaining = self.inner.run_vault_cleanup_pass().await?;
        let pending_count = remaining
            .iter()
            .filter(|entry| entry.profile_id == id)
            .count();
        let pending_count_u32 = u32::try_from(pending_count).unwrap_or(u32::MAX);
        Ok(ProfileDeleteView {
            id: id.to_owned(),
            deleted: deleted_row.is_some(),
            credential_cleanup_pending: pending_count > 0,
            pending_cleanup_count: pending_count_u32,
        })
    }

    pub async fn set_credential(
        &self,
        id: &str,
        secret: &str,
    ) -> Result<ProfileView, ServiceError> {
        self.set_credential_internal(id, secret, None).await
    }

    pub async fn set_credential_checked(
        &self,
        id: &str,
        secret: &str,
        expected_base_url: &str,
        expected_revision: &str,
    ) -> Result<ProfileView, ServiceError> {
        if expected_base_url.is_empty() || expected_revision.is_empty() {
            return Err(ServiceError::InvalidInput(
                "expected_base_url and expected_revision are required",
            ));
        }
        self.set_credential_internal(
            id,
            secret,
            Some((expected_base_url.to_owned(), expected_revision.to_owned())),
        )
        .await
    }

    async fn set_credential_internal(
        &self,
        id: &str,
        secret: &str,
        precondition: Option<(String, String)>,
    ) -> Result<ProfileView, ServiceError> {
        validate_profile_id(id).map_err(|e| ServiceError::InvalidInput(e.0))?;
        validate_secret_shape(secret).map_err(|e| ServiceError::InvalidInput(e.0))?;

        let cancel_flag = Arc::new(AtomicBool::new(false));
        let new_ref_id = fresh_ref_id();
        let seq = {
            let mut gate = lock_gate(&self.inner);
            if gate.shutting_down {
                return Err(ServiceError::ShuttingDown);
            }
            let seq = gate.next_seq;
            gate.next_seq = gate.next_seq.saturating_add(1);
            gate.active_tasks += 1;
            gate.cancel_flags.insert(seq, Arc::clone(&cancel_flag));
            gate.in_flight_refs.insert(new_ref_id.clone());
            self.inner.gate_watch_tx.send_replace(gate.active_tasks);
            seq
        };

        // Lifecycle-owned inner task: cancelling/dropping the caller future only sets the
        // cancel flag; the worker continues supervising the blocking vault write and its
        // journal reconciliation to completion.
        let inner_for_task = Arc::clone(&self.inner);
        let cancel_for_task = Arc::clone(&cancel_flag);
        let ref_for_task = new_ref_id.clone();
        let (result_tx, result_rx) = oneshot::channel();
        let id_owned = id.to_owned();
        let secret_owned = secret.to_owned();
        tokio::spawn(async move {
            let _task_guard = InnerTaskGuard {
                inner: Arc::clone(&inner_for_task),
                seq,
                ref_suffix: ref_for_task.clone(),
            };
            let result = run_supervised_credential_set(
                &inner_for_task,
                id_owned,
                secret_owned,
                precondition,
                &ref_for_task,
                &cancel_for_task,
            )
            .await;
            let _ = result_tx.send(result);
        });

        let _cancel_guard = CancelOnDrop { flag: cancel_flag };
        result_rx.await.map_err(|_| ServiceError::Unavailable)?
    }

    pub async fn clear_credential(&self, id: &str) -> Result<ProfileView, ServiceError> {
        validate_profile_id(id).map_err(|e| ServiceError::InvalidInput(e.0))?;
        let _guard = self.inner.op_lock.lock().await;

        let updated = self
            .inner
            .store
            .clear_profile_credential(id, now_ms())
            .await
            .map_err(ServiceError::from)?;
        let cleanup_pending = self.inner.cleanup_pending_for(&updated.id).await;
        Ok(profile_view(updated, cleanup_pending))
    }

    pub async fn retry_vault_cleanup(&self) -> Result<u32, ServiceError> {
        if let Ok(guard) = self.inner.op_lock.try_lock() {
            let remaining = self.inner.run_vault_cleanup_pass().await?;
            drop(guard);
            return Ok(u32::try_from(remaining.len()).unwrap_or(u32::MAX));
        }
        // Give an in-flight worker that just finished its vault write up to 1s to finish
        // its journal + vault cleanup under op_lock; if still blocked in vault.set, fall
        // back to a non-blocking pass that excludes all in-flight references.
        match tokio::time::timeout(Duration::from_secs(1), self.inner.op_lock.lock()).await {
            Ok(guard) => {
                let remaining = self.inner.run_vault_cleanup_pass().await?;
                drop(guard);
                Ok(u32::try_from(remaining.len()).unwrap_or(u32::MAX))
            }
            Err(_) => {
                let remaining = self.inner.run_vault_cleanup_pass().await?;
                Ok(u32::try_from(remaining.len()).unwrap_or(u32::MAX))
            }
        }
    }

    pub fn vault_ops_in_flight(&self) -> usize {
        lock_gate(&self.inner).active_tasks
    }

    pub async fn shutdown_vault_ops(&self) -> Result<(), ServiceError> {
        // Retain store ownership and keep the store available to supervised inner workers
        // until every admitted vault operation has finished and been reconciled. There is
        // deliberately no give-up deadline here: returning an error or letting the caller
        // close the store while a blocking vault write can still execute would release
        // store.lock prematurely and allow a late vault write to escape cleanup.
        let mut gate_rx = {
            let mut gate = lock_gate(&self.inner);
            gate.shutting_down = true;
            for flag in gate.cancel_flags.values() {
                flag.store(true, Ordering::SeqCst);
            }
            self.inner.gate_watch_tx.subscribe()
        };

        loop {
            if lock_gate(&self.inner).active_tasks == 0 {
                break;
            }
            if gate_rx.changed().await.is_err() {
                tokio::time::sleep(DRAIN_FALLBACK_SLEEP).await;
            }
        }

        let _guard = self.inner.op_lock.lock().await;
        self.inner.run_vault_cleanup_pass().await?;
        Ok(())
    }

    pub async fn acquire_bound_profile(
        &self,
        id: &str,
    ) -> Result<BoundProfileCredential, ServiceError> {
        validate_profile_id(id).map_err(|e| ServiceError::InvalidInput(e.0))?;
        let _guard = self.inner.op_lock.lock().await;
        let profile = self
            .inner
            .store
            .get_profile(id)
            .await
            .map_err(ServiceError::from)?
            .ok_or(ServiceError::NotFound("profile"))?;
        let credential = self
            .inner
            .resolve_profile_vault_credential(&profile)
            .await?;
        Ok(BoundProfileCredential::new(profile.snapshot(), credential))
    }

    pub async fn resolve_snapshot_credential(
        &self,
        snapshot: &ValidatedProfileSnapshot,
    ) -> Result<BoundProfileCredential, ServiceError> {
        let _guard = self.inner.op_lock.lock().await;
        let profile = self
            .inner
            .store
            .get_profile(snapshot.profile_id())
            .await
            .map_err(ServiceError::from)?
            .ok_or(ServiceError::NotFound("profile"))?;

        if profile.revision != snapshot.revision()
            || profile.base_url != snapshot.base_url()
            || profile.model != snapshot.model()
            || profile.protocol != snapshot.protocol()
            || profile.timeout_ms != snapshot.timeout_ms()
            || profile.resolved_capabilities() != snapshot.capabilities()
        {
            return Err(ServiceError::Conflict(
                "profile snapshot revision no longer matches stored profile",
            ));
        }

        let credential = self
            .inner
            .resolve_profile_vault_credential(&profile)
            .await?;
        Ok(BoundProfileCredential::new(snapshot.clone(), credential))
    }

    pub async fn validated_snapshot(
        &self,
        id: &str,
    ) -> Result<ValidatedProfileSnapshot, ServiceError> {
        validate_profile_id(id).map_err(|e| ServiceError::InvalidInput(e.0))?;
        let profile = self
            .inner
            .store
            .get_profile(id)
            .await
            .map_err(ServiceError::from)?
            .ok_or(ServiceError::NotFound("profile"))?;
        Ok(profile.snapshot())
    }
}

async fn run_supervised_credential_set<S: RunStore + 'static>(
    inner: &Arc<ProfileInner<S>>,
    id: String,
    secret: String,
    precondition: Option<(String, String)>,
    new_ref_id: &str,
    cancel_flag: &Arc<AtomicBool>,
) -> Result<ProfileView, ServiceError> {
    let _op_guard = inner.op_lock.lock().await;
    let current = inner
        .store
        .get_profile(&id)
        .await
        .map_err(ServiceError::from)?
        .ok_or(ServiceError::NotFound("profile"))?;

    if let Some((expected_base_url, expected_revision)) = &precondition
        && (&current.base_url != expected_base_url || &current.revision != expected_revision)
    {
        return Err(ServiceError::Conflict(REVISION_CONFLICT_MESSAGE));
    }

    let expected_base_url = current.base_url.clone();
    let expected_revision = current.revision.clone();

    inner
        .store
        .record_vault_ref_pending_write(&id, new_ref_id, now_ms())
        .await
        .map_err(ServiceError::from)?;

    let target = vault_target_for(&inner.store_key, &id, new_ref_id);
    let vault_ref = CredentialRef::new(target);
    let cred = Credential::new(secret);
    let vault = Arc::clone(&inner.vault);
    let write_result = tokio::task::spawn_blocking(move || vault.set(&vault_ref, &cred)).await;

    let is_cancelled = cancel_flag.load(Ordering::SeqCst) || lock_gate(inner).shutting_down;

    if !matches!(write_result, Ok(Ok(()))) {
        let _ = inner
            .store
            .mark_vault_ref_cleanup_pending(new_ref_id, now_ms())
            .await;
        inner.remove_in_flight_ref(new_ref_id);
        let _ = inner.run_vault_cleanup_pass().await;
        return Err(ServiceError::VaultUnavailable);
    }

    if is_cancelled {
        let _ = inner
            .store
            .mark_vault_ref_cleanup_pending(new_ref_id, now_ms())
            .await;
        inner.remove_in_flight_ref(new_ref_id);
        let _ = inner.run_vault_cleanup_pass().await;
        return Err(ServiceError::Conflict(CANCELLED_SET_MESSAGE));
    }

    match inner
        .store
        .bind_profile_credential(
            &id,
            &expected_base_url,
            &expected_revision,
            new_ref_id,
            now_ms(),
        )
        .await
    {
        Ok(updated) => {
            inner.remove_in_flight_ref(new_ref_id);
            let cleanup_pending = inner.cleanup_pending_for(&updated.id).await;
            Ok(profile_view(updated, cleanup_pending))
        }
        Err(error) => {
            if let Ok(Some(reloaded)) = inner.store.get_profile(&id).await
                && reloaded.credential_ref.as_deref() == Some(new_ref_id)
            {
                inner.remove_in_flight_ref(new_ref_id);
                let cleanup_pending = inner.cleanup_pending_for(&reloaded.id).await;
                return Ok(profile_view(reloaded, cleanup_pending));
            }
            let _ = inner
                .store
                .mark_vault_ref_cleanup_pending(new_ref_id, now_ms())
                .await;
            inner.remove_in_flight_ref(new_ref_id);
            let _ = inner.run_vault_cleanup_pass().await;
            Err(ServiceError::from(error))
        }
    }
}

fn parse_import_document(raw: &str) -> Result<NewProfile, ServiceError> {
    let raw = raw.strip_prefix('\u{feff}').unwrap_or(raw);
    if raw.len() > MAX_PROFILE_IMPORT_BYTES {
        return Err(ServiceError::InvalidInput(
            "profile import exceeds size limit",
        ));
    }
    let value: serde_json::Value = serde_json::from_str(raw)
        .map_err(|_| ServiceError::InvalidInput("profile import is not valid JSON"))?;
    let serde_json::Value::Object(map) = &value else {
        return Err(ServiceError::InvalidInput(
            "profile import must be a JSON object",
        ));
    };

    for key in map.keys() {
        let lower = key.to_ascii_lowercase();
        if matches!(
            lower.as_str(),
            "api_key"
                | "apikey"
                | "key"
                | "secret"
                | "token"
                | "password"
                | "authorization"
                | "credential_ref"
                | "credential"
                | "credential_id"
                | "key_ref"
                | "script"
                | "scripts"
                | "command"
        ) {
            return Err(ServiceError::InvalidInput(
                "profile import must not embed keys, scripts or credential references",
            ));
        }
    }

    let doc: ProfileImportDocument = serde_json::from_value(value).map_err(|_| {
        ServiceError::InvalidInput(
            "profile import contains unknown fields or missing/mistyped required fields",
        )
    })?;
    if doc.format != PROFILE_FORMAT_V1 {
        return Err(ServiceError::InvalidInput(
            "unsupported profile format; expected auqaflow.profile/1",
        ));
    }
    let protocol = ProtocolFamily::from_label(&doc.protocol).ok_or(ServiceError::InvalidInput(
        "protocol must be openai-responses, openai-chat, anthropic-messages, gemini-generate-content or mock",
    ))?;
    validate_profile_id(&doc.id).map_err(|e| ServiceError::InvalidInput(e.0))?;
    let base_url =
        normalize_base_url(&doc.base_url).map_err(|e| ServiceError::InvalidInput(e.0))?;
    validate_model(&doc.model).map_err(|e| ServiceError::InvalidInput(e.0))?;
    validate_timeout_ms(doc.timeout_ms).map_err(|e| ServiceError::InvalidInput(e.0))?;

    Ok(NewProfile {
        id: doc.id,
        protocol,
        base_url,
        model: doc.model,
        timeout_ms: doc.timeout_ms,
        capability_overrides: doc.capabilities.map(Into::into).unwrap_or_default(),
    })
}

fn check_profile_limit(limit: Option<u32>) -> Result<u32, ServiceError> {
    let value = limit.unwrap_or(DEFAULT_PROFILE_LIST_LIMIT);
    if value == 0 || value > MAX_PROFILE_PAGE_LIMIT {
        return Err(ServiceError::InvalidInput("limit must be 1..=100"));
    }
    Ok(value)
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis().min(i64::MAX as u128) as i64)
}

fn fresh_ref_id() -> String {
    static COUNTER: AtomicU64 = AtomicU64::new(1);
    let count = COUNTER.fetch_add(1, Ordering::Relaxed);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos() as u64);
    let a = nanos.rotate_left(17) ^ count.wrapping_mul(0x9e37_79b9_7f4a_7c15);
    let b = count
        .rotate_left(31)
        .wrapping_add(u64::from(std::process::id()).wrapping_mul(0xbf58_476d_1ce4_e5b9));
    format!("{a:016x}{b:016x}")
}

#[derive(Default)]
struct InMemoryVaultInner {
    entries: HashMap<String, String>,
    fail_set: bool,
    fail_resolve: bool,
    fail_clear: bool,
    set_calls: usize,
    clear_calls: usize,
    resolve_targets: Vec<String>,
}

#[derive(Default)]
pub struct InMemoryCredentialVault {
    inner: Mutex<InMemoryVaultInner>,
}

impl std::fmt::Debug for InMemoryCredentialVault {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("InMemoryCredentialVault")
            .field("entry_count", &self.entry_count())
            .finish()
    }
}

impl InMemoryCredentialVault {
    pub fn new() -> Self {
        Self::default()
    }

    fn lock(&self) -> MutexGuard<'_, InMemoryVaultInner> {
        self.inner.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub fn fail_set(&self, enabled: bool) {
        self.lock().fail_set = enabled;
    }

    pub fn fail_resolve(&self, enabled: bool) {
        self.lock().fail_resolve = enabled;
    }

    pub fn fail_clear(&self, enabled: bool) {
        self.lock().fail_clear = enabled;
    }

    pub fn set_call_count(&self) -> usize {
        self.lock().set_calls
    }

    pub fn clear_call_count(&self) -> usize {
        self.lock().clear_calls
    }

    pub fn entry_count(&self) -> usize {
        self.lock().entries.len()
    }

    pub fn entry_keys(&self) -> Vec<String> {
        self.lock().entries.keys().cloned().collect()
    }

    pub fn contains_target(&self, target: &str) -> bool {
        self.lock().entries.contains_key(target)
    }

    pub fn secret_for_target(&self, target: &str) -> Option<String> {
        self.lock().entries.get(target).cloned()
    }

    pub fn resolve_targets(&self) -> Vec<String> {
        self.lock().resolve_targets.clone()
    }

    pub fn clear_faults(&self) {
        let mut inner = self.lock();
        inner.fail_set = false;
        inner.fail_resolve = false;
        inner.fail_clear = false;
    }
}

impl CredentialStore for InMemoryCredentialVault {
    fn set(
        &self,
        reference: &CredentialRef,
        credential: &Credential,
    ) -> Result<(), CredentialError> {
        let mut inner = self.lock();
        inner.set_calls += 1;
        if inner.fail_set {
            return Err(CredentialError::new("injected set failure"));
        }
        inner.entries.insert(
            reference.as_str().to_owned(),
            credential.expose_secret().to_owned(),
        );
        Ok(())
    }

    fn resolve(&self, reference: &CredentialRef) -> Result<Option<Credential>, CredentialError> {
        let mut inner = self.lock();
        inner.resolve_targets.push(reference.as_str().to_owned());
        if inner.fail_resolve {
            return Err(CredentialError::new("injected resolve failure"));
        }
        Ok(inner
            .entries
            .get(reference.as_str())
            .map(|s| Credential::new(s.as_str())))
    }

    fn clear(&self, reference: &CredentialRef) -> Result<(), CredentialError> {
        let mut inner = self.lock();
        inner.clear_calls += 1;
        if inner.fail_clear {
            return Err(CredentialError::new("injected clear failure"));
        }
        inner.entries.remove(reference.as_str());
        Ok(())
    }
}
