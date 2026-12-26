use std::sync::Arc;

use auqaflow_core::{
    CHAT_CONTEXT_POLICY_V1, CHAT_OMITTED_SAMPLE_LIMIT, ChatContextBudget, Message, OmittedRunInfo,
    RunId, RunSelection, RunStore, SessionId, TurnContextMeta, TurnContextRecord,
    build_messages_from_pairs, build_omitted_counts, context_input_hash, estimate_tokens,
    select_context_pairs,
};

use crate::runs::ServiceError;

pub const MAX_PRIOR_DESTINATIONS_IN_METADATA: usize = 16;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HistoryConsentInput {
    pub confirm_share: bool,
    pub context_hash: String,
    pub history_watermark: String,
    pub session_id: String,
    pub target_profile_id: String,
    pub target_profile_revision: String,
    pub target_protocol: String,
    pub target_base_url: String,
    pub target_model: String,
    pub store_identity: String,
}

#[derive(Debug, Clone)]
pub struct ConversationPreviewInput {
    pub session_id: SessionId,
    pub prompt: String,
    pub profile_id: String,
    pub expected_base_url: String,
    pub expected_profile_revision: String,
    pub expected_store_identity: String,
    pub max_context_bytes: Option<u64>,
    pub max_context_turns: Option<u32>,
    pub max_estimated_tokens: Option<u64>,
}

#[derive(Debug, Clone)]
pub struct ConversationTurnInput {
    pub session_id: SessionId,
    pub request_key: String,
    pub prompt: String,
    pub profile_id: String,
    pub expected_base_url: String,
    pub expected_profile_revision: String,
    pub expected_store_identity: String,
    pub max_output_tokens: Option<u32>,
    pub max_context_bytes: Option<u64>,
    pub max_context_turns: Option<u32>,
    pub max_estimated_tokens: Option<u64>,
    pub expected_context_hash: Option<String>,
    pub expected_history_watermark: Option<String>,
    pub history_consent: Option<HistoryConsentInput>,
}

#[derive(Debug, Clone)]
pub struct ConversationPreviewOutcome {
    pub profile_id: String,
    pub model: String,
    pub protocol: String,
    pub base_url: String,
    pub profile_revision: String,
    pub context: TurnContextMeta,
    pub destination_changed: bool,
    pub requires_consent: bool,
    pub prior_destinations: Vec<RunSelection>,
}

#[derive(Debug, Clone)]
pub struct StartConversationTurnOutcome {
    pub run: auqaflow_core::Run,
    pub created: bool,
    pub context: TurnContextRecord,
    pub expected_profile_revision: String,
}

#[derive(Debug, Clone)]
pub struct ConversationTurnLookup {
    pub run: auqaflow_core::Run,
    pub context: TurnContextRecord,
    pub profile_id: String,
    pub expected_base_url: String,
    pub expected_profile_revision: String,
    pub max_output_tokens: Option<u32>,
    pub budget: ChatContextBudget,
}

pub struct AssembledConversationContext {
    pub meta: TurnContextMeta,
    pub messages: Vec<Message>,
    pub pair_selections: Vec<RunSelection>,
}

impl AssembledConversationContext {
    pub fn prior_destinations(&self) -> Vec<RunSelection> {
        let mut out: Vec<RunSelection> = Vec::new();
        for s in &self.pair_selections {
            let exists = out.iter().any(|existing| existing == s);
            if !exists && out.len() < MAX_PRIOR_DESTINATIONS_IN_METADATA {
                out.push(s.clone());
            }
        }
        out
    }

    pub fn destination_changed(
        &self,
        profile_id: &str,
        protocol: &str,
        model: &str,
        base_url: &str,
    ) -> bool {
        if self.pair_selections.is_empty() {
            return false;
        }
        self.pair_selections.iter().any(|s| {
            s.profile_id != profile_id
                || s.protocol != protocol
                || s.model != model
                || s.base_url != base_url
        })
    }
}

pub fn context_record_from_meta(run_id: RunId, meta: TurnContextMeta) -> TurnContextRecord {
    TurnContextRecord { run_id, meta }
}

pub async fn assemble_conversation_context<S: RunStore + 'static>(
    store: &Arc<S>,
    session_id: &SessionId,
    prompt: &str,
    budget: ChatContextBudget,
) -> Result<AssembledConversationContext, ServiceError> {
    let snapshot = store
        .read_history_candidates(session_id.clone(), budget.scan_limit())
        .await?;

    let plan = select_context_pairs(&snapshot.candidates, prompt.len(), &budget)
        .map_err(ServiceError::InvalidInput)?;

    let expected: Vec<(String, u64, u64)> = plan
        .selected_indices
        .iter()
        .map(|idx| {
            let c = &snapshot.candidates[*idx];
            (c.run_id.clone(), c.prompt_bytes, c.assistant_bytes)
        })
        .collect();

    let texts = store
        .read_history_pair_texts(session_id.clone(), expected)
        .await?;
    if texts.len() != plan.selected_indices.len() {
        return Err(ServiceError::Conflict(
            "session history changed during context assembly",
        ));
    }

    let mut pair_selections = Vec::with_capacity(texts.len());
    let mut included_message_ids = Vec::with_capacity(texts.len() * 2);
    let mut pairs = Vec::with_capacity(texts.len());
    let mut history_bytes = 0u64;

    for (text, idx) in texts.iter().zip(plan.selected_indices.iter()) {
        let candidate = &snapshot.candidates[*idx];
        if candidate.run_id != text.run_id
            || candidate.user_message_id != Some(text.user_message_id)
            || candidate.assistant_message_id != Some(text.assistant_message_id)
        {
            return Err(ServiceError::Conflict(
                "session history changed during context assembly",
            ));
        }
        history_bytes = history_bytes
            .checked_add(text.prompt.len() as u64 + text.assistant_text.len() as u64)
            .ok_or(ServiceError::Unavailable)?;
        included_message_ids.push(text.user_message_id);
        included_message_ids.push(text.assistant_message_id);
        pair_selections.push(candidate.selection.clone().unwrap());
        pairs.push((text.prompt.clone(), text.assistant_text.clone()));
    }

    let messages = build_messages_from_pairs(&pairs, prompt);
    let total_input_bytes = history_bytes + prompt.len() as u64;
    let estimated_tokens: u64 = messages
        .iter()
        .map(|m| estimate_tokens(m.content.len() as u64))
        .sum();

    if total_input_bytes > budget.max_bytes
        || estimated_tokens > budget.max_estimated_tokens
        || plan.selected_indices.len() as u32 > budget.max_turns
    {
        return Err(ServiceError::InvalidInput(
            "assembled context exceeds configured budget",
        ));
    }

    let context_hash = context_input_hash(&messages);
    let included_run_ids: Vec<String> = texts.iter().map(|t| t.run_id.clone()).collect();
    let scanned_runs = snapshot.candidates.len() as u64;
    let unscanned_older = snapshot.session_total_runs.saturating_sub(scanned_runs);
    let omitted_by_reason = build_omitted_counts(
        plan.omitted_scanned.iter().map(|(_, reason)| *reason),
        unscanned_older,
    );
    let omitted_sample: Vec<OmittedRunInfo> = plan
        .omitted_scanned
        .iter()
        .take(CHAT_OMITTED_SAMPLE_LIMIT)
        .map(|(idx, reason)| OmittedRunInfo {
            run_id: snapshot.candidates[*idx].run_id.clone(),
            reason: (*reason).to_owned(),
        })
        .collect();
    let omitted_total = snapshot
        .session_total_runs
        .saturating_sub(texts.len() as u64);

    Ok(AssembledConversationContext {
        meta: TurnContextMeta {
            policy_version: CHAT_CONTEXT_POLICY_V1.to_owned(),
            history_watermark: snapshot.history_watermark,
            context_hash,
            max_bytes: budget.max_bytes,
            max_turns: budget.max_turns,
            max_estimated_tokens: budget.max_estimated_tokens,
            history_bytes,
            estimated_tokens,
            total_input_bytes,
            session_total_runs: snapshot.session_total_runs,
            scanned_runs,
            included_run_ids,
            included_message_ids,
            omitted_by_reason,
            omitted_sample,
            omitted_total,
        },
        messages,
        pair_selections,
    })
}
