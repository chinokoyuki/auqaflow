use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::runs::{RunInfo, RunSelectionInfo, RunStateWire, TokenUsageInfo};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct HistoryConsentParams {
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

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ChatTurnLookupParams {
    pub session_id: String,
    pub request_key: String,
    pub expected_store_identity: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct ChatTurnReplayInfo {
    pub run: RunInfo,
    pub context: ChatContextInfo,
    pub profile_id: String,
    pub expected_base_url: String,
    pub expected_profile_revision: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_output_tokens: Option<u32>,
    pub max_context_bytes: u64,
    pub max_context_turns: u32,
    pub max_estimated_tokens: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct ChatTurnLookupResult {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn: Option<ChatTurnReplayInfo>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ChatContextPreviewParams {
    pub session_id: String,
    pub prompt: String,
    pub profile_id: String,
    pub expected_base_url: String,
    pub expected_profile_revision: String,
    pub expected_store_identity: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_context_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_context_turns: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_estimated_tokens: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ChatTurnStartParams {
    pub session_id: String,
    pub request_key: String,
    pub prompt: String,
    pub profile_id: String,
    pub expected_base_url: String,
    pub expected_profile_revision: String,
    pub expected_store_identity: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_output_tokens: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_context_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_context_turns: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_estimated_tokens: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_context_hash: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_history_watermark: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub history_consent: Option<HistoryConsentParams>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct OmittedReasonCountInfo {
    pub reason: String,
    pub count: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct OmittedTurnInfo {
    pub run_id: String,
    pub reason: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct ChatContextInfo {
    pub policy_version: String,
    pub history_watermark: String,
    pub context_hash: String,
    pub max_bytes: u64,
    pub max_turns: u32,
    pub max_estimated_tokens: u64,
    pub history_bytes: u64,
    pub estimated_tokens: u64,
    pub total_input_bytes: u64,
    pub session_total_runs: u64,
    pub scanned_runs: u64,
    pub included_run_ids: Vec<String>,
    pub included_message_ids: Vec<i64>,
    pub omitted_by_reason: Vec<OmittedReasonCountInfo>,
    pub omitted_sample: Vec<OmittedTurnInfo>,
    pub omitted_total: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct ChatContextPreviewResult {
    pub model: String,
    pub protocol: String,
    pub base_url: String,
    pub profile_id: String,
    pub profile_revision: String,
    pub context: ChatContextInfo,
    pub destination_changed: bool,
    pub requires_consent: bool,
    pub prior_destinations: Vec<RunSelectionInfo>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct ChatTurnStartResult {
    pub run: RunInfo,
    pub created: bool,
    pub context: ChatContextInfo,
    pub expected_profile_revision: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ChatHistoryParams {
    pub session_id: String,
    pub expected_store_identity: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub offset: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<u32>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct ChatTurnSummaryInfo {
    pub run_id: String,
    pub state: RunStateWire,
    pub message_status: String,
    pub finish_reason: Option<String>,
    pub stop_reason: Option<String>,
    pub usage: Option<TokenUsageInfo>,
    pub selection: Option<RunSelectionInfo>,
    pub output_bytes: Option<u64>,
    pub last_event_seq: u64,
    pub prompt_preview: String,
    pub context: Option<ChatContextInfo>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct ChatHistoryResult {
    pub session_id: String,
    pub turns: Vec<ChatTurnSummaryInfo>,
    pub next_offset: Option<u32>,
    pub has_more: bool,
}
