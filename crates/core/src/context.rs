use std::collections::BTreeMap;

use crate::{Message, Role, RunId, RunSelection, RunState, StreamMessageStatus};

pub const CHAT_CONTEXT_POLICY_V1: &str = "chat-context-v1";

pub const MIN_CHAT_CONTEXT_BYTES: u64 = 1024;
pub const DEFAULT_CHAT_CONTEXT_BYTES: u64 = 128 * 1024;
pub const MAX_CHAT_CONTEXT_BYTES: u64 = 512 * 1024;

pub const MAX_CHAT_CONTEXT_TURNS: u32 = 128;
pub const DEFAULT_CHAT_CONTEXT_TURNS: u32 = 32;

pub const MIN_CHAT_ESTIMATED_TOKENS: u64 = 256;
pub const DEFAULT_CHAT_ESTIMATED_TOKENS: u64 = 32_768;
pub const MAX_CHAT_ESTIMATED_TOKENS: u64 = 131_072;

pub const CHAT_SCAN_MIN_RUNS: u32 = 64;
pub const CHAT_SCAN_MAX_RUNS: u32 = 512;
pub const CHAT_OMITTED_SAMPLE_LIMIT: usize = 32;
pub const CHAT_HISTORY_MAX_LIMIT: u32 = 10;
pub const CHAT_HASH_HEX_LEN: usize = 64;

pub const OMIT_REASON_IN_PROGRESS: &str = "in_progress";
pub const OMIT_REASON_MAX_TOKENS: &str = "max_tokens";
pub const OMIT_REASON_INCOMPLETE: &str = "incomplete";
pub const OMIT_REASON_CANCELLED: &str = "cancelled";
pub const OMIT_REASON_INTERRUPTED: &str = "interrupted";
pub const OMIT_REASON_FAILED: &str = "failed";
pub const OMIT_REASON_PARTIAL: &str = "partial";
pub const OMIT_REASON_LEGACY_MOCK: &str = "legacy_mock";
pub const OMIT_REASON_BUDGET_BYTES: &str = "budget_bytes";
pub const OMIT_REASON_BUDGET_TURNS: &str = "budget_turns";
pub const OMIT_REASON_BUDGET_TOKENS: &str = "budget_tokens";
pub const OMIT_REASON_SCAN_WINDOW: &str = "scan_window";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ChatContextBudget {
    pub max_bytes: u64,
    pub max_turns: u32,
    pub max_estimated_tokens: u64,
}

impl Default for ChatContextBudget {
    fn default() -> Self {
        Self {
            max_bytes: DEFAULT_CHAT_CONTEXT_BYTES,
            max_turns: DEFAULT_CHAT_CONTEXT_TURNS,
            max_estimated_tokens: DEFAULT_CHAT_ESTIMATED_TOKENS,
        }
    }
}

impl ChatContextBudget {
    pub fn resolve(
        max_bytes: Option<u64>,
        max_turns: Option<u32>,
        max_estimated_tokens: Option<u64>,
    ) -> Result<Self, &'static str> {
        let budget = Self {
            max_bytes: max_bytes.unwrap_or(DEFAULT_CHAT_CONTEXT_BYTES),
            max_turns: max_turns.unwrap_or(DEFAULT_CHAT_CONTEXT_TURNS),
            max_estimated_tokens: max_estimated_tokens.unwrap_or(DEFAULT_CHAT_ESTIMATED_TOKENS),
        };
        if !(MIN_CHAT_CONTEXT_BYTES..=MAX_CHAT_CONTEXT_BYTES).contains(&budget.max_bytes) {
            return Err("max_context_bytes must be within 1024..=524288");
        }
        if budget.max_turns == 0 || budget.max_turns > MAX_CHAT_CONTEXT_TURNS {
            return Err("max_context_turns must be within 1..=128");
        }
        if !(MIN_CHAT_ESTIMATED_TOKENS..=MAX_CHAT_ESTIMATED_TOKENS)
            .contains(&budget.max_estimated_tokens)
        {
            return Err("max_estimated_tokens must be within 256..=131072");
        }
        Ok(budget)
    }

    pub fn scan_limit(self) -> u32 {
        (self.max_turns.saturating_mul(4)).clamp(CHAT_SCAN_MIN_RUNS, CHAT_SCAN_MAX_RUNS)
    }
}

pub fn estimate_tokens(bytes: u64) -> u64 {
    bytes.div_ceil(4)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OmittedReasonCount {
    pub reason: String,
    pub count: u32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OmittedRunInfo {
    pub run_id: String,
    pub reason: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TurnContextMeta {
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
    pub omitted_by_reason: Vec<OmittedReasonCount>,
    pub omitted_sample: Vec<OmittedRunInfo>,
    pub omitted_total: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TurnContextRecord {
    pub run_id: RunId,
    pub meta: TurnContextMeta,
}

#[derive(Debug, Clone)]
pub struct HistoryCandidateMeta {
    pub ordinal: i64,
    pub run_id: String,
    pub state: RunState,
    pub last_event_seq: u64,
    pub prompt_bytes: u64,
    pub assistant_bytes: u64,
    pub user_message_id: Option<i64>,
    pub assistant_message_id: Option<i64>,
    pub has_stream: bool,
    pub message_status: Option<StreamMessageStatus>,
    pub finish_reason: Option<String>,
    pub selection: Option<RunSelection>,
}

#[derive(Debug, Clone)]
pub struct HistoryCandidatesSnapshot {
    pub session_total_runs: u64,
    pub max_ordinal: i64,
    pub active_runs_count: u64,
    pub history_watermark: String,
    pub candidates: Vec<HistoryCandidateMeta>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HistoryPairText {
    pub run_id: String,
    pub user_message_id: i64,
    pub assistant_message_id: i64,
    pub prompt: String,
    pub assistant_text: String,
}

#[derive(Debug, Clone)]
pub struct CreateTurnRunParams {
    pub stream: crate::CreateStreamRunParams,
    pub context: TurnContextRecord,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TurnRunRecord {
    pub run: crate::Run,
    pub created: bool,
    pub context: TurnContextRecord,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChatTurnHistoryItem {
    pub run: crate::Run,
    pub message_status: Option<StreamMessageStatus>,
    pub context: Option<TurnContextRecord>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChatHistoryPage {
    pub session: crate::Session,
    pub items: Vec<ChatTurnHistoryItem>,
    pub next_offset: Option<u32>,
    pub has_more: bool,
}

pub fn candidate_omission_reason(candidate: &HistoryCandidateMeta) -> Option<&'static str> {
    if candidate.selection.is_none() || !candidate.has_stream {
        return Some(OMIT_REASON_LEGACY_MOCK);
    }
    if !candidate.state.is_terminal()
        || candidate.message_status.is_none()
        || candidate.message_status == Some(StreamMessageStatus::InProgress)
    {
        return Some(OMIT_REASON_IN_PROGRESS);
    }
    if candidate.state == RunState::Succeeded
        && candidate.message_status == Some(StreamMessageStatus::Complete)
        && candidate.finish_reason.as_deref() == Some("stop")
        && candidate.user_message_id.is_some()
        && candidate.assistant_message_id.is_some()
    {
        return None;
    }
    if candidate.finish_reason.as_deref() == Some("max_tokens") {
        Some(OMIT_REASON_MAX_TOKENS)
    } else if candidate.finish_reason.as_deref() == Some("incomplete") {
        Some(OMIT_REASON_INCOMPLETE)
    } else {
        match candidate.state {
            RunState::Cancelled => Some(OMIT_REASON_CANCELLED),
            RunState::Interrupted => Some(OMIT_REASON_INTERRUPTED),
            RunState::Failed => Some(OMIT_REASON_FAILED),
            _ => Some(OMIT_REASON_PARTIAL),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ContextSelectionPlan {
    pub selected_indices: Vec<usize>,
    pub omitted_scanned: Vec<(usize, &'static str)>,
}

pub fn select_context_pairs(
    candidates: &[HistoryCandidateMeta],
    prompt_bytes: usize,
    budget: &ChatContextBudget,
) -> Result<ContextSelectionPlan, &'static str> {
    let prompt_bytes_u64 = u64::try_from(prompt_bytes).map_err(|_| "prompt too large")?;
    let prompt_tokens = estimate_tokens(prompt_bytes_u64);
    if prompt_bytes_u64 > budget.max_bytes || prompt_tokens > budget.max_estimated_tokens {
        return Err("prompt exceeds context budget");
    }

    let mut remaining_bytes = budget.max_bytes - prompt_bytes_u64;
    let mut remaining_tokens = budget.max_estimated_tokens - prompt_tokens;
    let mut selected_count = 0u32;
    let mut selected_indices = Vec::new();
    let mut omitted_scanned = Vec::new();
    let mut budget_stop_reason: Option<&'static str> = None;

    for idx in (0..candidates.len()).rev() {
        let candidate = &candidates[idx];
        if let Some(reason) = candidate_omission_reason(candidate) {
            omitted_scanned.push((idx, reason));
            continue;
        }
        if let Some(reason) = budget_stop_reason {
            omitted_scanned.push((idx, reason));
            continue;
        }
        let pair_bytes = candidate
            .prompt_bytes
            .saturating_add(candidate.assistant_bytes);
        let pair_tokens =
            estimate_tokens(candidate.prompt_bytes) + estimate_tokens(candidate.assistant_bytes);
        let stop_reason = if selected_count >= budget.max_turns {
            Some(OMIT_REASON_BUDGET_TURNS)
        } else if pair_bytes > remaining_bytes {
            Some(OMIT_REASON_BUDGET_BYTES)
        } else if pair_tokens > remaining_tokens {
            Some(OMIT_REASON_BUDGET_TOKENS)
        } else {
            None
        };
        if let Some(reason) = stop_reason {
            budget_stop_reason = Some(reason);
            omitted_scanned.push((idx, reason));
        } else {
            selected_count += 1;
            remaining_bytes -= pair_bytes;
            remaining_tokens -= pair_tokens;
            selected_indices.push(idx);
        }
    }

    selected_indices.sort_unstable();
    omitted_scanned.sort_by_key(|(idx, _)| *idx);
    Ok(ContextSelectionPlan {
        selected_indices,
        omitted_scanned,
    })
}

pub fn history_watermark_hash(
    session_total_runs: u64,
    max_ordinal: i64,
    active_runs_count: u64,
    candidates: &[HistoryCandidateMeta],
) -> String {
    let mut material = Vec::with_capacity(64 + candidates.len() * 160);
    material.extend_from_slice(CHAT_CONTEXT_POLICY_V1.as_bytes());
    material.push(b'|');
    material.extend_from_slice(session_total_runs.to_le_bytes().as_slice());
    material.extend_from_slice(max_ordinal.to_le_bytes().as_slice());
    material.extend_from_slice(active_runs_count.to_le_bytes().as_slice());
    for c in candidates {
        push_field(&mut material, c.run_id.as_bytes());
        push_field(&mut material, c.state.as_str().as_bytes());
        let status = c.message_status.map_or("", |s| s.as_str());
        push_field(&mut material, status.as_bytes());
        push_field(
            &mut material,
            c.finish_reason.as_deref().unwrap_or("").as_bytes(),
        );
        material.extend_from_slice(c.prompt_bytes.to_le_bytes().as_slice());
        material.extend_from_slice(c.assistant_bytes.to_le_bytes().as_slice());
        material.extend_from_slice(c.last_event_seq.to_le_bytes().as_slice());
    }
    sha256_hex(&material)
}

pub fn context_input_hash(messages: &[Message]) -> String {
    let mut material = Vec::new();
    material.extend_from_slice(b"aq-chat-input-v1|");
    for m in messages {
        push_field(&mut material, m.role.as_str().as_bytes());
        push_field(&mut material, m.content.as_bytes());
    }
    sha256_hex(&material)
}

fn push_field(buf: &mut Vec<u8>, bytes: &[u8]) {
    buf.extend_from_slice(bytes.len().to_string().as_bytes());
    buf.push(b':');
    buf.extend_from_slice(bytes);
    buf.push(b'|');
}

pub fn build_omitted_counts(
    scanned_reasons: impl Iterator<Item = &'static str>,
    unscanned_older: u64,
) -> Vec<OmittedReasonCount> {
    let mut map: BTreeMap<&'static str, u32> = BTreeMap::new();
    for reason in scanned_reasons {
        *map.entry(reason).or_insert(0) += 1;
    }
    if unscanned_older > 0 {
        let capped = u32::try_from(unscanned_older).unwrap_or(u32::MAX);
        map.insert(OMIT_REASON_SCAN_WINDOW, capped);
    }
    map.into_iter()
        .map(|(reason, count)| OmittedReasonCount {
            reason: reason.to_owned(),
            count,
        })
        .collect()
}

pub fn build_messages_from_pairs(pairs: &[(String, String)], prompt: &str) -> Vec<Message> {
    let mut messages = Vec::with_capacity(pairs.len() * 2 + 1);
    for (user, assistant) in pairs {
        messages.push(Message::new(Role::User, user.clone()));
        messages.push(Message::new(Role::Assistant, assistant.clone()));
    }
    messages.push(Message::user(prompt));
    messages
}

pub fn sha256_hex(data: &[u8]) -> String {
    const K: [u32; 64] = [
        0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4,
        0xab1c5ed5, 0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe,
        0x9bdc06a7, 0xc19bf174, 0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f,
        0x4a7484aa, 0x5cb0a9dc, 0x76f988da, 0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7,
        0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967, 0x27b70a85, 0x2e1b2138, 0x4d2c6dfc,
        0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85, 0xa2bfe8a1, 0xa81a664b,
        0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070, 0x19a4c116,
        0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
        0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7,
        0xc67178f2,
    ];
    let mut h: [u32; 8] = [
        0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a, 0x510e527f, 0x9b05688c, 0x1f83d9ab,
        0x5be0cd19,
    ];
    let bit_len = (data.len() as u64).wrapping_mul(8);
    let mut padded = Vec::with_capacity(data.len() + 72);
    padded.extend_from_slice(data);
    padded.push(0x80);
    while padded.len() % 64 != 56 {
        padded.push(0);
    }
    padded.extend_from_slice(&bit_len.to_be_bytes());

    for chunk in padded.chunks_exact(64) {
        let mut w = [0u32; 64];
        for (i, word) in w.iter_mut().take(16).enumerate() {
            let o = i * 4;
            *word = u32::from_be_bytes([chunk[o], chunk[o + 1], chunk[o + 2], chunk[o + 3]]);
        }
        for i in 16..64 {
            let s0 = w[i - 15].rotate_right(7) ^ w[i - 15].rotate_right(18) ^ (w[i - 15] >> 3);
            let s1 = w[i - 2].rotate_right(17) ^ w[i - 2].rotate_right(19) ^ (w[i - 2] >> 10);
            w[i] = w[i - 16]
                .wrapping_add(s0)
                .wrapping_add(w[i - 7])
                .wrapping_add(s1);
        }
        let mut a = h[0];
        let mut b = h[1];
        let mut c = h[2];
        let mut d = h[3];
        let mut e = h[4];
        let mut f = h[5];
        let mut g = h[6];
        let mut hh = h[7];
        for i in 0..64 {
            let s1 = e.rotate_right(6) ^ e.rotate_right(11) ^ e.rotate_right(25);
            let ch = (e & f) ^ ((!e) & g);
            let temp1 = hh
                .wrapping_add(s1)
                .wrapping_add(ch)
                .wrapping_add(K[i])
                .wrapping_add(w[i]);
            let s0 = a.rotate_right(2) ^ a.rotate_right(13) ^ a.rotate_right(22);
            let maj = (a & b) ^ (a & c) ^ (b & c);
            let temp2 = s0.wrapping_add(maj);
            hh = g;
            g = f;
            f = e;
            e = d.wrapping_add(temp1);
            d = c;
            c = b;
            b = a;
            a = temp1.wrapping_add(temp2);
        }
        h[0] = h[0].wrapping_add(a);
        h[1] = h[1].wrapping_add(b);
        h[2] = h[2].wrapping_add(c);
        h[3] = h[3].wrapping_add(d);
        h[4] = h[4].wrapping_add(e);
        h[5] = h[5].wrapping_add(f);
        h[6] = h[6].wrapping_add(g);
        h[7] = h[7].wrapping_add(hh);
    }

    let mut out = String::with_capacity(64);
    for word in h {
        out.push_str(&format!("{word:08x}"));
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sha256_matches_nist_vectors() {
        assert_eq!(
            sha256_hex(b""),
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
        );
        assert_eq!(
            sha256_hex(b"abc"),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
        assert_eq!(
            sha256_hex(b"abcdbcdecdefdefgefghfghighijhijkijkljklmklmnlmnomnopnopq"),
            "248d6a61d20638b8e5c026930c3e6039a33ce45964ff2167f6ecedd419db06c1"
        );
    }

    #[test]
    fn budget_validation_enforces_hard_limits() {
        assert!(ChatContextBudget::resolve(None, None, None).is_ok());
        assert!(ChatContextBudget::resolve(Some(1023), None, None).is_err());
        assert!(ChatContextBudget::resolve(Some(524_289), None, None).is_err());
        assert!(ChatContextBudget::resolve(None, Some(0), None).is_err());
        assert!(ChatContextBudget::resolve(None, Some(129), None).is_err());
        assert!(ChatContextBudget::resolve(None, None, Some(255)).is_err());
        assert!(ChatContextBudget::resolve(None, None, Some(131_073)).is_err());
    }
}

#[cfg(test)]
mod selection_tests {
    use super::*;
    use crate::{RunSelection, StreamMessageStatus};

    fn cand(
        ordinal: i64,
        id: &str,
        state: RunState,
        status: Option<StreamMessageStatus>,
        finish: Option<&str>,
        p_bytes: u64,
        a_bytes: u64,
    ) -> HistoryCandidateMeta {
        let legacy = status.is_none();
        HistoryCandidateMeta {
            ordinal,
            run_id: id.to_owned(),
            state,
            last_event_seq: 3,
            prompt_bytes: p_bytes,
            assistant_bytes: a_bytes,
            user_message_id: Some(ordinal * 2 - 1),
            assistant_message_id: if legacy { None } else { Some(ordinal * 2) },
            has_stream: !legacy,
            message_status: status,
            finish_reason: finish.map(str::to_owned),
            selection: if legacy {
                None
            } else {
                Some(RunSelection {
                    profile_id: "p".to_owned(),
                    protocol: "mock".to_owned(),
                    model: "m".to_owned(),
                    base_url: "http://127.0.0.1:18080".to_owned(),
                })
            },
        }
    }

    fn complete(ord: i64, id: &str, p: u64, a: u64) -> HistoryCandidateMeta {
        cand(
            ord,
            id,
            RunState::Succeeded,
            Some(StreamMessageStatus::Complete),
            Some("stop"),
            p,
            a,
        )
    }

    #[test]
    fn mixed_statuses_and_legacy_are_classified_deterministically() {
        let cands = [
            complete(1, "r1", 10, 20),
            cand(
                2,
                "r2",
                RunState::Succeeded,
                Some(StreamMessageStatus::Partial),
                Some("max_tokens"),
                10,
                20,
            ),
            cand(
                3,
                "r3",
                RunState::Cancelled,
                Some(StreamMessageStatus::Partial),
                Some("cancelled"),
                10,
                20,
            ),
            cand(
                4,
                "r4",
                RunState::Interrupted,
                Some(StreamMessageStatus::Partial),
                Some("interrupted"),
                10,
                20,
            ),
            cand(
                5,
                "r5",
                RunState::Failed,
                Some(StreamMessageStatus::Partial),
                None,
                10,
                20,
            ),
            cand(
                6,
                "r6",
                RunState::Running,
                Some(StreamMessageStatus::InProgress),
                None,
                10,
                0,
            ),
            cand(7, "legacy", RunState::Succeeded, None, None, 10, 20),
        ];
        assert_eq!(candidate_omission_reason(&cands[0]), None,);
        assert_eq!(
            candidate_omission_reason(&cands[1]),
            Some(OMIT_REASON_MAX_TOKENS)
        );
        assert_eq!(
            candidate_omission_reason(&cands[2]),
            Some(OMIT_REASON_CANCELLED)
        );
        assert_eq!(
            candidate_omission_reason(&cands[3]),
            Some(OMIT_REASON_INTERRUPTED)
        );
        assert_eq!(
            candidate_omission_reason(&cands[4]),
            Some(OMIT_REASON_FAILED)
        );
        assert_eq!(
            candidate_omission_reason(&cands[5]),
            Some(OMIT_REASON_IN_PROGRESS)
        );
        assert_eq!(
            candidate_omission_reason(&cands[6]),
            Some(OMIT_REASON_LEGACY_MOCK)
        );
    }

    #[test]
    fn budget_policy_keeps_contiguous_chronological_suffix_and_classifies_omissions() {
        // Oversized middle pair (idx 1) stops the suffix: newer idx 2 is kept, older idx 0 is excluded.
        let cands = vec![
            complete(10, "p1", 100, 100),
            complete(20, "p2", 100, 5000),
            complete(30, "p3", 200, 300),
            cand(
                40,
                "rmax",
                RunState::Succeeded,
                Some(StreamMessageStatus::Partial),
                Some("max_tokens"),
                50,
                50,
            ),
        ];
        let budget = ChatContextBudget {
            max_bytes: 2048,
            max_turns: 8,
            max_estimated_tokens: 600,
        };
        let plan = select_context_pairs(&cands, 50, &budget).unwrap();
        assert_eq!(plan.selected_indices, vec![2]);
        assert!(
            plan.omitted_scanned
                .iter()
                .any(|(idx, r)| *idx == 1 && *r == OMIT_REASON_BUDGET_BYTES)
        );
        assert!(
            plan.omitted_scanned
                .iter()
                .any(|(idx, r)| *idx == 0 && *r == OMIT_REASON_BUDGET_BYTES)
        );
        assert!(
            plan.omitted_scanned
                .iter()
                .any(|(idx, r)| *idx == 3 && *r == OMIT_REASON_MAX_TOKENS)
        );

        // Non-eligible pairs do not break the suffix of eligible complete pairs.
        let mixed = vec![
            complete(1, "old", 10, 10),
            cand(
                2,
                "partial",
                RunState::Cancelled,
                Some(StreamMessageStatus::Partial),
                Some("cancelled"),
                10,
                10,
            ),
            complete(3, "new", 10, 10),
        ];
        let mixed_plan = select_context_pairs(
            &mixed,
            10,
            &ChatContextBudget {
                max_bytes: 1000,
                max_turns: 8,
                max_estimated_tokens: 1000,
            },
        )
        .unwrap();
        assert_eq!(mixed_plan.selected_indices, vec![0, 2]);

        // Reviewer reproduction: newest pair oversized -> empty suffix, older fitting pair excluded.
        let newest_oversized = vec![complete(1, "old", 10, 12), complete(2, "new", 14, 6000)];
        let newest_plan = select_context_pairs(
            &newest_oversized,
            "continue the latest turn".len(),
            &ChatContextBudget {
                max_bytes: 1024,
                max_turns: 32,
                max_estimated_tokens: 32_768,
            },
        )
        .unwrap();
        assert!(newest_plan.selected_indices.is_empty());
        assert!(
            newest_plan
                .omitted_scanned
                .iter()
                .any(|(idx, r)| *idx == 0 && *r == OMIT_REASON_BUDGET_BYTES)
        );

        // Turn-count limit keeps only the newest contiguous eligible suffix.
        let turn_budget = ChatContextBudget {
            max_bytes: 10_000,
            max_turns: 1,
            max_estimated_tokens: 10_000,
        };
        let tplan = select_context_pairs(&cands, 50, &turn_budget).unwrap();
        assert_eq!(tplan.selected_indices, vec![2]);
        assert!(
            tplan
                .omitted_scanned
                .iter()
                .any(|(idx, r)| *idx == 0 && *r == OMIT_REASON_BUDGET_TURNS)
        );

        // Exact byte and estimated-token boundaries: prompt 40B (10 tok) + pair 200B (50 tok).
        let single = vec![complete(1, "only", 40, 160)];
        let exact_budget = ChatContextBudget {
            max_bytes: 240,
            max_turns: 4,
            max_estimated_tokens: 60,
        };
        let eplan = select_context_pairs(&single, 40, &exact_budget).unwrap();
        assert_eq!(eplan.selected_indices, vec![0]);
        let tight_bytes = ChatContextBudget {
            max_bytes: 239,
            ..exact_budget
        };
        assert!(
            select_context_pairs(&single, 40, &tight_bytes)
                .unwrap()
                .selected_indices
                .is_empty()
        );
        let tight_tokens = ChatContextBudget {
            max_estimated_tokens: 59,
            ..exact_budget
        };
        assert!(
            select_context_pairs(&single, 40, &tight_tokens)
                .unwrap()
                .selected_indices
                .is_empty()
        );

        assert!(select_context_pairs(&cands, 2049, &budget).is_err());
        assert!(
            select_context_pairs(
                &cands,
                40,
                &ChatContextBudget {
                    max_bytes: 2048,
                    max_turns: 4,
                    max_estimated_tokens: 10,
                }
            )
            .is_ok()
        );
        assert!(
            select_context_pairs(
                &cands,
                40,
                &ChatContextBudget {
                    max_bytes: 2048,
                    max_turns: 4,
                    max_estimated_tokens: 9,
                }
            )
            .is_err()
        );
    }

    #[test]
    fn multibyte_budget_counts_utf8_bytes_and_watermark_tracks_state_changes() {
        let s = "雪🌊";
        assert_eq!(s.len(), 7);
        let mut c1 = complete(1, "run_a", 7, 14);
        let prompt = "雪🌊";
        let budget = ChatContextBudget {
            max_bytes: 7 + 7 + 14 + 7,
            max_turns: 4,
            max_estimated_tokens: 100,
        };
        let plan = select_context_pairs(&[c1.clone()], prompt.len(), &budget).unwrap();
        assert_eq!(plan.selected_indices, vec![0]);
        c1.state = RunState::Running;
        c1.message_status = Some(StreamMessageStatus::InProgress);
        assert_eq!(
            candidate_omission_reason(&c1),
            Some(OMIT_REASON_IN_PROGRESS)
        );

        let w1 =
            history_watermark_hash(1, 1, 0, std::slice::from_ref(&complete(1, "run_a", 7, 14)));
        let w2 = history_watermark_hash(1, 1, 0, std::slice::from_ref(&c1));
        assert_ne!(w1, w2, "watermark changes on run state/byte changes");
        assert_eq!(w1.len(), 64);
    }
}
