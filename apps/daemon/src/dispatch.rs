use auqaflow_application::{
    ConversationPreviewInput, ConversationTurnInput, HistoryConsentInput, ProfileService,
    ProfileUpdatePatch, ProfileView, RunService, ServiceError, StartProfileStreamInput,
    StartRunInput,
};
use auqaflow_core::{
    ModelCapabilityOverrides, ProfileDuplicateMode, ProtocolFamily, Run, RunId, Session, SessionId,
    StoredMessage, Workspace, WorkspaceId,
};
use auqaflow_protocol::{
    CAP_CHAT, CAP_CREDENTIAL, CAP_PROFILE, CAP_RUN_STREAM, CHAT_CONTEXT_PREVIEW_METHOD,
    CHAT_HISTORY_METHOD, CHAT_TURN_LOOKUP_METHOD, CHAT_TURN_START_METHOD, CONFLICT,
    CREDENTIAL_CLEAR_METHOD, CREDENTIAL_SET_METHOD, ChatContextInfo, ChatContextPreviewParams,
    ChatContextPreviewResult, ChatHistoryParams, ChatHistoryResult, ChatTurnLookupParams,
    ChatTurnLookupResult, ChatTurnReplayInfo, ChatTurnStartParams, ChatTurnStartResult,
    ChatTurnSummaryInfo, CredentialClearParams, CredentialClearResult, CredentialSetParams,
    CredentialSetResult, HISTORY_CONSENT_REQUIRED, HistoryConsentParams, INTERNAL_ERROR,
    INVALID_CURSOR, INVALID_PARAMS, METHOD_NOT_FOUND, MessageInfo, ModelCapabilitiesInfo,
    ModelCapabilitiesPatch, NOT_FOUND, NOT_INITIALIZED, OmittedReasonCountInfo, OmittedTurnInfo,
    PROFILE_DELETE_METHOD, PROFILE_IMPORT_METHOD, PROFILE_LIST_METHOD, PROFILE_UPDATE_METHOD,
    ProfileDeleteParams, ProfileDeleteResult, ProfileImportParams, ProfileImportResult,
    ProfileInfo, ProfileListParams, ProfileListResult, ProfileUpdateParams, ProfileUpdateResult,
    ProtocolSession, RUN_CANCEL_METHOD, RUN_GET_METHOD, RUN_OUTPUT_METHOD, RUN_START_METHOD,
    RUN_STREAM_START_METHOD, RUN_SUBSCRIBE_METHOD, RpcErrorObject, RpcRequest, RpcResponse,
    RunCancelParams, RunCancelResult, RunGetParams, RunGetResult, RunInfo, RunOutputParams,
    RunOutputResult, RunSelectionInfo, RunStartParams, RunStartResult, RunStateWire,
    RunStreamStartParams, RunStreamStartResult, RunSubscribeParams, RunSubscribeResult,
    SESSION_CREATE_METHOD, SESSION_GET_METHOD, SESSION_LIST_METHOD, STORE_IDENTITY_MISMATCH,
    SessionCreateParams, SessionGetParams, SessionGetResult, SessionInfo, SessionListParams,
    SessionListResult, TokenUsageInfo, WORKSPACE_OPEN_METHOD, WorkspaceInfo, WorkspaceOpenParams,
    params_value,
};
use auqaflow_storage::SqliteStore;
use serde::de::DeserializeOwned;
use serde_json::{Value, json};

type Service = RunService<SqliteStore>;

pub async fn dispatch_service_request(
    session: &ProtocolSession,
    service: &Service,
    profiles: &ProfileService<SqliteStore>,
    server_store_identity: &str,
    request: &RpcRequest,
) -> RpcResponse {
    let id = Some(request.id.clone());
    if !session.is_initialized() {
        return RpcResponse::failure(
            id,
            RpcErrorObject::new(
                NOT_INITIALIZED,
                "initialize must succeed before calling other methods",
                None,
            ),
        );
    }
    if !session.supports_v11_methods() {
        return RpcResponse::failure(
            id,
            RpcErrorObject::new(
                METHOD_NOT_FOUND,
                "method requires negotiated protocol 1.1",
                None,
            ),
        );
    }
    let is_profile_method = matches!(
        request.method.as_str(),
        PROFILE_IMPORT_METHOD | PROFILE_LIST_METHOD | PROFILE_UPDATE_METHOD | PROFILE_DELETE_METHOD
    );
    let is_credential_method = matches!(
        request.method.as_str(),
        CREDENTIAL_SET_METHOD | CREDENTIAL_CLEAR_METHOD
    );
    if (is_profile_method || is_credential_method) && !session.supports_v12_methods() {
        return RpcResponse::failure(
            id,
            RpcErrorObject::new(
                METHOD_NOT_FOUND,
                "method requires negotiated protocol 1.2",
                None,
            ),
        );
    }
    if is_profile_method && !session.supports_capability(CAP_PROFILE) {
        return RpcResponse::failure(
            id,
            RpcErrorObject::new(
                METHOD_NOT_FOUND,
                "profile capability was not negotiated on this connection",
                None,
            ),
        );
    }
    if is_credential_method && !session.supports_capability(CAP_CREDENTIAL) {
        return RpcResponse::failure(
            id,
            RpcErrorObject::new(
                METHOD_NOT_FOUND,
                "credential capability was not negotiated on this connection",
                None,
            ),
        );
    }
    let is_stream_method = matches!(
        request.method.as_str(),
        RUN_STREAM_START_METHOD | RUN_OUTPUT_METHOD
    );
    if is_stream_method && !session.supports_v13_methods() {
        return RpcResponse::failure(
            id,
            RpcErrorObject::new(
                METHOD_NOT_FOUND,
                "method requires negotiated protocol 1.3",
                None,
            ),
        );
    }
    if is_stream_method && !session.supports_capability(CAP_RUN_STREAM) {
        return RpcResponse::failure(
            id,
            RpcErrorObject::new(
                METHOD_NOT_FOUND,
                "run_stream capability was not negotiated on this connection",
                None,
            ),
        );
    }
    let is_chat_method = matches!(
        request.method.as_str(),
        CHAT_CONTEXT_PREVIEW_METHOD
            | CHAT_TURN_START_METHOD
            | CHAT_HISTORY_METHOD
            | CHAT_TURN_LOOKUP_METHOD
    );
    if is_chat_method && !session.supports_v14_methods() {
        return RpcResponse::failure(
            id,
            RpcErrorObject::new(
                METHOD_NOT_FOUND,
                "method requires negotiated protocol 1.4",
                None,
            ),
        );
    }
    if is_chat_method && !session.supports_capability(CAP_CHAT) {
        return RpcResponse::failure(
            id,
            RpcErrorObject::new(
                METHOD_NOT_FOUND,
                "chat capability was not negotiated on this connection",
                None,
            ),
        );
    }

    let result: Result<Value, ServiceError> = match request.method.as_str() {
        WORKSPACE_OPEN_METHOD => {
            run_typed::<WorkspaceOpenParams, _, _>(request, |p| async move {
                let ws = service
                    .open_workspace(std::path::PathBuf::from(p.path))
                    .await?;
                to_json_value(workspace_info(&ws))
            })
            .await
        }
        SESSION_CREATE_METHOD => {
            run_typed::<SessionCreateParams, _, _>(request, |p| async move {
                let workspace_id = parse_workspace_id(&p.workspace_id)?;
                let session = service.create_session(workspace_id, p.title).await?;
                to_json_value(session_info(&session))
            })
            .await
        }
        SESSION_LIST_METHOD => {
            run_typed::<SessionListParams, _, _>(request, |p| async move {
                let workspace_id = p
                    .workspace_id
                    .as_deref()
                    .map(|raw| {
                        WorkspaceId::new(raw)
                            .map_err(|_| ServiceError::InvalidInput("invalid workspace_id format"))
                    })
                    .transpose()?;
                let sessions = service.list_sessions(workspace_id, p.limit).await?;
                to_json_value(SessionListResult {
                    sessions: sessions.iter().map(session_info).collect(),
                })
            })
            .await
        }
        SESSION_GET_METHOD => {
            run_typed::<SessionGetParams, _, _>(request, |p| async move {
                let session_id = parse_session_id(&p.session_id)?;
                let runs_offset = p.runs_offset.unwrap_or(0);
                let messages_offset = p.messages_offset.unwrap_or(0);
                let candidate_limit = 32u32;
                let (session, runs, messages) = service
                    .get_session_page(
                        session_id,
                        runs_offset,
                        candidate_limit,
                        messages_offset,
                        candidate_limit,
                    )
                    .await?;
                let (runs_dto, runs_next, has_more_runs) =
                    page_dtos(runs, runs_offset, candidate_limit, 240 * 1024, run_info)?;
                let (messages_dto, messages_next, has_more_messages) = page_dtos(
                    messages,
                    messages_offset,
                    candidate_limit,
                    360 * 1024,
                    message_info,
                )?;
                to_json_value(SessionGetResult {
                    session: session_info(&session),
                    runs: runs_dto,
                    messages: messages_dto,
                    has_more_runs,
                    has_more_messages,
                    runs_next_offset: runs_next,
                    messages_next_offset: messages_next,
                })
            })
            .await
        }
        RUN_STREAM_START_METHOD => {
            run_typed::<RunStreamStartParams, _, _>(request, |p| async move {
                check_store_identity(&p.expected_store_identity, server_store_identity)?;
                let session_id = parse_session_id(&p.session_id)?;
                let expected_profile_revision = p.expected_profile_revision.clone();
                let (run, created) = service
                    .start_profile_stream(StartProfileStreamInput {
                        session_id,
                        request_key: p.request_key,
                        prompt: p.prompt,
                        profile_id: p.profile_id,
                        expected_base_url: p.expected_base_url,
                        expected_profile_revision: p.expected_profile_revision,
                        expected_store_identity: p.expected_store_identity,
                        max_output_tokens: p.max_output_tokens,
                    })
                    .await?;
                to_json_value(RunStreamStartResult {
                    run: run_info(&run),
                    created,
                    expected_profile_revision,
                })
            })
            .await
        }
        CHAT_CONTEXT_PREVIEW_METHOD => {
            run_typed::<ChatContextPreviewParams, _, _>(request, |p| async move {
                check_store_identity(&p.expected_store_identity, server_store_identity)?;
                let session_id = parse_session_id(&p.session_id)?;
                let out = service
                    .preview_conversation_turn(ConversationPreviewInput {
                        session_id,
                        prompt: p.prompt,
                        profile_id: p.profile_id,
                        expected_base_url: p.expected_base_url,
                        expected_profile_revision: p.expected_profile_revision,
                        expected_store_identity: p.expected_store_identity,
                        max_context_bytes: p.max_context_bytes,
                        max_context_turns: p.max_context_turns,
                        max_estimated_tokens: p.max_estimated_tokens,
                    })
                    .await?;
                let context = chat_context_info(&out.context);
                to_json_value(ChatContextPreviewResult {
                    model: out.model,
                    protocol: out.protocol,
                    base_url: out.base_url,
                    profile_id: out.profile_id,
                    profile_revision: out.profile_revision,
                    context,
                    destination_changed: out.destination_changed,
                    requires_consent: out.requires_consent,
                    prior_destinations: out
                        .prior_destinations
                        .iter()
                        .map(selection_info_for)
                        .collect(),
                })
            })
            .await
        }
        CHAT_TURN_START_METHOD => {
            run_typed::<ChatTurnStartParams, _, _>(request, |p| async move {
                check_store_identity(&p.expected_store_identity, server_store_identity)?;
                let session_id = parse_session_id(&p.session_id)?;
                let expected_profile_revision = p.expected_profile_revision.clone();
                let out = service
                    .start_conversation_turn(ConversationTurnInput {
                        session_id,
                        request_key: p.request_key,
                        prompt: p.prompt,
                        profile_id: p.profile_id,
                        expected_base_url: p.expected_base_url,
                        expected_profile_revision: p.expected_profile_revision,
                        expected_store_identity: p.expected_store_identity,
                        max_output_tokens: p.max_output_tokens,
                        max_context_bytes: p.max_context_bytes,
                        max_context_turns: p.max_context_turns,
                        max_estimated_tokens: p.max_estimated_tokens,
                        expected_context_hash: p.expected_context_hash,
                        expected_history_watermark: p.expected_history_watermark,
                        history_consent: p.history_consent.map(consent_input),
                    })
                    .await?;
                to_json_value(ChatTurnStartResult {
                    run: run_info(&out.run),
                    created: out.created,
                    context: chat_context_info(&out.context.meta),
                    expected_profile_revision,
                })
            })
            .await
        }
        CHAT_TURN_LOOKUP_METHOD => {
            run_typed::<ChatTurnLookupParams, _, _>(request, |p| async move {
                check_store_identity(&p.expected_store_identity, server_store_identity)?;
                let session_id = parse_session_id(&p.session_id)?;
                let turn = service
                    .lookup_conversation_turn(
                        session_id,
                        &p.request_key,
                        &p.expected_store_identity,
                    )
                    .await?
                    .map(|found| ChatTurnReplayInfo {
                        run: run_info(&found.run),
                        context: chat_context_info(&found.context.meta),
                        profile_id: found.profile_id,
                        expected_base_url: found.expected_base_url,
                        expected_profile_revision: found.expected_profile_revision,
                        max_output_tokens: found.max_output_tokens,
                        max_context_bytes: found.budget.max_bytes,
                        max_context_turns: found.budget.max_turns,
                        max_estimated_tokens: found.budget.max_estimated_tokens,
                    });
                to_json_value(ChatTurnLookupResult { turn })
            })
            .await
        }
        CHAT_HISTORY_METHOD => {
            run_typed::<ChatHistoryParams, _, _>(request, |p| async move {
                check_store_identity(&p.expected_store_identity, server_store_identity)?;
                let session_id = parse_session_id(&p.session_id)?;
                let page = service
                    .get_chat_history(session_id, p.offset, p.limit)
                    .await?;
                let turns = page
                    .items
                    .iter()
                    .map(|item| {
                        let message_status = item.message_status.map_or_else(
                            || legacy_message_status(&item.run),
                            |s| s.as_str().to_owned(),
                        );
                        ChatTurnSummaryInfo {
                            run_id: item.run.id.as_str().to_owned(),
                            state: state_wire(item.run.state),
                            message_status,
                            finish_reason: item.run.finish_reason.clone(),
                            stop_reason: item.run.stop_reason.clone(),
                            usage: token_usage_info(&item.run),
                            selection: item.run.selection_info(),
                            output_bytes: if item.run.selection.is_some() {
                                Some(item.run.output_bytes)
                            } else {
                                None
                            },
                            last_event_seq: item.run.last_event_seq,
                            prompt_preview: prompt_preview(&item.run.prompt),
                            context: item.context.as_ref().map(|c| chat_context_info(&c.meta)),
                        }
                    })
                    .collect();
                to_json_value(ChatHistoryResult {
                    session_id: page.session.id.as_str().to_owned(),
                    turns,
                    next_offset: page.next_offset,
                    has_more: page.has_more,
                })
            })
            .await
        }
        RUN_OUTPUT_METHOD => {
            run_typed::<RunOutputParams, _, _>(request, |p| async move {
                let run_id = parse_run_id(&p.run_id)?;
                let page = service
                    .get_stream_output_page(run_id, p.after_byte, p.max_bytes)
                    .await?;
                let selection = page.run.selection_info();
                let usage = token_usage_info(&page.run);
                to_json_value(RunOutputResult {
                    run_id: page.run.id.as_str().to_owned(),
                    message_id: page.message_id,
                    state: state_wire(page.run.state),
                    message_status: page.message_status.as_str().to_owned(),
                    finish_reason: page.run.finish_reason,
                    stop_reason: page.run.stop_reason,
                    usage,
                    selection,
                    text: page.text,
                    byte_offset: page.byte_offset,
                    next_byte: page.next_byte,
                    total_bytes: page.total_bytes,
                    has_more: page.has_more,
                    last_event_seq: page.run.last_event_seq,
                })
            })
            .await
        }
        RUN_START_METHOD => {
            run_typed::<RunStartParams, _, _>(request, |p| async move {
                let session_id = parse_session_id(&p.session_id)?;
                let (run, created) = service
                    .start_run(StartRunInput {
                        session_id,
                        request_key: p.request_key,
                        prompt: p.prompt,
                        steps: p.steps,
                        step_delay_ms: p.step_delay_ms,
                    })
                    .await?;
                to_json_value(RunStartResult {
                    run: run_info(&run),
                    created,
                })
            })
            .await
        }
        RUN_GET_METHOD => {
            run_typed::<RunGetParams, _, _>(request, |p| async move {
                let run_id = parse_run_id(&p.run_id)?;
                let messages_offset = p.messages_offset.unwrap_or(0);
                let candidate_limit = 32u32;
                let (run, messages) = service
                    .get_run_page(run_id, messages_offset, candidate_limit)
                    .await?;
                let (messages_dto, messages_next, has_more_messages) = page_dtos(
                    messages,
                    messages_offset,
                    candidate_limit,
                    400 * 1024,
                    message_info,
                )?;
                to_json_value(RunGetResult {
                    run: run_info(&run),
                    messages: messages_dto,
                    has_more_messages,
                    messages_next_offset: messages_next,
                })
            })
            .await
        }
        RUN_CANCEL_METHOD => {
            run_typed::<RunCancelParams, _, _>(request, |p| async move {
                let run_id = parse_run_id(&p.run_id)?;
                let run = service.cancel_run(run_id).await?;
                to_json_value(RunCancelResult {
                    run: run_info(&run),
                })
            })
            .await
        }
        RUN_SUBSCRIBE_METHOD => {
            run_typed::<RunSubscribeParams, _, _>(request, |p| async move {
                let run_id = parse_run_id(&p.run_id)?;
                let page = service
                    .subscribe_events(run_id, p.after_seq, p.limit, p.max_wait_ms)
                    .await?;
                to_json_value(RunSubscribeResult {
                    run_id: page.run_id.as_str().to_owned(),
                    events: page.events.iter().map(event_info).collect(),
                    next_cursor: page.next_cursor,
                    tail_seq: page.tail_seq,
                    has_more: page.has_more,
                })
            })
            .await
        }
        PROFILE_IMPORT_METHOD => {
            run_typed::<ProfileImportParams, _, _>(request, |p| async move {
                check_store_identity(&p.expected_store_identity, server_store_identity)?;
                let duplicate = match p.on_duplicate.as_deref() {
                    None | Some("reject") => ProfileDuplicateMode::Reject,
                    Some("replace") => ProfileDuplicateMode::Replace,
                    Some(_) => {
                        return Err(ServiceError::InvalidInput(
                            "on_duplicate must be 'reject' or 'replace'",
                        ));
                    }
                };
                let result = profiles.import_json(&p.json, duplicate).await?;
                to_json_value(ProfileImportResult {
                    profile: profile_info(&result.profile),
                    created: result.created,
                    replaced: result.replaced,
                })
            })
            .await
        }
        PROFILE_LIST_METHOD => {
            run_typed::<ProfileListParams, _, _>(request, |p| async move {
                check_store_identity(&p.expected_store_identity, server_store_identity)?;
                if let Some(id) = p.id.as_deref() {
                    let found = profiles.find_profile_view(id).await?;
                    return to_json_value(ProfileListResult {
                        profiles: found.iter().map(profile_info).collect(),
                    });
                }
                let list = profiles.list_profiles(p.limit).await?;
                to_json_value(ProfileListResult {
                    profiles: list.iter().map(profile_info).collect(),
                })
            })
            .await
        }
        PROFILE_UPDATE_METHOD => {
            run_typed::<ProfileUpdateParams, _, _>(request, |p| async move {
                check_store_identity(&p.expected_store_identity, server_store_identity)?;
                let protocol = match p.protocol.as_deref() {
                    Some(label) => Some(
                        ProtocolFamily::from_label(label)
                            .ok_or(ServiceError::InvalidInput("unknown protocol family label"))?,
                    ),
                    None => None,
                };
                if protocol.is_none()
                    && p.base_url.is_none()
                    && p.model.is_none()
                    && p.timeout_ms.is_none()
                    && p.capabilities.is_none()
                {
                    return Err(ServiceError::InvalidInput(
                        "profile.update requires at least one field to change",
                    ));
                }
                let patch = ProfileUpdatePatch {
                    protocol,
                    base_url: p.base_url,
                    model: p.model,
                    timeout_ms: p.timeout_ms,
                    capability_overrides: p.capabilities.map(capability_overrides),
                };
                let view = profiles.update_profile(&p.id, patch).await?;
                to_json_value(ProfileUpdateResult {
                    profile: profile_info(&view),
                })
            })
            .await
        }
        PROFILE_DELETE_METHOD => {
            run_typed::<ProfileDeleteParams, _, _>(request, |p| async move {
                check_store_identity(&p.expected_store_identity, server_store_identity)?;
                let result = profiles.delete_profile(&p.id).await?;
                to_json_value(ProfileDeleteResult {
                    id: result.id,
                    deleted: result.deleted,
                    credential_cleanup_pending: result.credential_cleanup_pending,
                    pending_cleanup_count: result.pending_cleanup_count,
                })
            })
            .await
        }
        CREDENTIAL_SET_METHOD => {
            run_typed::<CredentialSetParams, _, _>(request, |p| async move {
                check_store_identity(&p.expected_store_identity, server_store_identity)?;
                let view = profiles
                    .set_credential_checked(
                        &p.profile_id,
                        &p.secret,
                        &p.expected_base_url,
                        &p.expected_revision,
                    )
                    .await?;
                to_json_value(CredentialSetResult {
                    profile: profile_info(&view),
                })
            })
            .await
        }
        CREDENTIAL_CLEAR_METHOD => {
            run_typed::<CredentialClearParams, _, _>(request, |p| async move {
                check_store_identity(&p.expected_store_identity, server_store_identity)?;
                let view = profiles.clear_credential(&p.profile_id).await?;
                to_json_value(CredentialClearResult {
                    profile: profile_info(&view),
                })
            })
            .await
        }
        _ => {
            return RpcResponse::failure(
                id,
                RpcErrorObject::new(
                    METHOD_NOT_FOUND,
                    format!("unknown method: {}", request.method),
                    None,
                ),
            );
        }
    };

    match result {
        Ok(value) => RpcResponse::success(id, value),
        Err(error) => RpcResponse::failure(id, service_error(error)),
    }
}

async fn run_typed<P, F, Fut>(request: &RpcRequest, build: F) -> Result<Value, ServiceError>
where
    P: DeserializeOwned,
    F: FnOnce(P) -> Fut,
    Fut: std::future::Future<Output = Result<Value, ServiceError>>,
{
    let params: P = serde_json::from_value(params_value(request))
        .map_err(|_| ServiceError::InvalidInput("params do not match method schema"))?;
    build(params).await
}

fn check_store_identity(expected: &str, server: &str) -> Result<(), ServiceError> {
    if expected == server {
        Ok(())
    } else {
        Err(ServiceError::StoreIdentityMismatch)
    }
}

fn capability_overrides(patch: ModelCapabilitiesPatch) -> ModelCapabilityOverrides {
    ModelCapabilityOverrides {
        streaming: patch.streaming,
        tool_use: patch.tool_use,
        parallel_tool_calls: patch.parallel_tool_calls,
        model_discovery: patch.model_discovery,
        usage: patch.usage,
    }
}

fn service_error(error: ServiceError) -> RpcErrorObject {
    match error {
        ServiceError::InvalidInput(message) => RpcErrorObject::new(INVALID_PARAMS, message, None),
        ServiceError::NotFound(entity) => {
            RpcErrorObject::new(NOT_FOUND, format!("{entity} was not found"), None)
        }
        ServiceError::IdempotencyConflict => RpcErrorObject::new(
            CONFLICT,
            "request_key already used with different parameters",
            None,
        ),
        ServiceError::InvalidCursor { cursor, tail } => RpcErrorObject::new(
            INVALID_CURSOR,
            "event cursor is ahead of current run tail",
            Some(json!({ "cursor": cursor, "tail": tail })),
        ),
        ServiceError::Conflict(message) => RpcErrorObject::new(CONFLICT, message, None),
        ServiceError::ShuttingDown => RpcErrorObject::new(
            CONFLICT,
            "daemon is shutting down and not accepting new runs",
            None,
        ),
        ServiceError::VaultUnavailable => {
            RpcErrorObject::new(INTERNAL_ERROR, "credential vault operation failed", None)
        }
        ServiceError::StoreIdentityMismatch => RpcErrorObject::new(
            STORE_IDENTITY_MISMATCH,
            "daemon store identity does not match the requested store identity",
            None,
        ),
        ServiceError::StoreLocked | ServiceError::Unavailable => {
            RpcErrorObject::new(INTERNAL_ERROR, "internal storage error", None)
        }
        ServiceError::HistoryConsentRequired { details } => {
            let auqaflow_application::HistoryConsentDetails {
                context_hash,
                history_watermark,
                session_id,
                target_profile_id,
                target_profile_revision,
                target_protocol,
                target_base_url,
                target_model,
                store_identity,
                prior_destinations,
            } = *details;
            let prior: Vec<RunSelectionInfo> =
                prior_destinations.iter().map(selection_info_for).collect();
            RpcErrorObject::new(
                HISTORY_CONSENT_REQUIRED,
                "explicit history consent required for the selected destination",
                Some(json!({
                    "reason": "destination_consent_required",
                    "context_hash": context_hash,
                    "history_watermark": history_watermark,
                    "session_id": session_id,
                    "target_profile_id": target_profile_id,
                    "target_profile_revision": target_profile_revision,
                    "target_protocol": target_protocol,
                    "target_base_url": target_base_url,
                    "target_model": target_model,
                    "store_identity": store_identity,
                    "prior_destinations": prior,
                })),
            )
        }
    }
}

fn page_dtos<T, D>(
    items: Vec<T>,
    offset: u32,
    fetch_limit: u32,
    budget_bytes: usize,
    map: impl Fn(&T) -> D,
) -> Result<(Vec<D>, Option<u32>, bool), ServiceError>
where
    D: serde::Serialize,
{
    let mut out: Vec<D> = Vec::new();
    let mut used_bytes = 64usize;
    for item in &items {
        if out.len() >= fetch_limit as usize {
            break;
        }
        let dto = map(item);
        let serialized = serde_json::to_vec(&dto).map_err(|_| ServiceError::Unavailable)?;
        let item_size = serialized.len() + 2;
        if !out.is_empty() && used_bytes.saturating_add(item_size) > budget_bytes {
            break;
        }
        used_bytes = used_bytes.saturating_add(item_size);
        out.push(dto);
    }

    let has_more = out.len() < items.len() || items.len() as u32 >= fetch_limit;
    let next_offset = if has_more {
        Some(offset.saturating_add(out.len() as u32))
    } else {
        None
    };
    Ok((out, next_offset, has_more))
}

fn to_json_value<T: serde::Serialize>(value: T) -> Result<Value, ServiceError> {
    serde_json::to_value(value).map_err(|_| ServiceError::Unavailable)
}

fn consent_input(c: HistoryConsentParams) -> HistoryConsentInput {
    HistoryConsentInput {
        confirm_share: c.confirm_share,
        context_hash: c.context_hash,
        history_watermark: c.history_watermark,
        session_id: c.session_id,
        target_profile_id: c.target_profile_id,
        target_profile_revision: c.target_profile_revision,
        target_protocol: c.target_protocol,
        target_base_url: c.target_base_url,
        target_model: c.target_model,
        store_identity: c.store_identity,
    }
}

fn selection_info_for(s: &auqaflow_core::RunSelection) -> RunSelectionInfo {
    RunSelectionInfo {
        profile_id: s.profile_id.clone(),
        protocol: s.protocol.clone(),
        model: s.model.clone(),
        base_url: s.base_url.clone(),
    }
}

fn chat_context_info(meta: &auqaflow_core::TurnContextMeta) -> ChatContextInfo {
    ChatContextInfo {
        policy_version: meta.policy_version.clone(),
        history_watermark: meta.history_watermark.clone(),
        context_hash: meta.context_hash.clone(),
        max_bytes: meta.max_bytes,
        max_turns: meta.max_turns,
        max_estimated_tokens: meta.max_estimated_tokens,
        history_bytes: meta.history_bytes,
        estimated_tokens: meta.estimated_tokens,
        total_input_bytes: meta.total_input_bytes,
        session_total_runs: meta.session_total_runs,
        scanned_runs: meta.scanned_runs,
        included_run_ids: meta.included_run_ids.clone(),
        included_message_ids: meta.included_message_ids.clone(),
        omitted_by_reason: meta
            .omitted_by_reason
            .iter()
            .map(|c| OmittedReasonCountInfo {
                reason: c.reason.clone(),
                count: c.count,
            })
            .collect(),
        omitted_sample: meta
            .omitted_sample
            .iter()
            .map(|o| OmittedTurnInfo {
                run_id: o.run_id.clone(),
                reason: o.reason.clone(),
            })
            .collect(),
        omitted_total: meta.omitted_total,
    }
}

fn prompt_preview(prompt: &str) -> String {
    let mut end = prompt.len().min(256);
    while end > 0 && !prompt.is_char_boundary(end) {
        end -= 1;
    }
    prompt[..end].to_owned()
}

fn legacy_message_status(run: &Run) -> String {
    if !run.state.is_terminal() {
        "in_progress".to_owned()
    } else if run.state == auqaflow_core::RunState::Succeeded {
        "complete".to_owned()
    } else {
        "partial".to_owned()
    }
}

fn parse_workspace_id(raw: &str) -> Result<WorkspaceId, ServiceError> {
    WorkspaceId::new(raw).map_err(|_| ServiceError::InvalidInput("invalid workspace_id format"))
}

fn parse_session_id(raw: &str) -> Result<SessionId, ServiceError> {
    SessionId::new(raw).map_err(|_| ServiceError::InvalidInput("invalid session_id format"))
}

fn parse_run_id(raw: &str) -> Result<RunId, ServiceError> {
    RunId::new(raw).map_err(|_| ServiceError::InvalidInput("invalid run_id format"))
}

fn state_wire(state: auqaflow_core::RunState) -> RunStateWire {
    RunStateWire::from_label(state.as_str()).unwrap_or(RunStateWire::Failed)
}

fn workspace_info(workspace: &Workspace) -> WorkspaceInfo {
    WorkspaceInfo {
        workspace_id: workspace.id.as_str().to_owned(),
        display_name: workspace.display_name.clone(),
        created_at_ms: workspace.created_at_ms,
    }
}

fn session_info(session: &Session) -> SessionInfo {
    SessionInfo {
        session_id: session.id.as_str().to_owned(),
        workspace_id: session.workspace_id.as_str().to_owned(),
        title: session.title.clone(),
        created_at_ms: session.created_at_ms,
        updated_at_ms: session.updated_at_ms,
    }
}

trait RunWireExt {
    fn selection_info(&self) -> Option<RunSelectionInfo>;
}

impl RunWireExt for Run {
    fn selection_info(&self) -> Option<RunSelectionInfo> {
        self.selection.as_ref().map(|s| RunSelectionInfo {
            profile_id: s.profile_id.clone(),
            protocol: s.protocol.clone(),
            model: s.model.clone(),
            base_url: s.base_url.clone(),
        })
    }
}

fn token_usage_info(run: &Run) -> Option<TokenUsageInfo> {
    Some(TokenUsageInfo {
        input_tokens: run.input_tokens?,
        output_tokens: run.output_tokens?,
    })
}

fn run_info(run: &Run) -> RunInfo {
    RunInfo {
        run_id: run.id.as_str().to_owned(),
        session_id: run.session_id.as_str().to_owned(),
        request_key: run.request_key.clone(),
        prompt: run.prompt.clone(),
        state: state_wire(run.state),
        stop_reason: run.stop_reason.clone(),
        result_text: run.result_text.clone(),
        created_at_ms: run.created_at_ms,
        started_at_ms: run.started_at_ms,
        finished_at_ms: run.finished_at_ms,
        last_event_seq: run.last_event_seq,
        selection: run.selection_info(),
        finish_reason: run.finish_reason.clone(),
        usage: token_usage_info(run),
        output_bytes: if run.selection.is_some() {
            Some(run.output_bytes)
        } else {
            None
        },
        message_status: if run.selection.is_some() {
            let status = if !run.state.is_terminal() {
                "in_progress"
            } else if run.state == auqaflow_core::RunState::Succeeded
                && run.finish_reason.as_deref() == Some("stop")
            {
                "complete"
            } else {
                "partial"
            };
            Some(status.to_owned())
        } else {
            None
        },
    }
}

fn profile_info(view: &ProfileView) -> ProfileInfo {
    ProfileInfo {
        id: view.id.clone(),
        protocol: view.protocol.as_str().to_owned(),
        base_url: view.base_url.clone(),
        model: view.model.clone(),
        timeout_ms: view.timeout_ms,
        capabilities: ModelCapabilitiesInfo {
            streaming: view.capabilities.streaming,
            tool_use: view.capabilities.tool_use,
            parallel_tool_calls: view.capabilities.parallel_tool_calls,
            model_discovery: view.capabilities.model_discovery,
            usage: view.capabilities.usage,
        },
        credential_configured: view.credential_configured,
        credential_cleanup_pending: view.credential_cleanup_pending,
        revision: view.revision.clone(),
        adapter_status: if view.adapter_implemented {
            "implemented".to_owned()
        } else {
            "not_implemented".to_owned()
        },
        created_at_ms: view.created_at_ms,
        updated_at_ms: view.updated_at_ms,
    }
}

fn message_info(message: &StoredMessage) -> MessageInfo {
    MessageInfo {
        message_id: message.id,
        session_id: message.session_id.as_str().to_owned(),
        run_id: message.run_id.as_ref().map(|id| id.as_str().to_owned()),
        role: message.role.as_str().to_owned(),
        content: message.content.clone(),
        created_at_ms: message.created_at_ms,
    }
}

fn event_info(event: &auqaflow_core::DurableEvent) -> auqaflow_protocol::EventInfo {
    auqaflow_protocol::EventInfo {
        run_id: event.run_id.as_str().to_owned(),
        seq: event.seq,
        event_type: event.kind.as_str().to_owned(),
        state: state_wire(event.state),
        created_at_ms: event.created_at_ms,
        message_role: event.message_role.map(|role| role.as_str().to_owned()),
        message_content: event.message_content.clone(),
        detail: event.detail.clone(),
        byte_offset: event.byte_offset,
    }
}
