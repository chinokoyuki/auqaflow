use auqaflow_application::{RunService, ServiceError, StartRunInput};
use auqaflow_core::{Run, RunId, Session, SessionId, StoredMessage, Workspace, WorkspaceId};
use auqaflow_protocol::{
    CONFLICT, INTERNAL_ERROR, INVALID_CURSOR, INVALID_PARAMS, METHOD_NOT_FOUND, MessageInfo,
    NOT_FOUND, NOT_INITIALIZED, ProtocolSession, RUN_CANCEL_METHOD, RUN_GET_METHOD,
    RUN_START_METHOD, RUN_SUBSCRIBE_METHOD, RpcErrorObject, RpcRequest, RpcResponse,
    RunCancelParams, RunCancelResult, RunGetParams, RunGetResult, RunInfo, RunStartParams,
    RunStartResult, RunStateWire, RunSubscribeParams, RunSubscribeResult, SESSION_CREATE_METHOD,
    SESSION_GET_METHOD, SESSION_LIST_METHOD, SessionCreateParams, SessionGetParams,
    SessionGetResult, SessionInfo, SessionListParams, SessionListResult, WORKSPACE_OPEN_METHOD,
    WorkspaceInfo, WorkspaceOpenParams, params_value,
};
use auqaflow_storage::SqliteStore;
use serde::de::DeserializeOwned;
use serde_json::{Value, json};

type Service = RunService<SqliteStore>;

pub async fn dispatch_service_request(
    session: &ProtocolSession,
    service: &Service,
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
        ServiceError::ShuttingDown => RpcErrorObject::new(
            CONFLICT,
            "daemon is shutting down and not accepting new runs",
            None,
        ),
        ServiceError::StoreLocked | ServiceError::Unavailable => {
            RpcErrorObject::new(INTERNAL_ERROR, "internal storage error", None)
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
    }
}
