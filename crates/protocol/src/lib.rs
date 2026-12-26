mod chat;
mod codegen;
mod envelope;
mod framing;
mod profiles;
mod runs;
mod session;
mod types;

pub use chat::{
    ChatContextInfo, ChatContextPreviewParams, ChatContextPreviewResult, ChatHistoryParams,
    ChatHistoryResult, ChatTurnLookupParams, ChatTurnLookupResult, ChatTurnReplayInfo,
    ChatTurnStartParams, ChatTurnStartResult, ChatTurnSummaryInfo, HistoryConsentParams,
    OmittedReasonCountInfo, OmittedTurnInfo,
};
pub use codegen::{GeneratedArtifacts, generate_artifacts};
pub use envelope::{
    ALREADY_INITIALIZED, CONFLICT, HISTORY_CONSENT_REQUIRED, INTERNAL_ERROR, INVALID_CURSOR,
    INVALID_PARAMS, INVALID_REQUEST, JSONRPC_VERSION, METHOD_NOT_FOUND, NOT_FOUND, NOT_INITIALIZED,
    PARSE_ERROR, RequestError, RequestId, ResponseError, RpcErrorObject, RpcRequest, RpcResponse,
    STORE_IDENTITY_MISMATCH, VERSION_MISMATCH, params_value,
};
pub use framing::{FrameDecoder, FrameError, encode_frame, write_frame};
pub use profiles::{
    CredentialClearParams, CredentialClearResult, CredentialSetParams, CredentialSetResult,
    ModelCapabilitiesInfo, ModelCapabilitiesPatch, ProfileDeleteParams, ProfileDeleteResult,
    ProfileImportParams, ProfileImportResult, ProfileInfo, ProfileListParams, ProfileListResult,
    ProfileUpdateParams, ProfileUpdateResult,
};
pub use runs::{
    EventInfo, MessageInfo, RunCancelParams, RunCancelResult, RunGetParams, RunGetResult, RunInfo,
    RunOutputParams, RunOutputResult, RunSelectionInfo, RunStartParams, RunStartResult,
    RunStateWire, RunStreamStartParams, RunStreamStartResult, RunSubscribeParams,
    RunSubscribeResult, SessionCreateParams, SessionGetParams, SessionGetResult, SessionInfo,
    SessionListParams, SessionListResult, TokenUsageInfo, WorkspaceInfo, WorkspaceOpenParams,
};
pub use session::{HealthSnapshot, ProtocolSession, ServerIdentity};
pub use types::{
    CAP_CHAT, CAP_CREDENTIAL, CAP_EVENTS, CAP_HEALTH, CAP_PROFILE, CAP_RUN, CAP_RUN_STREAM,
    CAP_SESSION, CAP_WORKSPACE, CHAT_CONTEXT_PREVIEW_METHOD, CHAT_HISTORY_METHOD,
    CHAT_TURN_LOOKUP_METHOD, CHAT_TURN_START_METHOD, CREDENTIAL_CLEAR_METHOD,
    CREDENTIAL_SET_METHOD, DEFAULT_MAX_FRAME_BYTES, HEALTH_METHOD, HealthParams, HealthResult,
    HealthStatus, INITIALIZE_METHOD, InitializeParams, InitializeResult, MAX_FRAME_BYTES,
    PROFILE_DELETE_METHOD, PROFILE_IMPORT_METHOD, PROFILE_LIST_METHOD, PROFILE_UPDATE_METHOD,
    PROTOCOL_MAJOR, PROTOCOL_MINOR, PROTOCOL_VERSION_1_0, PROTOCOL_VERSION_1_1,
    PROTOCOL_VERSION_1_2, PROTOCOL_VERSION_1_3, PROTOCOL_VERSION_1_4, ProtocolLimits,
    ProtocolVersion, RUN_CANCEL_METHOD, RUN_GET_METHOD, RUN_OUTPUT_METHOD, RUN_START_METHOD,
    RUN_STREAM_START_METHOD, RUN_SUBSCRIBE_METHOD, SERVER_CAPABILITIES, SESSION_CREATE_METHOD,
    SESSION_GET_METHOD, SESSION_LIST_METHOD, WORKSPACE_OPEN_METHOD,
};
