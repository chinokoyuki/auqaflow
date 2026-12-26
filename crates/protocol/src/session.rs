use serde_json::json;

use crate::envelope::{
    ALREADY_INITIALIZED, INTERNAL_ERROR, INVALID_PARAMS, METHOD_NOT_FOUND, NOT_INITIALIZED,
    VERSION_MISMATCH,
};
use crate::types::{
    CAP_EVENTS, CAP_HEALTH, CAP_RUN, CAP_SESSION, CAP_WORKSPACE, HEALTH_METHOD, HealthParams,
    HealthResult, HealthStatus, INITIALIZE_METHOD, InitializeParams, InitializeResult,
    PROTOCOL_MINOR, PROTOCOL_VERSION_1_0, ProtocolLimits, ProtocolVersion, SERVER_CAPABILITIES,
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServerIdentity {
    pub daemon_version: String,
    pub instance_id: String,
    pub process_id: u32,
    pub limits: ProtocolLimits,
    pub store_identity: Option<String>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct HealthSnapshot {
    pub uptime_ms: u64,
    pub active_connections: u32,
}

pub struct ProtocolSession {
    negotiated: Option<ProtocolVersion>,
    negotiated_caps: Vec<String>,
}

impl ProtocolSession {
    pub fn new() -> Self {
        Self {
            negotiated: None,
            negotiated_caps: Vec::new(),
        }
    }

    pub fn is_initialized(&self) -> bool {
        self.negotiated.is_some()
    }

    pub fn negotiated_version(&self) -> Option<ProtocolVersion> {
        self.negotiated
    }

    pub fn supports_v11_methods(&self) -> bool {
        self.negotiated.is_some_and(|version| {
            version.major == PROTOCOL_VERSION_1_0.major && version.minor >= 1
        })
    }

    pub fn supports_v12_methods(&self) -> bool {
        self.negotiated.is_some_and(|version| {
            version.major == PROTOCOL_VERSION_1_0.major && version.minor >= 2
        })
    }

    pub fn supports_v13_methods(&self) -> bool {
        self.negotiated.is_some_and(|version| {
            version.major == PROTOCOL_VERSION_1_0.major && version.minor >= 3
        })
    }

    pub fn supports_v14_methods(&self) -> bool {
        self.negotiated.is_some_and(|version| {
            version.major == PROTOCOL_VERSION_1_0.major && version.minor >= 4
        })
    }

    pub fn supports_capability(&self, cap: &str) -> bool {
        self.negotiated_caps.iter().any(|item| item == cap)
    }

    pub fn handle_request(
        &mut self,
        request: &crate::RpcRequest,
        identity: &ServerIdentity,
        health: HealthSnapshot,
    ) -> crate::RpcResponse {
        use crate::envelope::RpcErrorObject;

        let id = Some(request.id.clone());
        if request.method == INITIALIZE_METHOD {
            if self.negotiated.is_some() {
                return crate::RpcResponse::failure(
                    id,
                    RpcErrorObject::new(
                        ALREADY_INITIALIZED,
                        "connection is already initialized",
                        None,
                    ),
                );
            }
            let params = match serde_json::from_value::<InitializeParams>(
                crate::envelope::params_value(request),
            ) {
                Ok(params) if !params.client_name.trim().is_empty() => params,
                _ => {
                    return crate::RpcResponse::failure(
                        id,
                        RpcErrorObject::new(
                            INVALID_PARAMS,
                            "initialize requires protocol_version and a non-empty client_name",
                            None,
                        ),
                    );
                }
            };

            if params.protocol_version.major != PROTOCOL_VERSION_1_0.major {
                let data = json!({
                    "supported": PROTOCOL_VERSION_1_0,
                    "received": params.protocol_version,
                });
                return crate::RpcResponse::failure(
                    id,
                    RpcErrorObject::new(
                        VERSION_MISMATCH,
                        format!(
                            "unsupported protocol major version {}; supported major is {}",
                            params.protocol_version.major, PROTOCOL_VERSION_1_0.major
                        ),
                        Some(data),
                    ),
                );
            }

            let negotiated = ProtocolVersion::new(
                PROTOCOL_VERSION_1_0.major,
                params.protocol_version.minor.min(PROTOCOL_MINOR),
            );
            const CAPS_V1_0: &[&str] = &[CAP_HEALTH];
            const CAPS_V1_1: &[&str] =
                &[CAP_HEALTH, CAP_WORKSPACE, CAP_SESSION, CAP_RUN, CAP_EVENTS];
            const CAPS_V1_2: &[&str] = &[
                CAP_HEALTH,
                CAP_WORKSPACE,
                CAP_SESSION,
                CAP_RUN,
                CAP_EVENTS,
                crate::types::CAP_PROFILE,
                crate::types::CAP_CREDENTIAL,
            ];
            const CAPS_V1_3: &[&str] = &[
                CAP_HEALTH,
                CAP_WORKSPACE,
                CAP_SESSION,
                CAP_RUN,
                CAP_EVENTS,
                crate::types::CAP_PROFILE,
                crate::types::CAP_CREDENTIAL,
                crate::types::CAP_RUN_STREAM,
            ];
            let supported_caps: &[&str] = if negotiated.minor >= 4 {
                SERVER_CAPABILITIES
            } else if negotiated.minor == 3 {
                CAPS_V1_3
            } else if negotiated.minor == 2 {
                CAPS_V1_2
            } else if negotiated.minor == 1 {
                CAPS_V1_1
            } else {
                CAPS_V1_0
            };
            let capabilities: Vec<String> = match &params.capabilities {
                Some(requested) => supported_caps
                    .iter()
                    .filter(|cap| requested.iter().any(|item| item == **cap))
                    .map(|cap| (*cap).to_owned())
                    .collect(),
                None => supported_caps.iter().map(|cap| (*cap).to_owned()).collect(),
            };

            self.negotiated = Some(negotiated);
            self.negotiated_caps = capabilities.clone();
            let result = InitializeResult {
                protocol_version: negotiated,
                daemon_version: identity.daemon_version.clone(),
                instance_id: identity.instance_id.clone(),
                process_id: identity.process_id,
                capabilities,
                limits: identity.limits.clone(),
                store_identity: identity.store_identity.clone(),
            };
            return match serde_json::to_value(result) {
                Ok(value) => crate::RpcResponse::success(id, value),
                Err(error) => crate::RpcResponse::failure(
                    Some(request.id.clone()),
                    RpcErrorObject::new(
                        INTERNAL_ERROR,
                        format!("failed to encode initialize result: {error}"),
                        None,
                    ),
                ),
            };
        }

        if self.negotiated.is_none() {
            return crate::RpcResponse::failure(
                id,
                RpcErrorObject::new(
                    NOT_INITIALIZED,
                    "initialize must succeed before calling other methods",
                    None,
                ),
            );
        }

        if request.method == HEALTH_METHOD {
            if let Err(error) =
                serde_json::from_value::<HealthParams>(crate::envelope::params_value(request))
            {
                return crate::RpcResponse::failure(
                    id,
                    RpcErrorObject::new(
                        INVALID_PARAMS,
                        format!("invalid health params: {error}"),
                        None,
                    ),
                );
            }
            let Some(version) = self.negotiated else {
                return crate::RpcResponse::failure(
                    Some(request.id.clone()),
                    RpcErrorObject::new(NOT_INITIALIZED, "connection is not initialized", None),
                );
            };
            let result = HealthResult {
                status: HealthStatus::Ok,
                instance_id: identity.instance_id.clone(),
                process_id: identity.process_id,
                protocol_version: version,
                active_connections: health.active_connections,
                uptime_ms: health.uptime_ms,
            };
            return match serde_json::to_value(result) {
                Ok(value) => crate::RpcResponse::success(id, value),
                Err(error) => crate::RpcResponse::failure(
                    Some(request.id.clone()),
                    RpcErrorObject::new(
                        INTERNAL_ERROR,
                        format!("failed to encode health result: {error}"),
                        None,
                    ),
                ),
            };
        }

        crate::RpcResponse::failure(
            id,
            RpcErrorObject::new(
                METHOD_NOT_FOUND,
                format!("unknown method: {}", request.method),
                None,
            ),
        )
    }
}

impl Default for ProtocolSession {
    fn default() -> Self {
        Self::new()
    }
}
