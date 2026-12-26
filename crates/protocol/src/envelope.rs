use std::borrow::Cow;
use std::fmt;

use schemars::generate::SchemaGenerator;
use schemars::{JsonSchema, Schema};
use serde::ser::SerializeStruct;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::{Map, Value};

pub const JSONRPC_VERSION: &str = "2.0";

pub const PARSE_ERROR: i64 = -32700;
pub const INVALID_REQUEST: i64 = -32600;
pub const METHOD_NOT_FOUND: i64 = -32601;
pub const INVALID_PARAMS: i64 = -32602;
pub const INTERNAL_ERROR: i64 = -32603;
pub const NOT_INITIALIZED: i64 = -32001;
pub const VERSION_MISMATCH: i64 = -32002;
pub const ALREADY_INITIALIZED: i64 = -32003;
pub const NOT_FOUND: i64 = -32004;
pub const CONFLICT: i64 = -32005;
pub const INVALID_CURSOR: i64 = -32006;
pub const STORE_IDENTITY_MISMATCH: i64 = -32007;
pub const HISTORY_CONSENT_REQUIRED: i64 = -32008;

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[serde(untagged)]
pub enum RequestId {
    Number(u64),
    String(String),
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct RpcRequest {
    pub jsonrpc: String,
    pub id: RequestId,
    pub method: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub params: Option<Value>,
}

impl RpcRequest {
    pub fn new(id: RequestId, method: impl Into<String>, params: Option<Value>) -> Self {
        Self {
            jsonrpc: JSONRPC_VERSION.to_owned(),
            id,
            method: method.into(),
            params,
        }
    }

    pub fn to_bytes(&self) -> Result<Vec<u8>, serde_json::Error> {
        serde_json::to_vec(self)
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct RpcErrorObject {
    pub code: i64,
    pub message: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub data: Option<Value>,
}

impl RpcErrorObject {
    pub fn new(code: i64, message: impl Into<String>, data: Option<Value>) -> Self {
        Self {
            code,
            message: message.into(),
            data,
        }
    }
}

impl fmt::Display for RpcErrorObject {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "RPC error {}: {}", self.code, self.message)
    }
}

impl std::error::Error for RpcErrorObject {}

#[derive(Debug, Clone, PartialEq)]
pub struct RpcResponse {
    pub jsonrpc: String,
    pub id: Option<RequestId>,
    pub result: Option<Value>,
    pub error: Option<RpcErrorObject>,
}

impl RpcResponse {
    pub fn success(id: Option<RequestId>, result: Value) -> Self {
        Self {
            jsonrpc: JSONRPC_VERSION.to_owned(),
            id,
            result: Some(result),
            error: None,
        }
    }

    pub fn failure(id: Option<RequestId>, error: RpcErrorObject) -> Self {
        Self {
            jsonrpc: JSONRPC_VERSION.to_owned(),
            id,
            result: None,
            error: Some(error),
        }
    }

    pub fn to_bytes(&self) -> Result<Vec<u8>, serde_json::Error> {
        serde_json::to_vec(self)
    }
}

impl Serialize for RpcResponse {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut state = serializer.serialize_struct("RpcResponse", 3)?;
        state.serialize_field("jsonrpc", &self.jsonrpc)?;
        state.serialize_field("id", &self.id)?;
        if let Some(error) = &self.error {
            state.serialize_field("error", error)?;
        } else {
            let fallback = Value::Null;
            state.serialize_field("result", self.result.as_ref().unwrap_or(&fallback))?;
        }
        state.end()
    }
}

impl<'de> Deserialize<'de> for RpcResponse {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let value = Value::deserialize(deserializer)?;
        response_from_value(value).map_err(serde::de::Error::custom)
    }
}

fn response_from_value(value: Value) -> Result<RpcResponse, String> {
    let Value::Object(map) = value else {
        return Err("response must be an object".to_owned());
    };
    if map.get("jsonrpc").and_then(Value::as_str) != Some(JSONRPC_VERSION) {
        return Err("jsonrpc field must be the string \"2.0\"".to_owned());
    }
    if !map.contains_key("id") {
        return Err(
            "response id field is required (may be null for an uncorrelated error)".to_owned(),
        );
    }
    let id = match map.get("id") {
        Some(Value::Null) => None,
        Some(other) => Some(parse_request_id(other).ok_or_else(|| {
            "response id must be null, a non-negative integer or a string".to_owned()
        })?),
        None => None,
    };

    let has_result = map.contains_key("result");
    let has_error = map.contains_key("error");
    if has_result == has_error {
        return Err("response must contain exactly one of result or error".to_owned());
    }

    if has_error {
        let error_value = map.get("error").expect("checked contains_key");
        if error_value.is_null() {
            return Err("response error must be a valid error object, not null".to_owned());
        }
        let error: RpcErrorObject = serde_json::from_value(error_value.clone())
            .map_err(|error| format!("invalid response error object: {error}"))?;
        Ok(RpcResponse {
            jsonrpc: JSONRPC_VERSION.to_owned(),
            id,
            result: None,
            error: Some(error),
        })
    } else {
        let result = map.get("result").expect("checked contains_key").clone();
        Ok(RpcResponse {
            jsonrpc: JSONRPC_VERSION.to_owned(),
            id,
            result: Some(result),
            error: None,
        })
    }
}

impl JsonSchema for RpcResponse {
    fn schema_name() -> Cow<'static, str> {
        Cow::Borrowed("RpcResponse")
    }

    fn json_schema(generator: &mut SchemaGenerator) -> Schema {
        let id_schema = generator.subschema_for::<Option<RequestId>>().to_value();
        let error_schema = generator.subschema_for::<RpcErrorObject>().to_value();
        Schema::try_from(serde_json::json!({
            "type": "object",
            "required": ["jsonrpc", "id"],
            "oneOf": [
                {
                    "type": "object",
                    "required": ["jsonrpc", "id", "result"],
                    "properties": {
                        "jsonrpc": { "const": JSONRPC_VERSION },
                        "id": id_schema,
                        "result": {},
                        "error": { "not": {} }
                    }
                },
                {
                    "type": "object",
                    "required": ["jsonrpc", "id", "error"],
                    "properties": {
                        "jsonrpc": { "const": JSONRPC_VERSION },
                        "id": id_schema,
                        "result": { "not": {} },
                        "error": error_schema
                    }
                }
            ]
        }))
        .expect("RpcResponse schema is a valid JSON Schema object")
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct RequestError {
    pub id: Option<RequestId>,
    pub error: RpcErrorObject,
}

impl fmt::Display for RequestError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "request error {}: {}",
            self.error.code, self.error.message
        )
    }
}

impl std::error::Error for RequestError {}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ResponseError {
    InvalidUtf8,
    InvalidJson(String),
    InvalidEnvelope(String),
}

impl fmt::Display for ResponseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidUtf8 => f.write_str("response is not valid UTF-8"),
            Self::InvalidJson(message) => write!(f, "response is not valid JSON: {message}"),
            Self::InvalidEnvelope(reason) => write!(f, "invalid JSON-RPC response: {reason}"),
        }
    }
}

impl std::error::Error for ResponseError {}

fn parse_request_id(value: &Value) -> Option<RequestId> {
    match value {
        Value::Number(number) => number.as_u64().map(RequestId::Number),
        Value::String(text) => Some(RequestId::String(text.clone())),
        _ => None,
    }
}

fn base_object(bytes: &[u8]) -> Result<(Map<String, Value>, Option<RequestId>), RequestError> {
    let text = std::str::from_utf8(bytes).map_err(|_| RequestError {
        id: None,
        error: RpcErrorObject::new(PARSE_ERROR, "request payload is not valid UTF-8", None),
    })?;
    let value: Value = serde_json::from_str(text).map_err(|error| RequestError {
        id: None,
        error: RpcErrorObject::new(
            PARSE_ERROR,
            format!("request payload is not valid JSON: {error}"),
            None,
        ),
    })?;
    let Value::Object(map) = value else {
        return Err(RequestError {
            id: None,
            error: RpcErrorObject::new(INVALID_REQUEST, "JSON-RPC request must be an object", None),
        });
    };

    let id = map.get("id").and_then(parse_request_id);
    if map.get("jsonrpc").and_then(Value::as_str) != Some(JSONRPC_VERSION) {
        return Err(RequestError {
            id,
            error: RpcErrorObject::new(
                INVALID_REQUEST,
                "jsonrpc field must be the string \"2.0\"",
                None,
            ),
        });
    }
    if !map.contains_key("id") || id.is_none() {
        return Err(RequestError {
            id: None,
            error: RpcErrorObject::new(
                INVALID_REQUEST,
                "request id must be a non-negative integer or string",
                None,
            ),
        });
    }
    if let Some(params) = map.get("params")
        && !params.is_null()
        && !params.is_object()
        && !params.is_array()
    {
        return Err(RequestError {
            id,
            error: RpcErrorObject::new(
                INVALID_REQUEST,
                "params must be an object, array or omitted",
                None,
            ),
        });
    }

    Ok((map, id))
}

impl RpcRequest {
    pub fn parse(bytes: &[u8]) -> Result<Self, RequestError> {
        let (map, id) = base_object(bytes)?;
        let Some(method) = map.get("method").and_then(Value::as_str) else {
            return Err(RequestError {
                id,
                error: RpcErrorObject::new(INVALID_REQUEST, "method must be a string", None),
            });
        };
        if method.is_empty() {
            return Err(RequestError {
                id,
                error: RpcErrorObject::new(INVALID_REQUEST, "method must not be empty", None),
            });
        }

        serde_json::from_value::<Self>(Value::Object(map)).map_err(|error| RequestError {
            id,
            error: RpcErrorObject::new(INVALID_REQUEST, format!("invalid request: {error}"), None),
        })
    }
}

impl RpcResponse {
    pub fn parse(bytes: &[u8]) -> Result<Self, ResponseError> {
        let text = std::str::from_utf8(bytes).map_err(|_| ResponseError::InvalidUtf8)?;
        let value: Value = serde_json::from_str(text)
            .map_err(|error| ResponseError::InvalidJson(error.to_string()))?;
        response_from_value(value).map_err(ResponseError::InvalidEnvelope)
    }
}

pub fn params_value(request: &RpcRequest) -> Value {
    request
        .params
        .clone()
        .filter(|value| !value.is_null())
        .unwrap_or_else(|| Value::Object(Map::new()))
}
