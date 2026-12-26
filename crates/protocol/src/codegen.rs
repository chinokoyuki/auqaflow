use std::collections::BTreeSet;

use schemars::generate::{SchemaGenerator, SchemaSettings};
use serde_json::{Map, Value, json};

use crate::chat::{
    ChatContextPreviewParams, ChatContextPreviewResult, ChatHistoryParams, ChatHistoryResult,
    ChatTurnLookupParams, ChatTurnLookupResult, ChatTurnStartParams, ChatTurnStartResult,
};
use crate::envelope::{RpcErrorObject, RpcRequest, RpcResponse};
use crate::profiles::{
    CredentialClearParams, CredentialClearResult, CredentialSetParams, CredentialSetResult,
    ProfileDeleteParams, ProfileDeleteResult, ProfileImportParams, ProfileImportResult,
    ProfileListParams, ProfileListResult, ProfileUpdateParams, ProfileUpdateResult,
};
use crate::runs::{
    RunCancelParams, RunCancelResult, RunGetParams, RunGetResult, RunOutputParams, RunOutputResult,
    RunStartParams, RunStartResult, RunStreamStartParams, RunStreamStartResult, RunSubscribeParams,
    RunSubscribeResult, SessionCreateParams, SessionGetParams, SessionGetResult, SessionListParams,
    SessionListResult, WorkspaceOpenParams,
};
use crate::types::{
    CHAT_CONTEXT_PREVIEW_METHOD, CHAT_HISTORY_METHOD, CHAT_TURN_LOOKUP_METHOD,
    CHAT_TURN_START_METHOD, CREDENTIAL_CLEAR_METHOD, CREDENTIAL_SET_METHOD, HealthParams,
    HealthResult, InitializeParams, InitializeResult, MAX_FRAME_BYTES, PROFILE_DELETE_METHOD,
    PROFILE_IMPORT_METHOD, PROFILE_LIST_METHOD, PROFILE_UPDATE_METHOD, PROTOCOL_MAJOR,
    PROTOCOL_MINOR, RUN_CANCEL_METHOD, RUN_GET_METHOD, RUN_OUTPUT_METHOD, RUN_START_METHOD,
    RUN_STREAM_START_METHOD, RUN_SUBSCRIBE_METHOD, SESSION_CREATE_METHOD, SESSION_GET_METHOD,
    SESSION_LIST_METHOD, WORKSPACE_OPEN_METHOD,
};

pub struct GeneratedArtifacts {
    pub schema_json: String,
    pub typescript: String,
}

pub fn generate_artifacts() -> GeneratedArtifacts {
    let mut generator = SchemaSettings::draft2020_12().into_generator();

    let initialize_params = schema_value(&mut generator, initialize_params_schema);
    let initialize_result = schema_value(&mut generator, initialize_result_schema);
    let health_params = schema_value(&mut generator, health_params_schema);
    let health_result = schema_value(&mut generator, health_result_schema);
    let request_schema = schema_value(&mut generator, rpc_request_schema);
    let response_schema = schema_value(&mut generator, rpc_response_schema);
    let error_schema = schema_value(&mut generator, rpc_error_schema);
    let workspace_open_p =
        schema_value(&mut generator, |g| g.subschema_for::<WorkspaceOpenParams>());
    let session_create_p =
        schema_value(&mut generator, |g| g.subschema_for::<SessionCreateParams>());
    let session_list_p = schema_value(&mut generator, |g| g.subschema_for::<SessionListParams>());
    let session_list_r = schema_value(&mut generator, |g| g.subschema_for::<SessionListResult>());
    let session_get_p = schema_value(&mut generator, |g| g.subschema_for::<SessionGetParams>());
    let session_get_r = schema_value(&mut generator, |g| g.subschema_for::<SessionGetResult>());
    let run_start_p = schema_value(&mut generator, |g| g.subschema_for::<RunStartParams>());
    let run_start_r = schema_value(&mut generator, |g| g.subschema_for::<RunStartResult>());
    let run_get_p = schema_value(&mut generator, |g| g.subschema_for::<RunGetParams>());
    let run_get_r = schema_value(&mut generator, |g| g.subschema_for::<RunGetResult>());
    let run_cancel_p = schema_value(&mut generator, |g| g.subschema_for::<RunCancelParams>());
    let run_cancel_r = schema_value(&mut generator, |g| g.subschema_for::<RunCancelResult>());
    let run_subscribe_p = schema_value(&mut generator, |g| g.subschema_for::<RunSubscribeParams>());
    let run_subscribe_r = schema_value(&mut generator, |g| g.subschema_for::<RunSubscribeResult>());
    let profile_import_p =
        schema_value(&mut generator, |g| g.subschema_for::<ProfileImportParams>());
    let profile_import_r =
        schema_value(&mut generator, |g| g.subschema_for::<ProfileImportResult>());
    let profile_list_p = schema_value(&mut generator, |g| g.subschema_for::<ProfileListParams>());
    let profile_list_r = schema_value(&mut generator, |g| g.subschema_for::<ProfileListResult>());
    let profile_update_p =
        schema_value(&mut generator, |g| g.subschema_for::<ProfileUpdateParams>());
    let profile_update_r =
        schema_value(&mut generator, |g| g.subschema_for::<ProfileUpdateResult>());
    let profile_delete_p =
        schema_value(&mut generator, |g| g.subschema_for::<ProfileDeleteParams>());
    let profile_delete_r =
        schema_value(&mut generator, |g| g.subschema_for::<ProfileDeleteResult>());
    let credential_set_p =
        schema_value(&mut generator, |g| g.subschema_for::<CredentialSetParams>());
    let credential_set_r =
        schema_value(&mut generator, |g| g.subschema_for::<CredentialSetResult>());
    let credential_clear_p = schema_value(&mut generator, |g| {
        g.subschema_for::<CredentialClearParams>()
    });
    let credential_clear_r = schema_value(&mut generator, |g| {
        g.subschema_for::<CredentialClearResult>()
    });
    let run_stream_start_p = schema_value(&mut generator, |g| {
        g.subschema_for::<RunStreamStartParams>()
    });
    let run_stream_start_r = schema_value(&mut generator, |g| {
        g.subschema_for::<RunStreamStartResult>()
    });
    let run_output_p = schema_value(&mut generator, |g| g.subschema_for::<RunOutputParams>());
    let run_output_r = schema_value(&mut generator, |g| g.subschema_for::<RunOutputResult>());
    let chat_preview_p = schema_value(&mut generator, |g| {
        g.subschema_for::<ChatContextPreviewParams>()
    });
    let chat_preview_r = schema_value(&mut generator, |g| {
        g.subschema_for::<ChatContextPreviewResult>()
    });
    let chat_turn_start_p =
        schema_value(&mut generator, |g| g.subschema_for::<ChatTurnStartParams>());
    let chat_turn_start_r =
        schema_value(&mut generator, |g| g.subschema_for::<ChatTurnStartResult>());
    let chat_history_p = schema_value(&mut generator, |g| g.subschema_for::<ChatHistoryParams>());
    let chat_history_r = schema_value(&mut generator, |g| g.subschema_for::<ChatHistoryResult>());
    let chat_lookup_p = schema_value(&mut generator, |g| {
        g.subschema_for::<ChatTurnLookupParams>()
    });
    let chat_lookup_r = schema_value(&mut generator, |g| {
        g.subschema_for::<ChatTurnLookupResult>()
    });
    let workspace_info = schema_value(&mut generator, |g| {
        g.subschema_for::<crate::runs::WorkspaceInfo>()
    });
    let session_info = schema_value(&mut generator, |g| {
        g.subschema_for::<crate::runs::SessionInfo>()
    });

    let definitions = serde_json::to_value(generator.take_definitions(false))
        .unwrap_or_else(|error| panic!("failed to serialize schema definitions: {error}"));

    let mut root = Map::new();
    root.insert(
        "$schema".to_owned(),
        Value::String("https://json-schema.org/draft/2020-12/schema".to_owned()),
    );
    root.insert(
        "title".to_owned(),
        Value::String("auqaflow-wire-protocol".to_owned()),
    );
    root.insert(
        "description".to_owned(),
        Value::String(
            "Wire contracts for auqaflow protocol 1.0 JSON-RPC methods and envelopes. Generated from Rust types."
                .to_owned(),
        ),
    );
    let mut methods = Map::new();
    methods.insert(
        "initialize".to_owned(),
        json!({ "params": initialize_params, "result": initialize_result }),
    );
    methods.insert(
        "health".to_owned(),
        json!({ "params": health_params, "result": health_result }),
    );
    methods.insert(
        WORKSPACE_OPEN_METHOD.to_owned(),
        json!({ "params": workspace_open_p, "result": workspace_info }),
    );
    methods.insert(
        SESSION_CREATE_METHOD.to_owned(),
        json!({ "params": session_create_p, "result": session_info }),
    );
    methods.insert(
        SESSION_LIST_METHOD.to_owned(),
        json!({ "params": session_list_p, "result": session_list_r }),
    );
    methods.insert(
        SESSION_GET_METHOD.to_owned(),
        json!({ "params": session_get_p, "result": session_get_r }),
    );
    methods.insert(
        RUN_START_METHOD.to_owned(),
        json!({ "params": run_start_p, "result": run_start_r }),
    );
    methods.insert(
        RUN_GET_METHOD.to_owned(),
        json!({ "params": run_get_p, "result": run_get_r }),
    );
    methods.insert(
        RUN_CANCEL_METHOD.to_owned(),
        json!({ "params": run_cancel_p, "result": run_cancel_r }),
    );
    methods.insert(
        RUN_SUBSCRIBE_METHOD.to_owned(),
        json!({ "params": run_subscribe_p, "result": run_subscribe_r }),
    );
    methods.insert(
        PROFILE_IMPORT_METHOD.to_owned(),
        json!({ "params": profile_import_p, "result": profile_import_r }),
    );
    methods.insert(
        PROFILE_LIST_METHOD.to_owned(),
        json!({ "params": profile_list_p, "result": profile_list_r }),
    );
    methods.insert(
        PROFILE_UPDATE_METHOD.to_owned(),
        json!({ "params": profile_update_p, "result": profile_update_r }),
    );
    methods.insert(
        PROFILE_DELETE_METHOD.to_owned(),
        json!({ "params": profile_delete_p, "result": profile_delete_r }),
    );
    methods.insert(
        CREDENTIAL_SET_METHOD.to_owned(),
        json!({ "params": credential_set_p, "result": credential_set_r }),
    );
    methods.insert(
        CREDENTIAL_CLEAR_METHOD.to_owned(),
        json!({ "params": credential_clear_p, "result": credential_clear_r }),
    );
    methods.insert(
        RUN_STREAM_START_METHOD.to_owned(),
        json!({ "params": run_stream_start_p, "result": run_stream_start_r }),
    );
    methods.insert(
        RUN_OUTPUT_METHOD.to_owned(),
        json!({ "params": run_output_p, "result": run_output_r }),
    );
    methods.insert(
        CHAT_CONTEXT_PREVIEW_METHOD.to_owned(),
        json!({ "params": chat_preview_p, "result": chat_preview_r }),
    );
    methods.insert(
        CHAT_TURN_START_METHOD.to_owned(),
        json!({ "params": chat_turn_start_p, "result": chat_turn_start_r }),
    );
    methods.insert(
        CHAT_HISTORY_METHOD.to_owned(),
        json!({ "params": chat_history_p, "result": chat_history_r }),
    );
    methods.insert(
        CHAT_TURN_LOOKUP_METHOD.to_owned(),
        json!({ "params": chat_lookup_p, "result": chat_lookup_r }),
    );
    root.insert("methods".to_owned(), Value::Object(methods));
    root.insert(
        "envelopes".to_owned(),
        json!({
            "request": request_schema,
            "response": response_schema,
            "error": error_schema,
        }),
    );
    root.insert("$defs".to_owned(), definitions.clone());

    let schema_value = Value::Object(root);
    let mut schema_json =
        serde_json::to_string_pretty(&schema_value).expect("schema JSON is serializable");
    schema_json.push('\n');

    let typescript = render_typescript(
        schema_value.get("methods").expect("methods present"),
        schema_value.get("envelopes").expect("envelopes present"),
        definitions.as_object(),
    );

    GeneratedArtifacts {
        schema_json,
        typescript,
    }
}

fn schema_value(
    generator: &mut SchemaGenerator,
    build: impl FnOnce(&mut SchemaGenerator) -> schemars::Schema,
) -> Value {
    build(generator).to_value()
}

fn initialize_params_schema(g: &mut SchemaGenerator) -> schemars::Schema {
    g.subschema_for::<InitializeParams>()
}
fn initialize_result_schema(g: &mut SchemaGenerator) -> schemars::Schema {
    g.subschema_for::<InitializeResult>()
}
fn health_params_schema(g: &mut SchemaGenerator) -> schemars::Schema {
    g.subschema_for::<HealthParams>()
}
fn health_result_schema(g: &mut SchemaGenerator) -> schemars::Schema {
    g.subschema_for::<HealthResult>()
}
fn rpc_request_schema(g: &mut SchemaGenerator) -> schemars::Schema {
    g.subschema_for::<RpcRequest>()
}
fn rpc_response_schema(g: &mut SchemaGenerator) -> schemars::Schema {
    g.subschema_for::<RpcResponse>()
}
fn rpc_error_schema(g: &mut SchemaGenerator) -> schemars::Schema {
    g.subschema_for::<RpcErrorObject>()
}

fn render_typescript(
    methods: &Value,
    envelopes: &Value,
    defs: Option<&Map<String, Value>>,
) -> String {
    let mut out = format!(
        "// Generated by auqaflow-protocol (`cargo run -p auqaflow-protocol --bin export-protocol-types`).\n\
         // Do not edit by hand.\n\n\
         export const AUQAFLOW_PROTOCOL_MAJOR = {PROTOCOL_MAJOR};\n\
         export const AUQAFLOW_PROTOCOL_MINOR = {PROTOCOL_MINOR};\n\
         export const AUQAFLOW_MAX_FRAME_BYTES = {MAX_FRAME_BYTES};\n\n"
    );

    if let Some(defs) = defs {
        let mut names: Vec<&String> = defs.keys().collect();
        names.sort();
        for name in names {
            let schema = &defs[name];
            if is_object_schema(schema) {
                out.push_str(&format!(
                    "export interface {name} {}\n\n",
                    ts_object_body(schema)
                ));
            } else {
                out.push_str(&format!("export type {name} = {};\n\n", ts_type(schema)));
            }
        }
    }

    out.push_str("export interface AuqaflowMethods {\n");
    if let Some(method_map) = methods.as_object() {
        let mut names: Vec<&String> = method_map.keys().collect();
        names.sort();
        for name in names {
            let entry = &method_map[name];
            let params = ts_type(entry.get("params").unwrap_or(&Value::Null));
            let result = ts_type(entry.get("result").unwrap_or(&Value::Null));
            let safe_key = if is_identifier(name) {
                name.clone()
            } else {
                format!("{name:?}")
            };
            out.push_str(&format!(
                "  {safe_key}: {{ params: {params}; result: {result} }};\n"
            ));
        }
    }
    out.push_str("}\n\n");

    out.push_str("export interface AuqaflowEnvelopes {\n");
    if let Some(env_map) = envelopes.as_object() {
        let mut names: Vec<&String> = env_map.keys().collect();
        names.sort();
        for name in names {
            let ty = ts_type(&env_map[name]);
            out.push_str(&format!("  {name}: {ty};\n"));
        }
    }
    out.push_str("}\n");
    out
}

fn is_object_schema(schema: &Value) -> bool {
    schema.get("oneOf").is_none()
        && schema.get("anyOf").is_none()
        && (schema.get("type").and_then(Value::as_str) == Some("object")
            || schema.get("properties").is_some_and(Value::is_object))
}

fn ts_object_body(schema: &Value) -> String {
    let empty = Map::new();
    let properties = schema
        .get("properties")
        .and_then(Value::as_object)
        .unwrap_or(&empty);
    let required: Vec<&str> = schema
        .get("required")
        .and_then(Value::as_array)
        .map(|items| items.iter().filter_map(Value::as_str).collect())
        .unwrap_or_default();

    if properties.is_empty() {
        return "{ [key: string]: unknown }".to_owned();
    }

    let mut lines = Vec::new();
    let mut keys: Vec<&String> = properties.keys().collect();
    keys.sort();
    for key in keys {
        let optional = !required.contains(&key.as_str());
        let marker = if optional { "?" } else { "" };
        let ty = ts_type(&properties[key]);
        let safe_key = if is_identifier(key) {
            key.clone()
        } else {
            format!("{key:?}")
        };
        lines.push(format!("  {safe_key}{marker}: {ty};"));
    }
    format!("{{\n{}\n}}", lines.join("\n"))
}

fn is_identifier(text: &str) -> bool {
    let mut chars = text.chars();
    match chars.next() {
        Some(c) if c.is_ascii_alphabetic() || c == '_' || c == '$' => {}
        _ => return false,
    }
    chars.all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '$')
}

fn ts_type(schema: &Value) -> String {
    if schema.is_null() {
        return "unknown".to_owned();
    }
    if let Some(reference) = schema.get("$ref").and_then(Value::as_str)
        && let Some(name) = reference.strip_prefix("#/$defs/")
    {
        return name.to_owned();
    }
    if schema.get("not").is_some() {
        return "never".to_owned();
    }
    if let Some(constant) = schema.get("const") {
        return serde_json::to_string(constant).unwrap_or_else(|_| "unknown".to_owned());
    }
    if let Some(options) = schema.get("anyOf").and_then(Value::as_array) {
        return join_union(options.iter().map(ts_type));
    }
    if let Some(options) = schema.get("oneOf").and_then(Value::as_array) {
        return join_union(options.iter().map(ts_type));
    }
    if let Some(allowed) = schema.get("enum").and_then(Value::as_array) {
        let literals: Vec<String> = allowed
            .iter()
            .map(|v| serde_json::to_string(v).unwrap_or_else(|_| "unknown".to_owned()))
            .collect();
        return join_strings(literals);
    }
    if let Some(ty) = schema.get("type") {
        if let Some(types) = ty.as_array() {
            let mapped: Vec<String> = types
                .iter()
                .filter_map(Value::as_str)
                .map(|single| ts_scalar_type(single, schema))
                .collect();
            return join_strings(mapped);
        }
        if let Some(single) = ty.as_str() {
            return ts_scalar_type(single, schema);
        }
    }
    if is_object_schema(schema) {
        return ts_object_body(schema);
    }
    "unknown".to_owned()
}

fn ts_scalar_type(single: &str, schema: &Value) -> String {
    match single {
        "integer" | "number" => "number".to_owned(),
        "string" => "string".to_owned(),
        "boolean" => "boolean".to_owned(),
        "null" => "null".to_owned(),
        "object" => ts_object_body(schema),
        "array" => {
            let item = schema
                .get("items")
                .map(ts_type)
                .unwrap_or_else(|| "unknown".to_owned());
            format!("Array<{item}>")
        }
        _ => "unknown".to_owned(),
    }
}

fn join_union(types: impl Iterator<Item = String>) -> String {
    join_strings(types.collect())
}

fn join_strings(strings: Vec<String>) -> String {
    let mut seen = BTreeSet::new();
    let mut unique: Vec<String> = Vec::new();
    for ty in strings {
        if seen.insert(ty.clone()) {
            unique.push(ty);
        }
    }
    unique.join(" | ")
}
