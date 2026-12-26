use std::collections::BTreeMap;
use std::fmt;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use auqaflow_core::{
    BoundProfileCredential, DEFAULT_STREAM_BUFFER_CAPACITY, FinishReason, ModelCapabilities,
    ModelRequest, ProtocolFamily, Provider, ProviderError, ProviderStream, StreamCompletion,
    StreamDelta, StreamDeltaSender, TokenUsage, normalize_base_url, validate_model,
    validate_secret_shape, validate_timeout_ms,
};
use reqwest::Client;
use reqwest::header::{ACCEPT, AUTHORIZATION, CONTENT_TYPE, HeaderValue};
use serde_json::{Map, Value, json};

use crate::registry::{ProviderAdapterFactory, ProviderRegistryError};

pub const MAX_SSE_RECORD_BYTES: usize = 256 * 1024;
pub const MAX_STREAM_OUTPUT_BYTES: usize = 4 * 1024 * 1024;
pub const MAX_REQUEST_BODY_BYTES: usize = 4 * 1024 * 1024;
pub const MAX_STREAM_EVENTS: usize = 65_536;
pub const MAX_ITEM_ID_BYTES: usize = 256;
pub const MAX_OUTPUT_ITEMS: usize = 256;
pub const MAX_CONTENT_PARTS_PER_ITEM: usize = 64;
pub const MAX_TRACKED_PARTS: usize = 1_024;
pub const MAX_PART_METADATA_BYTES: usize = 128 * 1024;

pub const fn responses_adapter_capabilities() -> ModelCapabilities {
    ModelCapabilities {
        streaming: true,
        tool_use: false,
        parallel_tool_calls: false,
        model_discovery: false,
        usage: true,
    }
}

fn build_responses_http_client() -> Result<Client, reqwest::Error> {
    Client::builder()
        .use_rustls_tls()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .https_only(false)
        .user_agent(concat!("auqaflow/", env!("CARGO_PKG_VERSION")))
        .pool_max_idle_per_host(4)
        .build()
}

pub struct OpenAiResponsesAdapterFactory {
    client: OnceLock<Client>,
}

impl fmt::Debug for OpenAiResponsesAdapterFactory {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OpenAiResponsesAdapterFactory").finish()
    }
}

impl Default for OpenAiResponsesAdapterFactory {
    fn default() -> Self {
        Self::new()
    }
}

impl OpenAiResponsesAdapterFactory {
    pub fn new() -> Self {
        Self {
            client: OnceLock::new(),
        }
    }

    fn shared_client(&self) -> Result<Client, ProviderRegistryError> {
        if let Some(client) = self.client.get() {
            return Ok(client.clone());
        }
        let built = build_responses_http_client()
            .map_err(|_| ProviderRegistryError::HttpClientUnavailable)?;
        Ok(self.client.get_or_init(|| built).clone())
    }
}

impl ProviderAdapterFactory for OpenAiResponsesAdapterFactory {
    fn protocol(&self) -> ProtocolFamily {
        ProtocolFamily::OpenAiResponses
    }

    fn is_implemented(&self) -> bool {
        true
    }

    fn capabilities(&self) -> ModelCapabilities {
        responses_adapter_capabilities()
    }

    fn build(
        &self,
        binding: &BoundProfileCredential,
    ) -> Result<Arc<dyn Provider>, ProviderRegistryError> {
        Ok(Arc::new(OpenAiResponsesProvider::from_binding_with_client(
            binding,
            self.shared_client()?,
        )?))
    }
}

pub struct OpenAiResponsesProvider {
    client: Client,
    endpoint: String,
    model: String,
    timeout: Duration,
    capabilities: ModelCapabilities,
    authorization: HeaderValue,
}

impl fmt::Debug for OpenAiResponsesProvider {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OpenAiResponsesProvider")
            .field("endpoint", &self.endpoint)
            .field("model", &self.model)
            .field("timeout_ms", &self.timeout.as_millis())
            .field("capabilities", &self.capabilities)
            .finish()
    }
}

impl OpenAiResponsesProvider {
    pub fn from_binding(binding: &BoundProfileCredential) -> Result<Self, ProviderRegistryError> {
        let client = build_responses_http_client()
            .map_err(|_| ProviderRegistryError::HttpClientUnavailable)?;
        Self::from_binding_with_client(binding, client)
    }

    pub(crate) fn from_binding_with_client(
        binding: &BoundProfileCredential,
        client: Client,
    ) -> Result<Self, ProviderRegistryError> {
        let snapshot = binding.snapshot();
        if snapshot.protocol() != ProtocolFamily::OpenAiResponses {
            return Err(ProviderRegistryError::InvalidSnapshot(
                "expected an openai-responses profile snapshot",
            ));
        }
        validate_model(snapshot.model())
            .map_err(|_| ProviderRegistryError::InvalidSnapshot("invalid bound model"))?;
        let canonical_base = normalize_base_url(snapshot.base_url())
            .map_err(|_| ProviderRegistryError::InvalidSnapshot("invalid bound base_url"))?;
        if canonical_base != snapshot.base_url() {
            return Err(ProviderRegistryError::InvalidSnapshot(
                "bound base_url is not canonical",
            ));
        }
        validate_timeout_ms(snapshot.timeout_ms())
            .map_err(|_| ProviderRegistryError::InvalidSnapshot("invalid bound timeout"))?;

        let credential = binding
            .credential()
            .ok_or(ProviderRegistryError::MissingCredential)?;
        let secret = credential.expose_secret();
        if secret.trim().is_empty() {
            return Err(ProviderRegistryError::InvalidCredential);
        }
        validate_secret_shape(secret).map_err(|_| ProviderRegistryError::InvalidCredential)?;
        let mut authorization = HeaderValue::from_str(&format!("Bearer {secret}"))
            .map_err(|_| ProviderRegistryError::InvalidCredential)?;
        authorization.set_sensitive(true);

        let profile_capabilities = snapshot.capabilities();
        let capabilities = ModelCapabilities {
            streaming: profile_capabilities.streaming,
            tool_use: false,
            parallel_tool_calls: false,
            model_discovery: false,
            usage: profile_capabilities.usage,
        };

        Ok(Self {
            client,
            endpoint: format!("{canonical_base}/responses"),
            model: snapshot.model().to_owned(),
            timeout: Duration::from_millis(snapshot.timeout_ms()),
            capabilities,
            authorization,
        })
    }
}

impl Provider for OpenAiResponsesProvider {
    fn complete(
        &self,
        _request: &ModelRequest,
        _credential: Option<&auqaflow_core::Credential>,
    ) -> Result<auqaflow_core::ModelResponse, ProviderError> {
        Err(ProviderError::UnsupportedCapability(
            "synchronous complete; use stream",
        ))
    }

    fn stream(&self, request: ModelRequest) -> ProviderStream {
        if !self.capabilities.streaming {
            return ProviderStream::immediate_error(ProviderError::UnsupportedCapability(
                "streaming",
            ));
        }
        if request.messages.is_empty() {
            return ProviderStream::immediate_error(ProviderError::InvalidRequest(
                "messages must not be empty".to_owned(),
            ));
        }
        if request.max_output_tokens == Some(0) {
            return ProviderStream::immediate_error(ProviderError::InvalidRequest(
                "max_output_tokens must be positive".to_owned(),
            ));
        }

        let client = self.client.clone();
        let endpoint = self.endpoint.clone();
        let model = self.model.clone();
        let timeout = self.timeout;
        let authorization = self.authorization.clone();
        let usage_enabled = self.capabilities.usage;

        ProviderStream::spawn(
            DEFAULT_STREAM_BUFFER_CAPACITY,
            move |tx, _cancel| async move {
                let deadline = tokio::time::Instant::now() + timeout;
                match tokio::time::timeout_at(
                    deadline,
                    run_stream_request(
                        client,
                        endpoint,
                        model,
                        authorization,
                        usage_enabled,
                        request,
                        tx,
                    ),
                )
                .await
                {
                    Ok(result) => result,
                    Err(_) => Err(ProviderError::Timeout),
                }
            },
        )
    }

    fn capabilities(&self) -> ModelCapabilities {
        self.capabilities
    }
}

async fn run_stream_request(
    client: Client,
    endpoint: String,
    model: String,
    authorization: HeaderValue,
    usage_enabled: bool,
    request: ModelRequest,
    tx: StreamDeltaSender,
) -> Result<StreamCompletion, ProviderError> {
    let input: Vec<Value> = request
        .messages
        .iter()
        .map(|message| {
            json!({
                "role": message.role.as_str(),
                "content": message.content,
            })
        })
        .collect();

    let mut body = json!({
        "model": model,
        "input": input,
        "stream": true,
        "store": false,
    });
    if let Some(max_output_tokens) = request.max_output_tokens {
        body["max_output_tokens"] = json!(max_output_tokens);
    }

    let body_bytes = serde_json::to_vec(&body)
        .map_err(|_| ProviderError::InvalidRequest("request encoding failed".to_owned()))?;
    if body_bytes.len() > MAX_REQUEST_BODY_BYTES {
        return Err(ProviderError::InvalidRequest(
            "request body exceeds size limit".to_owned(),
        ));
    }

    let response = client
        .post(endpoint.as_str())
        .header(AUTHORIZATION, authorization)
        .header(ACCEPT, "text/event-stream")
        .header(CONTENT_TYPE, "application/json")
        .body(body_bytes)
        .send()
        .await
        .map_err(|error| map_transport_error(&error))?;

    let status = response.status();
    if !status.is_success() {
        return Err(map_http_status(status.as_u16()));
    }

    let is_sse = response
        .headers()
        .get(CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.split(';').next())
        .is_some_and(|media_type| media_type.trim().eq_ignore_ascii_case("text/event-stream"));
    if !is_sse {
        return Err(ProviderError::InvalidResponse(
            "expected text/event-stream content type",
        ));
    }

    let mut decoder = SseDecoder::new(usage_enabled);
    let mut response = response;
    loop {
        let chunk = response
            .chunk()
            .await
            .map_err(|error| map_transport_error(&error))?;
        match chunk {
            Some(bytes) => {
                if decoder.push(&bytes, &tx).await? {
                    break;
                }
            }
            None => {
                decoder.finish_eof()?;
                break;
            }
        }
    }

    decoder.take_terminal()
}

fn map_transport_error(error: &reqwest::Error) -> ProviderError {
    if error.is_timeout() {
        ProviderError::Timeout
    } else {
        ProviderError::Unavailable("provider transport failure".to_owned())
    }
}

fn map_http_status(status: u16) -> ProviderError {
    match status {
        401 => ProviderError::Authentication("provider returned HTTP 401".to_owned()),
        403 => ProviderError::PermissionDenied,
        429 => ProviderError::RateLimited,
        300..=399 => ProviderError::InvalidResponse("unexpected HTTP redirect or 3xx response"),
        400..=499 => ProviderError::InvalidRequest(format!("provider returned HTTP {status}")),
        500..=599 => ProviderError::Unavailable(format!("provider returned HTTP {status}")),
        _ => ProviderError::Unavailable(format!("unexpected HTTP status {status}")),
    }
}

fn map_vendor_error_code(code: Option<&str>) -> ProviderError {
    match code {
        Some(
            "invalid_api_key" | "incorrect_api_key" | "missing_api_key" | "authentication_error",
        ) => ProviderError::Authentication("provider rejected credentials".to_owned()),
        Some("permission_denied" | "forbidden" | "insufficient_permissions") => {
            ProviderError::PermissionDenied
        }
        Some("rate_limit_exceeded" | "rate_limit") => ProviderError::RateLimited,
        Some("invalid_request_error" | "invalid_request" | "context_length_exceeded") => {
            ProviderError::InvalidRequest("provider reported an invalid request".to_owned())
        }
        _ => ProviderError::Unavailable("response failed".to_owned()),
    }
}

fn invalid_response(message: &'static str) -> ProviderError {
    ProviderError::InvalidResponse(message)
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
struct PartKey {
    output_index: u64,
    content_index: u64,
    item_id: String,
}

struct PartState {
    kind: ItemKind,
    streamed: String,
    text_done_seen: bool,
    content_part_done_seen: bool,
}

impl PartState {
    fn new(kind: ItemKind) -> Self {
        Self {
            kind,
            streamed: String::new(),
            text_done_seen: false,
            content_part_done_seen: false,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ItemKind {
    Message,
    Reasoning,
}

struct ItemRecord {
    item_id: Option<String>,
    kind: ItemKind,
    done: bool,
}

struct SseDecoder {
    buffer: Vec<u8>,
    data: String,
    has_data: bool,
    record_bytes: usize,
    text_bytes: usize,
    reasoning_bytes: usize,
    events: usize,
    usage_enabled: bool,
    parts: BTreeMap<PartKey, PartState>,
    part_metadata_bytes: usize,
    output_part_counts: BTreeMap<u64, usize>,
    items: BTreeMap<u64, ItemRecord>,
    last_streamed_part: Option<PartKey>,
    pending_terminal: Option<Result<StreamCompletion, ProviderError>>,
}

impl SseDecoder {
    fn new(usage_enabled: bool) -> Self {
        Self {
            buffer: Vec::new(),
            data: String::new(),
            has_data: false,
            record_bytes: 0,
            text_bytes: 0,
            reasoning_bytes: 0,
            events: 0,
            usage_enabled,
            parts: BTreeMap::new(),
            part_metadata_bytes: 0,
            output_part_counts: BTreeMap::new(),
            items: BTreeMap::new(),
            last_streamed_part: None,
            pending_terminal: None,
        }
    }

    async fn push(&mut self, bytes: &[u8], tx: &StreamDeltaSender) -> Result<bool, ProviderError> {
        self.buffer.extend_from_slice(bytes);
        let mut consumed = 0usize;

        while let Some(newline_offset) = self.buffer[consumed..].iter().position(|b| *b == b'\n') {
            let line_start = consumed;
            let line_end = consumed + newline_offset;
            let mut line = &self.buffer[line_start..line_end];
            if let Some(stripped) = line.strip_suffix(b"\r") {
                line = stripped;
            }
            consumed = line_end + 1;
            let line_owned = line.to_vec();
            self.record_bytes = self.record_bytes.saturating_add(line_end - line_start + 1);
            if self.record_bytes > MAX_SSE_RECORD_BYTES {
                return Err(invalid_response("SSE record exceeds byte limit"));
            }
            if line_owned.is_empty() {
                self.events = self.events.saturating_add(1);
                if self.events > MAX_STREAM_EVENTS {
                    return Err(invalid_response("stream event count exceeds limit"));
                }
                let done = self.dispatch_record(tx).await?;
                self.record_bytes = 0;
                if done {
                    return Ok(true);
                }
            } else if line_owned[0] != b':' {
                let colon = line_owned.iter().position(|b| *b == b':');
                let (field, mut value) = match colon {
                    Some(index) => (&line_owned[..index], &line_owned[index + 1..]),
                    None => (line_owned.as_slice(), &[][..]),
                };
                if field == b"data" {
                    if value.first() == Some(&b' ') {
                        value = &value[1..];
                    }
                    let text = std::str::from_utf8(value)
                        .map_err(|_| invalid_response("SSE data is not valid UTF-8"))?;
                    if self.has_data {
                        self.data.push('\n');
                    } else {
                        self.has_data = true;
                    }
                    self.data.push_str(text);
                }
            }
        }

        self.buffer.drain(..consumed);
        if self.record_bytes.saturating_add(self.buffer.len()) > MAX_SSE_RECORD_BYTES {
            return Err(invalid_response("SSE record exceeds byte limit"));
        }
        Ok(false)
    }

    async fn dispatch_record(&mut self, tx: &StreamDeltaSender) -> Result<bool, ProviderError> {
        if !self.has_data {
            return Ok(false);
        }

        let payload = std::mem::take(&mut self.data);
        self.has_data = false;

        if payload == "[DONE]" {
            if self.pending_terminal.is_none() {
                return Err(invalid_response("stream ended before terminal event"));
            }
            return Ok(true);
        }

        let value: Value = serde_json::from_str(&payload)
            .map_err(|_| invalid_response("malformed SSE event JSON"))?;
        self.handle_event(&value, tx).await?;
        Ok(false)
    }

    async fn handle_event(
        &mut self,
        value: &Value,
        tx: &StreamDeltaSender,
    ) -> Result<(), ProviderError> {
        let event_type = value
            .get("type")
            .and_then(Value::as_str)
            .ok_or_else(|| invalid_response("SSE event is missing type"))?;

        if is_tool_stream_event(event_type) {
            return Err(ProviderError::UnsupportedCapability("tool calls"));
        }
        if matches!(
            event_type,
            "response.audio.delta"
                | "response.audio.done"
                | "response.audio.transcript.delta"
                | "response.audio.transcript.done"
        ) {
            return Err(ProviderError::UnsupportedCapability("audio output"));
        }

        if self.pending_terminal.is_some() {
            match event_type {
                "response.completed" | "response.incomplete" | "response.failed" | "error" => {
                    return Err(invalid_response("duplicate or conflicting terminal event"));
                }
                "response.output_text.delta"
                | "response.output_text.done"
                | "response.reasoning_text.delta"
                | "response.reasoning_text.done"
                | "response.content_part.added"
                | "response.content_part.done"
                | "response.output_item.added"
                | "response.output_item.done" => {
                    return Err(invalid_response(
                        "output event arrived after terminal event",
                    ));
                }
                _ => {}
            }
        }

        match event_type {
            "response.output_text.delta" => {
                let delta = value
                    .get("delta")
                    .and_then(Value::as_str)
                    .ok_or_else(|| invalid_response("malformed output_text.delta"))?;
                let key = part_key_from_event(value)?;
                if self
                    .items
                    .get(&key.output_index)
                    .is_some_and(|record| record.done)
                {
                    return Err(invalid_response(
                        "text delta arrived after output_item.done",
                    ));
                }
                if self
                    .parts
                    .get(&key)
                    .is_some_and(|part| part.text_done_seen || part.content_part_done_seen)
                {
                    return Err(invalid_response(
                        "text delta arrived after part finalization",
                    ));
                }
                if let Some(last) = &self.last_streamed_part
                    && key != *last
                    && (key.output_index, key.content_index)
                        <= (last.output_index, last.content_index)
                {
                    return Err(invalid_response(
                        "interleaved or out-of-order text parts exceed append-only text contract",
                    ));
                }
                if self.text_bytes.saturating_add(delta.len()) > MAX_STREAM_OUTPUT_BYTES {
                    return Err(invalid_response("stream text output exceeds byte limit"));
                }
                self.part_state_mut(key.clone(), ItemKind::Message)?
                    .streamed
                    .push_str(delta);
                self.text_bytes += delta.len();
                self.last_streamed_part = Some(key);
                tx.send(StreamDelta::TextDelta(delta.to_owned()))
                    .await
                    .map_err(|_| ProviderError::Unavailable("stream consumer closed".to_owned()))?;
            }
            "response.output_text.done" => {
                let text = value
                    .get("text")
                    .and_then(Value::as_str)
                    .ok_or_else(|| invalid_response("malformed output_text.done"))?;
                let key = part_key_from_event(value)?;
                let part = self.part_state_mut(key, ItemKind::Message)?;
                if part.text_done_seen {
                    return Err(invalid_response("duplicate output_text.done"));
                }
                if part.streamed != text {
                    return Err(invalid_response(
                        "output_text.done disagrees with streamed deltas",
                    ));
                }
                part.text_done_seen = true;
            }
            "response.reasoning_text.delta" => {
                let delta = value
                    .get("delta")
                    .and_then(Value::as_str)
                    .ok_or_else(|| invalid_response("malformed reasoning_text.delta"))?;
                let key = part_key_from_event(value)?;
                if self
                    .parts
                    .get(&key)
                    .is_some_and(|part| part.text_done_seen || part.content_part_done_seen)
                {
                    return Err(invalid_response(
                        "reasoning delta arrived after part finalization",
                    ));
                }
                if self.reasoning_bytes.saturating_add(delta.len()) > MAX_STREAM_OUTPUT_BYTES {
                    return Err(invalid_response("stream reasoning text exceeds byte limit"));
                }
                self.part_state_mut(key, ItemKind::Reasoning)?
                    .streamed
                    .push_str(delta);
                self.reasoning_bytes += delta.len();
            }
            "response.reasoning_text.done" => {
                let text = value
                    .get("text")
                    .and_then(Value::as_str)
                    .ok_or_else(|| invalid_response("malformed reasoning_text.done"))?;
                let key = part_key_from_event(value)?;
                let part = self.part_state_mut(key, ItemKind::Reasoning)?;
                if part.text_done_seen {
                    return Err(invalid_response("duplicate reasoning_text.done"));
                }
                if part.streamed != text {
                    return Err(invalid_response(
                        "reasoning_text.done disagrees with streamed deltas",
                    ));
                }
                part.text_done_seen = true;
            }
            "response.content_part.done" => {
                let part = value
                    .get("part")
                    .and_then(Value::as_object)
                    .ok_or_else(|| invalid_response("content_part.done is missing part"))?;
                match part.get("type").and_then(Value::as_str) {
                    Some("output_text") => {
                        let text = part
                            .get("text")
                            .and_then(Value::as_str)
                            .ok_or_else(|| invalid_response("malformed output_text part"))?;
                        let key = part_key_from_event(value)?;
                        let state = self.part_state_mut(key, ItemKind::Message)?;
                        if state.content_part_done_seen {
                            return Err(invalid_response("duplicate content_part.done"));
                        }
                        if state.streamed != text {
                            return Err(invalid_response(
                                "content_part.done disagrees with streamed deltas",
                            ));
                        }
                        state.content_part_done_seen = true;
                    }
                    Some("reasoning_text") => {
                        let text = part
                            .get("text")
                            .and_then(Value::as_str)
                            .ok_or_else(|| invalid_response("malformed reasoning_text part"))?;
                        let key = part_key_from_event(value)?;
                        let state = self.part_state_mut(key, ItemKind::Reasoning)?;
                        if state.content_part_done_seen {
                            return Err(invalid_response("duplicate content_part.done"));
                        }
                        if state.streamed != text {
                            return Err(invalid_response(
                                "content_part.done disagrees with streamed reasoning text",
                            ));
                        }
                        state.content_part_done_seen = true;
                    }
                    Some("refusal") => {
                        let refusal = part
                            .get("refusal")
                            .and_then(Value::as_str)
                            .ok_or_else(|| invalid_response("malformed refusal part"))?;
                        check_refusal_bound(refusal)?;
                        return Err(ProviderError::UnsupportedCapability("refusal output"));
                    }
                    Some(_) => {
                        return Err(ProviderError::UnsupportedCapability(
                            "unsupported message content part",
                        ));
                    }
                    None => {
                        return Err(invalid_response("content_part.done part is missing type"));
                    }
                }
            }
            "response.content_part.added" => {
                let part = value
                    .get("part")
                    .and_then(Value::as_object)
                    .ok_or_else(|| invalid_response("content_part.added is missing part"))?;
                match part.get("type").and_then(Value::as_str) {
                    Some("output_text") => {
                        let key = part_key_from_event(value)?;
                        self.part_state_mut(key, ItemKind::Message)?;
                    }
                    Some("reasoning_text") => {
                        let key = part_key_from_event(value)?;
                        self.part_state_mut(key, ItemKind::Reasoning)?;
                    }
                    Some("refusal") => {
                        return Err(ProviderError::UnsupportedCapability("refusal output"));
                    }
                    Some(_) => {
                        return Err(ProviderError::UnsupportedCapability(
                            "unsupported message content part",
                        ));
                    }
                    None => {
                        return Err(invalid_response("content_part.added part is missing type"));
                    }
                }
            }
            "response.refusal.delta" => {
                let delta = value
                    .get("delta")
                    .and_then(Value::as_str)
                    .ok_or_else(|| invalid_response("malformed refusal.delta"))?;
                check_refusal_bound(delta)?;
                return Err(ProviderError::UnsupportedCapability("refusal output"));
            }
            "response.refusal.done" => {
                let refusal = value
                    .get("refusal")
                    .and_then(Value::as_str)
                    .ok_or_else(|| invalid_response("malformed refusal.done"))?;
                check_refusal_bound(refusal)?;
                return Err(ProviderError::UnsupportedCapability("refusal output"));
            }
            "response.completed" => {
                let response = response_object(value)?;
                check_status(response, "completed")?;
                self.reconcile_terminal_output(response)?;
                let usage = self.parse_optional_usage(response)?;
                self.pending_terminal = Some(Ok(StreamCompletion {
                    finish_reason: FinishReason::Stop,
                    usage,
                }));
            }
            "response.incomplete" => {
                let response = response_object(value)?;
                if let Some(status) = response.get("status")
                    && (!status.is_null()
                        && !matches!(status.as_str(), Some("incomplete" | "cancelled")))
                {
                    return Err(invalid_response("contradictory terminal status"));
                }
                self.reconcile_terminal_output(response)?;
                let reason = response
                    .get("incomplete_details")
                    .and_then(|details| details.get("reason"))
                    .and_then(Value::as_str);
                let finish_reason = if reason == Some("max_output_tokens") {
                    FinishReason::MaxTokens
                } else if reason == Some("cancelled")
                    || response.get("status").and_then(Value::as_str) == Some("cancelled")
                {
                    FinishReason::Cancelled
                } else {
                    FinishReason::Incomplete
                };
                let usage = self.parse_optional_usage(response)?;
                self.pending_terminal = Some(Ok(StreamCompletion {
                    finish_reason,
                    usage,
                }));
            }
            "response.failed" => {
                let response = response_object(value)?;
                check_status(response, "failed")?;
                let code = response
                    .get("error")
                    .and_then(|error| error.get("code"))
                    .and_then(Value::as_str);
                self.pending_terminal = Some(Err(map_vendor_error_code(code)));
            }
            "error" => {
                let code = value.get("code").and_then(Value::as_str);
                self.pending_terminal = Some(Err(map_vendor_error_code(code)));
            }
            "response.output_item.added" => {
                let item = value
                    .get("item")
                    .and_then(Value::as_object)
                    .ok_or_else(|| invalid_response("output_item.added is missing item"))?;
                let (kind, item_id) = item_kind(item)?;
                let output_index = value
                    .get("output_index")
                    .and_then(Value::as_u64)
                    .ok_or_else(|| invalid_response("output_item.added is missing output_index"))?;
                if self.items.get(&output_index).is_some_and(|r| r.done) {
                    return Err(invalid_response(
                        "output_item.added arrived after output_item.done",
                    ));
                }
                self.register_item(output_index, item_id, kind)?;
                if let Some(content) = item.get("content").and_then(Value::as_array) {
                    if content.len() > MAX_CONTENT_PARTS_PER_ITEM {
                        return Err(invalid_response("too many content parts in output item"));
                    }
                    for part in content {
                        if part.get("type").and_then(Value::as_str) == Some("refusal") {
                            let refusal = part
                                .get("refusal")
                                .and_then(Value::as_str)
                                .ok_or_else(|| invalid_response("malformed refusal part"))?;
                            check_refusal_bound(refusal)?;
                            return Err(ProviderError::UnsupportedCapability("refusal output"));
                        }
                    }
                }
            }
            "response.output_item.done" => {
                let item = value
                    .get("item")
                    .and_then(Value::as_object)
                    .ok_or_else(|| invalid_response("output_item.done is missing item"))?;
                let (kind, item_id) = item_kind(item)?;
                let output_index = value
                    .get("output_index")
                    .and_then(Value::as_u64)
                    .ok_or_else(|| invalid_response("output_item.done is missing output_index"))?;
                if self.items.get(&output_index).is_some_and(|r| r.done) {
                    return Err(invalid_response("duplicate output_item.done"));
                }
                self.register_item(output_index, item_id, kind)?;
                self.inspect_item(output_index, item)?;
                self.items
                    .get_mut(&output_index)
                    .expect("item registered above")
                    .done = true;
            }
            _ => {}
        }

        Ok(())
    }

    fn part_state_mut(
        &mut self,
        key: PartKey,
        kind: ItemKind,
    ) -> Result<&mut PartState, ProviderError> {
        validate_item_id(&key.item_id)?;
        let record = self.register_item(key.output_index, Some(&key.item_id), kind)?;
        if record.done {
            return Err(invalid_response(
                "part update arrived after output_item.done",
            ));
        }
        if !self.parts.contains_key(&key) {
            if self.parts.len() >= MAX_TRACKED_PARTS {
                return Err(invalid_response("unique content part count exceeds limit"));
            }
            if self.part_metadata_bytes.saturating_add(key.item_id.len()) > MAX_PART_METADATA_BYTES
            {
                return Err(invalid_response(
                    "part identifier metadata exceeds byte limit",
                ));
            }
            let count_for_item = self
                .output_part_counts
                .get(&key.output_index)
                .copied()
                .unwrap_or(0);
            if count_for_item >= MAX_CONTENT_PARTS_PER_ITEM {
                return Err(invalid_response(
                    "content part count for item exceeds limit",
                ));
            }
            if count_for_item == 0 && self.output_part_counts.len() >= MAX_OUTPUT_ITEMS {
                return Err(invalid_response("distinct output item count exceeds limit"));
            }
            self.part_metadata_bytes += key.item_id.len();
            self.output_part_counts
                .insert(key.output_index, count_for_item + 1);
            self.parts.insert(key.clone(), PartState::new(kind));
        }
        let part = self
            .parts
            .get_mut(&key)
            .expect("part was inserted before lookup");
        if part.kind != kind {
            return Err(invalid_response(
                "content part type conflicts with tracked part",
            ));
        }
        Ok(part)
    }

    fn register_item(
        &mut self,
        output_index: u64,
        item_id: Option<&str>,
        kind: ItemKind,
    ) -> Result<&mut ItemRecord, ProviderError> {
        if let Some(id) = item_id {
            validate_item_id(id)?;
            if self
                .items
                .iter()
                .any(|(idx, record)| *idx != output_index && record.item_id.as_deref() == Some(id))
            {
                return Err(invalid_response("item id reused at another output index"));
            }
        }
        if !self.items.contains_key(&output_index) {
            if self.items.len() >= MAX_OUTPUT_ITEMS {
                return Err(invalid_response("distinct output item count exceeds limit"));
            }
            self.items.insert(
                output_index,
                ItemRecord {
                    item_id: item_id.map(str::to_owned),
                    kind,
                    done: false,
                },
            );
        }
        let record = self
            .items
            .get_mut(&output_index)
            .expect("item present after insertion");
        if record.kind != kind {
            return Err(invalid_response(
                "output item type conflicts with tracked item",
            ));
        }
        match (record.item_id.as_deref(), item_id) {
            (Some(known), Some(incoming)) if known != incoming => {
                return Err(invalid_response(
                    "output item id conflicts with tracked item",
                ));
            }
            (None, Some(incoming)) => record.item_id = Some(incoming.to_owned()),
            _ => {}
        }
        Ok(record)
    }

    fn parse_optional_usage(
        &self,
        response: &Map<String, Value>,
    ) -> Result<Option<TokenUsage>, ProviderError> {
        if !self.usage_enabled {
            return Ok(None);
        }
        parse_usage(response)
    }

    fn check_text_against_stream(&self, key: &PartKey, text: &str) -> Result<(), ProviderError> {
        match self.parts.get(key) {
            Some(part) if part.kind == ItemKind::Message && part.streamed == text => Ok(()),
            Some(_) => Err(invalid_response(
                "finalized text disagrees with streamed deltas",
            )),
            None if text.is_empty() => Ok(()),
            None => Err(invalid_response("non-empty output text was not streamed")),
        }
    }

    fn check_reasoning_against_stream(
        &self,
        key: &PartKey,
        text: &str,
    ) -> Result<(), ProviderError> {
        match self.parts.get(key) {
            Some(part) if part.kind == ItemKind::Reasoning && part.streamed == text => Ok(()),
            Some(_) => Err(invalid_response(
                "finalized reasoning text disagrees with streamed deltas",
            )),
            None if text.is_empty() => Ok(()),
            None => Err(invalid_response(
                "non-empty reasoning text was not streamed",
            )),
        }
    }

    fn reconcile_reasoning_item(
        &self,
        output_index: u64,
        item: &Map<String, Value>,
    ) -> Result<usize, ProviderError> {
        let parts: &[Value] = match item.get("content") {
            None | Some(Value::Null) => &[],
            Some(Value::Array(parts)) => {
                if parts.len() > MAX_CONTENT_PARTS_PER_ITEM {
                    return Err(invalid_response("too many content parts in reasoning item"));
                }
                parts.as_slice()
            }
            Some(_) => return Err(invalid_response("reasoning content must be an array")),
        };

        let mut matched_streamed = 0usize;
        for (content_index, part_value) in parts.iter().enumerate() {
            let part = part_value
                .as_object()
                .ok_or_else(|| invalid_response("content part must be an object"))?;
            let part_type = part
                .get("type")
                .and_then(Value::as_str)
                .ok_or_else(|| invalid_response("content part is missing type"))?;
            if part_type != "reasoning_text" {
                return Err(invalid_response(
                    "unexpected part type in reasoning item content",
                ));
            }
            let text = part
                .get("text")
                .and_then(Value::as_str)
                .ok_or_else(|| invalid_response("malformed reasoning_text part"))?;
            let item_id = item.get("id").and_then(Value::as_str).ok_or_else(|| {
                invalid_response("reasoning item with content parts is missing id")
            })?;
            validate_item_id(item_id)?;
            let key = PartKey {
                output_index,
                content_index: u64::try_from(content_index)
                    .map_err(|_| invalid_response("content index overflow"))?,
                item_id: item_id.to_owned(),
            };
            self.check_reasoning_against_stream(&key, text)?;
            if self.parts.contains_key(&key) {
                matched_streamed += 1;
            }
        }

        Ok(matched_streamed)
    }

    fn reconcile_message_item(
        &self,
        output_index: u64,
        item: &Map<String, Value>,
    ) -> Result<usize, ProviderError> {
        let item_id = item
            .get("id")
            .and_then(Value::as_str)
            .ok_or_else(|| invalid_response("message output item is missing id"))?;
        validate_item_id(item_id)?;
        let content = item
            .get("content")
            .and_then(Value::as_array)
            .ok_or_else(|| invalid_response("message content must be an array"))?;
        if content.len() > MAX_CONTENT_PARTS_PER_ITEM {
            return Err(invalid_response("too many content parts in message item"));
        }

        let mut matched_streamed = 0usize;
        for (content_index, part_value) in content.iter().enumerate() {
            let part = part_value
                .as_object()
                .ok_or_else(|| invalid_response("content part must be an object"))?;
            let part_type = part
                .get("type")
                .and_then(Value::as_str)
                .ok_or_else(|| invalid_response("content part is missing type"))?;
            match part_type {
                "output_text" => {
                    let text = part
                        .get("text")
                        .and_then(Value::as_str)
                        .ok_or_else(|| invalid_response("malformed output_text part"))?;
                    let key = PartKey {
                        output_index,
                        content_index: u64::try_from(content_index)
                            .map_err(|_| invalid_response("content index overflow"))?,
                        item_id: item_id.to_owned(),
                    };
                    self.check_text_against_stream(&key, text)?;
                    if self.parts.contains_key(&key) {
                        matched_streamed += 1;
                    }
                }
                "refusal" => {
                    let refusal = part
                        .get("refusal")
                        .and_then(Value::as_str)
                        .ok_or_else(|| invalid_response("malformed refusal part"))?;
                    check_refusal_bound(refusal)?;
                    return Err(ProviderError::UnsupportedCapability("refusal output"));
                }
                _ => {
                    return Err(ProviderError::UnsupportedCapability(
                        "unsupported message content part",
                    ));
                }
            }
        }

        Ok(matched_streamed)
    }

    fn inspect_item(
        &self,
        output_index: u64,
        item: &Map<String, Value>,
    ) -> Result<(), ProviderError> {
        match item_kind(item)?.0 {
            ItemKind::Message => {
                let matched = self.reconcile_message_item(output_index, item)?;
                let expected = self
                    .parts
                    .keys()
                    .filter(|key| key.output_index == output_index)
                    .count();
                if matched != expected {
                    return Err(invalid_response(
                        "streamed text part is missing from finalized output item",
                    ));
                }
            }
            ItemKind::Reasoning => {
                let matched = self.reconcile_reasoning_item(output_index, item)?;
                let expected = self
                    .parts
                    .keys()
                    .filter(|key| key.output_index == output_index)
                    .count();
                if matched != expected {
                    return Err(invalid_response(
                        "streamed reasoning part is missing from finalized output item",
                    ));
                }
            }
        }
        Ok(())
    }

    fn reconcile_terminal_output(
        &self,
        response: &Map<String, Value>,
    ) -> Result<(), ProviderError> {
        let output = response
            .get("output")
            .and_then(Value::as_array)
            .ok_or_else(|| invalid_response("terminal response output must be an array"))?;
        if output.len() > MAX_OUTPUT_ITEMS {
            return Err(invalid_response("terminal output item count exceeds limit"));
        }

        let mut seen_item_ids: std::collections::BTreeSet<&str> = std::collections::BTreeSet::new();
        for (output_index, item_value) in output.iter().enumerate() {
            let item = item_value
                .as_object()
                .ok_or_else(|| invalid_response("output item must be an object"))?;
            let index = u64::try_from(output_index)
                .map_err(|_| invalid_response("output index overflow"))?;
            let (kind, item_id) = item_kind(item)?;
            if let Some(id) = item_id {
                if !seen_item_ids.insert(id) {
                    return Err(invalid_response("duplicate item id in terminal output"));
                }
                if self
                    .items
                    .iter()
                    .any(|(idx, record)| *idx != index && record.item_id.as_deref() == Some(id))
                {
                    return Err(invalid_response(
                        "terminal item id conflicts with item at another index",
                    ));
                }
            }
            if let Some(record) = self.items.get(&index)
                && (record.kind != kind
                    || (record.item_id.is_some() && record.item_id.as_deref() != item_id))
            {
                return Err(invalid_response(
                    "terminal item identity or type disagrees with tracked item",
                ));
            }
            self.inspect_item(index, item)?;
        }

        if self
            .items
            .keys()
            .any(|index| usize::try_from(*index).map_or(true, |i| i >= output.len()))
        {
            return Err(invalid_response(
                "tracked or finalized item is missing from terminal output",
            ));
        }
        Ok(())
    }

    fn finish_eof(&mut self) -> Result<(), ProviderError> {
        if !self.buffer.is_empty() {
            return Err(invalid_response("truncated SSE line at EOF"));
        }
        if self.has_data {
            return Err(invalid_response(
                "truncated SSE record without blank line at EOF",
            ));
        }
        if self.pending_terminal.is_none() {
            return Err(invalid_response("stream ended before terminal event"));
        }
        Ok(())
    }

    fn take_terminal(self) -> Result<StreamCompletion, ProviderError> {
        self.pending_terminal
            .unwrap_or(Err(invalid_response("stream ended before terminal event")))
    }
}

fn part_key_from_event(value: &Value) -> Result<PartKey, ProviderError> {
    let item_id = value
        .get("item_id")
        .and_then(Value::as_str)
        .ok_or_else(|| invalid_response("event is missing item_id"))?;
    validate_item_id(item_id)?;
    let output_index = value
        .get("output_index")
        .and_then(Value::as_u64)
        .ok_or_else(|| invalid_response("event is missing output_index"))?;
    let content_index = value
        .get("content_index")
        .and_then(Value::as_u64)
        .ok_or_else(|| invalid_response("event is missing content_index"))?;
    if content_index >= MAX_CONTENT_PARTS_PER_ITEM as u64 {
        return Err(invalid_response("content_index exceeds part index limit"));
    }
    Ok(PartKey {
        output_index,
        content_index,
        item_id: item_id.to_owned(),
    })
}

fn validate_item_id(item_id: &str) -> Result<(), ProviderError> {
    if item_id.is_empty() || item_id.len() > MAX_ITEM_ID_BYTES {
        return Err(invalid_response("item_id exceeds identifier length limit"));
    }
    Ok(())
}

fn item_kind(item: &Map<String, Value>) -> Result<(ItemKind, Option<&str>), ProviderError> {
    let item_type = item
        .get("type")
        .and_then(Value::as_str)
        .ok_or_else(|| invalid_response("output item is missing type"))?;
    match item_type {
        "message" => {
            let item_id = item
                .get("id")
                .and_then(Value::as_str)
                .ok_or_else(|| invalid_response("message output item is missing id"))?;
            validate_item_id(item_id)?;
            Ok((ItemKind::Message, Some(item_id)))
        }
        "reasoning" => {
            let item_id = match item.get("id") {
                None | Some(Value::Null) => None,
                Some(value) => {
                    let id = value
                        .as_str()
                        .ok_or_else(|| invalid_response("reasoning item id must be a string"))?;
                    validate_item_id(id)?;
                    Some(id)
                }
            };
            Ok((ItemKind::Reasoning, item_id))
        }
        t if is_tool_item_type(t) => Err(ProviderError::UnsupportedCapability("tool calls")),
        _ => Err(ProviderError::UnsupportedCapability(
            "unsupported output item",
        )),
    }
}

fn is_tool_stream_event(event_type: &str) -> bool {
    if event_type.starts_with("response.mcp_") {
        return true;
    }
    const TOOL_FAMILY_PREFIXES: [&str; 14] = [
        "response.web_search_call.",
        "response.file_search_call.",
        "response.code_interpreter_call.",
        "response.code_interpreter_call_code.",
        "response.image_generation_call.",
        "response.function_call_arguments.",
        "response.custom_tool_call_input.",
        "response.shell_call_command.",
        "response.shell_call_output_content.",
        "response.local_shell_call.",
        "response.computer_call.",
        "response.apply_patch_call.",
        "response.tool_search_call.",
        "response.tool_search.",
    ];
    TOOL_FAMILY_PREFIXES
        .iter()
        .any(|prefix| event_type.starts_with(prefix))
}

fn is_tool_item_type(item_type: &str) -> bool {
    item_type.ends_with("_call")
        || item_type.starts_with("mcp_")
        || matches!(
            item_type,
            "function_call_output"
                | "custom_tool_call_output"
                | "computer_call_output"
                | "local_shell_call_output"
                | "shell_call_output"
                | "apply_patch_call_output"
                | "tool_search_output"
        )
}

fn check_refusal_bound(refusal: &str) -> Result<(), ProviderError> {
    if refusal.len() > MAX_STREAM_OUTPUT_BYTES {
        return Err(invalid_response("refusal text exceeds byte limit"));
    }
    Ok(())
}

fn response_object(value: &Value) -> Result<&Map<String, Value>, ProviderError> {
    value
        .get("response")
        .and_then(Value::as_object)
        .ok_or_else(|| invalid_response("terminal event is missing response object"))
}

fn check_status(response: &Map<String, Value>, expected: &str) -> Result<(), ProviderError> {
    if let Some(status) = response.get("status")
        && (status.is_null() || status.as_str() != Some(expected))
    {
        return Err(invalid_response("contradictory terminal status"));
    }
    Ok(())
}

fn parse_usage(response: &Map<String, Value>) -> Result<Option<TokenUsage>, ProviderError> {
    let Some(usage) = response.get("usage").filter(|value| !value.is_null()) else {
        return Ok(None);
    };
    let object = usage
        .as_object()
        .ok_or_else(|| invalid_response("malformed usage object"))?;
    let input = object
        .get("input_tokens")
        .and_then(Value::as_u64)
        .ok_or_else(|| invalid_response("malformed usage input_tokens"))?;
    let output = object
        .get("output_tokens")
        .and_then(Value::as_u64)
        .ok_or_else(|| invalid_response("malformed usage output_tokens"))?;
    Ok(Some(TokenUsage {
        input_tokens: u32::try_from(input)
            .map_err(|_| invalid_response("usage input_tokens overflow"))?,
        output_tokens: u32::try_from(output)
            .map_err(|_| invalid_response("usage output_tokens overflow"))?,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn sse_lf(value: Value) -> String {
        format!("data: {value}\n\n")
    }

    fn delta_for(item_id: &str, output_index: u64, content_index: u64, text: &str) -> Value {
        json!({
            "type": "response.output_text.delta",
            "item_id": item_id,
            "output_index": output_index,
            "content_index": content_index,
            "delta": text,
        })
    }

    fn done_for(item_id: &str, output_index: u64, content_index: u64, text: &str) -> Value {
        json!({
            "type": "response.output_text.done",
            "item_id": item_id,
            "output_index": output_index,
            "content_index": content_index,
            "text": text,
        })
    }

    fn message_output(item_id: &str, text: &str) -> Value {
        json!({
            "id": item_id,
            "type": "message",
            "role": "assistant",
            "status": "completed",
            "content": [{"type": "output_text", "text": text, "annotations": []}],
        })
    }

    fn completed_output(output: Vec<Value>, input: u64, output_tokens: u64) -> Value {
        json!({
            "type": "response.completed",
            "response": {
                "status": "completed",
                "output": output,
                "usage": {"input_tokens": input, "output_tokens": output_tokens}
            }
        })
    }

    async fn collect_bytes(chunks: &[&[u8]]) -> (String, Result<StreamCompletion, ProviderError>) {
        let (tx, mut rx) = StreamDeltaSender::channel(4096);
        let mut decoder = SseDecoder::new(true);
        let mut immediate_error = None;
        let mut done = false;
        for chunk in chunks {
            match decoder.push(chunk, &tx).await {
                Ok(true) => {
                    done = true;
                    break;
                }
                Ok(false) => {}
                Err(error) => {
                    immediate_error = Some(error);
                    break;
                }
            }
        }
        drop(tx);
        if immediate_error.is_none()
            && !done
            && let Err(error) = decoder.finish_eof()
        {
            immediate_error = Some(error);
        }
        let mut text = String::new();
        while let Ok(delta) = rx.try_recv() {
            match delta {
                StreamDelta::TextDelta(part) => text.push_str(&part),
            }
        }
        let terminal = match immediate_error {
            Some(error) => Err(error),
            None => decoder.take_terminal(),
        };
        (text, terminal)
    }

    #[tokio::test]
    async fn sse_decoder_handles_every_byte_split_multiline_crlf_lf_and_comments() {
        let first = "data: {\r\ndata: \"type\": \"response.output_text.delta\", \"item_id\": \"msg_1\", \"output_index\": 0, \"content_index\": 0,\r\ndata: \"delta\": \"雪宝\" }\r\n\r\n";
        let comment = ": keepalive with colon: and spaces\r\n\r\n";
        let unknown =
            "event: vendor.unknown\ndata: {\"type\":\"vendor.future\",\"payload\":[1,2,3]}\n\n";
        let second = sse_lf(delta_for("msg_1", 0, 0, "🌊"));
        let done_part = sse_lf(done_for("msg_1", 0, 0, "雪宝🌊"));
        let done = format!(
            "{}{}{}",
            done_part,
            sse_lf(completed_output(
                vec![message_output("msg_1", "雪宝🌊")],
                5,
                2
            )),
            "data: [DONE]\n\n"
        );
        let whole = format!("{first}{comment}{unknown}{second}{done}");
        let bytes = whole.as_bytes();

        for split in 0..bytes.len() {
            let (text, terminal) = collect_bytes(&[&bytes[..split], &bytes[split..]]).await;
            assert_eq!(text, "雪宝🌊", "split at {split}");
            let completion = terminal.unwrap_or_else(|e| panic!("split {split} failed: {e}"));
            assert_eq!(completion.finish_reason, FinishReason::Stop);
            assert_eq!(
                completion.usage,
                Some(TokenUsage {
                    input_tokens: 5,
                    output_tokens: 2
                })
            );
        }

        let bytewise: Vec<&[u8]> = bytes.chunks(1).collect();
        let (text, terminal) = collect_bytes(&bytewise).await;
        assert_eq!(text, "雪宝🌊");
        assert!(terminal.is_ok());
    }

    #[tokio::test]
    async fn sse_decoder_distinguishes_empty_terminal_and_missing_terminal() {
        let empty_completed = sse_lf(completed_output(vec![], 3, 0));
        let (text, terminal) = collect_bytes(&[empty_completed.as_bytes()]).await;
        assert!(text.is_empty());
        let completion = terminal.unwrap();
        assert_eq!(completion.finish_reason, FinishReason::Stop);
        assert_eq!(
            completion.usage,
            Some(TokenUsage {
                input_tokens: 3,
                output_tokens: 0
            })
        );

        let (text, terminal) = collect_bytes(&[b""]).await;
        assert!(text.is_empty());
        assert_eq!(
            terminal.unwrap_err(),
            ProviderError::InvalidResponse("stream ended before terminal event")
        );

        let delta_only = sse_lf(delta_for("msg_1", 0, 0, "partial"));
        let (text, terminal) = collect_bytes(&[delta_only.as_bytes()]).await;
        assert_eq!(text, "partial");
        assert!(matches!(terminal, Err(ProviderError::InvalidResponse(_))));

        let done_only = "data: [DONE]\n\n";
        let (_, terminal) = collect_bytes(&[done_only.as_bytes()]).await;
        assert!(matches!(terminal, Err(ProviderError::InvalidResponse(_))));
    }

    #[tokio::test]
    async fn sse_decoder_rejects_malformed_records_and_bounds_memory() {
        for bad in [
            "data: {not json}\n\n",
            "data: [1,2]\n\n",
            "data: {\"delta\":\"missing type\"}\n\n",
            "data: {\"type\":\"response.output_text.delta\",\"item_id\":\"msg_1\",\"output_index\":0,\"content_index\":0,\"delta\":7}\n\n",
            "data: {\"type\":\"response.output_text.delta\",\"delta\":\"missing identity\"}\n\n",
        ] {
            let (_, terminal) = collect_bytes(&[bad.as_bytes()]).await;
            assert!(matches!(terminal, Err(ProviderError::InvalidResponse(_))));
        }

        let (tx, _rx) = StreamDeltaSender::channel(4);
        let mut decoder = SseDecoder::new(true);
        let oversized_line = format!("data: {}", "x".repeat(MAX_SSE_RECORD_BYTES + 16));
        let error = decoder
            .push(oversized_line.as_bytes(), &tx)
            .await
            .unwrap_err();
        assert!(matches!(error, ProviderError::InvalidResponse(_)));

        let truncated_line = b"data: {\"type\":\"response.output_text.delta\"";
        let (_, terminal) = collect_bytes(&[truncated_line]).await;
        assert!(matches!(terminal, Err(ProviderError::InvalidResponse(_))));

        let missing_blank = "data: {\"type\":\"response.completed\",\"response\":{\"status\":\"completed\",\"output\":[]}}\n";
        let (_, terminal) = collect_bytes(&[missing_blank.as_bytes()]).await;
        assert!(matches!(terminal, Err(ProviderError::InvalidResponse(_))));
    }

    #[tokio::test]
    async fn sse_decoder_rejects_contradictory_and_duplicate_terminals() {
        let completed = sse_lf(completed_output(vec![], 1, 1));
        let duplicate = format!("{completed}{completed}");
        let (_, terminal) = collect_bytes(&[duplicate.as_bytes()]).await;
        assert!(matches!(terminal, Err(ProviderError::InvalidResponse(_))));

        let wrong_status = sse_lf(json!({
            "type": "response.completed",
            "response": {"status": "failed", "output": [], "error": {"code": "server_error", "message": "canary"}}
        }));
        let (_, terminal) = collect_bytes(&[wrong_status.as_bytes()]).await;
        assert!(matches!(terminal, Err(ProviderError::InvalidResponse(_))));

        let after_delta = format!("{}{}", completed, sse_lf(delta_for("msg_1", 0, 0, "late")));
        let (_, terminal) = collect_bytes(&[after_delta.as_bytes()]).await;
        assert!(matches!(terminal, Err(ProviderError::InvalidResponse(_))));
    }

    #[tokio::test]
    async fn text_parts_reconcile_across_items_content_indices_done_and_final_output() {
        let stream_body = format!(
            "{}{}{}{}{}{}{}",
            sse_lf(delta_for("msg_a", 0, 0, "al")),
            sse_lf(delta_for("msg_a", 0, 0, "pha")),
            sse_lf(delta_for("msg_b", 1, 0, "be")),
            sse_lf(delta_for("msg_b", 1, 0, "ta")),
            sse_lf(done_for("msg_a", 0, 0, "alpha")),
            sse_lf(done_for("msg_b", 1, 0, "beta")),
            sse_lf(completed_output(
                vec![
                    message_output("msg_a", "alpha"),
                    message_output("msg_b", "beta")
                ],
                9,
                4
            )),
        );
        let (text, terminal) = collect_bytes(&[stream_body.as_bytes()]).await;
        assert_eq!(text, "alphabeta");
        assert_eq!(terminal.unwrap().finish_reason, FinishReason::Stop);

        let reviewer_disagreement = format!(
            "{}{}{}",
            sse_lf(delta_for("msg_1", 0, 0, "part")),
            sse_lf(done_for("msg_1", 0, 0, "part two")),
            sse_lf(completed_output(
                vec![message_output("msg_1", "part two")],
                2,
                2
            ))
        );
        let (text, terminal) = collect_bytes(&[reviewer_disagreement.as_bytes()]).await;
        assert_eq!(text, "part");
        assert!(matches!(terminal, Err(ProviderError::InvalidResponse(_))));
    }

    #[tokio::test]
    async fn missing_parts_in_final_output_and_terminal_tool_or_refusal_items_fail() {
        let missing_in_final = format!(
            "{}{}",
            sse_lf(delta_for("msg_1", 0, 0, "text")),
            sse_lf(completed_output(vec![], 1, 1))
        );
        let (_, terminal) = collect_bytes(&[missing_in_final.as_bytes()]).await;
        assert!(matches!(terminal, Err(ProviderError::InvalidResponse(_))));

        let duplicate_done = format!(
            "{}{}{}",
            sse_lf(delta_for("msg_1", 0, 0, "a")),
            sse_lf(done_for("msg_1", 0, 0, "a")),
            sse_lf(done_for("msg_1", 0, 0, "a"))
        );
        let (_, terminal) = collect_bytes(&[duplicate_done.as_bytes()]).await;
        assert!(matches!(terminal, Err(ProviderError::InvalidResponse(_))));

        let terminal_tool = sse_lf(completed_output(
            vec![
                json!({"type": "function_call", "id": "fc_1", "call_id": "call_1", "name": "run", "arguments": "{}"}),
            ],
            1,
            1,
        ));
        let (_, terminal) = collect_bytes(&[terminal_tool.as_bytes()]).await;
        assert_eq!(
            terminal.unwrap_err(),
            ProviderError::UnsupportedCapability("tool calls")
        );

        let refusal_only_final = sse_lf(completed_output(
            vec![json!({
                "id": "msg_r", "type": "message", "role": "assistant", "status": "completed",
                "content": [{"type": "refusal", "refusal": "cannot comply"}]
            })],
            1,
            1,
        ));
        let (_, terminal) = collect_bytes(&[refusal_only_final.as_bytes()]).await;
        assert_eq!(
            terminal.unwrap_err(),
            ProviderError::UnsupportedCapability("refusal output")
        );

        let malformed_refusal = sse_lf(json!({"type": "response.refusal.delta"}));
        let (_, terminal) = collect_bytes(&[malformed_refusal.as_bytes()]).await;
        assert!(matches!(terminal, Err(ProviderError::InvalidResponse(_))));
    }

    #[tokio::test]
    async fn metadata_limits_bound_long_ids_many_parts_and_cumulative_identifier_bytes() {
        let long_id = "x".repeat(MAX_ITEM_ID_BYTES + 1);
        let oversized_id_events = [
            sse_lf(delta_for(&long_id, 0, 0, "")),
            sse_lf(done_for(&long_id, 0, 0, "")),
            sse_lf(json!({
                "type": "response.content_part.done", "item_id": long_id, "output_index": 0, "content_index": 0,
                "part": {"type": "output_text", "text": ""}
            })),
            sse_lf(json!({
                "type": "response.output_item.done", "output_index": 0,
                "item": {"id": long_id, "type": "message", "content": []}
            })),
            sse_lf(completed_output(
                vec![json!({"id": long_id, "type": "message", "content": []})],
                1,
                0,
            )),
        ];
        for event in oversized_id_events {
            let (tx, _rx) = StreamDeltaSender::channel(16);
            let mut decoder = SseDecoder::new(true);
            assert!(decoder.push(event.as_bytes(), &tx).await.is_err());
            assert!(decoder.parts.is_empty());
            assert_eq!(decoder.part_metadata_bytes, 0);
            assert_eq!(decoder.text_bytes, 0);
        }

        let reviewer_128kib_id = "k".repeat(128 * 1024);
        let reviewer_record = sse_lf(done_for(&reviewer_128kib_id, 0, 0, ""));
        let (tx, _rx) = StreamDeltaSender::channel(16);
        let mut decoder = SseDecoder::new(true);
        let reviewer_error = decoder.push(reviewer_record.as_bytes(), &tx).await;
        assert!(matches!(
            reviewer_error,
            Err(ProviderError::InvalidResponse(_))
        ));
        assert!(decoder.parts.is_empty());
        assert_eq!(decoder.part_metadata_bytes, 0);
        assert_eq!(decoder.text_bytes, 0);

        let mut distinct_valid_ids = String::new();
        for i in 0..64 {
            distinct_valid_ids.push_str(&sse_lf(done_for(&format!("{i:0128}"), i, 0, "")));
        }
        let (tx, _rx) = StreamDeltaSender::channel(1024);
        let mut decoder = SseDecoder::new(true);
        decoder
            .push(distinct_valid_ids.as_bytes(), &tx)
            .await
            .unwrap();
        assert_eq!(decoder.parts.len(), 64);
        assert_eq!(decoder.part_metadata_bytes, 64 * 128);
        assert_eq!(decoder.text_bytes, 0);

        let mut cumulative = String::new();
        let per_id = MAX_ITEM_ID_BYTES;
        let count_over_budget = MAX_PART_METADATA_BYTES / per_id + 1;
        for i in 0..count_over_budget {
            let output_index = (i / MAX_CONTENT_PARTS_PER_ITEM) as u64;
            let content_index = (i % MAX_CONTENT_PARTS_PER_ITEM) as u64;
            let mut id = format!("item_{output_index}");
            while id.len() < per_id {
                id.push('x');
            }
            cumulative.push_str(&sse_lf(done_for(&id, output_index, content_index, "")));
        }
        let (tx, _rx) = StreamDeltaSender::channel(4096);
        let mut decoder = SseDecoder::new(true);
        let mut cumulative_error = None;
        for chunk in cumulative.as_bytes().chunks(8192) {
            if let Err(error) = decoder.push(chunk, &tx).await {
                cumulative_error = Some(error);
                break;
            }
        }
        assert_eq!(
            cumulative_error,
            Some(ProviderError::InvalidResponse(
                "part identifier metadata exceeds byte limit"
            ))
        );
        assert!(decoder.part_metadata_bytes <= MAX_PART_METADATA_BYTES);
        assert_eq!(decoder.text_bytes, 0);

        let mut many_parts = String::new();
        let mut part_index = 0usize;
        while part_index <= MAX_TRACKED_PARTS {
            let output_index = (part_index / MAX_CONTENT_PARTS_PER_ITEM) as u64;
            let content_index = (part_index % MAX_CONTENT_PARTS_PER_ITEM) as u64;
            many_parts.push_str(&sse_lf(done_for(
                &format!("p{output_index}"),
                output_index,
                content_index,
                "",
            )));
            part_index += 1;
        }
        let (tx, _rx) = StreamDeltaSender::channel(4096);
        let mut decoder = SseDecoder::new(true);
        let mut parts_error = None;
        for chunk in many_parts.as_bytes().chunks(8192) {
            if let Err(error) = decoder.push(chunk, &tx).await {
                parts_error = Some(error);
                break;
            }
        }
        assert_eq!(
            parts_error,
            Some(ProviderError::InvalidResponse(
                "unique content part count exceeds limit"
            ))
        );
        assert!(decoder.parts.len() <= MAX_TRACKED_PARTS);

        let mut many_outputs = String::new();
        for output_index in 0..=MAX_OUTPUT_ITEMS {
            many_outputs.push_str(&sse_lf(done_for(
                &format!("out_{output_index}"),
                output_index as u64,
                0,
                "",
            )));
        }
        let (tx, _rx) = StreamDeltaSender::channel(4096);
        let mut decoder = SseDecoder::new(true);
        let mut outputs_error = None;
        for chunk in many_outputs.as_bytes().chunks(8192) {
            if let Err(error) = decoder.push(chunk, &tx).await {
                outputs_error = Some(error);
                break;
            }
        }
        assert!(matches!(
            outputs_error,
            Some(ProviderError::InvalidResponse(_))
        ));
        assert!(decoder.output_part_counts.len() <= MAX_OUTPUT_ITEMS);
    }

    #[tokio::test]
    async fn finalized_parts_and_items_freeze_text_and_flat_order_must_match_output() {
        let after_content_part_done = format!(
            "{}{}{}{}",
            sse_lf(delta_for("msg_1", 0, 0, "a")),
            sse_lf(json!({
                "type": "response.content_part.done", "item_id": "msg_1", "output_index": 0, "content_index": 0,
                "part": {"type": "output_text", "text": "a"}
            })),
            sse_lf(delta_for("msg_1", 0, 0, "b")),
            sse_lf(completed_output(vec![message_output("msg_1", "ab")], 1, 2)),
        );
        let (text, terminal) = collect_bytes(&[after_content_part_done.as_bytes()]).await;
        assert_eq!(text, "a");
        assert!(matches!(terminal, Err(ProviderError::InvalidResponse(_))));

        let item_done = json!({
            "type": "response.output_item.done", "output_index": 0, "item": message_output("msg_1", "a")
        });
        let after_item_done_same_part = format!(
            "{}{}{}{}",
            sse_lf(delta_for("msg_1", 0, 0, "a")),
            sse_lf(item_done.clone()),
            sse_lf(delta_for("msg_1", 0, 0, "b")),
            sse_lf(completed_output(vec![message_output("msg_1", "ab")], 1, 2)),
        );
        let (_, terminal) = collect_bytes(&[after_item_done_same_part.as_bytes()]).await;
        assert!(matches!(terminal, Err(ProviderError::InvalidResponse(_))));

        let after_item_done_other_part = format!(
            "{}{}{}",
            sse_lf(delta_for("msg_1", 0, 0, "a")),
            sse_lf(item_done.clone()),
            sse_lf(delta_for("msg_1", 0, 1, "b")),
        );
        let (_, terminal) = collect_bytes(&[after_item_done_other_part.as_bytes()]).await;
        assert!(matches!(terminal, Err(ProviderError::InvalidResponse(_))));

        let duplicate_item_done = format!("{}{}", sse_lf(item_done.clone()), sse_lf(item_done));
        let (_, terminal) = collect_bytes(&[duplicate_item_done.as_bytes()]).await;
        assert!(matches!(terminal, Err(ProviderError::InvalidResponse(_))));

        let out_of_order = format!(
            "{}{}{}{}",
            sse_lf(delta_for("msg_0", 0, 0, "A")),
            sse_lf(delta_for("msg_1", 1, 0, "X")),
            sse_lf(delta_for("msg_0", 0, 0, "B")),
            sse_lf(completed_output(
                vec![message_output("msg_0", "AB"), message_output("msg_1", "X")],
                1,
                3
            )),
        );
        let (text, terminal) = collect_bytes(&[out_of_order.as_bytes()]).await;
        assert_eq!(text, "AX");
        assert!(matches!(terminal, Err(ProviderError::InvalidResponse(_))));

        let normal_sequence = format!(
            "{}{}{}{}{}{}",
            sse_lf(
                json!({"type": "response.output_item.added", "output_index": 0, "item": {"id": "msg_1", "type": "message", "content": []}})
            ),
            sse_lf(delta_for("msg_1", 0, 0, "ok")),
            sse_lf(done_for("msg_1", 0, 0, "ok")),
            sse_lf(
                json!({"type": "response.content_part.done", "item_id": "msg_1", "output_index": 0, "content_index": 0, "part": {"type": "output_text", "text": "ok"}})
            ),
            sse_lf(
                json!({"type": "response.output_item.done", "output_index": 0, "item": message_output("msg_1", "ok")})
            ),
            sse_lf(completed_output(vec![message_output("msg_1", "ok")], 1, 1)),
        );
        let (text, terminal) = collect_bytes(&[normal_sequence.as_bytes()]).await;
        assert_eq!(text, "ok");
        assert_eq!(terminal.unwrap().finish_reason, FinishReason::Stop);
    }

    #[tokio::test]
    async fn output_item_types_are_classified_and_reasoning_metadata_is_benign() {
        let mcp_completed =
            sse_lf(json!({"type": "response.mcp_list_tools.completed", "item_id": "mcp_1"}));
        let mcp_terminal = format!(
            "{}{}",
            mcp_completed,
            sse_lf(completed_output(
                vec![json!({"type": "mcp_list_tools", "id": "mcp_1", "tools": []})],
                1,
                1
            ))
        );
        let (_, terminal) = collect_bytes(&[mcp_terminal.as_bytes()]).await;
        assert_eq!(
            terminal.unwrap_err(),
            ProviderError::UnsupportedCapability("tool calls")
        );

        let mcp_item_done = sse_lf(json!({
            "type": "response.output_item.done", "output_index": 0,
            "item": {"type": "mcp_list_tools", "id": "mcp_1", "tools": []}
        }));
        let (_, terminal) = collect_bytes(&[mcp_item_done.as_bytes()]).await;
        assert_eq!(
            terminal.unwrap_err(),
            ProviderError::UnsupportedCapability("tool calls")
        );

        let unknown_terminal_item = sse_lf(completed_output(
            vec![json!({"type": "vendor_custom_output", "id": "x1"})],
            1,
            1,
        ));
        let (_, terminal) = collect_bytes(&[unknown_terminal_item.as_bytes()]).await;
        assert_eq!(
            terminal.unwrap_err(),
            ProviderError::UnsupportedCapability("unsupported output item")
        );

        let reasoning_then_text = format!(
            "{}{}{}",
            sse_lf(json!({"type": "response.reasoning_summary_text.delta", "delta": "hidden"})),
            sse_lf(delta_for("msg_1", 1, 0, "answer")),
            sse_lf(completed_output(
                vec![
                    json!({"type": "reasoning", "id": "rs_1", "summary": []}),
                    message_output("msg_1", "answer")
                ],
                4,
                2
            )),
        );
        let (text, terminal) = collect_bytes(&[reasoning_then_text.as_bytes()]).await;
        assert_eq!(text, "answer");
        assert_eq!(terminal.unwrap().finish_reason, FinishReason::Stop);
    }

    #[tokio::test]
    async fn tracked_items_cannot_disappear_or_change_identity_in_terminal_output() {
        let empty_item_done = sse_lf(json!({
            "type": "response.output_item.done", "output_index": 0,
            "item": message_output("msg_a", "")
        }));
        let omitted = format!(
            "{}{}",
            empty_item_done,
            sse_lf(completed_output(vec![], 1, 1))
        );
        let (_, terminal) = collect_bytes(&[omitted.as_bytes()]).await;
        assert_eq!(
            terminal.unwrap_err(),
            ProviderError::InvalidResponse(
                "tracked or finalized item is missing from terminal output"
            )
        );

        for replacement in [
            message_output("msg_b", ""),
            json!({"type": "reasoning", "id": "msg_a", "summary": []}),
        ] {
            let replaced = format!(
                "{}{}",
                empty_item_done,
                sse_lf(completed_output(vec![replacement], 1, 1))
            );
            let (_, terminal) = collect_bytes(&[replaced.as_bytes()]).await;
            assert!(matches!(terminal, Err(ProviderError::InvalidResponse(_))));
        }

        let text_vs_reasoning_conflict = format!(
            "{}{}{}{}",
            sse_lf(delta_for("msg_synthetic", 0, 0, "a")),
            sse_lf(json!({
                "type": "response.output_item.done", "output_index": 0,
                "item": {"type": "reasoning", "id": "rs_other", "summary": []}
            })),
            sse_lf(completed_output(
                vec![message_output("msg_synthetic", "a")],
                1,
                1
            )),
            "data: [DONE]\n\n"
        );
        let (text, terminal) = collect_bytes(&[text_vs_reasoning_conflict.as_bytes()]).await;
        assert_eq!(text, "a");
        assert!(matches!(terminal, Err(ProviderError::InvalidResponse(_))));

        let reasoning_added_then_message_delta = format!(
            "{}{}{}",
            sse_lf(json!({
                "type": "response.output_item.added", "output_index": 0,
                "item": {"type": "reasoning", "id": "rs_1", "summary": []}
            })),
            sse_lf(delta_for("msg_x", 0, 0, "a")),
            sse_lf(completed_output(vec![message_output("msg_x", "a")], 1, 1)),
        );
        let (_, terminal) = collect_bytes(&[reasoning_added_then_message_delta.as_bytes()]).await;
        assert!(matches!(terminal, Err(ProviderError::InvalidResponse(_))));

        let cross_index_reuse = format!(
            "{}{}",
            sse_lf(delta_for("msg_dup", 0, 0, "a")),
            sse_lf(delta_for("msg_dup", 1, 0, "b")),
        );
        let (_, terminal) = collect_bytes(&[cross_index_reuse.as_bytes()]).await;
        assert_eq!(
            terminal.unwrap_err(),
            ProviderError::InvalidResponse("item id reused at another output index")
        );

        let valid_reasoning_plus_messages = format!(
            "{}{}{}{}{}{}{}{}",
            sse_lf(
                json!({"type": "response.output_item.added", "output_index": 0, "item": {"type": "reasoning", "id": "rs_1", "summary": []}})
            ),
            sse_lf(
                json!({"type": "response.reasoning_summary_text.delta", "item_id": "rs_1", "output_index": 0, "summary_index": 0, "delta": "plan"})
            ),
            sse_lf(
                json!({"type": "response.output_item.done", "output_index": 0, "item": {"type": "reasoning", "id": "rs_1", "summary": []}})
            ),
            sse_lf(
                json!({"type": "response.output_item.added", "output_index": 1, "item": {"id": "msg_1", "type": "message", "content": []}})
            ),
            sse_lf(delta_for("msg_1", 1, 0, "hi")),
            sse_lf(
                json!({"type": "response.output_item.done", "output_index": 1, "item": message_output("msg_1", "hi")})
            ),
            sse_lf(
                json!({"type": "response.output_item.added", "output_index": 2, "item": {"type": "reasoning", "summary": []}})
            ),
            sse_lf(completed_output(
                vec![
                    json!({"type": "reasoning", "id": "rs_1", "summary": []}),
                    message_output("msg_1", "hi"),
                    json!({"type": "reasoning", "summary": []})
                ],
                5,
                3
            )),
        );
        let (text, terminal) = collect_bytes(&[valid_reasoning_plus_messages.as_bytes()]).await;
        assert_eq!(text, "hi");
        assert_eq!(terminal.unwrap().finish_reason, FinishReason::Stop);
    }

    #[tokio::test]
    async fn known_tool_stream_events_fail_immediately_without_relying_on_terminal_items() {
        let tool_events = [
            "response.mcp_list_tools.completed",
            "response.mcp_list_tools.in_progress",
            "response.mcp_list_tools.failed",
            "response.mcp_call_arguments.delta",
            "response.mcp_call_arguments.done",
            "response.mcp_call.completed",
            "response.mcp_call.failed",
            "response.mcp_call.in_progress",
            "response.web_search_call.in_progress",
            "response.web_search_call.searching",
            "response.web_search_call.completed",
            "response.file_search_call.in_progress",
            "response.file_search_call.searching",
            "response.file_search_call.completed",
            "response.code_interpreter_call.in_progress",
            "response.code_interpreter_call.interpreting",
            "response.code_interpreter_call.completed",
            "response.code_interpreter_call_code.delta",
            "response.code_interpreter_call_code.done",
            "response.image_generation_call.in_progress",
            "response.image_generation_call.partial_image",
            "response.function_call_arguments.delta",
            "response.function_call_arguments.done",
            "response.custom_tool_call_input.delta",
            "response.shell_call_command.delta",
            "response.shell_call_output_content.done",
        ];
        for event_type in tool_events {
            let ev = sse_lf(json!({
                "type": event_type, "item_id": "call_1", "output_index": 0, "delta": "{}"
            }));
            for suffix in [
                String::new(),
                sse_lf(completed_output(vec![], 1, 0)),
                sse_lf(completed_output(vec![message_output("msg_1", "ok")], 1, 1)),
            ] {
                let body = format!("{ev}{suffix}");
                let (_, terminal) = collect_bytes(&[body.as_bytes()]).await;
                assert_eq!(
                    terminal.unwrap_err(),
                    ProviderError::UnsupportedCapability("tool calls"),
                    "{event_type} must fail before or without terminal item"
                );
            }
        }

        let benign_events = format!(
            "{}{}{}{}{}{}{}",
            sse_lf(json!({"type": "response.created", "response": {"status": "in_progress"}})),
            sse_lf(json!({"type": "response.queued", "response": {"status": "queued"}})),
            sse_lf(
                json!({"type": "response.reasoning_summary_part.added", "item_id": "rs_1", "output_index": 0, "summary_index": 0, "part": {"type": "summary_text", "text": ""}})
            ),
            sse_lf(
                json!({"type": "response.reasoning_text.delta", "item_id": "rs_1", "output_index": 0, "content_index": 0, "delta": "think"})
            ),
            sse_lf(
                json!({"type": "response.reasoning_text.delta", "item_id": "rs_1", "output_index": 0, "content_index": 0, "delta": "ing"})
            ),
            sse_lf(
                json!({"type": "response.output_text.annotation.added", "item_id": "msg_1", "output_index": 1, "content_index": 0, "annotation_index": 0})
            ),
            sse_lf(json!({"type": "vendor.unrelated_lifecycle", "payload": 1}))
        );
        let body = format!(
            "{benign_events}{}{}",
            sse_lf(delta_for("msg_1", 1, 0, "ok")),
            sse_lf(completed_output(
                vec![
                    json!({"type": "reasoning", "id": "rs_1", "summary": [], "content": [{"type": "reasoning_text", "text": "thinking"}]}),
                    message_output("msg_1", "ok")
                ],
                3,
                1
            )),
        );
        let (text, terminal) = collect_bytes(&[body.as_bytes()]).await;
        assert_eq!(text, "ok");
        assert_eq!(terminal.unwrap().finish_reason, FinishReason::Stop);
    }

    #[tokio::test]
    async fn refusal_stream_events_return_explicit_unsupported_output() {
        for event in [
            sse_lf(
                json!({"type":"response.refusal.delta","delta":"I cannot","item_id":"msg_r","output_index":0,"content_index":0}),
            ),
            sse_lf(
                json!({"type":"response.refusal.done","refusal":"I cannot help","item_id":"msg_r","output_index":0,"content_index":0}),
            ),
        ] {
            let (_, terminal) = collect_bytes(&[event.as_bytes()]).await;
            assert_eq!(
                terminal.unwrap_err(),
                ProviderError::UnsupportedCapability("refusal output")
            );
        }
    }

    fn reasoning_item(id: &str, text: &str) -> Value {
        json!({
            "type": "reasoning",
            "id": id,
            "summary": [],
            "content": [{"type": "reasoning_text", "text": text}],
        })
    }

    fn reasoning_delta(item_id: &str, output_index: u64, content_index: u64, delta: &str) -> Value {
        json!({
            "type": "response.reasoning_text.delta",
            "item_id": item_id,
            "output_index": output_index,
            "content_index": content_index,
            "delta": delta,
        })
    }

    fn reasoning_part_lifecycle_events(item_id: &str, text: &str) -> String {
        format!(
            "{}{}{}{}{}{}",
            sse_lf(json!({
                "type": "response.output_item.added", "output_index": 0,
                "item": {"type": "reasoning", "id": item_id, "summary": [], "content": []}
            })),
            sse_lf(json!({
                "type": "response.content_part.added", "item_id": item_id, "output_index": 0, "content_index": 0,
                "part": {"type": "reasoning_text", "text": ""}
            })),
            sse_lf(reasoning_delta(item_id, 0, 0, &text[..text.len() / 2])),
            sse_lf(reasoning_delta(item_id, 0, 0, &text[text.len() / 2..])),
            sse_lf(json!({
                "type": "response.reasoning_text.done", "item_id": item_id, "output_index": 0, "content_index": 0,
                "text": text
            })),
            sse_lf(json!({
                "type": "response.content_part.done", "item_id": item_id, "output_index": 0, "content_index": 0,
                "part": {"type": "reasoning_text", "text": text}
            })),
        )
    }

    #[tokio::test]
    async fn deepseek_reasoning_content_lifecycle_streams_only_answer_and_matches_terminal() {
        let reasoning_text = "先想🌊一下";
        let split_at = "先想".len();
        let events = vec![
            json!({"type": "response.created", "sequence_number": 0, "response": {"status": "in_progress"}}),
            json!({
                "type": "response.output_item.added", "output_index": 0, "sequence_number": 1,
                "item": {"type": "reasoning", "id": "rs_1", "summary": [], "content": []}
            }),
            json!({
                "type": "response.content_part.added", "item_id": "rs_1", "output_index": 0, "content_index": 0,
                "part": {"type": "reasoning_text", "text": ""}
            }),
            reasoning_delta("rs_1", 0, 0, &reasoning_text[..split_at]),
            reasoning_delta("rs_1", 0, 0, &reasoning_text[split_at..]),
            json!({
                "type": "response.reasoning_text.done", "item_id": "rs_1", "output_index": 0, "content_index": 0,
                "text": reasoning_text
            }),
            json!({
                "type": "response.content_part.done", "item_id": "rs_1", "output_index": 0, "content_index": 0,
                "part": {"type": "reasoning_text", "text": reasoning_text}
            }),
            json!({
                "type": "response.output_item.done", "output_index": 0,
                "item": reasoning_item("rs_1", reasoning_text)
            }),
            json!({
                "type": "response.output_item.added", "output_index": 1,
                "item": {"id": "msg_1", "type": "message", "role": "assistant", "content": []}
            }),
            json!({
                "type": "response.content_part.added", "item_id": "msg_1", "output_index": 1, "content_index": 0,
                "part": {"type": "output_text", "text": "", "annotations": []}
            }),
            delta_for("msg_1", 1, 0, "O"),
            delta_for("msg_1", 1, 0, "K"),
            done_for("msg_1", 1, 0, "OK"),
            json!({
                "type": "response.content_part.done", "item_id": "msg_1", "output_index": 1, "content_index": 0,
                "part": {"type": "output_text", "text": "OK", "annotations": []}
            }),
            json!({
                "type": "response.output_item.done", "output_index": 1,
                "item": message_output("msg_1", "OK")
            }),
            completed_output(
                vec![
                    reasoning_item("rs_1", reasoning_text),
                    message_output("msg_1", "OK"),
                ],
                11,
                29,
            ),
        ];
        let mut lifecycle: String = events.into_iter().map(sse_lf).collect();
        lifecycle.push_str("data: [DONE]\n\n");

        let bytes = lifecycle.as_bytes();
        for split in [0, 1, 17, 128, bytes.len() / 3, bytes.len() - 1, bytes.len()] {
            let (text, terminal) = collect_bytes(&[&bytes[..split], &bytes[split..]]).await;
            assert_eq!(text, "OK", "split at {split}");
            let completion = terminal.unwrap_or_else(|e| panic!("split {split} failed: {e}"));
            assert_eq!(completion.finish_reason, FinishReason::Stop);
            assert_eq!(
                completion.usage,
                Some(TokenUsage {
                    input_tokens: 11,
                    output_tokens: 29
                })
            );
        }

        let without_done_marker = lifecycle.strip_suffix("data: [DONE]\n\n").unwrap();
        let (text, terminal) = collect_bytes(&[without_done_marker.as_bytes()]).await;
        assert_eq!(text, "OK");
        assert!(terminal.is_ok());

        let empty_reasoning_with_unstreamed_empty_part = sse_lf(completed_output(
            vec![reasoning_item("rs_2", ""), message_output("msg_1", "hi")],
            2,
            3,
        ));
        let combined = format!(
            "{}{}",
            sse_lf(delta_for("msg_1", 1, 0, "hi")),
            empty_reasoning_with_unstreamed_empty_part
        );
        let (text, terminal) = collect_bytes(&[combined.as_bytes()]).await;
        assert_eq!(text, "hi");
        assert!(terminal.is_ok());
    }

    #[tokio::test]
    async fn reasoning_incomplete_without_visible_answer_and_multiple_parts_reconcile() {
        let mut body = String::new();
        for (content_index, text) in [(0u64, "alpha"), (1u64, "beta")] {
            body.push_str(&sse_lf(reasoning_delta("rs_1", 0, content_index, text)));
            body.push_str(&sse_lf(json!({
                "type": "response.content_part.done", "item_id": "rs_1", "output_index": 0, "content_index": content_index,
                "part": {"type": "reasoning_text", "text": text}
            })));
        }
        body.push_str(&sse_lf(json!({
            "type": "response.incomplete",
            "response": {
                "status": "incomplete",
                "incomplete_details": {"reason": "max_output_tokens"},
                "output": [{
                    "type": "reasoning", "id": "rs_1", "summary": [],
                    "content": [
                        {"type": "reasoning_text", "text": "alpha"},
                        {"type": "reasoning_text", "text": "beta"}
                    ]
                }],
                "usage": {"input_tokens": 12, "output_tokens": 64}
            }
        })));
        let (text, terminal) = collect_bytes(&[body.as_bytes()]).await;
        assert!(text.is_empty());
        let completion = terminal.unwrap();
        assert_eq!(completion.finish_reason, FinishReason::MaxTokens);
        assert_eq!(
            completion.usage,
            Some(TokenUsage {
                input_tokens: 12,
                output_tokens: 64
            })
        );
    }

    #[tokio::test]
    async fn reasoning_disagreement_omission_and_identity_confusion_fail_without_visible_leak() {
        let valid_prefix = reasoning_part_lifecycle_events("rs_1", "secret thought");
        let completed_with_wrong_reasoning = sse_lf(completed_output(
            vec![
                reasoning_item("rs_1", "different thought"),
                message_output("msg_1", "ok"),
            ],
            3,
            4,
        ));
        let omitted_reasoning_content = sse_lf(completed_output(
            vec![
                json!({"type": "reasoning", "id": "rs_1", "summary": []}),
                message_output("msg_1", "ok"),
            ],
            3,
            4,
        ));
        let unstreamed_reasoning = sse_lf(completed_output(
            vec![reasoning_item("rs_never", "not streamed")],
            1,
            1,
        ));

        for tail in [completed_with_wrong_reasoning, omitted_reasoning_content] {
            let body = format!("{valid_prefix}{tail}");
            let (text, terminal) = collect_bytes(&[body.as_bytes()]).await;
            assert!(text.is_empty());
            assert!(matches!(terminal, Err(ProviderError::InvalidResponse(_))));
        }

        let (text, terminal) = collect_bytes(&[unstreamed_reasoning.as_bytes()]).await;
        assert!(text.is_empty());
        assert!(matches!(terminal, Err(ProviderError::InvalidResponse(_))));

        let bad_events = [
            sse_lf(json!({
                "type": "response.reasoning_text.done", "item_id": "rs_1", "output_index": 0, "content_index": 0,
                "text": "wrong"
            })),
            sse_lf(json!({
                "type": "response.content_part.done", "item_id": "rs_1", "output_index": 0, "content_index": 0,
                "part": {"type": "reasoning_text", "text": "wrong"}
            })),
            sse_lf(reasoning_delta("rs_1", 0, 0, "late")),
            sse_lf(json!({
                "type": "response.reasoning_text.done", "item_id": "rs_1", "output_index": 0, "content_index": 0,
                "text": "secret thought"
            })),
            sse_lf(
                json!({"type": "response.reasoning_text.delta", "item_id": "rs_1", "output_index": 0, "content_index": 0}),
            ),
            sse_lf(
                json!({"type": "response.reasoning_text.delta", "item_id": "rs_1", "output_index": 0, "content_index": 64, "delta": "x"}),
            ),
            sse_lf(json!({
                "type": "response.content_part.done", "item_id": "rs_1", "output_index": 0, "content_index": 0,
                "part": {"type": "reasoning_text", "text": "secret thought"}
            })),
            sse_lf(json!({
                "type": "response.output_item.done", "output_index": 0,
                "item": {"type": "reasoning", "id": "rs_1", "summary": [], "content": [{"type": "reasoning_text", "text": "secret thought"}]}
            })),
        ];
        for event in bad_events {
            let body = format!("{valid_prefix}{event}");
            let (text, terminal) = collect_bytes(&[body.as_bytes()]).await;
            assert!(text.is_empty());
            assert!(
                matches!(terminal, Err(ProviderError::InvalidResponse(_))),
                "expected InvalidResponse for {event}"
            );
        }

        let reasoning_part_on_message_item = sse_lf(json!({
            "type": "response.content_part.added", "item_id": "msg_1", "output_index": 0, "content_index": 0,
            "part": {"type": "reasoning_text", "text": ""}
        }));
        let message_item_added = sse_lf(json!({
            "type": "response.output_item.added", "output_index": 0,
            "item": {"id": "msg_1", "type": "message", "content": []}
        }));
        let (_, terminal) =
            collect_bytes(&[
                format!("{message_item_added}{reasoning_part_on_message_item}").as_bytes(),
            ])
            .await;
        assert!(matches!(terminal, Err(ProviderError::InvalidResponse(_))));

        let text_delta_on_reasoning_item = format!(
            "{}{}",
            sse_lf(json!({
                "type": "response.output_item.added", "output_index": 0,
                "item": {"type": "reasoning", "id": "rs_1", "summary": []}
            })),
            sse_lf(delta_for("rs_1", 0, 0, "leak")),
        );
        let (text, terminal) = collect_bytes(&[text_delta_on_reasoning_item.as_bytes()]).await;
        assert!(text.is_empty());
        assert!(matches!(terminal, Err(ProviderError::InvalidResponse(_))));

        let reasoning_output_text_part = sse_lf(completed_output(
            vec![json!({
                "type": "reasoning", "id": "rs_1", "summary": [],
                "content": [{"type": "output_text", "text": ""}]
            })],
            1,
            1,
        ));
        let (_, terminal) = collect_bytes(&[reasoning_output_text_part.as_bytes()]).await;
        assert!(matches!(terminal, Err(ProviderError::InvalidResponse(_))));

        let completed_first = sse_lf(completed_output(
            vec![json!({"type": "reasoning", "id": "rs_1", "summary": []})],
            1,
            1,
        ));
        let after_terminal = format!(
            "{}{}",
            completed_first,
            sse_lf(reasoning_delta("rs_1", 0, 0, "late"))
        );
        let (_, terminal) = collect_bytes(&[after_terminal.as_bytes()]).await;
        assert!(matches!(
            terminal,
            Err(ProviderError::InvalidResponse(
                "output event arrived after terminal event"
            ))
        ));
    }

    #[tokio::test]
    async fn reasoning_metadata_and_byte_bounds_are_enforced_independently_of_visible_text() {
        let long_id = "r".repeat(MAX_ITEM_ID_BYTES + 1);
        let long_id_event = sse_lf(reasoning_delta(&long_id, 0, 0, "x"));
        let (tx, _rx) = StreamDeltaSender::channel(16);
        let mut decoder = SseDecoder::new(true);
        assert!(decoder.push(long_id_event.as_bytes(), &tx).await.is_err());
        assert!(decoder.parts.is_empty());
        assert_eq!(decoder.part_metadata_bytes, 0);
        assert_eq!(decoder.reasoning_bytes, 0);
        assert_eq!(decoder.text_bytes, 0);

        let mut decoder = SseDecoder::new(true);
        let mut reasoning_body = String::new();
        let piece = "x".repeat(64 * 1024);
        for _ in 0..(MAX_STREAM_OUTPUT_BYTES / piece.len()) {
            reasoning_body.push_str(&sse_lf(reasoning_delta("rs_big", 0, 0, &piece)));
        }
        for chunk in reasoning_body.as_bytes().chunks(32 * 1024) {
            assert!(!decoder.push(chunk, &tx).await.unwrap());
        }
        assert_eq!(decoder.reasoning_bytes, MAX_STREAM_OUTPUT_BYTES);
        assert_eq!(decoder.text_bytes, 0);

        let overflow = sse_lf(reasoning_delta("rs_big", 0, 0, "y"));
        let error = decoder.push(overflow.as_bytes(), &tx).await.unwrap_err();
        assert_eq!(
            error,
            ProviderError::InvalidResponse("stream reasoning text exceeds byte limit")
        );
        assert_eq!(decoder.reasoning_bytes, MAX_STREAM_OUTPUT_BYTES);
        assert_eq!(decoder.text_bytes, 0);

        let (text, terminal) = collect_bytes(&[long_id_event.as_bytes()]).await;
        assert!(text.is_empty());
        assert!(matches!(terminal, Err(ProviderError::InvalidResponse(_))));
    }
}
