mod openai_responses;
mod registry;

pub use openai_responses::{
    MAX_CONTENT_PARTS_PER_ITEM, MAX_ITEM_ID_BYTES, MAX_OUTPUT_ITEMS, MAX_PART_METADATA_BYTES,
    MAX_REQUEST_BODY_BYTES, MAX_SSE_RECORD_BYTES, MAX_STREAM_EVENTS, MAX_STREAM_OUTPUT_BYTES,
    MAX_TRACKED_PARTS, OpenAiResponsesAdapterFactory, OpenAiResponsesProvider,
    responses_adapter_capabilities,
};
pub use registry::{
    ProviderAdapterFactory, ProviderRegistry, ProviderRegistryError, mock_adapter_capabilities,
};

use std::sync::{Mutex, MutexGuard};
use std::time::Duration;

use auqaflow_core::{
    Credential, FinishReason, Message, ModelCapabilities, ModelRequest, ModelResponse, Provider,
    ProviderError, ProviderStream, Role, TokenUsage,
};

enum MockBehavior {
    Echo,
    Fail(ProviderError),
}

pub struct MockProvider {
    behavior: MockBehavior,
    stream_chunk_bytes: usize,
    stream_step_delay: Duration,
    streaming_enabled: bool,
    usage_enabled: bool,
    received: Mutex<Vec<ModelRequest>>,
}

impl MockProvider {
    pub fn new() -> Self {
        Self {
            behavior: MockBehavior::Echo,
            stream_chunk_bytes: 8,
            stream_step_delay: Duration::ZERO,
            streaming_enabled: true,
            usage_enabled: true,
            received: Mutex::new(Vec::new()),
        }
    }

    pub fn failing(error: ProviderError) -> Self {
        Self {
            behavior: MockBehavior::Fail(error),
            stream_chunk_bytes: 8,
            stream_step_delay: Duration::ZERO,
            streaming_enabled: true,
            usage_enabled: true,
            received: Mutex::new(Vec::new()),
        }
    }

    pub fn with_stream_options(mut self, chunk_bytes: usize, step_delay: Duration) -> Self {
        self.stream_chunk_bytes = chunk_bytes.max(1);
        self.stream_step_delay = step_delay;
        self
    }

    pub fn with_streaming_enabled(mut self, enabled: bool) -> Self {
        self.streaming_enabled = enabled;
        self
    }

    pub fn with_usage_enabled(mut self, enabled: bool) -> Self {
        self.usage_enabled = enabled;
        self
    }

    pub fn received_requests(&self) -> Vec<ModelRequest> {
        self.lock_received().clone()
    }

    fn lock_received(&self) -> MutexGuard<'_, Vec<ModelRequest>> {
        self.received
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn echo_response(request: &ModelRequest) -> Result<ModelResponse, ProviderError> {
        let prompt = request
            .messages
            .iter()
            .rev()
            .find(|message| message.role == Role::User)
            .map(|message| message.content.as_str())
            .ok_or_else(|| {
                ProviderError::InvalidRequest("mock provider requires a user message".to_owned())
            })?;

        let input_tokens = request
            .messages
            .iter()
            .map(|message| word_count(&message.content))
            .sum();
        let output = format!("mock: {prompt}");
        let output_tokens = word_count(&output);

        Ok(ModelResponse {
            message: Message::assistant(output),
            finish_reason: FinishReason::Stop,
            usage: TokenUsage {
                input_tokens,
                output_tokens,
            },
        })
    }

    fn chunks(&self, text: &str) -> Vec<String> {
        let mut result = Vec::new();
        let mut start = 0;
        while start < text.len() {
            let mut end = (start + self.stream_chunk_bytes).min(text.len());
            while !text.is_char_boundary(end) {
                end -= 1;
            }
            if end == start {
                end = text[start..]
                    .char_indices()
                    .nth(1)
                    .map_or(text.len(), |(offset, _)| start + offset);
            }
            result.push(text[start..end].to_owned());
            start = end;
        }
        result
    }
}

impl Default for MockProvider {
    fn default() -> Self {
        Self::new()
    }
}

impl Provider for MockProvider {
    fn complete(
        &self,
        request: &ModelRequest,
        _credential: Option<&Credential>,
    ) -> Result<ModelResponse, ProviderError> {
        match &self.behavior {
            MockBehavior::Echo => {
                self.lock_received().push(request.clone());
                Self::echo_response(request)
            }
            MockBehavior::Fail(error) => Err(error.clone()),
        }
    }

    fn stream(&self, request: ModelRequest) -> ProviderStream {
        if !self.streaming_enabled {
            return ProviderStream::immediate_error(ProviderError::UnsupportedCapability(
                "streaming",
            ));
        }
        if let MockBehavior::Fail(error) = &self.behavior {
            return ProviderStream::immediate_error(error.clone());
        }
        let response = match Self::echo_response(&request) {
            Ok(response) => response,
            Err(error) => return ProviderStream::immediate_error(error),
        };
        self.lock_received().push(request);
        let chunks = self.chunks(&response.message.content);
        let delay = self.stream_step_delay;
        let usage = if self.usage_enabled {
            Some(response.usage)
        } else {
            None
        };

        ProviderStream::spawn(16, move |tx, _cancel| async move {
            for (index, chunk) in chunks.into_iter().enumerate() {
                if index > 0 && !delay.is_zero() {
                    tokio::time::sleep(delay).await;
                }
                tx.send_text(chunk).await.map_err(|_| {
                    ProviderError::Unavailable("mock stream consumer closed".to_owned())
                })?;
            }
            Ok(auqaflow_core::StreamCompletion {
                finish_reason: FinishReason::Stop,
                usage,
            })
        })
    }

    fn capabilities(&self) -> ModelCapabilities {
        ModelCapabilities {
            streaming: self.streaming_enabled,
            usage: self.usage_enabled,
            ..mock_adapter_capabilities()
        }
    }
}

fn word_count(text: &str) -> u32 {
    u32::try_from(text.split_whitespace().count()).unwrap_or(u32::MAX)
}
