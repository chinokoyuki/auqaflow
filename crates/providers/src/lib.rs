mod registry;

pub use registry::{ProviderAdapterFactory, ProviderRegistry, ProviderRegistryError};

use std::sync::{Mutex, MutexGuard};

use auqaflow_core::{
    Credential, FinishReason, Message, ModelRequest, ModelResponse, Provider, ProviderError, Role,
    TokenUsage,
};

enum MockBehavior {
    Echo,
    Fail(ProviderError),
}

pub struct MockProvider {
    behavior: MockBehavior,
    received: Mutex<Vec<ModelRequest>>,
}

impl MockProvider {
    pub fn new() -> Self {
        Self {
            behavior: MockBehavior::Echo,
            received: Mutex::new(Vec::new()),
        }
    }

    pub fn failing(error: ProviderError) -> Self {
        Self {
            behavior: MockBehavior::Fail(error),
            received: Mutex::new(Vec::new()),
        }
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
}

fn word_count(text: &str) -> u32 {
    u32::try_from(text.split_whitespace().count()).unwrap_or(u32::MAX)
}
