use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;

use auqaflow_core::{BoundProfileCredential, ModelCapabilities, ProtocolFamily, Provider};

use crate::MockProvider;
use crate::openai_responses::OpenAiResponsesAdapterFactory;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProviderRegistryError {
    DuplicateRegistration(&'static str),
    ProtocolNotRegistered(&'static str),
    AdapterNotImplemented(&'static str),
    UnsupportedCapability(&'static str),
    MissingCredential,
    InvalidCredential,
    HttpClientUnavailable,
    InvalidSnapshot(&'static str),
}

impl fmt::Display for ProviderRegistryError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::DuplicateRegistration(p) => {
                write!(f, "provider protocol already registered: {p}")
            }
            Self::ProtocolNotRegistered(p) => write!(f, "provider protocol is not registered: {p}"),
            Self::AdapterNotImplemented(p) => {
                write!(
                    f,
                    "provider adapter is not implemented yet for protocol: {p}"
                )
            }
            Self::UnsupportedCapability(capability) => {
                write!(
                    f,
                    "provider adapter does not support capability: {capability}"
                )
            }
            Self::MissingCredential => {
                f.write_str("provider credential is required for this adapter")
            }
            Self::InvalidCredential => {
                f.write_str("provider credential cannot be used as an authorization header")
            }
            Self::HttpClientUnavailable => {
                f.write_str("provider HTTP client initialization failed")
            }
            Self::InvalidSnapshot(msg) => write!(f, "invalid validated profile snapshot: {msg}"),
        }
    }
}

impl std::error::Error for ProviderRegistryError {}

pub trait ProviderAdapterFactory: Send + Sync {
    fn protocol(&self) -> ProtocolFamily;
    fn is_implemented(&self) -> bool;
    fn capabilities(&self) -> ModelCapabilities {
        ModelCapabilities::default()
    }
    fn build(
        &self,
        binding: &BoundProfileCredential,
    ) -> Result<Arc<dyn Provider>, ProviderRegistryError>;
}

pub const fn mock_adapter_capabilities() -> ModelCapabilities {
    ModelCapabilities {
        streaming: true,
        tool_use: false,
        parallel_tool_calls: false,
        model_discovery: false,
        usage: true,
    }
}

struct MockAdapterFactory;

impl ProviderAdapterFactory for MockAdapterFactory {
    fn protocol(&self) -> ProtocolFamily {
        ProtocolFamily::Mock
    }

    fn is_implemented(&self) -> bool {
        true
    }

    fn capabilities(&self) -> ModelCapabilities {
        mock_adapter_capabilities()
    }

    fn build(
        &self,
        binding: &BoundProfileCredential,
    ) -> Result<Arc<dyn Provider>, ProviderRegistryError> {
        if binding.snapshot().model().trim().is_empty() {
            return Err(ProviderRegistryError::InvalidSnapshot(
                "model must be non-empty",
            ));
        }
        let capabilities = binding.snapshot().capabilities();
        Ok(Arc::new(
            MockProvider::new()
                .with_streaming_enabled(capabilities.streaming)
                .with_usage_enabled(capabilities.usage),
        ))
    }
}

struct PendingAdapterFactory {
    protocol: ProtocolFamily,
}

impl ProviderAdapterFactory for PendingAdapterFactory {
    fn protocol(&self) -> ProtocolFamily {
        self.protocol
    }

    fn is_implemented(&self) -> bool {
        false
    }

    fn build(
        &self,
        _binding: &BoundProfileCredential,
    ) -> Result<Arc<dyn Provider>, ProviderRegistryError> {
        Err(ProviderRegistryError::AdapterNotImplemented(
            self.protocol.as_str(),
        ))
    }
}

#[derive(Default)]
pub struct ProviderRegistry {
    factories: HashMap<ProtocolFamily, Arc<dyn ProviderAdapterFactory>>,
}

impl fmt::Debug for ProviderRegistry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ProviderRegistry")
            .field("registered_protocols", &self.factories.len())
            .finish()
    }
}

impl ProviderRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn builtin() -> Self {
        let mut registry = Self::new();
        for protocol in ProtocolFamily::ALL {
            let factory: Arc<dyn ProviderAdapterFactory> = match protocol {
                ProtocolFamily::Mock => Arc::new(MockAdapterFactory),
                ProtocolFamily::OpenAiResponses => Arc::new(OpenAiResponsesAdapterFactory::new()),
                _ => Arc::new(PendingAdapterFactory { protocol }),
            };
            registry
                .register(factory)
                .expect("builtin protocol families are unique");
        }
        registry
    }

    pub fn register(
        &mut self,
        factory: Arc<dyn ProviderAdapterFactory>,
    ) -> Result<(), ProviderRegistryError> {
        let protocol = factory.protocol();
        if self.factories.contains_key(&protocol) {
            return Err(ProviderRegistryError::DuplicateRegistration(
                protocol.as_str(),
            ));
        }
        self.factories.insert(protocol, factory);
        Ok(())
    }

    pub fn is_implemented(&self, protocol: ProtocolFamily) -> bool {
        self.factories
            .get(&protocol)
            .is_some_and(|factory| factory.is_implemented())
    }

    pub fn adapter_capabilities(
        &self,
        protocol: ProtocolFamily,
    ) -> Result<ModelCapabilities, ProviderRegistryError> {
        let factory =
            self.factories
                .get(&protocol)
                .ok_or(ProviderRegistryError::ProtocolNotRegistered(
                    protocol.as_str(),
                ))?;
        if !factory.is_implemented() {
            return Err(ProviderRegistryError::AdapterNotImplemented(
                protocol.as_str(),
            ));
        }
        Ok(factory.capabilities())
    }

    pub fn require_capabilities(
        &self,
        protocol: ProtocolFamily,
        required: ModelCapabilities,
    ) -> Result<(), ProviderRegistryError> {
        let supported = self.adapter_capabilities(protocol)?;
        let unsupported = if required.streaming && !supported.streaming {
            Some("streaming")
        } else if required.tool_use && !supported.tool_use {
            Some("tool_use")
        } else if required.parallel_tool_calls && !supported.parallel_tool_calls {
            Some("parallel_tool_calls")
        } else if required.model_discovery && !supported.model_discovery {
            Some("model_discovery")
        } else if required.usage && !supported.usage {
            Some("usage")
        } else {
            None
        };
        match unsupported {
            Some(capability) => Err(ProviderRegistryError::UnsupportedCapability(capability)),
            None => Ok(()),
        }
    }

    pub fn build_for_binding(
        &self,
        binding: &BoundProfileCredential,
    ) -> Result<Arc<dyn Provider>, ProviderRegistryError> {
        let protocol = binding.snapshot().protocol();
        let factory =
            self.factories
                .get(&protocol)
                .ok_or(ProviderRegistryError::ProtocolNotRegistered(
                    protocol.as_str(),
                ))?;
        if !factory.is_implemented() {
            return Err(ProviderRegistryError::AdapterNotImplemented(
                protocol.as_str(),
            ));
        }
        factory.build(binding)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use auqaflow_core::{
        Credential, ModelCapabilityOverrides, ModelRequest, NewProfile, normalize_base_url,
    };

    use super::*;

    fn snapshot_for(protocol: ProtocolFamily) -> auqaflow_core::ValidatedProfileSnapshot {
        auqaflow_core::ProviderProfile {
            id: "p-test".to_owned(),
            protocol,
            base_url: normalize_base_url("https://api.example.com/v1").unwrap(),
            model: "manual-model".to_owned(),
            timeout_ms: 60_000,
            capability_overrides: ModelCapabilityOverrides::default(),
            credential_ref: None,
            credential_base_url: None,
            revision: "rev-1".to_owned(),
            created_at_ms: 1,
            updated_at_ms: 1,
        }
        .snapshot()
    }

    struct RecordingFactory {
        seen: Arc<Mutex<Vec<(String, String)>>>,
    }

    impl ProviderAdapterFactory for RecordingFactory {
        fn protocol(&self) -> ProtocolFamily {
            ProtocolFamily::Mock
        }

        fn is_implemented(&self) -> bool {
            true
        }

        fn capabilities(&self) -> ModelCapabilities {
            mock_adapter_capabilities()
        }

        fn build(
            &self,
            binding: &BoundProfileCredential,
        ) -> Result<Arc<dyn Provider>, ProviderRegistryError> {
            let secret = binding
                .credential()
                .map_or("", Credential::expose_secret)
                .to_owned();
            self.seen
                .lock()
                .unwrap()
                .push((binding.snapshot().base_url().to_owned(), secret));
            Ok(Arc::new(MockProvider::new()))
        }
    }

    #[test]
    fn builtin_registry_matches_domain_labels_and_rejects_duplicates() {
        let mut registry = ProviderRegistry::builtin();
        for family in ProtocolFamily::ALL {
            assert_eq!(
                registry.is_implemented(family),
                family.adapter_implemented()
            );
        }

        let dup = registry.register(Arc::new(MockAdapterFactory)).unwrap_err();
        assert_eq!(dup, ProviderRegistryError::DuplicateRegistration("mock"));
    }

    #[test]
    fn factory_receives_snapshot_and_matching_credential_together() {
        let seen = Arc::new(Mutex::new(Vec::new()));
        let mut registry2 = ProviderRegistry::new();
        registry2
            .register(Arc::new(RecordingFactory { seen: seen.clone() }))
            .unwrap();

        let snapshot = snapshot_for(ProtocolFamily::Mock);
        let binding = BoundProfileCredential::new(
            snapshot,
            Some(Credential::new("sk-synthetic-paired-credential")),
        );
        let provider = registry2.build_for_binding(&binding).unwrap();
        let response = provider
            .complete(
                &ModelRequest {
                    model: "manual-model".to_owned(),
                    messages: vec![auqaflow_core::Message::user("hello")],
                    max_output_tokens: None,
                },
                None,
            )
            .unwrap();
        assert_eq!(response.message.content, "mock: hello");
        assert_eq!(
            seen.lock().unwrap().as_slice(),
            &[(
                "https://api.example.com/v1".to_owned(),
                "sk-synthetic-paired-credential".to_owned()
            )]
        );
        let debug = format!("{binding:?}");
        assert!(!debug.contains("sk-synthetic-paired-credential"));
    }

    #[test]
    fn unimplemented_adapters_never_fall_back_or_echo_secret() {
        let registry = ProviderRegistry::builtin();
        for family in [
            ProtocolFamily::OpenAiChat,
            ProtocolFamily::AnthropicMessages,
            ProtocolFamily::GeminiGenerateContent,
        ] {
            let snapshot = snapshot_for(family);
            let binding = BoundProfileCredential::new(
                snapshot,
                Some(Credential::new("sk-synthetic-registry-canary-7788")),
            );
            let err = registry
                .build_for_binding(&binding)
                .err()
                .expect("unimplemented adapter must return an error");
            assert!(matches!(
                err,
                ProviderRegistryError::AdapterNotImplemented(_)
            ));
            assert!(!format!("{err} {err:?}").contains("sk-synthetic-registry-canary-7788"));
        }
    }

    #[test]
    fn registry_distinguishes_implemented_pending_and_unsupported_capabilities() {
        let registry = ProviderRegistry::builtin();
        assert!(crate::openai_responses::responses_adapter_capabilities().streaming);
        for family in [ProtocolFamily::Mock, ProtocolFamily::OpenAiResponses] {
            assert!(registry.is_implemented(family));
            assert!(registry.adapter_capabilities(family).unwrap().streaming);
            assert_eq!(
                registry.require_capabilities(
                    family,
                    ModelCapabilities {
                        tool_use: true,
                        ..ModelCapabilities::default()
                    },
                ),
                Err(ProviderRegistryError::UnsupportedCapability("tool_use"))
            );
        }
        assert_eq!(
            registry.require_capabilities(
                ProtocolFamily::OpenAiResponses,
                ModelCapabilities {
                    model_discovery: true,
                    ..ModelCapabilities::default()
                },
            ),
            Err(ProviderRegistryError::UnsupportedCapability(
                "model_discovery"
            ))
        );
        assert_eq!(
            registry.require_capabilities(
                ProtocolFamily::OpenAiChat,
                ModelCapabilities {
                    streaming: true,
                    ..ModelCapabilities::default()
                },
            ),
            Err(ProviderRegistryError::AdapterNotImplemented("openai-chat"))
        );

        let missing = registry
            .build_for_binding(&BoundProfileCredential::new(
                snapshot_for(ProtocolFamily::OpenAiResponses),
                None,
            ))
            .map(|_| ())
            .unwrap_err();
        assert_eq!(missing, ProviderRegistryError::MissingCredential);
        let canary = "sk-bad\nheader-canary-9911";
        let invalid = registry
            .build_for_binding(&BoundProfileCredential::new(
                snapshot_for(ProtocolFamily::OpenAiResponses),
                Some(Credential::new(canary)),
            ))
            .map(|_| ())
            .unwrap_err();
        assert_eq!(invalid, ProviderRegistryError::InvalidCredential);
        assert!(!format!("{invalid} {invalid:?}").contains(canary));
    }

    #[test]
    fn new_profile_fields_are_constructible_without_wire_types() {
        let draft = NewProfile {
            id: "offline".to_owned(),
            protocol: ProtocolFamily::Mock,
            base_url: "http://127.0.0.1:8080/mock".to_owned(),
            model: "manual".to_owned(),
            timeout_ms: 5_000,
            capability_overrides: ModelCapabilityOverrides::default(),
        };
        assert_eq!(draft.protocol, ProtocolFamily::Mock);
    }
}
