use std::fmt;

use url::{Host, Url};

pub const PROFILE_FORMAT_V1: &str = "auqaflow.profile/1";
pub const MAX_PROFILE_ID_BYTES: usize = 64;
pub const MAX_MODEL_BYTES: usize = 128;
pub const MAX_BASE_URL_BYTES: usize = 2_048;
pub const MIN_TIMEOUT_MS: u64 = 1;
pub const MAX_TIMEOUT_MS: u64 = 600_000;
pub const MAX_CREDENTIAL_SECRET_BYTES: usize = 2_560;
pub const MAX_PROFILE_IMPORT_BYTES: usize = 64 * 1024;
pub const MAX_PROFILE_PAGE_LIMIT: u32 = 100;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ProtocolFamily {
    OpenAiResponses,
    OpenAiChat,
    AnthropicMessages,
    GeminiGenerateContent,
    Mock,
}

impl ProtocolFamily {
    pub const ALL: [Self; 5] = [
        Self::OpenAiResponses,
        Self::OpenAiChat,
        Self::AnthropicMessages,
        Self::GeminiGenerateContent,
        Self::Mock,
    ];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::OpenAiResponses => "openai-responses",
            Self::OpenAiChat => "openai-chat",
            Self::AnthropicMessages => "anthropic-messages",
            Self::GeminiGenerateContent => "gemini-generate-content",
            Self::Mock => "mock",
        }
    }

    pub fn from_label(label: &str) -> Option<Self> {
        match label {
            "openai-responses" => Some(Self::OpenAiResponses),
            "openai-chat" => Some(Self::OpenAiChat),
            "anthropic-messages" => Some(Self::AnthropicMessages),
            "gemini-generate-content" => Some(Self::GeminiGenerateContent),
            "mock" => Some(Self::Mock),
            _ => None,
        }
    }

    pub const fn adapter_implemented(self) -> bool {
        matches!(self, Self::Mock | Self::OpenAiResponses)
    }

    pub const fn default_capabilities(self) -> ModelCapabilities {
        match self {
            Self::OpenAiResponses => ModelCapabilities {
                streaming: true,
                tool_use: true,
                parallel_tool_calls: true,
                model_discovery: true,
                usage: true,
            },
            Self::OpenAiChat | Self::AnthropicMessages | Self::GeminiGenerateContent => {
                ModelCapabilities {
                    streaming: true,
                    tool_use: true,
                    parallel_tool_calls: false,
                    model_discovery: true,
                    usage: true,
                }
            }
            Self::Mock => ModelCapabilities {
                streaming: true,
                tool_use: false,
                parallel_tool_calls: false,
                model_discovery: false,
                usage: true,
            },
        }
    }

    pub const fn resolved_capabilities(
        self,
        overrides: &ModelCapabilityOverrides,
    ) -> ModelCapabilities {
        let defaults = self.default_capabilities();
        ModelCapabilities {
            streaming: match overrides.streaming {
                Some(v) => v,
                None => defaults.streaming,
            },
            tool_use: match overrides.tool_use {
                Some(v) => v,
                None => defaults.tool_use,
            },
            parallel_tool_calls: match overrides.parallel_tool_calls {
                Some(v) => v,
                None => defaults.parallel_tool_calls,
            },
            model_discovery: match overrides.model_discovery {
                Some(v) => v,
                None => defaults.model_discovery,
            },
            usage: match overrides.usage {
                Some(v) => v,
                None => defaults.usage,
            },
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ModelCapabilityOverrides {
    pub streaming: Option<bool>,
    pub tool_use: Option<bool>,
    pub parallel_tool_calls: Option<bool>,
    pub model_discovery: Option<bool>,
    pub usage: Option<bool>,
}

impl ModelCapabilityOverrides {
    pub const fn is_empty(self) -> bool {
        self.streaming.is_none()
            && self.tool_use.is_none()
            && self.parallel_tool_calls.is_none()
            && self.model_discovery.is_none()
            && self.usage.is_none()
    }

    pub fn merged_with(self, other: Self) -> Self {
        Self {
            streaming: other.streaming.or(self.streaming),
            tool_use: other.tool_use.or(self.tool_use),
            parallel_tool_calls: other.parallel_tool_calls.or(self.parallel_tool_calls),
            model_discovery: other.model_discovery.or(self.model_discovery),
            usage: other.usage.or(self.usage),
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ModelCapabilities {
    pub streaming: bool,
    pub tool_use: bool,
    pub parallel_tool_calls: bool,
    pub model_discovery: bool,
    pub usage: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProviderProfile {
    pub id: String,
    pub protocol: ProtocolFamily,
    pub base_url: String,
    pub model: String,
    pub timeout_ms: u64,
    pub capability_overrides: ModelCapabilityOverrides,
    pub credential_ref: Option<String>,
    pub credential_base_url: Option<String>,
    pub revision: String,
    pub created_at_ms: i64,
    pub updated_at_ms: i64,
}

impl ProviderProfile {
    pub fn resolved_capabilities(&self) -> ModelCapabilities {
        self.protocol
            .resolved_capabilities(&self.capability_overrides)
    }

    pub fn credential_bound(&self) -> bool {
        self.credential_ref.is_some()
            && self.credential_base_url.as_deref() == Some(self.base_url.as_str())
    }

    pub fn snapshot(&self) -> ValidatedProfileSnapshot {
        ValidatedProfileSnapshot {
            profile_id: self.id.clone(),
            protocol: self.protocol,
            base_url: self.base_url.clone(),
            model: self.model.clone(),
            timeout_ms: self.timeout_ms,
            capabilities: self.resolved_capabilities(),
            revision: self.revision.clone(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ValidatedProfileSnapshot {
    profile_id: String,
    protocol: ProtocolFamily,
    base_url: String,
    model: String,
    timeout_ms: u64,
    capabilities: ModelCapabilities,
    revision: String,
}

impl ValidatedProfileSnapshot {
    pub fn profile_id(&self) -> &str {
        &self.profile_id
    }

    pub const fn protocol(&self) -> ProtocolFamily {
        self.protocol
    }

    pub fn base_url(&self) -> &str {
        &self.base_url
    }

    pub fn model(&self) -> &str {
        &self.model
    }

    pub const fn timeout_ms(&self) -> u64 {
        self.timeout_ms
    }

    pub const fn capabilities(&self) -> ModelCapabilities {
        self.capabilities
    }

    pub fn revision(&self) -> &str {
        &self.revision
    }
}

#[derive(Debug)]
pub struct BoundProfileCredential {
    snapshot: ValidatedProfileSnapshot,
    credential: Option<crate::Credential>,
}

impl BoundProfileCredential {
    pub fn new(snapshot: ValidatedProfileSnapshot, credential: Option<crate::Credential>) -> Self {
        Self {
            snapshot,
            credential,
        }
    }

    pub fn snapshot(&self) -> &ValidatedProfileSnapshot {
        &self.snapshot
    }

    pub fn credential(&self) -> Option<&crate::Credential> {
        self.credential.as_ref()
    }

    pub fn into_parts(self) -> (ValidatedProfileSnapshot, Option<crate::Credential>) {
        (self.snapshot, self.credential)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum VaultRefState {
    PendingWrite,
    Active,
    CleanupPending,
}

impl VaultRefState {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::PendingWrite => "pending_write",
            Self::Active => "active",
            Self::CleanupPending => "cleanup_pending",
        }
    }

    pub fn from_label(label: &str) -> Option<Self> {
        match label {
            "pending_write" => Some(Self::PendingWrite),
            "active" => Some(Self::Active),
            "cleanup_pending" => Some(Self::CleanupPending),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VaultJournalEntry {
    pub profile_id: String,
    pub ref_suffix: String,
    pub state: VaultRefState,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewProfile {
    pub id: String,
    pub protocol: ProtocolFamily,
    pub base_url: String,
    pub model: String,
    pub timeout_ms: u64,
    pub capability_overrides: ModelCapabilityOverrides,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProfileUpdateValues {
    pub protocol: ProtocolFamily,
    pub base_url: String,
    pub model: String,
    pub timeout_ms: u64,
    pub capability_overrides: ModelCapabilityOverrides,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProfileDuplicateMode {
    Reject,
    Replace,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProfileImportStorageResult {
    pub profile: ProviderProfile,
    pub created: bool,
    pub replaced: bool,
    pub cleared_credential_ref: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProfileUpdateStorageResult {
    pub profile: ProviderProfile,
    pub cleared_credential_ref: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProfileValidationError(pub &'static str);

impl fmt::Display for ProfileValidationError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "invalid provider profile: {}", self.0)
    }
}

impl std::error::Error for ProfileValidationError {}

pub fn validate_profile_id(id: &str) -> Result<(), ProfileValidationError> {
    if id.is_empty() || id.len() > MAX_PROFILE_ID_BYTES || !id.is_ascii() {
        return Err(ProfileValidationError("id must be 1..=64 ASCII characters"));
    }
    let mut chars = id.chars();
    let first_ok = chars.next().is_some_and(|c| c.is_ascii_alphanumeric());
    let rest_ok = chars.all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-'));
    if !first_ok || !rest_ok {
        return Err(ProfileValidationError(
            "id must start with an alphanumeric character and contain only alphanumerics, '.', '_' or '-'",
        ));
    }
    Ok(())
}

pub fn validate_model(model: &str) -> Result<(), ProfileValidationError> {
    if model.is_empty() || model != model.trim() || model.len() > MAX_MODEL_BYTES {
        return Err(ProfileValidationError(
            "model must be non-empty, trimmed and at most 128 bytes",
        ));
    }
    if model.chars().any(char::is_control) {
        return Err(ProfileValidationError(
            "model must not contain control characters",
        ));
    }
    Ok(())
}

pub fn validate_timeout_ms(timeout_ms: u64) -> Result<(), ProfileValidationError> {
    if !(MIN_TIMEOUT_MS..=MAX_TIMEOUT_MS).contains(&timeout_ms) {
        return Err(ProfileValidationError(
            "timeout_ms must be between 1 and 600000 milliseconds",
        ));
    }
    Ok(())
}

pub fn validate_secret_shape(secret: &str) -> Result<(), ProfileValidationError> {
    if secret.is_empty() || secret.len() > MAX_CREDENTIAL_SECRET_BYTES {
        return Err(ProfileValidationError("credential must be 1..=2560 bytes"));
    }
    if secret.chars().any(|c| matches!(c, '\0' | '\r' | '\n')) {
        return Err(ProfileValidationError(
            "credential must not contain NUL or line breaks",
        ));
    }
    Ok(())
}

pub fn normalize_base_url(raw: &str) -> Result<String, ProfileValidationError> {
    if raw.is_empty()
        || raw.len() > MAX_BASE_URL_BYTES
        || raw != raw.trim()
        || raw.contains('\\')
        || raw.chars().any(char::is_control)
    {
        return Err(ProfileValidationError(
            "base_url has invalid characters or length",
        ));
    }

    let Some(scheme_end) = raw.find("://") else {
        return Err(ProfileValidationError(
            "base_url must use http or https scheme",
        ));
    };
    let authority_and_rest = &raw[scheme_end + 3..];
    let authority_end = authority_and_rest
        .find(['/', '?', '#'])
        .unwrap_or(authority_and_rest.len());
    if authority_end == 0 {
        return Err(ProfileValidationError(
            "base_url authority must not be empty",
        ));
    }
    if authority_and_rest[..authority_end].contains('@') {
        return Err(ProfileValidationError("base_url must not embed userinfo"));
    }

    let u = Url::parse(raw).map_err(|_| ProfileValidationError("base_url is not a valid URL"))?;
    if !matches!(u.scheme(), "https" | "http") {
        return Err(ProfileValidationError(
            "base_url scheme must be https or http",
        ));
    }
    if u.query().is_some() {
        return Err(ProfileValidationError(
            "base_url must not contain a query string",
        ));
    }
    if u.fragment().is_some() {
        return Err(ProfileValidationError(
            "base_url must not contain a fragment",
        ));
    }
    if u.port() == Some(0) {
        return Err(ProfileValidationError(
            "base_url port must be between 1 and 65535",
        ));
    }

    let Some(host) = u.host() else {
        return Err(ProfileValidationError("base_url must include a host"));
    };
    if u.scheme() == "http" {
        let loopback = match &host {
            Host::Ipv4(v4) => v4.is_loopback(),
            Host::Ipv6(v6) => v6.is_loopback(),
            Host::Domain(domain) => domain.eq_ignore_ascii_case("localhost"),
        };
        if !loopback {
            return Err(ProfileValidationError(
                "plain HTTP base_url is only permitted for loopback development endpoints",
            ));
        }
    }

    let host_text = u.host_str().unwrap_or_default();
    if host_text.is_empty() {
        return Err(ProfileValidationError("base_url must include a host"));
    }
    let host_formatted = if host_text.contains(':') && !host_text.starts_with('[') {
        format!("[{host_text}]")
    } else {
        host_text.to_owned()
    };
    let port_part = u.port().map_or_else(String::new, |port| format!(":{port}"));
    let path_part = u.path().trim_end_matches('/');

    let canonical = format!(
        "{}://{}{}{}",
        u.scheme(),
        host_formatted,
        port_part,
        path_part
    );
    if canonical.len() > MAX_BASE_URL_BYTES {
        return Err(ProfileValidationError(
            "normalized base_url exceeds maximum byte length",
        ));
    }
    Ok(canonical)
}

#[cfg(test)]
mod tests {
    use super::{
        ModelCapabilityOverrides, ProtocolFamily, normalize_base_url, validate_profile_id,
        validate_timeout_ms,
    };

    #[test]
    fn canonicalizes_equivalent_urls_without_case_or_default_port_or_trailing_slash() {
        assert_eq!(
            normalize_base_url("HTTPS://API.DeepSeek.COM:443/").unwrap(),
            "https://api.deepseek.com"
        );
        assert_eq!(
            normalize_base_url("https://api.deepseek.com/v1/").unwrap(),
            normalize_base_url("https://api.deepseek.com/v1").unwrap()
        );
        assert_eq!(
            normalize_base_url("https://api.deepseek.com:443/v1").unwrap(),
            "https://api.deepseek.com/v1"
        );
        assert_ne!(
            normalize_base_url("https://api.deepseek.com/v1").unwrap(),
            normalize_base_url("https://api.deepseek.com/v2").unwrap()
        );
        assert_ne!(
            normalize_base_url("https://api.deepseek.com/v1").unwrap(),
            normalize_base_url("https://api.deepseek.com:8443/v1").unwrap()
        );
    }

    #[test]
    fn rejects_userinfo_query_fragment_bad_scheme_bad_port_and_non_loopback_http() {
        for bad in [
            "http://api.example.com",
            "http://8.8.8.8",
            "ftp://api.example.com",
            "ws://127.0.0.1",
            "https://user:secret@example.com/v1",
            "https://:secret@example.com/v1",
            "https://@example.com/v1",
            "https://user%40example.com/v1",
            "https://api.example.com/v1?api_key=secret",
            "https://api.example.com/v1?x=1",
            "https://api.example.com/v1#frag",
            "https://api.example.com:0/v1",
            "https://api.example.com:99999/v1",
            "https://api.example.com:abc/v1",
            "https://",
            "https:///path-only",
            " https://api.example.com",
            "https://api.example.com\\v1",
            "https://api.example.com/\u{0007}",
        ] {
            assert!(normalize_base_url(bad).is_err(), "should reject {bad}");
        }

        for ok in [
            "http://127.0.0.1:11434/v1",
            "http://localhost:8080",
            "http://127.1:8000/v1",
            "http://[::1]:9000/v1",
            "https://api.example.com:8443/v1",
        ] {
            assert!(normalize_base_url(ok).is_ok(), "should accept {ok}");
        }
    }

    #[test]
    fn profile_id_timeout_and_capability_rules() {
        assert!(validate_profile_id("personal").is_ok());
        assert!(validate_profile_id("openai.deepseek-1_2").is_ok());
        for bad in [
            "",
            ".leading",
            "-lead",
            "has space",
            "slash/id",
            "é",
            &"x".repeat(65),
        ] {
            assert!(validate_profile_id(bad).is_err(), "reject id {bad}");
        }
        assert!(validate_timeout_ms(0).is_err());
        assert!(validate_timeout_ms(600_001).is_err());
        assert!(validate_timeout_ms(60_000).is_ok());
    }

    #[test]
    fn canonical_urls_are_bounded_and_roundtrippable_for_unicode_and_percent() {
        let mut candidates = vec![
            "https://api.example.com/v1".to_owned(),
            "HTTPS://API.Example.COM:443/".to_owned(),
            format!("https://endpoint.example/{}", "%2F".repeat(300)),
        ];
        for count in [100usize, 300, 600, 1_000] {
            candidates.push(format!("https://endpoint.example/{}", "é".repeat(count)));
        }
        // Construct inputs right at the canonical byte boundary.
        for pad in [1_500usize, 1_520, 1_540, 1_550, 1_600, 1_620] {
            candidates.push(format!("https://endpoint.example/{}", "x".repeat(pad)));
        }

        for raw in candidates {
            if let Ok(canonical) = normalize_base_url(&raw) {
                assert!(canonical.len() <= super::MAX_BASE_URL_BYTES);
                assert_eq!(
                    normalize_base_url(&canonical),
                    Ok(canonical.clone()),
                    "canonical URL must re-normalize to itself: {canonical}"
                );
            }
        }
        let over = format!("https://endpoint.example/{}", "é".repeat(1_000));
        assert!(normalize_base_url(&over).is_err());

        let exact_len =
            normalize_base_url(&format!("https://a.example/{}", "x".repeat(1_100))).unwrap();
        assert!(exact_len.len() <= 2_048);

        let caps = ProtocolFamily::OpenAiChat.resolved_capabilities(&ModelCapabilityOverrides {
            tool_use: Some(false),
            streaming: Some(false),
            ..ModelCapabilityOverrides::default()
        });
        assert!(!caps.tool_use);
        assert!(!caps.streaming);
        assert!(caps.usage);
    }
}
