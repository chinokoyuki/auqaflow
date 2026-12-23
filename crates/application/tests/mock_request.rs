use auqaflow_application::fixtures::{SyntheticCredentialStore, TempWorkspace};
use auqaflow_application::{AppError, Application, SendMessage, WorkspaceContext};
use auqaflow_core::{CredentialRef, FinishReason, ProviderError, Role};
use auqaflow_providers::MockProvider;

const CANARY_SECRET: &str = "sk-synthetic-canary-9f8e7d6c5b4a";

#[test]
fn mock_request_succeeds_through_application_path() -> Result<(), Box<dyn std::error::Error>> {
    let temp_workspace = TempWorkspace::new()?;
    let guidance_marker = "FIXTURE_GUIDANCE_MARKER_42";
    temp_workspace.write_file("AGENTS.md", guidance_marker)?;

    let credential_ref = CredentialRef::new("synthetic-profile");
    let credentials =
        SyntheticCredentialStore::new().with_credential(&credential_ref, CANARY_SECRET);

    let workspace = WorkspaceContext::open(temp_workspace.path())?;
    assert_eq!(workspace.instructions(), Some(guidance_marker));

    let app = Application::new(MockProvider::new(), credentials, workspace);
    let response = app.send_message(SendMessage {
        model: "mock-model".to_owned(),
        prompt: "Summarize the fixture workspace".to_owned(),
        credential_ref: Some(credential_ref),
    })?;

    assert_eq!(response.message.role, Role::Assistant);
    assert_eq!(
        response.message.content,
        "mock: Summarize the fixture workspace"
    );
    assert_eq!(response.finish_reason, FinishReason::Stop);
    assert!(response.usage.input_tokens > 0);
    assert!(response.usage.output_tokens > 0);

    let recorded = app.provider().received_requests();
    assert_eq!(recorded.len(), 1);
    let sent = &recorded[0];
    assert_eq!(sent.model, "mock-model");
    assert_eq!(sent.messages.len(), 2);
    assert_eq!(sent.messages[0].role, Role::System);
    assert!(sent.messages[0].content.contains(guidance_marker));
    assert_eq!(sent.messages[1].role, Role::User);
    assert!(!format!("{sent:?}").contains(CANARY_SECRET));

    let root = temp_workspace.path();
    assert!(root.exists());
    Ok(())
}

#[test]
fn provider_error_propagates_through_application() -> Result<(), Box<dyn std::error::Error>> {
    let temp_workspace = TempWorkspace::new()?;
    let workspace = WorkspaceContext::open(temp_workspace.path())?;
    let provider = MockProvider::failing(ProviderError::Unavailable("synthetic outage".to_owned()));
    let credentials = SyntheticCredentialStore::new();

    let app = Application::new(provider, credentials, workspace);
    let result = app.send_message(SendMessage {
        model: "mock-model".to_owned(),
        prompt: "This request fails".to_owned(),
        credential_ref: None,
    });

    match result {
        Err(error @ AppError::Provider(_)) => {
            assert_eq!(
                error.to_string(),
                "provider unavailable: synthetic outage".to_owned()
            );
            assert!(std::error::Error::source(&error).is_some());
        }
        other => panic!("expected provider error, got {other:?}"),
    }

    Ok(())
}

#[test]
fn unknown_credential_reference_stops_before_provider() -> Result<(), Box<dyn std::error::Error>> {
    let temp_workspace = TempWorkspace::new()?;
    let workspace = WorkspaceContext::open(temp_workspace.path())?;
    let app = Application::new(
        MockProvider::new(),
        SyntheticCredentialStore::new(),
        workspace,
    );

    let result = app.send_message(SendMessage {
        model: "mock-model".to_owned(),
        prompt: "Needs an unknown credential".to_owned(),
        credential_ref: Some(CredentialRef::new("missing-ref")),
    });

    assert!(matches!(result, Err(AppError::MissingCredential)));
    assert!(app.provider().received_requests().is_empty());
    Ok(())
}

#[test]
fn temp_workspace_rejects_paths_outside_fixture_root() -> Result<(), Box<dyn std::error::Error>> {
    let temp = TempWorkspace::new()?;
    let victim = TempWorkspace::new()?;
    victim.write_file("relative.txt", "untouched")?;
    victim.write_file("absolute.txt", "untouched")?;

    let absolute = victim.path().join("absolute.txt");
    let victim_name = victim
        .path()
        .file_name()
        .ok_or("victim path has no directory name")?
        .to_os_string();
    let parent_relative = std::path::Path::new("..")
        .join(&victim_name)
        .join("relative.txt");

    let outside_name = format!("{}-outside.txt", victim_name.to_string_lossy());
    let outside_sibling = temp
        .path()
        .parent()
        .ok_or("temp workspace has no parent")?
        .join(&outside_name);
    let nested_escape = std::path::Path::new("nested")
        .join("..")
        .join("..")
        .join(&outside_name);

    assert!(temp.write_file(&absolute, "escape proof").is_err());
    assert!(temp.write_file(&parent_relative, "escape proof").is_err());
    assert!(
        temp.write_file(format!("../{outside_name}"), "escape proof")
            .is_err()
    );
    assert!(temp.write_file(nested_escape, "escape proof").is_err());
    assert!(temp.write_file("..", "escape proof").is_err());

    for invalid in [
        "\\rooted.txt",
        "/rooted.txt",
        "C:drive.txt",
        "C:\\drive.txt",
        "",
        ".",
    ] {
        assert!(
            temp.write_file(invalid, "escape proof").is_err(),
            "expected {invalid:?} to be rejected"
        );
    }

    assert!(!outside_sibling.exists());
    assert!(!temp.path().join("nested").exists());
    assert_eq!(
        std::fs::read_to_string(victim.path().join("absolute.txt"))?,
        "untouched"
    );
    assert_eq!(
        std::fs::read_to_string(victim.path().join("relative.txt"))?,
        "untouched"
    );
    Ok(())
}

#[test]
fn temp_workspace_rejects_embedded_drive_prefix_and_colon() -> Result<(), Box<dyn std::error::Error>>
{
    let temp = TempWorkspace::new()?;
    let cwd = std::env::current_dir()?;
    let drive = cwd
        .to_str()
        .ok_or("current directory is not valid UTF-8")?
        .chars()
        .next()
        .ok_or("current directory string is empty")?;

    let name = "embedded-drive-escape-aq001.txt";
    let cwd_victim = cwd.join(name);
    assert!(
        !cwd_victim.exists(),
        "precondition: cwd victim must not exist"
    );

    let drive_target = format!("nested/{drive}:{name}");
    let ads_target = format!("nested/{name}:stream");
    assert!(temp.write_file(&drive_target, "escape proof").is_err());
    assert!(temp.write_file(&ads_target, "escape proof").is_err());
    assert!(
        temp.write_file("nested/C:embedded.txt", "escape proof")
            .is_err()
    );

    assert!(!cwd_victim.exists());
    assert!(!temp.path().join("nested").exists());
    Ok(())
}

#[test]
fn temp_workspace_cleans_up_on_drop() -> Result<(), Box<dyn std::error::Error>> {
    let path = {
        let temp_workspace = TempWorkspace::new()?;
        let written =
            temp_workspace.write_file("nested/deep/notes.txt", "synthetic nested content")?;
        assert!(written.starts_with(temp_workspace.path()));
        assert_eq!(
            std::fs::read_to_string(&written)?,
            "synthetic nested content"
        );
        temp_workspace.path().to_path_buf()
    };

    assert!(!path.exists());
    Ok(())
}
