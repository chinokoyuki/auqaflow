use auqaflow_application::fixtures::{SyntheticCredentialStore, TempWorkspace};
use auqaflow_application::{Application, SendMessage, WorkspaceContext};
use auqaflow_core::CredentialRef;
use auqaflow_providers::MockProvider;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let temp_workspace = TempWorkspace::new()?;
    temp_workspace.write_file("AGENTS.md", "Answer concisely in the fixture workspace.")?;

    let credential_ref = CredentialRef::new("mock-profile");
    let credentials = SyntheticCredentialStore::new()
        .with_credential(&credential_ref, "sk-synthetic-local-fixture");

    let workspace = WorkspaceContext::open(temp_workspace.path())?;
    let app = Application::new(MockProvider::new(), credentials, workspace);

    let response = app.send_message(SendMessage {
        model: "mock-model".to_owned(),
        prompt: "Hello from the offline auqaflow mock".to_owned(),
        credential_ref: Some(credential_ref),
    })?;

    println!("{}", response.message.content);
    println!(
        "finish={:?} input_tokens={} output_tokens={}",
        response.finish_reason, response.usage.input_tokens, response.usage.output_tokens
    );

    Ok(())
}
