use auqaflow_protocol::generate_artifacts;

#[test]
fn checked_in_artifacts_match_rust_definitions() {
    let artifacts = generate_artifacts();
    let second = generate_artifacts();
    assert_eq!(artifacts.schema_json, second.schema_json);
    assert_eq!(artifacts.typescript, second.typescript);

    let checked_schema = include_str!("../../../packages/client-ts/protocol.schema.json");
    let checked_ts = include_str!("../../../packages/client-ts/wire-types.ts");
    assert_eq!(artifacts.schema_json, checked_schema);
    assert_eq!(artifacts.typescript, checked_ts);

    let value: serde_json::Value = serde_json::from_str(&artifacts.schema_json).unwrap();
    assert_eq!(
        value["$schema"],
        serde_json::json!("https://json-schema.org/draft/2020-12/schema")
    );
    assert!(value["$defs"]["InitializeParams"].is_object());
    assert!(value["$defs"]["HealthResult"].is_object());
    assert!(
        artifacts
            .typescript
            .contains("export interface InitializeResult")
    );
    assert!(artifacts.typescript.contains("Do not edit by hand"));
}
