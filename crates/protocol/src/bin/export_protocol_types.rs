use std::path::{Path, PathBuf};
use std::process::ExitCode;

use auqaflow_protocol::generate_artifacts;

fn main() -> ExitCode {
    let mut check = false;
    for arg in std::env::args().skip(1) {
        if arg == "--check" {
            check = true;
        } else {
            eprintln!("unknown argument: {arg} (expected --check or no arguments)");
            return ExitCode::from(2);
        }
    }

    let workspace_root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..");
    let out_dir = workspace_root.join("packages").join("client-ts");
    let schema_path = out_dir.join("protocol.schema.json");
    let ts_path = out_dir.join("wire-types.ts");

    let artifacts = generate_artifacts();

    if check {
        let ok = check_file(&schema_path, &artifacts.schema_json)
            & check_file(&ts_path, &artifacts.typescript);
        if !ok {
            eprintln!(
                "protocol artifacts are stale; run `cargo run -p auqaflow-protocol --locked --bin export-protocol-types`"
            );
            return ExitCode::FAILURE;
        }
        println!("protocol schema and TypeScript artifacts match Rust definitions");
        return ExitCode::SUCCESS;
    }

    if let Err(error) = write_outputs(&out_dir, &schema_path, &ts_path, &artifacts) {
        eprintln!("failed to write protocol artifacts: {error}");
        return ExitCode::FAILURE;
    }

    println!("wrote {}", schema_path.display());
    println!("wrote {}", ts_path.display());
    ExitCode::SUCCESS
}

fn check_file(path: &Path, expected: &str) -> bool {
    match std::fs::read_to_string(path) {
        Ok(actual) if actual == expected => true,
        Ok(_) => {
            eprintln!("mismatch in {}", path.display());
            false
        }
        Err(error) => {
            eprintln!("cannot read {}: {error}", path.display());
            false
        }
    }
}

fn write_outputs(
    out_dir: &Path,
    schema_path: &Path,
    ts_path: &Path,
    artifacts: &auqaflow_protocol::GeneratedArtifacts,
) -> std::io::Result<()> {
    std::fs::create_dir_all(out_dir)?;
    std::fs::write(schema_path, &artifacts.schema_json)?;
    std::fs::write(ts_path, &artifacts.typescript)?;
    Ok(())
}
