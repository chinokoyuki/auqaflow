#![cfg(windows)]

use std::process::Stdio;
use std::time::Duration;

use tokio::process::Command;
use tokio::time::timeout;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cli_credential_set_autostart_excludes_secret_env_var_from_spawned_child() {
    let base = std::env::temp_dir().join(format!(
        "aq004-probe-test-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos()
    ));
    std::fs::create_dir_all(&base).unwrap();

    let src = base.join("probe.rs");
    let probe_exe = base.join("probe.exe");
    std::fs::write(
        &src,
        r#"
use std::io::Write;
fn main() {
    if let Ok(out) = std::env::var("AQ_PROBE_ENV_OUT") {
        let mut entries: Vec<String> = std::env::vars().map(|(k, v)| format!("{k}={v}")).collect();
        entries.sort();
        if let Ok(mut f) = std::fs::File::create(&out) {
            let _ = f.write_all(entries.join("\n").as_bytes());
            let _ = f.sync_all();
        }
    }
    std::thread::sleep(std::time::Duration::from_millis(600));
}
"#,
    )
    .unwrap();

    let rustc = std::env::var("RUSTC").unwrap_or_else(|_| "rustc".to_owned());
    let status = tokio::task::spawn_blocking(move || {
        std::process::Command::new(rustc)
            .args(["--edition=2021"])
            .arg(&src)
            .arg("-o")
            .arg(&probe_exe)
            .status()
    })
    .await
    .unwrap()
    .expect("run rustc for disposable probe");
    assert!(status.success(), "probe compiled");

    // Recompute probe path after move into closure.
    let probe_path = base.join("probe.exe");
    let data_dir = base.join("data");
    std::fs::create_dir_all(&data_dir).unwrap();
    let out_file = base.join("probe_env.txt");
    let canary = "sk-canary-must-not-inherit-to-probe-child-771122";
    let env_var = format!("AQ_SECRET_PROBE_KEY_{}", std::process::id());

    let cli = env!("CARGO_BIN_EXE_auqaflow");
    let mut cmd = Command::new(cli);
    cmd.args([
        "credential",
        "set",
        "--profile-id",
        "any-profile",
        "--from-env",
        &env_var,
        "--daemon-path",
        probe_path.to_str().unwrap(),
        "--data-dir",
        data_dir.to_str().unwrap(),
        "--endpoint",
        &format!("env-probe-{}", std::process::id()),
        "--startup-timeout-ms",
        "1500",
    ])
    .env(&env_var, canary)
    .env("AQ_PROBE_ENV_OUT", out_file.to_str().unwrap())
    .stdin(Stdio::null())
    .stdout(Stdio::piped())
    .stderr(Stdio::piped())
    .kill_on_drop(true);

    let output = timeout(Duration::from_secs(15), cmd.output())
        .await
        .expect("CLI probe attempt finished in bound")
        .expect("run cli");
    assert!(
        !output.status.success(),
        "probe does not serve pipe so credential set cannot complete"
    );

    let dump =
        std::fs::read_to_string(&out_file).expect("probe wrote its environment dump to file");
    assert!(
        !dump.contains(canary),
        "secret value inherited into spawned child environment"
    );
    assert!(
        !dump.contains(&format!("{env_var}=")),
        "secret variable name inherited into spawned child environment"
    );
    assert!(
        dump.lines()
            .any(|l| l.to_ascii_lowercase().starts_with("systemroot=")),
        "necessary platform variables retained: {dump}"
    );
    assert!(
        dump.lines()
            .any(|l| l.to_ascii_lowercase().starts_with("temp=")),
        "TEMP variable retained"
    );

    let stderr = String::from_utf8_lossy(&output.stderr);
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(!stderr.contains(canary) && !stdout.contains(canary));

    let _ = std::fs::remove_dir_all(&base);
}
