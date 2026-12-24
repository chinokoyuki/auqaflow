#![cfg(windows)]

use auqaflow_platform::{
    build_scoped_env_block, spawn_detached_process_scoped_env, spawn_detached_process_with_block,
};
use std::ffi::OsString;

fn wait_pid_exit(pid: u32) {
    unsafe {
        let handle = windows_sys::Win32::System::Threading::OpenProcess(0x0010_0000, 0, pid);
        if !handle.is_null() {
            windows_sys::Win32::System::Threading::WaitForSingleObject(handle, 5_000);
            windows_sys::Win32::Foundation::CloseHandle(handle);
        }
    }
}

#[test]
fn scoped_env_block_excludes_named_secret_case_insensitively_and_keeps_platform_vars() {
    let vars = vec![
        (OsString::from("SYSTEMROOT"), OsString::from(r"C:\Windows")),
        (
            OsString::from("PATH"),
            OsString::from(r"C:\Windows\System32"),
        ),
        (
            OsString::from("AQ_TEST_SECRET"),
            OsString::from("canary-value"),
        ),
        (OsString::from("aq_test_other"), OsString::from("keep-me")),
    ];
    let excluded = vec!["aq_test_secret".to_owned()];
    let block = build_scoped_env_block(vars, &excluded);
    let text = String::from_utf16(&block).unwrap();
    assert!(text.contains("SYSTEMROOT="));
    assert!(text.contains("PATH="));
    assert!(text.contains("aq_test_other=keep-me"));
    assert!(!text.contains("canary-value"));
    assert!(!text.contains("AQ_TEST_SECRET"));
    assert!(block.ends_with(&[0, 0]));
}

#[test]
fn child_process_receives_scoped_environment_without_excluded_parent_var() {
    let system_root = std::env::var("SYSTEMROOT").unwrap_or_else(|_| r"C:\Windows".to_owned());
    let cmd = format!(r"{system_root}\System32\cmd.exe");
    let base_dir = std::env::temp_dir().join(format!(
        "aq004-env-probe-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos()
    ));
    std::fs::create_dir_all(&base_dir).unwrap();
    let out1 = base_dir.join("env1.txt");
    let out1_str = out1.to_string_lossy().into_owned();

    let pid = spawn_detached_process_scoped_env(
        std::path::Path::new(&cmd),
        &["/C".to_owned(), format!("set>{out1_str}")],
        &["PATH".to_owned()],
    )
    .expect("spawn cmd with scoped parent env");
    wait_pid_exit(pid);

    let content = std::fs::read_to_string(&out1).expect("child wrote env dump");
    let lower = content.to_ascii_lowercase();
    assert!(
        lower.contains("systemroot="),
        "platform variables retained: {content}"
    );
    assert!(lower.contains("temp="), "TEMP retained: {content}");
    assert!(
        !lower.contains("\npath=") && !lower.starts_with("path="),
        "excluded PATH variable must be absent from child env"
    );

    let synthetic = build_scoped_env_block(
        vec![
            (OsString::from("SystemRoot"), OsString::from(system_root)),
            (
                OsString::from("AQ_SYNTHETIC_CHILD_SECRET"),
                OsString::from("sk-child-env-canary-99"),
            ),
            (OsString::from("KEEP_VAR"), OsString::from("present-value")),
        ],
        &["AQ_SYNTHETIC_CHILD_SECRET".to_owned()],
    );
    let out2 = base_dir.join("env2.txt");
    let out2_str = out2.to_string_lossy().into_owned();
    let pid2 = spawn_detached_process_with_block(
        std::path::Path::new(&cmd),
        &["/C".to_owned(), format!("set>{out2_str}")],
        Some(&synthetic),
    )
    .unwrap();
    wait_pid_exit(pid2);
    let content2 = std::fs::read_to_string(&out2).unwrap();
    assert!(content2.contains("KEEP_VAR=present-value"));
    assert!(!content2.contains("sk-child-env-canary-99"));
    assert!(
        !content2.contains("PATH=") && !content2.contains("Path="),
        "child env contains only scoped block vars: {content2}"
    );

    let _ = std::fs::remove_dir_all(&base_dir);
}
