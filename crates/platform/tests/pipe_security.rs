#![cfg(windows)]

use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use auqaflow_platform::{
    PipeSecurity, create_pipe_server, current_logon_session, inspect_pipe_dacl_sddl,
    open_pipe_client, pipe_name, verify_pipe_client_peer, verify_pipe_server_peer,
};

fn unique_endpoint(label: &str) -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    format!("{label}-{}-{nanos}", std::process::id())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pipe_dacl_is_restricted_to_logon_sid_and_accepts_local_client() {
    let info = current_logon_session().unwrap();
    assert!(
        info.logon_sid.starts_with("S-1-5-5-"),
        "logon SID was {}",
        info.logon_sid
    );

    let endpoint = unique_endpoint("acl-test");
    let name = pipe_name(&endpoint, info.luid, Path::new(r"C:\aq-pipe-test-store"));
    let security = PipeSecurity::for_logon_sid(&info.logon_sid).unwrap();
    let server = create_pipe_server(&name, &security, true).unwrap();

    let sddl = inspect_pipe_dacl_sddl(&server).unwrap();
    assert!(sddl.contains(&info.logon_sid), "DACL SDDL was {sddl}");
    assert!(sddl.contains("D:P"), "DACL must be protected: {sddl}");
    assert!(
        !sddl.contains("S-1-1-0"),
        "Everyone SID must not appear in {sddl}"
    );

    let accept = tokio::spawn(async move { server.connect().await.map(|()| server) });
    let client = open_pipe_client(&name).unwrap();
    let server = accept.await.unwrap().unwrap();

    let info_flags = server.info().unwrap();
    assert!(matches!(
        info_flags.end,
        tokio::net::windows::named_pipe::PipeEnd::Server
    ));
    drop(client);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn first_pipe_instance_flag_blocks_duplicate_owner() {
    let info = current_logon_session().unwrap();
    let endpoint = unique_endpoint("first-instance-test");
    let name = pipe_name(&endpoint, info.luid, Path::new(r"C:\aq-pipe-test-store"));
    let security = PipeSecurity::for_logon_sid(&info.logon_sid).unwrap();

    let first = create_pipe_server(&name, &security, true).unwrap();
    let second_first = create_pipe_server(&name, &security, true);
    assert!(second_first.is_err());

    let additional_instance = create_pipe_server(&name, &security, false);
    assert!(additional_instance.is_ok());
    drop(additional_instance);
    drop(first);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn peer_checks_match_and_reject_wrong_session_or_binary() {
    let info = current_logon_session().unwrap();
    let endpoint = unique_endpoint("peer-check-test");
    let name = pipe_name(&endpoint, info.luid, Path::new(r"C:\aq-pipe-test-store"));
    let security = PipeSecurity::for_logon_sid(&info.logon_sid).unwrap();

    let server = create_pipe_server(&name, &security, true).unwrap();
    let accept = tokio::spawn(async move { server.connect().await.map(|()| server) });
    let client = open_pipe_client(&name).unwrap();
    let server = accept.await.unwrap().unwrap();

    let server_seen_pid = verify_pipe_client_peer(&server, info.luid).await.unwrap();
    assert_eq!(server_seen_pid, std::process::id());
    assert!(
        verify_pipe_client_peer(&server, info.luid.wrapping_add(1))
            .await
            .is_err()
    );

    let current_exe = std::env::current_exe().unwrap();
    let client_seen_pid = verify_pipe_server_peer(&client, info.luid, &current_exe)
        .await
        .unwrap();
    assert_eq!(client_seen_pid, std::process::id());
    assert!(
        verify_pipe_server_peer(&client, info.luid.wrapping_add(1), &current_exe)
            .await
            .is_err()
    );
    assert!(
        verify_pipe_server_peer(
            &client,
            info.luid,
            Path::new(r"C:\Windows\System32\cmd.exe")
        )
        .await
        .is_err()
    );
}

#[cfg(windows)]
#[test]
fn pipe_store_identity_distinguishes_unicode_fold_collisions_and_unifies_aliases() {
    let base = std::env::temp_dir().join(format!(
        "auqaflow-pipe-id-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos()
    ));
    std::fs::create_dir_all(&base).unwrap();

    let info = current_logon_session().unwrap();
    let name_precomposed = base.join("\u{130}");
    let name_decomposed = base.join("i\u{307}");
    std::fs::create_dir(&name_precomposed).unwrap();
    std::fs::create_dir(&name_decomposed).unwrap();

    let canon_a = auqaflow_platform::canonical_store_dir(&name_precomposed).unwrap();
    let canon_b = auqaflow_platform::canonical_store_dir(&name_decomposed).unwrap();

    if canon_a.to_string_lossy().to_lowercase() == canon_b.to_string_lossy().to_lowercase() {
        assert_ne!(
            pipe_name("ep", info.luid, &canon_a),
            pipe_name("ep", info.luid, &canon_b),
            "distinct directory objects that fold identically must map to distinct pipes"
        );
        assert_ne!(canon_a, canon_b);
    }

    let mixed_case = name_precomposed.join("..").join("\u{130}");
    let canon_mixed = std::fs::canonicalize(&mixed_case).unwrap();
    assert_eq!(
        pipe_name("ep", info.luid, &canon_a),
        pipe_name("ep", info.luid, &canon_mixed),
        "same directory object via path alias must map to the same pipe"
    );

    let alias_dir = base.join("CaseAliasStore");
    std::fs::create_dir(&alias_dir).unwrap();
    let alias_lower = PathBuf::from(alias_dir.to_string_lossy().to_lowercase());
    let canon_alias = auqaflow_platform::canonical_store_dir(&alias_dir).unwrap();
    let canon_alias_lower = auqaflow_platform::canonical_store_dir(&alias_lower).unwrap();
    assert_eq!(
        pipe_name("ep", info.luid, &canon_alias),
        pipe_name("ep", info.luid, &canon_alias_lower),
        "case-only spelling variants of one directory must map to the same pipe"
    );

    let _ = std::fs::remove_dir_all(&base);
}
