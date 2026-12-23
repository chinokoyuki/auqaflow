pub fn pipe_name(endpoint: &str, logon_luid: u64) -> String {
    format!(
        r"\\.\pipe\auqaflow-{:016x}-{:016x}",
        logon_luid,
        fnv1a64(endpoint.as_bytes())
    )
}

fn fnv1a64(bytes: &[u8]) -> u64 {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for byte in bytes {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    hash
}

#[cfg(windows)]
mod win;

#[cfg(windows)]
pub use win::{
    LogonSessionInfo, PIPE_SERVER_MODE, PeerError, PipeSecurity, ProcessIdentity,
    create_pipe_server, current_logon_session, inspect_pipe_dacl_sddl, open_pipe_client,
    process_identity, terminate_process_by_id, verify_pipe_client_peer, verify_pipe_server_peer,
};

#[cfg(test)]
mod tests {
    use super::{fnv1a64, pipe_name};

    #[test]
    fn pipe_name_is_deterministic_and_scoped() {
        let a = pipe_name("default", 0x1234);
        let b = pipe_name("default", 0x1234);
        let other_endpoint = pipe_name("other", 0x1234);
        let other_session = pipe_name("default", 0x5678);

        assert_eq!(a, b);
        assert_ne!(a, other_endpoint);
        assert_ne!(a, other_session);
        assert!(a.starts_with(r"\\.\pipe\auqaflow-"));
        assert_eq!(fnv1a64(b"abc"), 0xe71fa2190541574b);
    }

    #[cfg(windows)]
    #[test]
    fn pipe_server_mode_rejects_remote_clients() {
        assert_ne!(
            super::PIPE_SERVER_MODE & windows_sys::Win32::System::Pipes::PIPE_REJECT_REMOTE_CLIENTS,
            0
        );
        assert_eq!(
            super::PIPE_SERVER_MODE,
            windows_sys::Win32::System::Pipes::PIPE_REJECT_REMOTE_CLIENTS
        );
    }
}
