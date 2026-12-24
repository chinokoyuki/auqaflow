use std::io;
use std::path::{Path, PathBuf};

pub fn build_scoped_env_block(
    vars: impl IntoIterator<Item = (std::ffi::OsString, std::ffi::OsString)>,
    excluded_names: &[String],
) -> Vec<u16> {
    let mut kept: Vec<(std::ffi::OsString, std::ffi::OsString)> = Vec::new();
    for (name, value) in vars {
        let name_text = name.to_string_lossy();
        if excluded_names
            .iter()
            .any(|excluded| excluded.eq_ignore_ascii_case(&name_text))
        {
            continue;
        }
        kept.push((name, value));
    }
    kept.sort_by_key(|(name, _)| name.to_string_lossy().to_ascii_uppercase());

    let mut block = Vec::new();
    for (name, value) in kept {
        push_wide_lossless(&mut block, &name);
        block.push(b'=' as u16);
        push_wide_lossless(&mut block, &value);
        block.push(0);
    }
    block.push(0);
    if block.len() == 1 {
        block.push(0);
    }
    block
}

#[cfg(windows)]
fn push_wide_lossless(out: &mut Vec<u16>, text: &std::ffi::OsStr) {
    use std::os::windows::ffi::OsStrExt;
    out.extend(text.encode_wide());
}

#[cfg(not(windows))]
fn push_wide_lossless(out: &mut Vec<u16>, text: &std::ffi::OsStr) {
    out.extend(text.to_string_lossy().encode_utf16());
}

pub fn default_data_dir() -> io::Result<PathBuf> {
    #[cfg(windows)]
    {
        std::env::var_os("LOCALAPPDATA")
            .map(PathBuf::from)
            .map(|base| base.join("auqaflow"))
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::NotFound,
                    "LOCALAPPDATA environment variable is not set",
                )
            })
    }
    #[cfg(not(windows))]
    {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "default data directory is Windows-only",
        ))
    }
}

pub fn canonical_store_dir(path: &Path) -> io::Result<PathBuf> {
    std::fs::create_dir_all(path)?;
    std::fs::canonicalize(path)
}

pub fn pipe_name(endpoint: &str, logon_luid: u64, canonical_store_dir: &Path) -> String {
    let identity = store_identity_key(canonical_store_dir);
    let mut material = Vec::with_capacity(endpoint.len() + 1 + identity.len());
    material.extend_from_slice(endpoint.as_bytes());
    material.push(0);
    material.extend_from_slice(&identity);
    let first = fnv1a64(&material);
    let mut second_material = Vec::with_capacity(material.len() + 16);
    second_material.extend_from_slice(b"auqaflow-pipe-v2");
    second_material.extend_from_slice(&material);
    let second = fnv1a64(&second_material);
    format!(
        r"\\.\pipe\auqaflow-{:016x}-{first:016x}{second:016x}",
        logon_luid
    )
}

fn store_identity_key(path: &Path) -> Vec<u8> {
    #[cfg(windows)]
    if let Some(key) = windows_store_identity(path) {
        return key;
    }

    let raw = path.as_os_str().as_encoded_bytes();
    let mut key = Vec::with_capacity(16 + raw.len());
    key.extend_from_slice(b"path-exact-v2\0");
    key.extend_from_slice(raw);
    key
}

pub fn store_identity(path: &Path) -> io::Result<String> {
    #[cfg(windows)]
    if let Some((volume, file_id)) = windows_store_identity_parts(path) {
        let mut hex = String::with_capacity(32);
        for byte in file_id {
            use std::fmt::Write as _;
            let _ = write!(hex, "{byte:02x}");
        }
        return Ok(format!("winfs-{volume:016x}-{hex}"));
    }

    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "underlying directory file identity is unavailable",
    ))
}

#[cfg(windows)]
fn windows_store_identity(path: &Path) -> Option<Vec<u8>> {
    let (volume, file_id) = windows_store_identity_parts(path)?;
    let mut key = Vec::with_capacity(40);
    key.extend_from_slice(b"file-id-128-v2\0");
    key.extend_from_slice(&volume.to_le_bytes());
    key.extend_from_slice(&file_id);
    Some(key)
}

#[cfg(windows)]
fn windows_store_identity_parts(path: &Path) -> Option<(u64, [u8; 16])> {
    use std::ffi::c_void;
    use std::os::windows::ffi::OsStrExt;
    use windows_sys::Win32::Foundation::{CloseHandle, INVALID_HANDLE_VALUE};
    use windows_sys::Win32::Storage::FileSystem::{
        BY_HANDLE_FILE_INFORMATION, CreateFileW, FILE_FLAG_BACKUP_SEMANTICS, FILE_ID_INFO,
        FILE_READ_ATTRIBUTES, FILE_SHARE_DELETE, FILE_SHARE_READ, FILE_SHARE_WRITE, FileIdInfo,
        GetFileInformationByHandle, GetFileInformationByHandleEx, OPEN_EXISTING,
    };

    let wide: Vec<u16> = path.as_os_str().encode_wide().chain(Some(0)).collect();
    let handle = unsafe {
        CreateFileW(
            wide.as_ptr(),
            FILE_READ_ATTRIBUTES,
            FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE,
            std::ptr::null(),
            OPEN_EXISTING,
            FILE_FLAG_BACKUP_SEMANTICS,
            std::ptr::null_mut(),
        )
    };
    if handle == INVALID_HANDLE_VALUE || handle.is_null() {
        return None;
    }

    let mut info = FILE_ID_INFO::default();
    let ok = unsafe {
        GetFileInformationByHandleEx(
            handle,
            FileIdInfo,
            (&mut info as *mut FILE_ID_INFO).cast::<c_void>(),
            std::mem::size_of::<FILE_ID_INFO>() as u32,
        )
    };
    if ok != 0 {
        unsafe { CloseHandle(handle) };
        return Some((info.VolumeSerialNumber, info.FileId.Identifier));
    }

    let mut legacy: BY_HANDLE_FILE_INFORMATION = unsafe { std::mem::zeroed() };
    let legacy_ok = unsafe { GetFileInformationByHandle(handle, &mut legacy) };
    unsafe { CloseHandle(handle) };
    if legacy_ok != 0 {
        let mut file_id = [0u8; 16];
        file_id[..4].copy_from_slice(&legacy.nFileIndexHigh.to_le_bytes());
        file_id[4..8].copy_from_slice(&legacy.nFileIndexLow.to_le_bytes());
        return Some((u64::from(legacy.dwVolumeSerialNumber), file_id));
    }

    None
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
mod console;
#[cfg(windows)]
mod credentials;
#[cfg(windows)]
mod win;

#[cfg(windows)]
pub use console::{is_stdin_console, read_masked_line};
#[cfg(windows)]
pub use credentials::WindowsCredentialVault;
#[cfg(windows)]
pub use win::{
    LogonSessionInfo, PIPE_SERVER_MODE, PeerError, PipeSecurity, ProcessIdentity,
    create_pipe_server, current_logon_session, inspect_pipe_dacl_sddl, open_pipe_client,
    process_identity, spawn_detached_process, spawn_detached_process_scoped_env,
    spawn_detached_process_with_block, terminate_process_by_id, verify_pipe_client_peer,
    verify_pipe_server_peer,
};

#[cfg(test)]
mod tests {
    use std::path::Path;

    use super::{fnv1a64, pipe_name};

    #[test]
    fn pipe_name_is_deterministic_and_scoped() {
        let a = pipe_name("default", 0x1234, Path::new(r"C:\store-a"));
        let b = pipe_name("default", 0x1234, Path::new(r"C:\store-a"));
        let other_endpoint = pipe_name("other", 0x1234, Path::new(r"C:\store-a"));
        let other_session = pipe_name("default", 0x5678, Path::new(r"C:\store-a"));
        let other_store = pipe_name("default", 0x1234, Path::new(r"C:\store-b"));

        assert_eq!(a, b);
        assert_ne!(a, other_endpoint);
        assert_ne!(a, other_session);
        assert_ne!(a, other_store);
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
