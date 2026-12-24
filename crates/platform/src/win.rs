use std::ffi::c_void;
use std::fmt;
use std::fs;
use std::io;
use std::os::windows::io::{AsRawHandle, RawHandle};
use std::path::{Path, PathBuf};
use std::ptr;

use tokio::net::windows::named_pipe::{ClientOptions, NamedPipeClient, NamedPipeServer};
use windows_sys::Win32::Foundation::{
    CloseHandle, GetLastError, HANDLE, INVALID_HANDLE_VALUE, LUID, LocalFree,
};
use windows_sys::Win32::Security::Authorization::{
    ConvertSecurityDescriptorToStringSecurityDescriptorW, ConvertSidToStringSidW,
    ConvertStringSecurityDescriptorToSecurityDescriptorW, GetSecurityInfo, SE_FILE_OBJECT,
};
use windows_sys::Win32::Security::{
    DACL_SECURITY_INFORMATION, GetTokenInformation, PSECURITY_DESCRIPTOR, SECURITY_ATTRIBUTES,
    TOKEN_GROUPS, TOKEN_QUERY, TOKEN_STATISTICS, TokenGroups, TokenStatistics,
};
use windows_sys::Win32::Storage::FileSystem::{
    FILE_FLAG_FIRST_PIPE_INSTANCE, FILE_FLAG_OVERLAPPED, PIPE_ACCESS_DUPLEX,
};
use windows_sys::Win32::System::Pipes::{
    CreateNamedPipeW, GetNamedPipeClientProcessId, GetNamedPipeServerProcessId, PIPE_READMODE_BYTE,
    PIPE_REJECT_REMOTE_CLIENTS, PIPE_TYPE_BYTE, PIPE_UNLIMITED_INSTANCES, PIPE_WAIT,
};
use windows_sys::Win32::System::RemoteDesktop::ProcessIdToSessionId;
use windows_sys::Win32::System::SystemServices::{SE_GROUP_LOGON_ID, SECURITY_DESCRIPTOR_REVISION};
use windows_sys::Win32::System::Threading::{
    GetCurrentProcess, OpenProcess, OpenProcessToken, PROCESS_QUERY_LIMITED_INFORMATION,
    PROCESS_TERMINATE, QueryFullProcessImageNameW, TerminateProcess,
};

pub const PIPE_SERVER_MODE: u32 =
    PIPE_TYPE_BYTE | PIPE_READMODE_BYTE | PIPE_WAIT | PIPE_REJECT_REMOTE_CLIENTS;

const PIPE_DACL_SDDL_TEMPLATE_PREFIX: &str = "D:P(A;;GA;;;";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LogonSessionInfo {
    pub luid: u64,
    pub logon_sid: String,
    pub session_id: u32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProcessIdentity {
    pub pid: u32,
    pub logon_luid: u64,
    pub session_id: u32,
    pub image_path: PathBuf,
}

#[derive(Debug)]
pub enum PeerError {
    Os(io::Error),
    LogonSessionMismatch { expected: u64, actual: u64 },
    ImageMismatch { expected: String, actual: String },
    Task(String),
}

impl fmt::Display for PeerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Os(error) => write!(f, "peer verification OS error: {error}"),
            Self::LogonSessionMismatch { expected, actual } => write!(
                f,
                "peer logon session mismatch (expected LUID {expected:#x}, got {actual:#x})"
            ),
            Self::ImageMismatch { expected, actual } => write!(
                f,
                "server executable mismatch (expected {expected}, got {actual})"
            ),
            Self::Task(message) => write!(f, "peer verification task failed: {message}"),
        }
    }
}

impl std::error::Error for PeerError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Os(error) => Some(error),
            _ => None,
        }
    }
}

impl From<io::Error> for PeerError {
    fn from(error: io::Error) -> Self {
        Self::Os(error)
    }
}

struct OwnedKernelHandle(HANDLE);

impl Drop for OwnedKernelHandle {
    fn drop(&mut self) {
        if !self.0.is_null() && self.0 != INVALID_HANDLE_VALUE {
            unsafe {
                CloseHandle(self.0);
            }
        }
    }
}

struct LocalMemory(*mut c_void);

impl Drop for LocalMemory {
    fn drop(&mut self) {
        if !self.0.is_null() {
            unsafe {
                LocalFree(self.0);
            }
        }
    }
}

pub struct PipeSecurity {
    raw: PSECURITY_DESCRIPTOR,
}

// SAFETY: the security descriptor points to immutable LocalAlloc memory and is only read.
unsafe impl Send for PipeSecurity {}
// SAFETY: shared references only read the immutable security descriptor.
unsafe impl Sync for PipeSecurity {}

impl PipeSecurity {
    pub fn for_logon_sid(logon_sid: &str) -> io::Result<Self> {
        if logon_sid.is_empty()
            || !logon_sid
                .chars()
                .all(|c| c.is_ascii_digit() || c == '-' || c == 'S' || c == 's')
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "logon SID has an unexpected format",
            ));
        }

        let sddl = format!("{PIPE_DACL_SDDL_TEMPLATE_PREFIX}{logon_sid})");
        let wide: Vec<u16> = sddl.encode_utf16().chain(std::iter::once(0)).collect();
        let mut raw: PSECURITY_DESCRIPTOR = ptr::null_mut();
        let mut size = 0u32;
        let ok = unsafe {
            ConvertStringSecurityDescriptorToSecurityDescriptorW(
                wide.as_ptr(),
                SECURITY_DESCRIPTOR_REVISION,
                &mut raw,
                &mut size,
            )
        };
        if ok == 0 || raw.is_null() {
            return Err(io::Error::from_raw_os_error(
                unsafe { GetLastError() } as i32
            ));
        }
        Ok(Self { raw })
    }

    pub fn as_ptr(&self) -> PSECURITY_DESCRIPTOR {
        self.raw
    }
}

impl Drop for PipeSecurity {
    fn drop(&mut self) {
        if !self.raw.is_null() {
            unsafe {
                LocalFree(self.raw);
            }
        }
    }
}

fn luid_value(luid: &LUID) -> u64 {
    (u64::from(luid.LowPart)) | ((luid.HighPart as u32 as u64) << 32)
}

fn token_logon_luid(token: HANDLE) -> io::Result<u64> {
    let mut stats: TOKEN_STATISTICS = unsafe { std::mem::zeroed() };
    let mut returned = 0u32;
    let ok = unsafe {
        GetTokenInformation(
            token,
            TokenStatistics,
            (&raw mut stats).cast::<c_void>(),
            std::mem::size_of::<TOKEN_STATISTICS>() as u32,
            &mut returned,
        )
    };
    if ok == 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(luid_value(&stats.AuthenticationId))
}

fn token_logon_sid(token: HANDLE) -> io::Result<String> {
    let mut needed = 0u32;
    unsafe {
        GetTokenInformation(token, TokenGroups, ptr::null_mut(), 0, &mut needed);
    }
    if needed == 0 {
        return Err(io::Error::last_os_error());
    }
    let words = (needed as usize).div_ceil(std::mem::size_of::<usize>());
    let mut buffer = vec![0usize; words];
    let ok = unsafe {
        GetTokenInformation(
            token,
            TokenGroups,
            buffer.as_mut_ptr().cast::<c_void>(),
            needed,
            &mut needed,
        )
    };
    if ok == 0 {
        return Err(io::Error::last_os_error());
    }

    let groups = buffer.as_ptr() as *const TOKEN_GROUPS;
    let count = unsafe { (*groups).GroupCount } as usize;
    let entries = unsafe { ptr::addr_of!((*groups).Groups) }
        as *const windows_sys::Win32::Security::SID_AND_ATTRIBUTES;
    let logon_sid_ptr = unsafe {
        let mut found = ptr::null_mut();
        for index in 0..count {
            let entry = &*entries.add(index);
            if entry.Attributes & (SE_GROUP_LOGON_ID as u32) == (SE_GROUP_LOGON_ID as u32) {
                found = entry.Sid;
                break;
            }
        }
        found
    };
    if logon_sid_ptr.is_null() {
        return Err(io::Error::new(
            io::ErrorKind::NotFound,
            "logon SID was not present in process token groups",
        ));
    }

    let mut sid_string: *mut u16 = ptr::null_mut();
    let ok = unsafe { ConvertSidToStringSidW(logon_sid_ptr, &mut sid_string) };
    if ok == 0 || sid_string.is_null() {
        return Err(io::Error::last_os_error());
    }
    let _guard = LocalMemory(sid_string.cast::<c_void>());
    let mut len = 0usize;
    unsafe {
        while *sid_string.add(len) != 0 {
            len += 1;
        }
        String::from_utf16(std::slice::from_raw_parts(sid_string, len))
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))
    }
}

fn logon_info_from_token(token: HANDLE) -> io::Result<LogonSessionInfo> {
    let luid = token_logon_luid(token)?;
    let logon_sid = token_logon_sid(token)?;
    let mut session_id = 0u32;
    let ok = unsafe { ProcessIdToSessionId(std::process::id(), &mut session_id) };
    if ok == 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(LogonSessionInfo {
        luid,
        logon_sid,
        session_id,
    })
}

pub fn current_logon_session() -> io::Result<LogonSessionInfo> {
    let mut token: HANDLE = ptr::null_mut();
    let ok = unsafe { OpenProcessToken(GetCurrentProcess(), TOKEN_QUERY, &mut token) };
    if ok == 0 {
        return Err(io::Error::last_os_error());
    }
    let token = OwnedKernelHandle(token);
    logon_info_from_token(token.0)
}

pub fn terminate_process_by_id(pid: u32) -> io::Result<()> {
    if pid == std::process::id() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "refusing to terminate the calling process",
        ));
    }
    let handle = unsafe { OpenProcess(PROCESS_TERMINATE, 0, pid) };
    if handle.is_null() {
        return Err(io::Error::last_os_error());
    }
    let handle = OwnedKernelHandle(handle);
    if unsafe { TerminateProcess(handle.0, 1) } == 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

pub fn process_identity(pid: u32) -> io::Result<ProcessIdentity> {
    let process = unsafe { OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION, 0, pid) };
    if process.is_null() {
        return Err(io::Error::last_os_error());
    }
    let process = OwnedKernelHandle(process);

    let mut session_id = 0u32;
    if unsafe { ProcessIdToSessionId(pid, &mut session_id) } == 0 {
        return Err(io::Error::last_os_error());
    }

    let mut buf = vec![0u16; 1024];
    let mut size = buf.len() as u32;
    if unsafe { QueryFullProcessImageNameW(process.0, 0, buf.as_mut_ptr(), &mut size) } == 0 {
        return Err(io::Error::last_os_error());
    }
    buf.truncate(size as usize);
    let image_path = PathBuf::from(String::from_utf16_lossy(&buf));

    let mut token: HANDLE = ptr::null_mut();
    if unsafe { OpenProcessToken(process.0, TOKEN_QUERY, &mut token) } == 0 {
        return Err(io::Error::last_os_error());
    }
    let token = OwnedKernelHandle(token);
    let logon_luid = token_logon_luid(token.0)?;

    Ok(ProcessIdentity {
        pid,
        logon_luid,
        session_id,
        image_path,
    })
}

fn wide_null(value: &str) -> Vec<u16> {
    value.encode_utf16().chain(std::iter::once(0)).collect()
}

pub fn create_pipe_server(
    pipe_name: &str,
    security: &PipeSecurity,
    first_instance: bool,
) -> io::Result<NamedPipeServer> {
    let name_wide = wide_null(pipe_name);
    let mut open_mode = PIPE_ACCESS_DUPLEX | FILE_FLAG_OVERLAPPED;
    if first_instance {
        open_mode |= FILE_FLAG_FIRST_PIPE_INSTANCE;
    }
    let pipe_mode = PIPE_SERVER_MODE;

    let attributes = SECURITY_ATTRIBUTES {
        nLength: std::mem::size_of::<SECURITY_ATTRIBUTES>() as u32,
        lpSecurityDescriptor: security.as_ptr(),
        bInheritHandle: 0,
    };

    let handle = unsafe {
        CreateNamedPipeW(
            name_wide.as_ptr(),
            open_mode,
            pipe_mode,
            PIPE_UNLIMITED_INSTANCES,
            65_536,
            65_536,
            0,
            &attributes,
        )
    };
    if handle.is_null() || handle == INVALID_HANDLE_VALUE {
        return Err(io::Error::last_os_error());
    }

    unsafe { NamedPipeServer::from_raw_handle(handle as RawHandle) }
}

pub fn open_pipe_client(pipe_name: &str) -> io::Result<NamedPipeClient> {
    ClientOptions::new().open(pipe_name)
}

pub fn inspect_pipe_dacl_sddl(pipe: &NamedPipeServer) -> io::Result<String> {
    let mut dacl = ptr::null_mut();
    let mut descriptor: PSECURITY_DESCRIPTOR = ptr::null_mut();
    let status = unsafe {
        GetSecurityInfo(
            pipe.as_raw_handle() as HANDLE,
            SE_FILE_OBJECT,
            DACL_SECURITY_INFORMATION,
            ptr::null_mut(),
            ptr::null_mut(),
            &mut dacl,
            ptr::null_mut(),
            &mut descriptor,
        )
    };
    if status != 0 || descriptor.is_null() {
        return Err(io::Error::from_raw_os_error(status as i32));
    }
    let _descriptor_guard = LocalMemory(descriptor);

    let mut text: *mut u16 = ptr::null_mut();
    let mut length = 0u32;
    let ok = unsafe {
        ConvertSecurityDescriptorToStringSecurityDescriptorW(
            descriptor,
            SECURITY_DESCRIPTOR_REVISION,
            DACL_SECURITY_INFORMATION,
            &mut text,
            &mut length,
        )
    };
    if ok == 0 || text.is_null() {
        return Err(io::Error::last_os_error());
    }
    let _text_guard = LocalMemory(text.cast::<c_void>());
    let slice = unsafe { std::slice::from_raw_parts(text, length as usize) };
    String::from_utf16(slice)
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))
        .map(|mut s| {
            if s.ends_with('\0') {
                s.pop();
            }
            s
        })
}

pub async fn verify_pipe_client_peer(
    pipe: &NamedPipeServer,
    expected_logon_luid: u64,
) -> Result<u32, PeerError> {
    let mut client_pid = 0u32;
    let ok =
        unsafe { GetNamedPipeClientProcessId(pipe.as_raw_handle() as HANDLE, &mut client_pid) };
    if ok == 0 {
        return Err(PeerError::Os(io::Error::last_os_error()));
    }

    let identity = tokio::task::spawn_blocking(move || process_identity(client_pid))
        .await
        .map_err(|error| PeerError::Task(error.to_string()))??;
    if identity.logon_luid != expected_logon_luid {
        return Err(PeerError::LogonSessionMismatch {
            expected: expected_logon_luid,
            actual: identity.logon_luid,
        });
    }
    Ok(client_pid)
}

pub async fn verify_pipe_server_peer(
    pipe: &NamedPipeClient,
    expected_logon_luid: u64,
    expected_image: &Path,
) -> Result<u32, PeerError> {
    let mut server_pid = 0u32;
    let ok =
        unsafe { GetNamedPipeServerProcessId(pipe.as_raw_handle() as HANDLE, &mut server_pid) };
    if ok == 0 {
        return Err(PeerError::Os(io::Error::last_os_error()));
    }

    let expected_owned = expected_image.to_path_buf();
    let identity = tokio::task::spawn_blocking(move || {
        let info = process_identity(server_pid)?;
        let actual_canonical =
            fs::canonicalize(&info.image_path).unwrap_or_else(|_| info.image_path.clone());
        let expected_canonical = fs::canonicalize(&expected_owned)?;
        Ok::<_, io::Error>((info, actual_canonical, expected_canonical))
    })
    .await
    .map_err(|error| PeerError::Task(error.to_string()))??;

    let info = identity.0;
    if info.logon_luid != expected_logon_luid {
        return Err(PeerError::LogonSessionMismatch {
            expected: expected_logon_luid,
            actual: info.logon_luid,
        });
    }

    let actual_canonical = identity.1;
    let expected_canonical = identity.2;
    if !paths_equal(&actual_canonical, &expected_canonical) {
        return Err(PeerError::ImageMismatch {
            expected: expected_canonical.display().to_string(),
            actual: actual_canonical.display().to_string(),
        });
    }

    Ok(server_pid)
}

fn paths_equal(a: &Path, b: &Path) -> bool {
    fn normalize(path: &Path) -> String {
        let text = path.to_string_lossy();
        let trimmed = text.strip_prefix(r"\\?\").unwrap_or(&text);
        trimmed.to_lowercase()
    }
    normalize(a) == normalize(b)
}

pub fn spawn_detached_process(exe_path: &std::path::Path, args: &[String]) -> io::Result<u32> {
    spawn_detached_process_scoped_env(exe_path, args, &[])
}

pub fn spawn_detached_process_scoped_env(
    exe_path: &std::path::Path,
    args: &[String],
    exclude_env_names: &[String],
) -> io::Result<u32> {
    let block = crate::build_scoped_env_block(std::env::vars_os(), exclude_env_names);
    spawn_detached_process_with_block(exe_path, args, Some(&block))
}

pub fn spawn_detached_process_with_block(
    exe_path: &std::path::Path,
    args: &[String],
    env_block: Option<&[u16]>,
) -> io::Result<u32> {
    use std::ffi::c_void;
    use windows_sys::Win32::System::Threading::{
        CREATE_NO_WINDOW, CREATE_UNICODE_ENVIRONMENT, CreateProcessW,
        DeleteProcThreadAttributeList, EXTENDED_STARTUPINFO_PRESENT,
        InitializeProcThreadAttributeList, LPPROC_THREAD_ATTRIBUTE_LIST,
        PROC_THREAD_ATTRIBUTE_HANDLE_LIST, PROCESS_INFORMATION, STARTF_USESTDHANDLES,
        STARTUPINFOEXW, UpdateProcThreadAttribute,
    };

    let raw_str = exe_path
        .to_str()
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "executable path not UTF-8"))?;
    let exe_str = raw_str;
    let exe_wide: Vec<u16> = exe_str.encode_utf16().chain(std::iter::once(0)).collect();

    let mut all_args = Vec::with_capacity(args.len() + 1);
    all_args.push(exe_str.to_owned());
    all_args.extend(args.iter().cloned());
    let command_line = all_args
        .iter()
        .map(|arg| quote_windows_arg(arg))
        .collect::<Vec<_>>()
        .join(" ");
    let mut cmd_wide: Vec<u16> = command_line
        .encode_utf16()
        .chain(std::iter::once(0))
        .collect();

    use windows_sys::Win32::Foundation::{HANDLE_FLAG_INHERIT, SetHandleInformation};

    let null_in = std::fs::OpenOptions::new().read(true).open("NUL")?;
    let null_out = std::fs::OpenOptions::new().write(true).open("NUL")?;
    let null_err = std::fs::OpenOptions::new().write(true).open("NUL")?;
    let handles: [windows_sys::Win32::Foundation::HANDLE; 3] = [
        null_in.as_raw_handle() as windows_sys::Win32::Foundation::HANDLE,
        null_out.as_raw_handle() as windows_sys::Win32::Foundation::HANDLE,
        null_err.as_raw_handle() as windows_sys::Win32::Foundation::HANDLE,
    ];
    for handle in handles {
        if unsafe { SetHandleInformation(handle, HANDLE_FLAG_INHERIT, HANDLE_FLAG_INHERIT) } == 0 {
            return Err(io::Error::last_os_error());
        }
    }

    let mut list_size = 0usize;
    unsafe {
        InitializeProcThreadAttributeList(std::ptr::null_mut(), 1, 0, &mut list_size);
    }
    if list_size == 0 {
        return Err(io::Error::last_os_error());
    }
    let words = list_size.div_ceil(std::mem::size_of::<usize>());
    let mut list_buf = vec![0usize; words];
    let list_ptr = list_buf.as_mut_ptr().cast::<c_void>() as LPPROC_THREAD_ATTRIBUTE_LIST;
    let ok = unsafe { InitializeProcThreadAttributeList(list_ptr, 1, 0, &mut list_size) };
    if ok == 0 {
        return Err(io::Error::last_os_error());
    }
    struct AttrListGuard(LPPROC_THREAD_ATTRIBUTE_LIST);
    impl Drop for AttrListGuard {
        fn drop(&mut self) {
            unsafe {
                DeleteProcThreadAttributeList(self.0);
            }
        }
    }
    let _attr_guard = AttrListGuard(list_ptr);

    let ok = unsafe {
        UpdateProcThreadAttribute(
            list_ptr,
            0,
            PROC_THREAD_ATTRIBUTE_HANDLE_LIST as usize,
            handles.as_ptr().cast::<c_void>(),
            std::mem::size_of_val(&handles),
            std::ptr::null_mut(),
            std::ptr::null(),
        )
    };
    if ok == 0 {
        return Err(io::Error::last_os_error());
    }

    let mut si: STARTUPINFOEXW = unsafe { std::mem::zeroed() };
    si.StartupInfo.cb = std::mem::size_of::<STARTUPINFOEXW>() as u32;
    si.StartupInfo.dwFlags = STARTF_USESTDHANDLES;
    si.StartupInfo.hStdInput = handles[0];
    si.StartupInfo.hStdOutput = handles[1];
    si.StartupInfo.hStdError = handles[2];
    si.lpAttributeList = list_ptr;

    let mut pi: PROCESS_INFORMATION = unsafe { std::mem::zeroed() };
    let creation_flags = EXTENDED_STARTUPINFO_PRESENT
        | CREATE_NO_WINDOW
        | if env_block.is_some() {
            CREATE_UNICODE_ENVIRONMENT
        } else {
            0
        };
    let env_ptr = env_block.map_or(std::ptr::null(), |block| block.as_ptr().cast::<c_void>());
    let ok = unsafe {
        CreateProcessW(
            exe_wide.as_ptr(),
            cmd_wide.as_mut_ptr(),
            std::ptr::null(),
            std::ptr::null(),
            1,
            creation_flags,
            env_ptr,
            std::ptr::null(),
            (&raw const si.StartupInfo)
                as *const windows_sys::Win32::System::Threading::STARTUPINFOW,
            &mut pi,
        )
    };
    if ok == 0 {
        return Err(io::Error::last_os_error());
    }

    for handle in [pi.hProcess, pi.hThread] {
        unsafe {
            CloseHandle(handle);
        }
    }
    Ok(pi.dwProcessId)
}

fn quote_windows_arg(arg: &str) -> String {
    if !arg.is_empty() && !arg.contains([' ', '\t', '"']) {
        return arg.to_owned();
    }
    let mut out = String::from("\"");
    let mut backslashes = 0usize;
    for ch in arg.chars() {
        if ch == '\\' {
            backslashes += 1;
        } else if ch == '"' {
            out.push_str(&"\\".repeat(backslashes * 2 + 1));
            out.push('"');
            backslashes = 0;
        } else {
            if backslashes > 0 {
                out.push_str(&"\\".repeat(backslashes));
                backslashes = 0;
            }
            out.push(ch);
        }
    }
    if backslashes > 0 {
        out.push_str(&"\\".repeat(backslashes * 2));
    }
    out.push('"');
    out
}
