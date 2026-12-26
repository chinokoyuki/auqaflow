use std::os::windows::ffi::OsStrExt;
use std::ptr;
use std::slice;

use windows_sys::Win32::Foundation::{CloseHandle, HANDLE};
use windows_sys::Win32::Foundation::{ERROR_NOT_FOUND, GetLastError};
use windows_sys::Win32::Security::Credentials::{
    CRED_MAX_CREDENTIAL_BLOB_SIZE, CRED_PERSIST_LOCAL_MACHINE, CRED_TYPE_GENERIC, CREDENTIALW,
    CredDeleteW, CredFree, CredReadW, CredWriteW,
};
use windows_sys::Win32::System::Threading::{
    CreateMutexW, INFINITE, ReleaseMutex, WaitForSingleObject,
};

use auqaflow_core::{Credential, CredentialError, CredentialRef, CredentialStore};

pub struct WindowsCredentialVault;

impl WindowsCredentialVault {
    pub const fn new() -> Self {
        Self
    }
}

impl Default for WindowsCredentialVault {
    fn default() -> Self {
        Self::new()
    }
}

impl std::fmt::Debug for WindowsCredentialVault {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("WindowsCredentialVault")
    }
}

struct CredentialHandleGuard(*mut CREDENTIALW);

impl Drop for CredentialHandleGuard {
    fn drop(&mut self) {
        if !self.0.is_null() {
            unsafe { CredFree(self.0.cast()) };
        }
    }
}

fn wide_null(text: &str) -> Vec<u16> {
    std::ffi::OsStr::new(text)
        .encode_wide()
        .chain(std::iter::once(0))
        .collect()
}

fn last_os_error_message(action: &str) -> String {
    let code = unsafe { GetLastError() };
    format!("{action} failed (os error code {code})")
}

// Windows Credential Manager drops or hides entries when CredWriteW calls run
// concurrently across threads/processes (reproduced on Windows 11 with zero
// intervening deletes). Serialize vault mutations session-wide with a named
// kernel mutex; reads remain concurrent.
struct VaultWriteLockGuard(HANDLE);

impl Drop for VaultWriteLockGuard {
    fn drop(&mut self) {
        unsafe {
            let _ = ReleaseMutex(self.0);
            let _ = CloseHandle(self.0);
        }
    }
}

fn acquire_vault_write_lock() -> Result<VaultWriteLockGuard, CredentialError> {
    let name = wide_null(r"Local\auqaflow-credential-vault-write-v1");
    let handle = unsafe { CreateMutexW(ptr::null(), 0, name.as_ptr()) };
    if handle.is_null() {
        return Err(CredentialError::new(last_os_error_message(
            "vault write lock create",
        )));
    }
    let wait = unsafe { WaitForSingleObject(handle, INFINITE) };
    if wait != 0x0000_0000 && wait != 0x0000_0080 {
        unsafe {
            let _ = CloseHandle(handle);
        }
        return Err(CredentialError::new(format!(
            "vault write lock wait failed (status {wait:#x})"
        )));
    }
    Ok(VaultWriteLockGuard(handle))
}

impl CredentialStore for WindowsCredentialVault {
    fn set(
        &self,
        reference: &CredentialRef,
        credential: &Credential,
    ) -> Result<(), CredentialError> {
        let target = reference.as_str();
        if target.is_empty() || target.encode_utf16().count() > 32_000 {
            return Err(CredentialError::new("credential target name is invalid"));
        }
        let secret_bytes = credential.expose_secret().as_bytes();
        if secret_bytes.is_empty() || secret_bytes.len() > CRED_MAX_CREDENTIAL_BLOB_SIZE as usize {
            return Err(CredentialError::new(
                "credential blob size is outside the Windows vault limit",
            ));
        }

        let target_wide = wide_null(target);
        let username_wide = wide_null("auqaflow");
        let _write_guard = acquire_vault_write_lock()?;
        let mut cred = CREDENTIALW {
            Type: CRED_TYPE_GENERIC,
            TargetName: target_wide.as_ptr() as *mut u16,
            CredentialBlobSize: secret_bytes.len() as u32,
            CredentialBlob: secret_bytes.as_ptr() as *mut u8,
            Persist: CRED_PERSIST_LOCAL_MACHINE,
            UserName: username_wide.as_ptr() as *mut u16,
            ..unsafe { std::mem::zeroed() }
        };
        cred.AttributeCount = 0;
        cred.Attributes = ptr::null_mut();

        let ok = unsafe { CredWriteW(&cred, 0) };
        if ok == 0 {
            return Err(CredentialError::new(last_os_error_message("vault write")));
        }
        Ok(())
    }

    fn resolve(&self, reference: &CredentialRef) -> Result<Option<Credential>, CredentialError> {
        let target_wide = wide_null(reference.as_str());
        let mut raw: *mut CREDENTIALW = ptr::null_mut();
        let ok = unsafe { CredReadW(target_wide.as_ptr(), CRED_TYPE_GENERIC, 0, &mut raw) };
        if ok == 0 {
            let code = unsafe { GetLastError() };
            if code == ERROR_NOT_FOUND {
                return Ok(None);
            }
            return Err(CredentialError::new(format!(
                "vault read failed (os error code {code})"
            )));
        }
        if raw.is_null() {
            return Err(CredentialError::new("vault read returned a null record"));
        }
        let _guard = CredentialHandleGuard(raw);
        let cred = unsafe { &*raw };
        if cred.CredentialBlob.is_null() || cred.CredentialBlobSize == 0 {
            return Ok(None);
        }
        let bytes = unsafe {
            slice::from_raw_parts(
                cred.CredentialBlob as *const u8,
                cred.CredentialBlobSize as usize,
            )
        };
        let text = std::str::from_utf8(bytes)
            .map_err(|_| CredentialError::new("vault entry is not valid UTF-8"))?;
        Ok(Some(Credential::new(text)))
    }

    fn clear(&self, reference: &CredentialRef) -> Result<(), CredentialError> {
        let _write_guard = acquire_vault_write_lock()?;
        let target_wide = wide_null(reference.as_str());
        let ok = unsafe { CredDeleteW(target_wide.as_ptr(), CRED_TYPE_GENERIC, 0) };
        if ok == 0 {
            let code = unsafe { GetLastError() };
            if code == ERROR_NOT_FOUND {
                return Ok(());
            }
            return Err(CredentialError::new(format!(
                "vault clear failed (os error code {code})"
            )));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::time::{SystemTime, UNIX_EPOCH};

    use super::*;
    use std::sync::atomic::{AtomicU64, Ordering};

    struct CleanupTargets {
        vault: WindowsCredentialVault,
        refs: Vec<CredentialRef>,
    }

    impl Drop for CleanupTargets {
        fn drop(&mut self) {
            for r in &self.refs {
                let _ = self.vault.clear(r);
            }
        }
    }

    #[test]
    fn windows_credential_manager_round_trip_isolated_and_cleaned() {
        static NEXT: AtomicU64 = AtomicU64::new(1);
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        let ns = format!(
            "auqaflow/test-only/{}/{}",
            std::process::id(),
            (nanos as u64) ^ NEXT.fetch_add(1, Ordering::Relaxed)
        );
        let vault = WindowsCredentialVault::new();
        let ref_a = CredentialRef::new(format!("{ns}/a"));
        let ref_b = CredentialRef::new(format!("{ns}/b"));
        let mut guard = CleanupTargets {
            vault,
            refs: vec![ref_a.clone(), ref_b.clone()],
        };

        let vault = &guard.vault;
        assert!(vault.resolve(&ref_a).unwrap().is_none());

        let canary = "sk-synthetic-wincred-canary-7f3a91";
        vault.set(&ref_a, &Credential::new(canary)).unwrap();
        vault
            .set(&ref_b, &Credential::new("sk-other-entry-value"))
            .unwrap();

        let loaded = vault.resolve(&ref_a).unwrap().expect("entry exists");
        assert_eq!(loaded.expose_secret(), canary);
        assert!(!format!("{loaded:?}").contains(canary));

        vault.clear(&ref_a).unwrap();
        vault.clear(&ref_a).unwrap();
        assert!(vault.resolve(&ref_a).unwrap().is_none());
        assert!(vault.resolve(&ref_b).unwrap().is_some());

        for r in &guard.refs {
            let _ = vault.clear(r);
        }
        guard.refs.clear();
        assert!(vault.resolve(&ref_a).unwrap().is_none());
        assert!(vault.resolve(&ref_b).unwrap().is_none());
    }

    #[test]
    fn concurrent_vault_writes_do_not_lose_entries() {
        let mut handles = Vec::new();
        for t in 0..4u32 {
            handles.push(std::thread::spawn(move || {
                let vault = WindowsCredentialVault::new();
                let mut refs = Vec::new();
                for i in 0..4u32 {
                    let nanos = SystemTime::now()
                        .duration_since(UNIX_EPOCH)
                        .unwrap_or_default()
                        .as_nanos();
                    let target = format!(
                        "auqaflow/test-only/parallel/{}/{t}-{i}-{nanos}",
                        std::process::id()
                    );
                    let r = CredentialRef::new(target);
                    refs.push(r.clone());
                    vault
                        .set(
                            &r,
                            &Credential::new(format!("sk-synthetic-parallel-{t}-{i}")),
                        )
                        .unwrap();
                }
                for r in &refs {
                    assert!(
                        vault.resolve(r).unwrap().is_some(),
                        "vault entry must survive"
                    );
                    let _ = vault.clear(r);
                }
            }));
        }
        for h in handles {
            h.join().unwrap();
        }
    }
}
