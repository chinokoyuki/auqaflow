use std::collections::HashMap;
use std::fs;
use std::io;
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use auqaflow_core::{Credential, CredentialError, CredentialRef, CredentialStore};

static WORKSPACE_COUNTER: AtomicU64 = AtomicU64::new(0);

pub struct TempWorkspace {
    path: PathBuf,
}

impl TempWorkspace {
    pub fn new() -> io::Result<Self> {
        let base = std::env::temp_dir();
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |duration| duration.as_nanos());

        for _ in 0..32 {
            let unique = WORKSPACE_COUNTER.fetch_add(1, Ordering::Relaxed);
            let candidate = base.join(format!(
                "auqaflow-fixture-{}-{nanos}-{unique}",
                std::process::id()
            ));
            match fs::create_dir(&candidate) {
                Ok(()) => return Ok(Self { path: candidate }),
                Err(error) if error.kind() == io::ErrorKind::AlreadyExists => continue,
                Err(error) => return Err(error),
            }
        }

        Err(io::Error::new(
            io::ErrorKind::AlreadyExists,
            "could not allocate a unique temporary workspace directory",
        ))
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn write_file(&self, relative: impl AsRef<Path>, contents: &str) -> io::Result<PathBuf> {
        let relative = relative.as_ref();
        let mut has_normal_segment = false;

        for component in relative.components() {
            match component {
                Component::Normal(segment) if !segment.as_encoded_bytes().contains(&b':') => {
                    has_normal_segment = true;
                }
                Component::Normal(_)
                | Component::ParentDir
                | Component::RootDir
                | Component::Prefix(_) => {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "fixture path must be relative to the fixture root without drive prefixes, colons or parent traversal",
                    ));
                }
                Component::CurDir => {}
            }
        }

        if relative.is_absolute() || relative.has_root() || !has_normal_segment {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "fixture path must name a file below the fixture root",
            ));
        }

        let path = self.path.join(relative);
        if !path.starts_with(&self.path) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "fixture path escapes the fixture root",
            ));
        }

        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)?;
        }
        fs::write(&path, contents)?;
        Ok(path)
    }
}

impl Drop for TempWorkspace {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}

#[derive(Default)]
pub struct SyntheticCredentialStore {
    entries: HashMap<String, String>,
}

impl SyntheticCredentialStore {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_credential(mut self, reference: &CredentialRef, secret: &str) -> Self {
        self.insert(reference, secret);
        self
    }

    pub fn insert(&mut self, reference: &CredentialRef, secret: &str) {
        self.entries
            .insert(reference.as_str().to_owned(), secret.to_owned());
    }
}

impl CredentialStore for SyntheticCredentialStore {
    fn resolve(&self, reference: &CredentialRef) -> Result<Option<Credential>, CredentialError> {
        Ok(self
            .entries
            .get(reference.as_str())
            .map(|secret| Credential::new(secret.as_str())))
    }
}
