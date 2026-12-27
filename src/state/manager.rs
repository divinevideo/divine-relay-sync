// ABOUTME: State manager for persistence and locking
// ABOUTME: Manages sync state, lock files, and failure logs

#[cfg(unix)]
use libc;

use crate::error::{Error, ErrorKind};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::fs::{self, File, OpenOptions};
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

#[cfg(unix)]
use std::os::unix::fs::PermissionsExt;

use super::failures::FailureEntry;

/// Manages state persistence for relay synchronization
pub struct StateManager {
    state_dir: PathBuf,
}

/// Sync state persisted to disk
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SyncState {
    pub source: String,
    pub dest: String,
    pub events_synced: u64,
    pub cursor_created_at: Option<i64>,
    pub cursor_id: Option<String>,
    pub last_updated: i64,
}

/// Lock guard that releases lock on drop
pub struct LockGuard {
    path: PathBuf,
    // Released only after Drop removes the owner marker.
    guard: File,
}

impl SyncState {
    pub fn new(source: &str, dest: &str) -> Self {
        Self {
            source: source.to_string(),
            dest: dest.to_string(),
            events_synced: 0,
            cursor_created_at: None,
            cursor_id: None,
            last_updated: now(),
        }
    }

    pub fn update_cursor(&mut self, created_at: i64, event_id: String) {
        self.cursor_created_at = Some(created_at);
        self.cursor_id = Some(event_id);
        self.last_updated = now();
    }

    pub fn increment_events(&mut self, count: u64) {
        self.events_synced += count;
        self.last_updated = now();
    }
}

impl StateManager {
    /// Create a new StateManager
    pub fn new(state_dir: &Path) -> Result<Self, Error> {
        fs::create_dir_all(state_dir).map_err(|e| {
            Error::new(
                ErrorKind::StateError,
                format!("Failed to create state directory: {}", e),
            )
        })?;

        #[cfg(unix)]
        {
            // Set directory permissions to 700 (owner only)
            let perms = fs::Permissions::from_mode(0o700);
            fs::set_permissions(state_dir, perms).map_err(|e| {
                Error::new(
                    ErrorKind::StateError,
                    format!("Failed to set directory permissions: {}", e),
                )
            })?;
        }

        Ok(Self {
            state_dir: state_dir.to_path_buf(),
        })
    }

    /// Compute unique state key from sync parameters
    pub fn compute_key(source: &str, dest: &str, kinds: &[u16], authors: &[String]) -> String {
        let mut kinds = kinds.to_vec();
        kinds.sort_unstable();
        kinds.dedup();
        let mut authors = authors.to_vec();
        authors.sort();
        authors.dedup();
        // Structured encoding prevents concatenation collisions between fields.
        let encoded = serde_json::to_vec(&(source, dest, kinds, authors))
            .expect("serializing strings and integers cannot fail");
        hex::encode(Sha256::digest(encoded))
    }

    fn state_path(&self, key: &str) -> PathBuf {
        self.state_dir.join(format!("{}.json", key))
    }

    fn lock_path(&self, key: &str) -> PathBuf {
        self.state_dir.join(format!("{}.lock", key))
    }

    fn failure_path(&self, key: &str) -> PathBuf {
        self.state_dir.join(format!("{}.failures.log", key))
    }

    /// Save state to disk
    pub fn save(&self, state: &SyncState) -> Result<(), Error> {
        let key = Self::compute_key(&state.source, &state.dest, &[], &[]);
        self.save_for_scope(state, &key)
    }

    /// Atomically replace the checkpoint for the exact selection policy.
    pub fn save_for_scope(&self, state: &SyncState, key: &str) -> Result<(), Error> {
        let path = self.state_path(key);
        let json = serde_json::to_string_pretty(state).map_err(|e| {
            Error::new(
                ErrorKind::StateError,
                format!("Failed to serialize state: {}", e),
            )
        })?;

        let mut file = tempfile::NamedTempFile::new_in(&self.state_dir)
            .map_err(|e| Error::with_source(ErrorKind::StateError, "create checkpoint", e))?;
        // NamedTempFile creates owner-only files. Persist only after a complete
        // write, so an interrupted replacement leaves the previous checkpoint.
        file.write_all(json.as_bytes())
            .map_err(|e| Error::with_source(ErrorKind::StateError, "write checkpoint", e))?;
        file.as_file()
            .sync_all()
            .map_err(|e| Error::with_source(ErrorKind::StateError, "sync checkpoint", e))?;
        file.persist(path)
            .map_err(|e| Error::with_source(ErrorKind::StateError, "replace checkpoint", e))?;

        Ok(())
    }

    /// Load state from disk
    pub fn load(
        &self,
        source: &str,
        dest: &str,
        kinds: &[u16],
        authors: &[String],
    ) -> Result<Option<SyncState>, Error> {
        let key = Self::compute_key(source, dest, kinds, authors);
        self.load_for_scope(&key)
    }

    /// Load a checkpoint only from its complete selection-policy namespace.
    pub fn load_for_scope(&self, key: &str) -> Result<Option<SyncState>, Error> {
        let path = self.state_path(key);

        if !path.exists() {
            return Ok(None);
        }

        let data = fs::read_to_string(&path).map_err(|e| {
            Error::new(
                ErrorKind::StateError,
                format!("Failed to read state file: {}", e),
            )
        })?;

        let state: SyncState = serde_json::from_str(&data).map_err(|e| {
            Error::new(
                ErrorKind::StateError,
                format!("Failed to parse state: {}", e),
            )
        })?;

        Ok(Some(state))
    }

    /// Check if a process is still running
    fn is_process_running(pid: u32) -> bool {
        #[cfg(unix)]
        {
            // On Unix, signal 0 checks if process exists without actually sending a signal
            unsafe {
                libc::kill(pid as i32, 0) == 0
                    || std::io::Error::last_os_error().raw_os_error() != Some(libc::ESRCH)
            }
        }
        #[cfg(not(unix))]
        {
            // On non-Unix, assume process is running (safer default)
            true
        }
    }

    /// A lock is stale only when its local owner is demonstrably dead.
    /// Call this only while holding the scope guard: a live owner in this
    /// process would hold that guard, so our own PID names a previous run.
    fn is_lock_stale(lock_path: &Path) -> bool {
        if let Ok(content) = fs::read_to_string(lock_path) {
            // Format: hostname:pid:timestamp
            let parts: Vec<&str> = content.split(':').collect();
            if parts.len() >= 3 {
                // Check if PID is still running (only if same host)
                let lock_hostname = parts[0];
                let current_hostname = hostname::get()
                    .map(|h| h.to_string_lossy().to_string())
                    .unwrap_or_else(|_| "unknown".to_string());

                if lock_hostname == current_hostname {
                    if let Ok(pid) = parts[1].parse::<u32>() {
                        return pid == std::process::id() || !Self::is_process_running(pid);
                    }
                }
                // A remote or unreadable owner is not proof of a stale lock.
            }
        }
        false
    }

    /// Acquire lock (blocking)
    pub fn acquire_lock(
        &self,
        source: &str,
        dest: &str,
        kinds: &[u16],
        authors: &[String],
    ) -> Result<Option<LockGuard>, Error> {
        let key = Self::compute_key(source, dest, kinds, authors);
        self.acquire_scope_lock(&key)
    }

    /// Hold the same selection-policy lock for the whole transfer.
    pub fn acquire_scope_lock(&self, key: &str) -> Result<Option<LockGuard>, Error> {
        let lock_path = self.lock_path(key);

        // Keep the guard inode stable. Unlinking it would let a second process
        // lock a replacement while we still hold the original descriptor.
        let guard = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(lock_path.with_extension("guard"))
            .map_err(|e| Error::with_source(ErrorKind::StateError, "open scope guard", e))?;
        match guard.try_lock() {
            Ok(()) => {}
            Err(std::fs::TryLockError::WouldBlock) => return Ok(None),
            Err(std::fs::TryLockError::Error(e)) => {
                return Err(Error::with_source(ErrorKind::StateError, "lock scope", e));
            }
        }

        // Respect existing owner markers. Only the guard holder may recover
        // a stale marker, and a crash during setup cannot leave an empty one.
        if Self::is_lock_stale(&lock_path) {
            fs::remove_file(&lock_path)
                .map_err(|e| Error::with_source(ErrorKind::StateError, "remove stale owner", e))?;
        }
        let mut marker = tempfile::NamedTempFile::new_in(&self.state_dir)
            .map_err(|e| Error::with_source(ErrorKind::StateError, "create lock marker", e))?;
        let hostname = hostname::get()
            .map_err(|e| Error::with_source(ErrorKind::StateError, "read hostname", e))?;
        write!(
            marker,
            "{}:{}:{}",
            hostname.to_string_lossy(),
            std::process::id(),
            now()
        )
        .map_err(|e| Error::with_source(ErrorKind::StateError, "write lock marker", e))?;
        match marker.persist_noclobber(&lock_path) {
            Ok(_) => Ok(Some(LockGuard {
                path: lock_path,
                guard,
            })),
            Err(e) if e.error.kind() == std::io::ErrorKind::AlreadyExists => {
                // Nobody else holds the guard, so this may be a leftover only a
                // person can clear. Its file name is a hash; say which it is.
                Err(Error::new(
                    ErrorKind::StateError,
                    format!(
                        "lock marker {} names owner {}, which cannot be confirmed dead; \
                         delete it if that sync is no longer running",
                        lock_path.display(),
                        fs::read_to_string(&lock_path).unwrap_or_else(|_| "unknown".to_string())
                    ),
                ))
            }
            Err(e) => Err(Error::with_source(
                ErrorKind::StateError,
                "publish lock marker",
                e.error,
            )),
        }
    }

    /// Try to acquire lock (non-blocking)
    pub fn try_acquire_lock(
        &self,
        source: &str,
        dest: &str,
        kinds: &[u16],
        authors: &[String],
    ) -> Result<Option<LockGuard>, Error> {
        self.acquire_lock(source, dest, kinds, authors)
    }

    /// Log a failure to sync an event
    pub fn log_failure(
        &self,
        source: &str,
        dest: &str,
        kinds: &[u16],
        authors: &[String],
        event_id: &str,
        reason: &str,
    ) -> Result<(), Error> {
        let key = Self::compute_key(source, dest, kinds, authors);
        let path = self.failure_path(&key);

        let mut file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&path)
            .map_err(|e| {
                Error::new(
                    ErrorKind::StateError,
                    format!("Failed to open failure log: {}", e),
                )
            })?;

        #[cfg(unix)]
        {
            // Set file permissions to 600
            let perms = fs::Permissions::from_mode(0o600);
            file.set_permissions(perms).map_err(|e| {
                Error::new(
                    ErrorKind::StateError,
                    format!("Failed to set failure log permissions: {}", e),
                )
            })?;
        }

        let timestamp = now();
        let line = format!("{}:{}:{}\n", timestamp, event_id, reason);
        file.write_all(line.as_bytes()).map_err(|e| {
            Error::new(
                ErrorKind::StateError,
                format!("Failed to write failure log: {}", e),
            )
        })?;

        Ok(())
    }

    /// Load failure log
    pub fn load_failures(
        &self,
        source: &str,
        dest: &str,
        kinds: &[u16],
        authors: &[String],
    ) -> Result<Vec<FailureEntry>, Error> {
        let key = Self::compute_key(source, dest, kinds, authors);
        let path = self.failure_path(&key);

        if !path.exists() {
            return Ok(Vec::new());
        }

        let file = File::open(&path).map_err(|e| {
            Error::new(
                ErrorKind::StateError,
                format!("Failed to open failure log: {}", e),
            )
        })?;

        let reader = BufReader::new(file);
        let mut failures = Vec::new();

        for line in reader.lines() {
            let line = line.map_err(|e| {
                Error::new(
                    ErrorKind::StateError,
                    format!("Failed to read failure log: {}", e),
                )
            })?;
            if let Some(entry) = FailureEntry::parse(&line) {
                failures.push(entry);
            }
        }

        Ok(failures)
    }
}

impl Drop for LockGuard {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.path);
        // Closing the file is not enough: a child process forked meanwhile
        // shares this lock until it execs. An explicit unlock ends it for both.
        let _ = self.guard.unlock();
    }
}

fn now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs() as i64
}
