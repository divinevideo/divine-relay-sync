// ABOUTME: Tests for state persistence and locking
// ABOUTME: Verifies state save/load and lock file handling

use relay_sync::state::{StateManager, SyncState};
use tempfile::tempdir;

#[test]
fn test_state_key_generation() {
    let key1 = StateManager::compute_key("source.com", "dest.com", &[1, 7], &[]);
    let key2 = StateManager::compute_key("source.com", "dest.com", &[7, 1], &[]); // same, different order
    let key3 = StateManager::compute_key("source.com", "dest.com", &[1], &[]);

    assert_eq!(key1, key2); // Order shouldn't matter
    assert_ne!(key1, key3); // Different filters = different key
}

#[test]
fn test_state_save_load() {
    let dir = tempdir().unwrap();
    let manager = StateManager::new(dir.path()).unwrap();

    let mut state = SyncState::new("source.com", "dest.com");
    state.events_synced = 100;
    state.cursor_created_at = Some(1234567890);

    manager.save(&state).unwrap();

    let loaded = manager.load("source.com", "dest.com", &[], &[]).unwrap();
    assert!(loaded.is_some());
    let loaded = loaded.unwrap();
    assert_eq!(loaded.events_synced, 100);
    assert_eq!(loaded.cursor_created_at, Some(1234567890));
}

#[test]
fn test_lock_file() {
    let dir = tempdir().unwrap();
    let manager = StateManager::new(dir.path()).unwrap();

    // Acquire lock
    let lock = manager.acquire_lock("source.com", "dest.com", &[], &[]).unwrap();
    assert!(lock.is_some());

    // Can't acquire again while held
    let lock2 = manager.try_acquire_lock("source.com", "dest.com", &[], &[]);
    assert!(lock2.is_err() || lock2.unwrap().is_none());
}

#[test]
fn test_failure_logging() {
    let dir = tempdir().unwrap();
    let manager = StateManager::new(dir.path()).unwrap();

    manager.log_failure("source.com", "dest.com", &[], &[], "event123", "rate_limited").unwrap();
    manager.log_failure("source.com", "dest.com", &[], &[], "event456", "blocked").unwrap();

    let failures = manager.load_failures("source.com", "dest.com", &[], &[]).unwrap();
    assert_eq!(failures.len(), 2);
}

#[cfg(unix)]
#[test]
fn stale_owner_recovery_is_serialized_before_reading_the_marker() {
    use std::sync::Barrier;
    let dir = tempdir().unwrap();
    let manager = StateManager::new(dir.path()).unwrap();
    let marker = dir.path().join("recover.lock");
    let host = hostname::get().unwrap();
    let owner = std::process::Command::new("true").spawn().unwrap();
    let pid = owner.id();
    assert!(owner.wait_with_output().unwrap().status.success());
    let stale = format!("{}:{pid}:0", host.to_string_lossy());
    std::fs::write(&marker, &stale).unwrap();

    // Simulate a first recoverer paused before removing the stale marker.
    let guard = std::fs::File::create(dir.path().join("recover.guard")).unwrap();
    guard.try_lock().unwrap();
    assert!(manager.acquire_scope_lock("recover").unwrap().is_none());
    assert_eq!(std::fs::read_to_string(&marker).unwrap(), stale);
    drop(guard);

    let start = Barrier::new(2);
    let attempt = || {
        start.wait();
        manager.acquire_scope_lock("recover").unwrap()
    };
    std::thread::scope(|scope| {
        let first = scope.spawn(attempt);
        let second = attempt();
        let first = first.join().unwrap();
        assert_ne!(first.is_some(), second.is_some());
        assert!(manager.acquire_scope_lock("recover").unwrap().is_none());
    });
    assert!(manager.acquire_scope_lock("recover").unwrap().is_some());
}

#[test]
fn leftover_marker_with_our_own_pid_is_recovered_under_the_guard() {
    // A restarted container keeps its hostname and usually its PID, so a
    // killed run can leave a marker that names the process now starting.
    let dir = tempdir().unwrap();
    let manager = StateManager::new(dir.path()).unwrap();
    let host = hostname::get().unwrap();
    let marker = format!("{}:{}:0", host.to_string_lossy(), std::process::id());
    std::fs::write(dir.path().join("restart.lock"), marker).unwrap();

    let held = manager.acquire_scope_lock("restart").unwrap();
    assert!(held.is_some());
    // The same marker contents still block while this process owns the guard.
    assert!(manager.acquire_scope_lock("restart").unwrap().is_none());
}
