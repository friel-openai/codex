use super::*;
use codex_exec_server_protocol::ExecParams;
use codex_exec_server_protocol::ProcessId;
use codex_utils_path_uri::PathUri;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::Mutex;

fn operation() -> SelectedWorkerOperation {
    ExecParams {
        process_id: ProcessId::from("private-test"),
        metadata: None,
        argv: vec!["echo".into(), "approved".into()],
        cwd: PathUri::from_host_native_path(std::env::current_dir().expect("cwd"))
            .expect("absolute cwd"),
        env_policy: None,
        shell_snapshot: None,
        env: HashMap::from([("EXAMPLE".into(), "secret".into())]),
        tty: false,
        pipe_stdin: false,
        arg0: None,
        sandbox: None,
        enforce_managed_network: false,
        managed_network: None,
        network_proxy: None,
    }
    .into()
}

#[test]
fn candidate_is_bound_to_one_operation_connection_and_use() {
    let mut candidates = SelectedWorkerCandidates::default();
    let connection = Uuid::new_v4();
    let other_connection = Uuid::new_v4();
    let now = Instant::now();
    let original = operation();
    let token = candidates
        .prepare(connection, original.clone(), now, Duration::from_secs(1))
        .expect("candidate");
    assert!(
        candidates
            .with_candidate(other_connection, &token, &original, now, || ())
            .is_none()
    );
    let mut changed = original.clone();
    changed.argv.push("other".into());
    assert!(
        candidates
            .with_candidate(connection, &token, &changed, now, || ())
            .is_none()
    );
    assert!(
        candidates
            .with_candidate(connection, &token, &original, now, || ())
            .is_none(),
        "a mismatched operation consumes the candidate"
    );
    let token = candidates
        .prepare(connection, original.clone(), now, Duration::from_secs(1))
        .expect("replacement");
    assert_eq!(
        candidates.with_candidate(connection, &token, &original, now, || "accepted"),
        Some("accepted")
    );
    assert!(
        candidates
            .with_candidate(connection, &token, &original, now, || ())
            .is_none()
    );
}

#[test]
fn candidate_rejects_changes_to_cwd_environment_sandbox_and_network() {
    let mut candidates = SelectedWorkerCandidates::default();
    let connection = Uuid::new_v4();
    let now = Instant::now();
    let original = operation();
    let mut changed_cwd = original.clone();
    changed_cwd.cwd =
        PathUri::from_host_native_path(std::env::current_dir().expect("cwd").join("different"))
            .expect("absolute cwd");
    let mut changed_env = original.clone();
    changed_env.env.insert("EXAMPLE".into(), "different".into());
    let mut changed_sandbox = original.clone();
    changed_sandbox.sandbox = Some(
        codex_file_system::FileSystemSandboxContext::from_permission_profile(
            codex_protocol::models::PermissionProfile::read_only(),
            original.cwd.clone(),
        ),
    );
    let mut changed_network = original.clone();
    changed_network.enforce_managed_network = true;
    let mut changed_tty = original.clone();
    changed_tty.tty = true;
    for changed in [
        changed_cwd,
        changed_env,
        changed_sandbox,
        changed_network,
        changed_tty,
    ] {
        let token = candidates
            .prepare(connection, original.clone(), now, Duration::from_secs(1))
            .expect("candidate");
        assert!(
            candidates
                .with_candidate(connection, &token, &changed, now, || ())
                .is_none()
        );
    }
}

#[test]
fn expiry_revoke_and_new_connection_do_not_revive_old_tokens() {
    let mut candidates = SelectedWorkerCandidates::default();
    let first_connection = Uuid::new_v4();
    let second_connection = Uuid::new_v4();
    let now = Instant::now();
    let operation = operation();
    let first = candidates
        .prepare(
            first_connection,
            operation.clone(),
            now,
            Duration::from_secs(1),
        )
        .expect("first token");
    assert!(
        candidates
            .with_candidate(
                first_connection,
                &first,
                &operation,
                now + Duration::from_secs(1),
                || (),
            )
            .is_none()
    );
    let second = candidates
        .prepare(
            first_connection,
            operation.clone(),
            now,
            Duration::from_secs(1),
        )
        .expect("second token");
    candidates.revoke();
    let third = candidates
        .prepare(
            second_connection,
            operation.clone(),
            now,
            Duration::from_secs(1),
        )
        .expect("new connection token");
    assert_ne!(first, second);
    assert_ne!(second, third);
    assert!(
        candidates
            .with_candidate(second_connection, &second, &operation, now, || ())
            .is_none()
    );
    assert!(
        candidates
            .with_candidate(first_connection, &third, &operation, now, || ())
            .is_none()
    );
    assert!(
        candidates
            .with_candidate(second_connection, &third, &operation, now, || ())
            .is_some()
    );
}

#[test]
fn generation_prevents_aba_when_nonce_is_reused() {
    let mut candidates = SelectedWorkerCandidates::default();
    let connection = Uuid::new_v4();
    let nonce = Uuid::new_v4();
    let now = Instant::now();
    let operation = operation();
    let old = candidates
        .prepare_with_nonce(
            connection,
            operation.clone(),
            now,
            Duration::from_secs(1),
            nonce,
        )
        .expect("first candidate");
    candidates.revoke();
    let current = candidates
        .prepare_with_nonce(
            connection,
            operation.clone(),
            now,
            Duration::from_secs(1),
            nonce,
        )
        .expect("second candidate");
    assert_ne!(old.generation(), current.generation());
    assert!(
        candidates
            .with_candidate(connection, &old, &operation, now, || ())
            .is_none()
    );
    assert!(
        candidates
            .with_candidate(connection, &current, &operation, now, || ())
            .is_some()
    );
}

#[test]
fn candidate_capacity_lifetime_and_operation_size_are_bounded() {
    let mut candidates = SelectedWorkerCandidates::default();
    let connection = Uuid::new_v4();
    let now = Instant::now();
    let operation = operation();
    assert!(
        candidates
            .prepare(connection, operation.clone(), now, Duration::ZERO)
            .is_none()
    );
    assert!(
        candidates
            .prepare(
                connection,
                operation.clone(),
                now,
                MAX_CANDIDATE_LIFETIME + Duration::from_nanos(1)
            )
            .is_none()
    );
    let mut oversized = operation.clone();
    oversized.argv.push("x".repeat(MAX_CANDIDATE_BYTES + 1));
    assert!(
        candidates
            .prepare(connection, oversized, now, Duration::from_secs(1))
            .is_none()
    );
    assert!(
        candidates
            .prepare(connection, operation.clone(), now, Duration::from_secs(1))
            .is_some()
    );
    assert!(
        candidates
            .prepare(connection, operation, now, Duration::from_secs(1))
            .is_none()
    );
    let mut exhausted = SelectedWorkerCandidates {
        candidate: None,
        last_generation: u64::MAX,
    };
    assert!(
        exhausted
            .prepare(connection, self::operation(), now, Duration::from_secs(1))
            .is_none()
    );
}

#[test]
fn revocation_is_ordered_after_an_in_progress_candidate_callback() {
    let candidates = Arc::new(Mutex::new(SelectedWorkerCandidates::default()));
    let connection = Uuid::new_v4();
    let now = Instant::now();
    let operation = operation();
    let token = candidates
        .lock()
        .expect("candidates")
        .prepare(connection, operation.clone(), now, Duration::from_secs(1))
        .expect("candidate");
    let (entered_tx, entered_rx) = std::sync::mpsc::channel();
    let (continue_tx, continue_rx) = std::sync::mpsc::channel();
    let (started_tx, started_rx) = std::sync::mpsc::channel();
    let (revoked_tx, revoked_rx) = std::sync::mpsc::channel();
    std::thread::scope(|scope| {
        let dispatch_candidates = Arc::clone(&candidates);
        let dispatch = scope.spawn(move || {
            dispatch_candidates
                .lock()
                .expect("candidates")
                .with_candidate(connection, &token, &operation, now, || {
                    entered_tx.send(()).expect("callback entered");
                    continue_rx.recv().expect("continue callback");
                })
        });
        entered_rx.recv().expect("callback entered");
        assert!(candidates.try_lock().is_err());
        let revoke_candidates = Arc::clone(&candidates);
        let revoke = scope.spawn(move || {
            started_tx.send(()).expect("revoke started");
            revoke_candidates.lock().expect("candidates").revoke();
            revoked_tx.send(()).expect("revoke completed");
        });
        started_rx.recv().expect("revoke started");
        assert!(matches!(
            revoked_rx.try_recv(),
            Err(std::sync::mpsc::TryRecvError::Empty)
        ));
        continue_tx.send(()).expect("continue callback");
        assert!(dispatch.join().expect("dispatch thread").is_some());
        revoke.join().expect("revoke thread");
        revoked_rx.recv().expect("revoke completed");
    });
}
