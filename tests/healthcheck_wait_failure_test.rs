//! A service that stops while fed waits for its healthcheck: the error says
//! why, with the last lines the service wrote.

use fed::error::Error;

mod support;

/// The error of a failed start, whether it came alone or with others.
fn start_failure_message(error: &Error) -> String {
    match error {
        Error::ServiceStartFailed(_, message) => message.clone(),
        Error::Multiple(errors) => errors.iter().map(start_failure_message).collect(),
        other => panic!("expected a start failure, got {other:?}"),
    }
}

#[tokio::test]
async fn a_service_that_stops_during_the_healthcheck_wait_shows_its_last_output() {
    // It outlives fed's startup crash check (300 ms), so it dies while fed is
    // waiting on a healthcheck that never passes.
    let config = support::parse_checked(
        r#"
services:
  db-client:
    process: "sh -c 'sleep 1; echo starting; echo could not resolve db.internal >&2; exit 1'"
    healthcheck:
      command: "false"
      timeout: 30s
entrypoint: db-client
"#,
    );
    let work_dir = tempfile::tempdir().unwrap();
    let mut orchestrator =
        support::new_orchestrator_for_test(config, work_dir.path().to_path_buf())
            .await
            .unwrap();
    orchestrator.initialize().await.unwrap();

    let started = std::time::Instant::now();
    let error = orchestrator.start_all().await.unwrap_err();
    let message = start_failure_message(&error);
    orchestrator.cleanup().await;

    assert!(
        message.contains("during healthcheck wait"),
        "unexpected error: {message}"
    );
    assert!(
        message.contains("could not resolve db.internal"),
        "the error must carry the service's last output: {message}"
    );
    assert!(
        started.elapsed() < std::time::Duration::from_secs(20),
        "fed must report the death, not wait out the healthcheck timeout"
    );
}

#[tokio::test]
#[cfg_attr(not(feature = "docker-tests"), ignore)] // Requires Docker
async fn a_container_that_stops_during_the_healthcheck_wait_shows_its_last_output() {
    let config = support::parse_checked(
        r#"
services:
  db-client:
    image: alpine:latest
    command: ["sh", "-c", "sleep 2; echo could not resolve db.internal >&2; exit 1"]
    healthcheck:
      command: "false"
      timeout: 60s
entrypoint: db-client
"#,
    );
    let work_dir = tempfile::tempdir().unwrap();
    let mut orchestrator =
        support::new_orchestrator_for_test(config, work_dir.path().to_path_buf())
            .await
            .unwrap();
    orchestrator.initialize().await.unwrap();

    let error = orchestrator.start_all().await.unwrap_err();
    let message = start_failure_message(&error);
    orchestrator.cleanup().await;

    assert!(
        message.contains("container stopped during healthcheck wait"),
        "unexpected error: {message}"
    );
    assert!(
        message.contains("could not resolve db.internal"),
        "the error must carry the container's last output: {message}"
    );
}

#[cfg(unix)]
#[test]
fn ctrl_c_ends_the_healthcheck_wait_and_exits_130() {
    use std::process::{Command, Stdio};
    use std::time::{Duration, Instant};

    let work_dir = tempfile::tempdir().unwrap();
    std::fs::write(
        work_dir.path().join("fed.yaml"),
        r#"
services:
  web:
    process: echo $$ > web.pid; exec sleep 300
    healthcheck:
      command: "false"
      timeout: 120s
  api:
    process: echo started > api.started; exec sleep 300
    depends_on: [web]
entrypoint: api
"#,
    )
    .unwrap();
    let mut start = Command::new(env!("CARGO_BIN_EXE_fed"))
        .arg("start")
        .current_dir(work_dir.path())
        .env("HOME", work_dir.path())
        .env("FED_STACK_REGISTRY_DIR", work_dir.path().join("stacks"))
        .env("FED_NON_INTERACTIVE", "1")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();

    let deadline = Instant::now() + Duration::from_secs(30);
    let pid = loop {
        let written = std::fs::read_to_string(work_dir.path().join("web.pid")).unwrap_or_default();
        if written.ends_with('\n') {
            break written.trim().to_string();
        }
        assert!(Instant::now() < deadline, "web did not start");
        std::thread::sleep(Duration::from_millis(20));
    };
    // Past fed's startup crash check, into the healthcheck wait.
    std::thread::sleep(Duration::from_secs(1));
    nix::sys::signal::kill(
        nix::unistd::Pid::from_raw(start.id() as i32),
        nix::sys::signal::Signal::SIGINT,
    )
    .unwrap();

    let deadline = Instant::now() + Duration::from_secs(20);
    let status = loop {
        if let Some(status) = start.try_wait().unwrap() {
            break Some(status);
        }
        if Instant::now() >= deadline {
            let _ = start.kill();
            let _ = start.wait();
            break None;
        }
        std::thread::sleep(Duration::from_millis(20));
    };
    let alive = Command::new("kill")
        .args(["-0", &pid])
        .stderr(Stdio::null())
        .status()
        .unwrap()
        .success();
    if alive {
        let _ = Command::new("kill").arg(&pid).status();
    }

    let status = status.expect("fed start kept waiting after Ctrl+C");
    assert_eq!(status.code(), Some(130));
    assert!(!alive, "the service this start spawned is still running");
    assert!(!work_dir.path().join("api.started").exists());
}

/// A row left behind by a failed start reads as a start in progress, which the
/// next one waits two minutes for. `fed start` exits as soon as the start
/// returns, so the row has to be gone by then.
#[tokio::test]
async fn a_failed_start_has_removed_its_registration_when_it_returns() {
    let config = support::parse_checked(
        "services:\n  web:\n    process: sleep 1\n    install: exit 1\nentrypoint: web\n",
    );
    let work_dir = tempfile::tempdir().unwrap();
    let mut orchestrator =
        support::new_orchestrator_for_test(config, work_dir.path().to_path_buf())
            .await
            .unwrap();
    orchestrator.initialize().await.unwrap();

    orchestrator.start("web").await.unwrap_err();

    // On this single-threaded runtime, work the start only spawned has not
    // run before this query is queued.
    let row = orchestrator
        .state_tracker
        .read()
        .await
        .get_service("web")
        .await;
    assert!(row.is_none(), "{row:?}");
}
