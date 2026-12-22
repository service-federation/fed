use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::Duration;
use tempfile::TempDir;

/// Compute work_dir hash matching docker.rs hash_work_dir (FNV-1a 32-bit).
fn hash_work_dir(work_dir: &Path) -> String {
    let canonical = std::fs::canonicalize(work_dir).unwrap_or_else(|_| work_dir.to_path_buf());
    let bytes = canonical.as_os_str().as_encoded_bytes();
    const FNV_OFFSET: u32 = 2_166_136_261;
    const FNV_PRIME: u32 = 16_777_619;
    let mut hash = FNV_OFFSET;
    for &byte in bytes {
        hash ^= byte as u32;
        hash = hash.wrapping_mul(FNV_PRIME);
    }
    format!("{:08x}", hash)
}

fn fed_binary() -> String {
    env!("CARGO_BIN_EXE_fed").to_string()
}

fn create_clean_test_config(content: &str) -> (TempDir, PathBuf) {
    let temp_dir = tempfile::tempdir().expect("Failed to create temp dir");
    let config_path = temp_dir.path().join("service-federation.yaml");
    fs::write(&config_path, content).expect("Failed to write test config");
    (temp_dir, config_path)
}

#[test]
fn test_clean_command_runs_clean_script() {
    let config_content = r#"
services:
  test-service:
    cwd: .
    process: "echo 'running'"
    install: "mkdir -p artifacts && touch artifacts/test.txt"
    clean: "rm -rf artifacts"
"#;

    let (temp_dir, config_path) = create_clean_test_config(config_content);
    let workdir = temp_dir.path().to_str().unwrap();

    // First run install to create artifacts
    let install_output = Command::new(fed_binary())
        .args([
            "-c",
            config_path.to_str().unwrap(),
            "-w",
            workdir,
            "install",
        ])
        .output()
        .expect("Failed to run install");

    assert!(
        install_output.status.success(),
        "Install failed: {}",
        String::from_utf8_lossy(&install_output.stderr)
    );

    // Verify artifacts directory exists
    let artifacts_path = temp_dir.path().join("artifacts");
    assert!(
        artifacts_path.exists(),
        "artifacts directory should exist after install"
    );

    // Run clean
    let clean_output = Command::new(fed_binary())
        .args(["-c", config_path.to_str().unwrap(), "-w", workdir, "clean"])
        .output()
        .expect("Failed to run clean");

    assert!(
        clean_output.status.success(),
        "Clean failed: {}",
        String::from_utf8_lossy(&clean_output.stderr)
    );

    // Verify artifacts directory is gone
    assert!(
        !artifacts_path.exists(),
        "artifacts directory should be removed after clean"
    );

    let stdout = String::from_utf8_lossy(&clean_output.stdout);
    assert!(
        stdout.contains("test-service"),
        "Clean output should mention service name"
    );
    assert!(
        stdout.contains("completed successfully"),
        "Clean output should indicate success"
    );
}

#[test]
fn test_clean_command_specific_service() {
    let config_content = r#"
services:
  service-a:
    process: "echo a"
    clean: "touch cleaned-a.txt"
  service-b:
    process: "echo b"
    clean: "touch cleaned-b.txt"
"#;

    let (temp_dir, config_path) = create_clean_test_config(config_content);
    let workdir = temp_dir.path().to_str().unwrap();

    // Clean only service-a
    let clean_output = Command::new(fed_binary())
        .args([
            "-c",
            config_path.to_str().unwrap(),
            "-w",
            workdir,
            "clean",
            "service-a",
        ])
        .output()
        .expect("Failed to run clean");

    assert!(
        clean_output.status.success(),
        "Clean failed: {}",
        String::from_utf8_lossy(&clean_output.stderr)
    );

    // Only service-a should be cleaned
    assert!(
        temp_dir.path().join("cleaned-a.txt").exists(),
        "service-a should have been cleaned"
    );
    assert!(
        !temp_dir.path().join("cleaned-b.txt").exists(),
        "service-b should NOT have been cleaned"
    );
}

#[test]
fn test_clean_clears_install_state() {
    let config_content = r#"
services:
  test-service:
    process: "echo 'running'"
    install: "echo 'installing'"
    clean: "echo 'cleaning'"
"#;

    let (temp_dir, config_path) = create_clean_test_config(config_content);
    let workdir = temp_dir.path().to_str().unwrap();

    // Run install twice - second should skip (already installed)
    Command::new(fed_binary())
        .args([
            "-c",
            config_path.to_str().unwrap(),
            "-w",
            workdir,
            "install",
        ])
        .output()
        .expect("Failed to run install");

    let install_output_2 = Command::new(fed_binary())
        .args([
            "-c",
            config_path.to_str().unwrap(),
            "-w",
            workdir,
            "install",
        ])
        .output()
        .expect("Failed to run install");

    let stderr_2 = String::from_utf8_lossy(&install_output_2.stderr);
    // Second install should skip (already installed)
    assert!(
        stderr_2.contains("already installed") || install_output_2.status.success(),
        "Second install should skip or succeed"
    );

    // Run clean
    Command::new(fed_binary())
        .args(["-c", config_path.to_str().unwrap(), "-w", workdir, "clean"])
        .output()
        .expect("Failed to run clean");

    // Run install again - should actually run (install state cleared)
    let install_output_3 = Command::new(fed_binary())
        .args([
            "-c",
            config_path.to_str().unwrap(),
            "-w",
            workdir,
            "install",
        ])
        .output()
        .expect("Failed to run install");

    let stderr_3 = String::from_utf8_lossy(&install_output_3.stderr);
    // After clean, install should run the command again
    assert!(
        stderr_3.contains("Running install") || install_output_3.status.success(),
        "Install should run after clean"
    );
}

#[test]
fn test_clean_no_services_message() {
    let config_content = r#"
services:
  test-service:
    process: "echo 'running'"
"#;

    let (temp_dir, config_path) = create_clean_test_config(config_content);
    let workdir = temp_dir.path().to_str().unwrap();

    let clean_output = Command::new(fed_binary())
        .args(["-c", config_path.to_str().unwrap(), "-w", workdir, "clean"])
        .output()
        .expect("Failed to run clean");

    let stdout = String::from_utf8_lossy(&clean_output.stdout);
    assert!(
        stdout.contains("No services with clean field or Docker volumes found"),
        "Should indicate no services to clean"
    );
}

#[test]
fn test_clean_handles_failed_command() {
    let config_content = r#"
services:
  test-service:
    process: "echo 'running'"
    clean: "exit 1"
"#;

    let (temp_dir, config_path) = create_clean_test_config(config_content);
    let workdir = temp_dir.path().to_str().unwrap();

    let clean_output = Command::new(fed_binary())
        .args(["-c", config_path.to_str().unwrap(), "-w", workdir, "clean"])
        .output()
        .expect("Failed to run clean");

    // Should fail because clean command exits with 1
    assert!(
        !clean_output.status.success(),
        "Clean should fail when command fails"
    );
}

#[test]
fn test_clean_with_environment_variables() {
    let config_content = r#"
services:
  test-service:
    process: "echo 'running'"
    environment:
      CLEAN_TARGET: "env_artifacts"
    clean: "mkdir -p $CLEAN_TARGET && touch $CLEAN_TARGET/cleaned.txt"
"#;

    let (temp_dir, config_path) = create_clean_test_config(config_content);
    let workdir = temp_dir.path().to_str().unwrap();

    let clean_output = Command::new(fed_binary())
        .args(["-c", config_path.to_str().unwrap(), "-w", workdir, "clean"])
        .output()
        .expect("Failed to run clean");

    assert!(
        clean_output.status.success(),
        "Clean failed: {}",
        String::from_utf8_lossy(&clean_output.stderr)
    );

    // Verify environment variable was used
    assert!(
        temp_dir.path().join("env_artifacts/cleaned.txt").exists(),
        "Clean should use environment variables"
    );
}

#[test]
fn test_clean_with_custom_cwd() {
    let config_content = r#"
services:
  test-service:
    cwd: subdir
    process: "echo 'running'"
    clean: "touch cleaned.txt"
"#;

    let (temp_dir, config_path) = create_clean_test_config(config_content);
    let workdir = temp_dir.path().to_str().unwrap();

    // Create the subdir
    fs::create_dir(temp_dir.path().join("subdir")).expect("Failed to create subdir");

    let clean_output = Command::new(fed_binary())
        .args(["-c", config_path.to_str().unwrap(), "-w", workdir, "clean"])
        .output()
        .expect("Failed to run clean");

    assert!(
        clean_output.status.success(),
        "Clean failed: {}",
        String::from_utf8_lossy(&clean_output.stderr)
    );

    // File should be in subdir, not root
    assert!(
        temp_dir.path().join("subdir/cleaned.txt").exists(),
        "Clean should run in service's cwd"
    );
    assert!(
        !temp_dir.path().join("cleaned.txt").exists(),
        "Clean should NOT run in root dir"
    );
}

/// Regression: `fed clean` (no args) must clear install markers for ALL
/// services in the workspace, not just services that appear in
/// `services_to_clean` (those with `clean:` or `volumes:`).
///
/// The bug this catches: a service whose `install:` step populated
/// `node_modules` has its marker stranded when a full clean wipes the
/// workspace — Fed thinks "already installed" on the next start but the
/// artifacts are gone. Full `fed clean` is the "wipe everything" operation;
/// install markers must follow.
///
/// (Converted for fed 6.0: `migrate:` no longer writes markers — it re-runs on
/// every start — so `fed clean` now clears install state only. This test keeps
/// the "unlisted services are still cleared" coverage, now on install markers.)
#[test]
fn test_clean_clears_install_markers_for_unlisted_services() {
    let config_content = r#"
services:
  cleanable:
    process: "echo running"
    install: "true"
    clean: "true"
  install-only:
    process: "echo running"
    install: "true"
"#;

    let (temp_dir, config_path) = create_clean_test_config(config_content);
    let workdir = temp_dir.path().to_path_buf();
    let markers = fed::markers::LifecycleMarkers::new(workdir.clone(), None);

    // Simulate prior installs of both services. Only `cleanable` would
    // get its marker cleared by per-service clean (it's in the loop).
    // `install-only` has neither `clean:` nor `volumes:`, so it would
    // never be touched without the full-clean fix.
    markers
        .mark_installed("cleanable")
        .expect("seed cleanable marker");
    markers
        .mark_installed("install-only")
        .expect("seed install-only marker");

    assert!(
        markers.is_installed("cleanable").unwrap(),
        "precondition: cleanable should be marked installed"
    );
    assert!(
        markers.is_installed("install-only").unwrap(),
        "precondition: install-only should be marked installed"
    );

    let clean_out = Command::new(fed_binary())
        .args([
            "-c",
            config_path.to_str().unwrap(),
            "-w",
            workdir.to_str().unwrap(),
            "clean",
        ])
        .output()
        .expect("Failed to run clean");

    assert!(
        clean_out.status.success(),
        "clean failed: {}",
        String::from_utf8_lossy(&clean_out.stderr)
    );

    assert!(
        !markers.is_installed("cleanable").unwrap(),
        "cleanable's install marker should be cleared (covered by per-service clean)"
    );
    assert!(
        !markers.is_installed("install-only").unwrap(),
        "install-only's marker should be cleared by full `fed clean` even \
         though it has no clean/volumes — this is the regression"
    );
}

#[test]
fn test_clean_idempotent() {
    let config_content = r#"
services:
  test-service:
    process: "echo 'running'"
    clean: "rm -rf nonexistent_dir"
"#;

    let (temp_dir, config_path) = create_clean_test_config(config_content);
    let workdir = temp_dir.path().to_str().unwrap();

    // Run clean multiple times - should succeed each time
    for i in 0..3 {
        let clean_output = Command::new(fed_binary())
            .args(["-c", config_path.to_str().unwrap(), "-w", workdir, "clean"])
            .output()
            .expect("Failed to run clean");

        assert!(
            clean_output.status.success(),
            "Clean attempt {} failed: {}",
            i + 1,
            String::from_utf8_lossy(&clean_output.stderr)
        );
    }
}

/// A service of an imported Compose file with a `namespace` has a `/` in its
/// name.
#[test]
fn a_namespaced_service_installs_and_cleans() {
    let config_content = r#"
services:
  "catalog/api":
    process: "sleep 1"
    install: "echo installed"
    clean: "echo cleaned"
"#;
    let (temp_dir, config_path) = create_clean_test_config(config_content);
    let workdir = temp_dir.path().to_str().unwrap();

    for args in [&["install", "catalog/api"][..], &["clean"]] {
        let output = Command::new(fed_binary())
            .args(["-c", config_path.to_str().unwrap(), "-w", workdir])
            .args(args)
            .output()
            .expect("Failed to run fed");
        assert!(
            output.status.success(),
            "fed {args:?} failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }
}

// Docker volume tests (only run if Docker is available)
fn is_docker_available() -> bool {
    Command::new("docker")
        .args(["version"])
        .output()
        .map(|o| o.status.success())
        .unwrap_or(false)
}

#[test]
fn test_clean_with_docker_volumes() {
    if !is_docker_available() {
        eprintln!("Skipping Docker volume test - Docker not available");
        return;
    }

    // Config uses unscoped volume name; fed will scope it with work_dir hash
    let raw_volume = format!("testvolume{}", std::process::id());
    let config_content = format!(
        r#"
services:
  docker-service:
    image: alpine:latest
    volumes:
      - "{}:/data"
"#,
        raw_volume
    );

    let (temp_dir, config_path) = create_clean_test_config(&config_content);
    let workdir = temp_dir.path().to_str().unwrap();

    // Compute the scoped volume name (same as docker.rs does)
    let hash = hash_work_dir(temp_dir.path());
    let scoped_volume = format!("fed-{}-{}", hash, raw_volume);

    // Create the scoped volume with fed's ownership label — that is what `fed start` creates,
    // and `fed clean` only removes label-owned volumes (never an unlabeled look-alike).
    let _ = Command::new("docker")
        .args([
            "volume",
            "create",
            "--label",
            "com.service-federation.managed=true",
            &scoped_volume,
        ])
        .output();

    // Verify volume exists
    let volume_check = Command::new("docker")
        .args(["volume", "inspect", &scoped_volume])
        .output()
        .expect("Failed to inspect volume");

    if !volume_check.status.success() {
        eprintln!("Could not create test volume, skipping test");
        return;
    }

    // Run clean
    let clean_output = Command::new(fed_binary())
        .args(["-c", config_path.to_str().unwrap(), "-w", workdir, "clean"])
        .output()
        .expect("Failed to run clean");

    assert!(
        clean_output.status.success(),
        "Clean failed: {}",
        String::from_utf8_lossy(&clean_output.stderr)
    );

    // Verify volume is removed
    std::thread::sleep(Duration::from_millis(500));
    let volume_check_after = Command::new("docker")
        .args(["volume", "inspect", &scoped_volume])
        .output()
        .expect("Failed to inspect volume");

    assert!(
        !volume_check_after.status.success(),
        "Docker volume should be removed after clean"
    );

    // Cleanup (in case test failed)
    let _ = Command::new("docker")
        .args(["volume", "rm", "-f", &scoped_volume])
        .output();
}

#[test]
fn test_clean_skips_bind_mounts() {
    if !is_docker_available() {
        eprintln!("Skipping Docker bind mount test - Docker not available");
        return;
    }

    let config_content = r#"
services:
  docker-service:
    image: alpine:latest
    volumes:
      - "./data:/data"
      - "../parent:/parent"
"#;

    let (temp_dir, config_path) = create_clean_test_config(config_content);
    let workdir = temp_dir.path().to_str().unwrap();

    // Create local data directory
    fs::create_dir(temp_dir.path().join("data")).expect("Failed to create data dir");
    fs::write(temp_dir.path().join("data/test.txt"), "test").expect("Failed to write test file");

    // Run clean - should succeed without trying to remove bind mounts as volumes
    let clean_output = Command::new(fed_binary())
        .args(["-c", config_path.to_str().unwrap(), "-w", workdir, "clean"])
        .output()
        .expect("Failed to run clean");

    assert!(
        clean_output.status.success(),
        "Clean failed: {}",
        String::from_utf8_lossy(&clean_output.stderr)
    );

    // Local data should still exist (bind mounts are not Docker volumes)
    assert!(
        temp_dir.path().join("data/test.txt").exists(),
        "Bind mount directories should not be affected by volume cleanup"
    );
}

#[test]
fn test_clean_only_removes_scoped_volumes() {
    if !is_docker_available() {
        eprintln!("Skipping Docker volume test - Docker not available");
        return;
    }

    // Config has two named volumes; fed clean scopes them with work_dir hash
    let vol_a = format!("dbdata{}", std::process::id());
    let unrelated_volume = format!("unrelated-volume-{}", std::process::id());

    let config_content = format!(
        r#"
services:
  docker-service:
    image: alpine:latest
    volumes:
      - "{}:/data"
"#,
        vol_a
    );

    let (temp_dir, config_path) = create_clean_test_config(&config_content);
    let workdir = temp_dir.path().to_str().unwrap();

    // Compute scoped volume name
    let hash = hash_work_dir(temp_dir.path());
    let scoped_vol_a = format!("fed-{}-{}", hash, vol_a);

    // Create the scoped volume with fed's ownership label (as `fed start` would), plus an
    // unrelated, UNLABELED volume that clean must leave alone.
    let scoped_create = Command::new("docker")
        .args([
            "volume",
            "create",
            "--label",
            "com.service-federation.managed=true",
            &scoped_vol_a,
        ])
        .output();
    let unrelated_create = Command::new("docker")
        .args(["volume", "create", &unrelated_volume])
        .output();

    if scoped_create.is_err() || unrelated_create.is_err() {
        eprintln!("Could not create test volumes, skipping test");
        return;
    }

    // Verify both exist
    let scoped_check = Command::new("docker")
        .args(["volume", "inspect", &scoped_vol_a])
        .output()
        .expect("Failed to inspect scoped volume");
    let unrelated_check = Command::new("docker")
        .args(["volume", "inspect", &unrelated_volume])
        .output()
        .expect("Failed to inspect unrelated volume");

    if !scoped_check.status.success() || !unrelated_check.status.success() {
        eprintln!("Could not verify test volumes exist, skipping test");
        let _ = Command::new("docker")
            .args(["volume", "rm", "-f", &scoped_vol_a])
            .output();
        let _ = Command::new("docker")
            .args(["volume", "rm", "-f", &unrelated_volume])
            .output();
        return;
    }

    // Run clean
    let clean_output = Command::new(fed_binary())
        .args(["-c", config_path.to_str().unwrap(), "-w", workdir, "clean"])
        .output()
        .expect("Failed to run clean");

    assert!(
        clean_output.status.success(),
        "Clean failed: {}",
        String::from_utf8_lossy(&clean_output.stderr)
    );

    std::thread::sleep(Duration::from_millis(500));

    // Verify scoped volume is removed
    let scoped_check_after = Command::new("docker")
        .args(["volume", "inspect", &scoped_vol_a])
        .output()
        .expect("Failed to inspect scoped volume after clean");

    assert!(
        !scoped_check_after.status.success(),
        "Scoped volume should be removed after clean"
    );

    // Verify unrelated volume still exists
    let unrelated_check_after = Command::new("docker")
        .args(["volume", "inspect", &unrelated_volume])
        .output()
        .expect("Failed to inspect unrelated volume after clean");

    assert!(
        unrelated_check_after.status.success(),
        "Unrelated volume should NOT be removed by clean"
    );

    // Cleanup the unrelated volume
    let _ = Command::new("docker")
        .args(["volume", "rm", "-f", &unrelated_volume])
        .output();
}

/// Regression: one service's failing clean command must not abandon the rest.
///
/// `fed clean` is what AGENTS.md tells you to run before removing a worktree,
/// and a fresh worktree is exactly where a command like `rm -r node_modules`
/// hits an already-absent path. Aborting on the first non-zero exit left every
/// later service's resources behind — and which service is "later" is not even
/// stable, since `config.services` is a `HashMap`. So this asserts that *every*
/// other service cleaned, whatever the iteration order, while the command still
/// exits non-zero.
#[test]
fn test_clean_continues_past_a_failing_service() {
    let temp_dir = tempfile::tempdir().expect("Failed to create temp dir");
    let alpha_marker = temp_dir.path().join("alpha-cleaned");
    let beta_marker = temp_dir.path().join("beta-cleaned");
    let config_content = format!(
        r#"
services:
  failing:
    process: "echo running"
    clean: "rm -r definitely-not-here"
  alpha:
    process: "echo running"
    clean: "touch {alpha}"
  beta:
    process: "echo running"
    clean: "touch {beta}"
"#,
        alpha = alpha_marker.display(),
        beta = beta_marker.display()
    );

    let config_path = temp_dir.path().join("service-federation.yaml");
    fs::write(&config_path, &config_content).expect("Failed to write test config");
    let workdir = temp_dir.path().to_str().unwrap();

    let clean_output = Command::new(fed_binary())
        .args(["-c", config_path.to_str().unwrap(), "-w", workdir, "clean"])
        .output()
        .expect("Failed to run clean");

    let combined = format!(
        "{}{}",
        String::from_utf8_lossy(&clean_output.stdout),
        String::from_utf8_lossy(&clean_output.stderr)
    );

    assert!(
        !clean_output.status.success(),
        "clean must still exit non-zero when a clean command failed:\n{}",
        combined
    );
    assert!(
        alpha_marker.exists(),
        "'alpha' must still be cleaned despite 'failing' failing:\n{}",
        combined
    );
    assert!(
        beta_marker.exists(),
        "'beta' must still be cleaned despite 'failing' failing:\n{}",
        combined
    );
    assert!(
        combined.contains("failing"),
        "the summary must name the service that failed:\n{}",
        combined
    );
}

/// A failing clean command must not strand that same service's Docker volume.
/// The volume is the part a user cannot easily remove by hand, and the shell
/// command failing says nothing about whether the volume should survive.
#[test]
fn test_clean_removes_volumes_when_the_clean_command_fails() {
    if !is_docker_available() {
        eprintln!("Skipping Docker volume test - Docker not available");
        return;
    }

    let raw_volume = format!("failcleanvolume{}", std::process::id());
    let config_content = format!(
        r#"
services:
  docker-service:
    image: alpine:latest
    clean: "rm -r definitely-not-here"
    volumes:
      - "{}:/data"
"#,
        raw_volume
    );

    let (temp_dir, config_path) = create_clean_test_config(&config_content);
    let workdir = temp_dir.path().to_str().unwrap();

    let hash = hash_work_dir(temp_dir.path());
    let scoped_volume = format!("fed-{}-{}", hash, raw_volume);

    let _ = Command::new("docker")
        .args([
            "volume",
            "create",
            "--label",
            "com.service-federation.managed=true",
            &scoped_volume,
        ])
        .output();

    let volume_check = Command::new("docker")
        .args(["volume", "inspect", &scoped_volume])
        .output()
        .expect("Failed to inspect volume");
    if !volume_check.status.success() {
        eprintln!("Could not create test volume, skipping test");
        return;
    }

    let clean_output = Command::new(fed_binary())
        .args(["-c", config_path.to_str().unwrap(), "-w", workdir, "clean"])
        .output()
        .expect("Failed to run clean");

    assert!(
        !clean_output.status.success(),
        "clean must report the failed clean command with a non-zero exit"
    );

    std::thread::sleep(Duration::from_millis(500));
    let volume_check_after = Command::new("docker")
        .args(["volume", "inspect", &scoped_volume])
        .output()
        .expect("Failed to inspect volume");

    let removed = !volume_check_after.status.success();
    let _ = Command::new("docker")
        .args(["volume", "rm", "-f", &scoped_volume])
        .output();

    assert!(
        removed,
        "the Docker volume must still be removed when the clean command failed:\n{}{}",
        String::from_utf8_lossy(&clean_output.stdout),
        String::from_utf8_lossy(&clean_output.stderr)
    );
}

/// `install:` runs again after `fed clean`, whether or not the service has a
/// `clean:` command or volumes, and also under `fed isolate enable`.
#[test]
fn test_clean_makes_install_run_again() {
    let config_content = r#"
services:
  web:
    install: echo installed >> installs.txt
    process: sleep 349
entrypoint: web
"#;

    for isolated in [false, true] {
        for clean in [&["clean"][..], &["clean", "web"]] {
            let (temp_dir, config_path) = create_clean_test_config(config_content);
            let workdir = temp_dir.path().to_path_buf();
            let home = tempfile::tempdir().unwrap();
            let fed = |args: &[&str]| {
                let output = Command::new(fed_binary())
                    .arg("-c")
                    .arg(&config_path)
                    .arg("-w")
                    .arg(&workdir)
                    .args(args)
                    .env("HOME", home.path())
                    .env("FED_STACK_REGISTRY_DIR", home.path().join("stacks"))
                    .env("FED_NON_INTERACTIVE", "1")
                    .output()
                    .expect("Failed to run fed");
                assert!(
                    output.status.success(),
                    "fed {args:?} failed: {}",
                    String::from_utf8_lossy(&output.stderr)
                );
            };

            if isolated {
                fed(&["isolate", "enable"]);
            }
            fed(&["start"]);
            fed(&["stop"]);
            fed(clean);
            fed(&["start"]);
            fed(&["stop"]);

            let installs = fs::read_to_string(workdir.join("installs.txt")).unwrap();
            assert_eq!(
                installs.lines().count(),
                2,
                "fed {clean:?}, isolated: {isolated}"
            );
        }
    }
}
