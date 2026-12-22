/// Result of attempting to stop a service by its persisted state.
pub enum StopResult {
    /// Service was successfully stopped.
    Stopped,
    /// Service stop was skipped (e.g., PID reused, no PID/container).
    Skipped(String),
    /// Service stop was attempted but failed.
    Failed,
}

/// Stop a service using only its persisted state (PID/container ID).
///
/// This encapsulates the common pattern shared by `stop_remaining_state_services`
/// and `run_stop_from_state`: given a `ServiceState`, stop whatever is running.
pub async fn stop_service_by_state(
    name: &str,
    state: &fed::state::ServiceState,
    work_dir: &std::path::Path,
) -> StopResult {
    let mut result = if let Some(container_id) = state.container_id.as_deref() {
        let docker = fed::docker::DockerClient::new();
        // Ask before the container is gone.
        let project = docker.compose_project_of(container_id).await;
        if graceful_docker_stop(container_id).await {
            if let Some(project) = project {
                remove_project_networks(&docker, &project).await;
            }
            StopResult::Stopped
        } else {
            StopResult::Failed
        }
    } else if let Some(pid) = state.pid {
        if !validate_pid_start_time(pid, state.started_at) {
            StopResult::Skipped(format!("PID {} was reused by another process", pid))
        } else if graceful_process_kill_impl(pid, state.host_pid.is_some()).await {
            StopResult::Stopped
        } else {
            StopResult::Failed
        }
    } else {
        StopResult::Skipped(format!("no PID or container ID for service '{}'", name))
    };
    #[cfg(unix)]
    {
        fed::service::hosted::reap_host(
            name,
            state.host_pid,
            state.attach_socket.as_deref(),
            state.started_at,
            work_dir,
        )
        .await;
        if matches!(result, StopResult::Failed)
            && state.host_pid.is_some()
            && let Some(pid) = state.pid
            && graceful_process_kill_impl(pid, true).await
        {
            result = StopResult::Stopped;
        }
    }
    result
}

/// Without the Compose file there is no `docker compose down`, so remove the
/// networks of a fed project here once its last container is gone. Best effort.
async fn remove_project_networks(docker: &fed::docker::DockerClient, project: &str) {
    let Ok(networks) = docker.list_fed_networks().await else {
        return;
    };
    for network in networks.iter().filter(|n| n.compose_project == project) {
        if let Err(e) = docker.remove_unused_network(network).await {
            tracing::warn!("Could not remove network '{}': {}", network.name, e);
        }
    }
}

/// Remove orphaned Docker containers for a work directory (no orchestrator needed).
///
/// Finds all containers whose name starts with `fed-{hash}-` (where `hash` is
/// derived from `work_dir`) and force-removes them. Returns the number of
/// containers successfully removed.
pub async fn remove_orphan_containers_for_workdir(work_dir: &std::path::Path) -> usize {
    use fed::docker::DockerClient;
    use fed::service::hash_work_dir;
    use std::time::Duration;

    let client = DockerClient::new();
    let timeout = Duration::from_secs(10);
    let work_dir_hash = hash_work_dir(work_dir);
    let prefix = format!("fed-{}-", work_dir_hash);

    let containers = match client.ps_names(&format!("name=^{}", prefix), timeout).await {
        Ok(c) => c,
        Err(_) => return 0,
    };

    let mut removed = 0;
    for container in containers {
        if client.rm_force(&container, timeout).await.is_ok() {
            removed += 1;
        }
    }

    removed
}

/// Gracefully stop a Docker container.
///
/// Tries `docker stop` first (sends SIGTERM, waits), then `docker rm -f`.
pub async fn graceful_docker_stop(container_id: &str) -> bool {
    use fed::docker::DockerClient;
    use std::time::Duration;

    let client = DockerClient::new();
    let timeout = Duration::from_secs(30);

    // stop_and_remove: docker stop -t 10, then docker rm -f
    client
        .stop_and_remove(container_id, 10, timeout)
        .await
        .unwrap_or(false)
}

/// Re-export from error module for backwards compatibility with command imports.
pub use fed::error::validate_pid_start_time;

/// Gracefully kill a process and its process group.
///
/// Looks up the process group (PGID) and sends signals to the entire group
/// so child processes are also cleaned up. Falls back to individual PID
/// signaling if the PGID lookup fails. Sends SIGTERM first, waits up to
/// 5 seconds, then sends SIGKILL.
pub async fn graceful_process_kill(pid: u32) -> bool {
    graceful_process_kill_impl(pid, false).await
}

async fn graceful_process_kill_impl(pid: u32, hosted: bool) -> bool {
    use std::time::Duration;

    #[cfg(unix)]
    {
        use nix::sys::signal::{self, Signal};
        use nix::unistd::{Pid, getpgid};

        if hosted && fed::error::validate_pid(pid, "hosted service").is_err() {
            return false;
        }
        let nix_pid = Pid::from_raw(pid as i32);

        // A hosted service owns its process group even after its leader exits.
        if if hosted {
            signal::killpg(nix_pid, None).is_err()
        } else {
            signal::kill(nix_pid, None).is_err()
        } {
            // Process already dead
            return true;
        }

        // Look up the process group ID so we kill child processes too.
        // The tracked PID may be a bash wrapper whose children (pnpm, next dev,
        // etc.) would otherwise survive as orphans reparented to init.
        let pgid = if hosted {
            Some(nix_pid)
        } else {
            getpgid(Some(nix_pid))
                .ok()
                .filter(|&pg| pg != Pid::from_raw(1))
        };
        let still_running = || {
            if hosted {
                signal::killpg(nix_pid, None).is_ok()
            } else {
                fed::error::process_runs(nix_pid)
            }
        };

        // Send SIGTERM — prefer process group, fall back to individual PID
        let term_ok = if let Some(pg) = pgid {
            signal::killpg(pg, Signal::SIGTERM)
                .or_else(|_| signal::kill(nix_pid, Signal::SIGTERM))
                .is_ok()
        } else {
            signal::kill(nix_pid, Signal::SIGTERM).is_ok()
        };

        if !term_ok {
            return false;
        }

        // Wait for process to exit (up to 5 seconds)
        for _ in 0..50 {
            tokio::time::sleep(Duration::from_millis(100)).await;
            if !still_running() {
                return true;
            }
        }

        // Process didn't exit, send SIGKILL to process group
        if let Some(pg) = pgid {
            let _ = signal::killpg(pg, Signal::SIGKILL)
                .or_else(|_| signal::kill(nix_pid, Signal::SIGKILL));
        } else {
            let _ = signal::kill(nix_pid, Signal::SIGKILL);
        }

        // Wait a bit more for SIGKILL to take effect
        tokio::time::sleep(Duration::from_millis(500)).await;

        !still_running()
    }

    #[cfg(not(unix))]
    {
        // Non-unix fallback: shell out to taskkill or similar
        let _ = (pid, hosted);
        false
    }
}
