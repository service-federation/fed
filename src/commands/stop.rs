use crate::output::UserOutput;
use fed::{
    Orchestrator,
    config::Config,
    service::Status,
    state::{DesiredState, StateTracker},
};
use std::path::Path;

use super::lifecycle::{StopResult, remove_orphan_containers_for_workdir, stop_service_by_state};

pub async fn run_stop(
    orchestrator: &mut Orchestrator,
    config: &Config,
    services: Vec<String>,
    out: &dyn UserOutput,
) -> anyhow::Result<()> {
    if services.is_empty() {
        out.status("Stopping all services...");

        // Quiesce the supervisor daemon FIRST, before any desired-state
        // write or kill signal. The daemon's restart-gate check and its
        // actual respawn are not atomic: a restart that passed the gate a
        // moment before we write Stopped would land after our kills and
        // resurrect the service. Quiesce-before-kill ordering for
        // whole-project stop is required to avoid this; the soak test
        // (`test_full_cycle_soak_start_crash_loop_stop_daemon_exits_no_resurrection`
        // in `tests/supervisor_daemon_test.rs`) reproduces the resurrection
        // when this ordering is violated.
        fed::orchestrator::supervisor::signal_stop_and_wait(
            orchestrator.work_dir(),
            std::time::Duration::from_secs(10),
        )
        .await;

        // Quiesce every currently-registered service's intent to Stopped in
        // one upfront batch, before any kill signal goes out below. This
        // closes the race window where a per-service interleaved
        // write-then-kill loop could leave some rows still `Running` while
        // their processes are already being torn down. Best-effort: an
        // empty/missing state DB is not an error here.
        let _ = orchestrator
            .state_tracker
            .write()
            .await
            .set_all_desired_state(DesiredState::Stopped)
            .await;

        // A service that cannot be stopped, say a container while Docker is
        // unreachable, must not keep the others running. It stays in state.
        let stopped = orchestrator.stop_all().await;
        if stopped.is_ok() {
            super::forget_session_variants(orchestrator.work_dir());
        }

        // If the config changed since services were started, some running services may
        // still exist in state but not in the current config (so stop_all won't see them).
        // Best-effort stop those remaining state-tracked services.
        // After a failure, what the config names has had its turn above.
        let extra_stopped = stop_remaining_state_services(orchestrator, out, |name| {
            stopped.is_err() && config.services.contains_key(name)
        })
        .await;
        if extra_stopped > 0 {
            out.status(&format!(
                "Stopped {} additional service(s) from state",
                extra_stopped
            ));
        }

        // Also remove any orphaned containers (from failed starts, etc.)
        match orchestrator.remove_orphaned_containers().await {
            Ok(count) if count > 0 => {
                out.status(&format!("Removed {} orphaned container(s)", count));
            }
            Ok(_) => {}
            Err(e) => {
                out.warning(&format!(
                    "Warning: Failed to clean orphaned containers: {}",
                    e
                ));
            }
        }

        // Also remove any orphaned processes (from crashed services, etc.)
        let process_count = orchestrator.remove_orphaned_processes().await;
        if process_count > 0 {
            out.status(&format!("Killed {} orphaned process(es)", process_count));
        }

        #[cfg(unix)]
        fed::service::hosted::sweep_dead_sockets(orchestrator.work_dir());
        if let Err(error) = stopped {
            let tracked = orchestrator.state_tracker.read().await.get_services().await;
            let mut names: Vec<_> = tracked.into_keys().collect();
            names.sort();
            anyhow::bail!(
                "{}\nStill tracked: {}. Run `fed stop` again once they can be stopped.",
                error,
                names.join(", ")
            );
        }
        orchestrator.cleanup().await;
    } else {
        super::reject_unknown_tags(config, &services)?;
        // Expand tag references (e.g., @backend) into service names
        let services_to_stop = config.expand_service_selection(&services);

        let state_services = orchestrator.state_tracker.read().await.get_services().await;
        reject_unknown_services(config, &services_to_stop, &state_services)?;

        let mut failures: Vec<(String, String)> = Vec::new();
        for service in services_to_stop {
            out.progress(&format!("  Stopping {}...", service));
            if !config.services.contains_key(&service)
                && let Some(state) = state_services.get(&service)
            {
                let _ = orchestrator
                    .state_tracker
                    .write()
                    .await
                    .set_desired_state(&service, DesiredState::Stopped)
                    .await;
                match stop_service_by_state(&service, state, orchestrator.work_dir()).await {
                    StopResult::Failed => {
                        out.finish_progress(" failed");
                        failures.push((service, "Failed to stop service from state".into()));
                    }
                    _ => {
                        orchestrator
                            .state_tracker
                            .write()
                            .await
                            .unregister_service(&service)
                            .await?;
                        out.finish_progress(" done");
                    }
                }
                continue;
            }
            match orchestrator.stop(&service).await {
                Ok(_) => out.finish_progress(" done"),
                Err(e) => {
                    out.finish_progress(&format!(" failed ({})", e));
                    failures.push((service, e.to_string()));
                }
            }
        }
        orchestrator.state_tracker.write().await.save().await?;

        if !failures.is_empty() {
            let list = failures
                .iter()
                .map(|(name, err)| format!("  - {}: {}", name, err))
                .collect::<Vec<_>>()
                .join("\n");
            anyhow::bail!("Failed to stop {} service(s):\n{}", failures.len(), list);
        }
    }
    out.success("Services stopped");

    Ok(())
}

/// Reject unknown names up front: a typo'd name must not report success.
/// Services running from an older config live in state, so accept those too.
pub fn reject_unknown_services(
    config: &Config,
    services: &[String],
    state_services: &std::collections::HashMap<String, fed::state::ServiceState>,
) -> anyhow::Result<()> {
    let Some(name) = services
        .iter()
        .find(|name| !config.services.contains_key(*name) && !state_services.contains_key(*name))
    else {
        return Ok(());
    };
    let mut msg = super::suggest::with_did_you_mean(
        &format!("Service '{}' not found.", name),
        name,
        config.services.keys().map(String::as_str),
    );
    msg.push_str("\n\nConfigured services:");
    let mut names: Vec<_> = config.services.keys().collect();
    names.sort();
    for n in names {
        msg.push_str(&format!("\n  - {}", n));
    }
    anyhow::bail!(msg)
}

pub(crate) fn state_status_is_active(status: Status) -> bool {
    matches!(
        status,
        Status::Running | Status::Healthy | Status::Starting | Status::Failing | Status::Stopping
    )
}

/// Stop any services that remain in state after config-based stop operations.
///
/// This catches cases where services are running but no longer appear in the
/// current config (e.g., services renamed/removed).
async fn stop_remaining_state_services(
    orchestrator: &Orchestrator,
    out: &dyn UserOutput,
    skip: impl Fn(&str) -> bool,
) -> usize {
    use fed::state::SqliteStateTracker;

    // Avoid holding the outer RwLock across await by cloning the DB connection.
    let conn = orchestrator.state_tracker.read().await.clone_connection();
    let services = SqliteStateTracker::fetch_services_from_connection(&conn).await;

    if services.is_empty() {
        return 0;
    }

    // Write the stop intent for every active service *before* any of them
    // are actually killed below. `stop_service_by_state` has no tracker
    // access (it only knows PID/container), so its callers own this
    // responsibility.
    {
        let mut tracker = orchestrator.state_tracker.write().await;
        for (name, state) in &services {
            if !state_status_is_active(state.status) && state.host_pid.is_none() {
                continue;
            }
            let _ = tracker.set_desired_state(name, DesiredState::Stopped).await;
        }
    }

    let mut stopped_names: Vec<String> = Vec::new();

    for (name, state) in services {
        if skip(&name) || (!state_status_is_active(state.status) && state.host_pid.is_none()) {
            continue;
        }

        // These services are not necessarily present in the current config.
        // Stop by state (PID/container) and unregister regardless of config.
        out.progress(&format!("  Stopping {} (from state)...", name));

        match stop_service_by_state(&name, &state, orchestrator.work_dir()).await {
            StopResult::Stopped => {
                out.finish_progress(" done");
                stopped_names.push(name);
            }
            StopResult::Skipped(reason) => {
                out.finish_progress(&format!(" skipped ({})", reason));
                stopped_names.push(name);
            }
            StopResult::Failed => {
                out.finish_progress(" failed");
            }
        }
    }

    if stopped_names.is_empty() {
        return 0;
    }

    let mut tracker = orchestrator.state_tracker.write().await;
    for name in &stopped_names {
        if let Err(e) = tracker.unregister_service(name).await {
            tracing::warn!("Failed to unregister service '{}' from state: {}", name, e);
        }
    }
    if let Err(e) = tracker.save().await {
        tracing::warn!("Failed to save state after stopping services: {}", e);
    }

    stopped_names.len()
}

/// Stop services using only the state tracker (no config required).
/// Used when config is invalid but we still need to stop running services.
pub async fn run_stop_from_state(
    work_dir: &Path,
    services: Vec<String>,
    out: &dyn UserOutput,
) -> anyhow::Result<()> {
    if let Some(tag) = services.iter().find(|name| name.starts_with('@')) {
        anyhow::bail!(
            "'{tag}' cannot be looked up, because the config does not load. Name the services, \
             or run `fed stop` to stop all of them."
        );
    }

    // Whole-project fallback stop: quiesce the supervisor BEFORE any
    // desired-state write or kill, for the same in-flight-restart race the
    // normal run_stop path guards against. Partial stops rely on
    // desired_state plus the supervisor's own reconcile tick.
    if services.is_empty() {
        fed::orchestrator::supervisor::signal_stop_and_wait(
            work_dir,
            std::time::Duration::from_secs(10),
        )
        .await;
    }

    if services.is_empty() {
        super::forget_session_variants(work_dir);
    }

    let mut tracker = StateTracker::new(work_dir.to_path_buf()).await?;
    tracker.initialize().await?;

    let all_services = tracker.get_services().await;
    if all_services.is_empty() {
        #[cfg(unix)]
        if services.is_empty() {
            fed::service::hosted::sweep_dead_sockets(work_dir);
        }
        out.status("No services found in state tracker.");
        return Ok(());
    }

    let services_to_stop: Vec<_> = if services.is_empty() {
        all_services.into_iter().collect()
    } else {
        // No tag expansion in fallback mode — use names directly
        all_services
            .into_iter()
            .filter(|(name, _)| services.contains(name))
            .collect()
    };

    out.status(&format!(
        "Stopping {} service(s) from state tracker...",
        services_to_stop.len()
    ));

    // Write the stop intent for every active service *before* any of them
    // are actually killed below — this closes the config-can't-load
    // fallback gap: without it, `fed stop` run against a broken config would
    // still let a restart-policy supervisor resurrect a service, since this
    // path never goes through `stop_service_impl`.
    for (name, state) in &services_to_stop {
        if !state_status_is_active(state.status) && state.host_pid.is_none() {
            continue;
        }
        let _ = tracker.set_desired_state(name, DesiredState::Stopped).await;
    }

    let mut failed: Vec<String> = Vec::new();
    for (name, state) in &services_to_stop {
        // Failing/Stopping services still have a live process or container —
        // they must be stopped here, not skipped and then erased from state.
        if !state_status_is_active(state.status) && state.host_pid.is_none() {
            continue;
        }

        out.progress(&format!("  Stopping {}...", name));

        match stop_service_by_state(name, state, work_dir).await {
            StopResult::Stopped => {
                out.finish_progress(" done");
            }
            StopResult::Skipped(reason) => {
                out.finish_progress(&format!(" skipped ({})", reason));
            }
            StopResult::Failed => {
                out.finish_progress(" failed");
                failed.push(name.clone());
            }
        }
    }

    // Update state:
    // - stop all with no failures: clear entire DB
    // - otherwise: unregister only the services we actually stopped, so a
    //   still-running process is never erased from state
    if services.is_empty() && failed.is_empty() {
        tracker.clear().await?;
    } else {
        for (name, _) in &services_to_stop {
            if failed.contains(name) {
                continue;
            }
            if let Err(e) = tracker.unregister_service(name).await {
                tracing::warn!("Failed to unregister service '{}' from state: {}", name, e);
            }
        }
        tracker.save().await?;
    }

    // Also remove any orphaned containers not in state DB. The sweep takes every
    // container of the checkout, so not when only some services are to stop.
    if services.is_empty() {
        let removed = remove_orphan_containers_for_workdir(work_dir).await;
        if removed > 0 {
            out.status(&format!("Removed {} orphaned container(s)", removed));
        }
    }

    if !failed.is_empty() {
        anyhow::bail!(
            "Failed to stop {} service(s): {} (still tracked in state)",
            failed.len(),
            failed.join(", ")
        );
    }

    #[cfg(unix)]
    if services.is_empty() {
        fed::service::hosted::sweep_dead_sockets(work_dir);
    }
    out.success("Services stopped");

    Ok(())
}
