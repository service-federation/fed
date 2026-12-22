use crate::output::UserOutput;
use fed::{
    Error as FedError, Orchestrator, StartHealth, WatchMode,
    config::{Config, ServiceType},
    orchestrator::StartLock,
    parameter::PortResolutionReason,
    port::PortConflict,
    service::Status,
};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use super::lifecycle::{graceful_docker_stop, graceful_process_kill, validate_pid_start_time};

pub struct StartOptions<'a> {
    pub all: bool,
    pub watch: bool,
    pub replace: bool,
    pub dry_run: bool,
    /// Max services starting concurrently within a dependency level
    /// (1 = fully sequential).
    pub jobs: usize,
    pub config_path: &'a std::path::Path,
    /// Threaded to `spawn_if_needed` so a spawned `fed supervise` sees the
    /// same `--offline`/`--profile`/`--variant` session settings as this
    /// invocation.
    pub flags: super::supervise::InheritedFlags,
    /// Active profiles, used for service-selection error messages as well as
    /// being replayed to the supervisor via `flags`.
    pub profiles: Vec<String>,
    /// Scope-wide guard acquired before orchestrator initialization. Kept
    /// alive through startup, then released before a watch loop can run
    /// indefinitely.
    pub start_lock: Option<StartLock>,
}

/// Run `fed start`.
///
/// Returns the exit code fed must exit with when this run owns one: an
/// interactive start adopts its foreground service's exit status. `None`
/// means the ordinary "finished successfully" exit.
pub async fn run_start(
    orchestrator: &mut Orchestrator,
    config: &Config,
    services: Vec<String>,
    opts: StartOptions<'_>,
    out: &dyn UserOutput,
) -> anyhow::Result<Option<i32>> {
    let StartOptions {
        all,
        watch,
        replace,
        dry_run,
        jobs,
        config_path,
        flags,
        profiles,
        start_lock,
    } = opts;
    let jobs = jobs.max(1);
    super::reject_unknown_tags(config, &services)?;
    let services_to_start =
        if all || (services.is_empty() && config.entrypoint.as_deref() == Some("*")) {
            let mut names: Vec<_> = orchestrator.get_config().services.keys().cloned().collect();
            names.sort();
            names
        } else if services.is_empty() {
            // Use entrypoint
            if let Some(ref ep) = config.entrypoint {
                vec![ep.clone()]
            } else if !config.entrypoints.is_empty() {
                config.entrypoints.clone()
            } else {
                let mut msg = String::from(
                    "No services specified and no entrypoint configured.\n\n\
                 Start a specific service with 'fed start <service>' or set an \
                 'entrypoint:' in your config.",
                );
                msg.push_str(&configured_services_list(config));
                out.status(&msg);
                return Ok(None);
            }
        } else {
            // Expand tag references (e.g., @backend) into service names
            config.expand_service_selection(&services)
        };

    // Handle dry run mode - show what would happen without starting services
    if dry_run {
        let known = &orchestrator.get_config().services;
        if let Some(missing) = services_to_start
            .iter()
            .find(|name| !known.contains_key(*name) && !config.services.contains_key(*name))
        {
            anyhow::bail!(unknown_service_error(config, missing, &profiles));
        }
        run_dry_run(orchestrator, config, services_to_start, out).await?;
        return Ok(None);
    }

    let foreground = orchestrator.foreground_service().map(str::to_string);

    // If --replace is set, first stop any fed-managed services gracefully,
    // then kill any remaining external processes occupying required ports
    if replace {
        // First, gracefully stop stale services from a previous run
        let (stopped_services, failed_stops) = stop_stale_services(orchestrator, out).await;
        if stopped_services > 0 {
            out.status(&format!(
                "Stopped {} service(s) from previous run\n",
                stopped_services
            ));
            // Give a moment for ports to be fully released
            tokio::time::sleep(std::time::Duration::from_millis(500)).await;
        }

        // Free ports still held by external processes. This must run even when
        // fed services were stopped above: a service whose stop failed (or a
        // crash-looping predecessor) may still hold its port, and skipping this
        // pass would hand the new instance an EADDRINUSE. PortConflict::check
        // is a no-op for ports that are already free.
        let mut freed_any = false;
        for resolution in orchestrator.get_port_resolutions() {
            let Some(conflict) = PortConflict::check(resolution.resolved_port) else {
                continue;
            };

            out.progress(&format!(
                "Freeing port {} ({})... ",
                resolution.resolved_port, resolution.param_name
            ));
            match conflict.free_port() {
                Ok(msg) => {
                    out.finish_progress(&msg);
                    freed_any = true;
                }
                Err(e) => {
                    out.error(&format!("failed: {}", e));
                }
            }
        }

        if freed_any {
            out.blank();
        }

        // A service whose graceful stop failed keeps its state row (so the
        // live process stays tracked), but the port-freeing pass above may
        // have killed that same process by port. Drop rows whose process is
        // now provably dead — a leftover row would make registration return
        // AlreadyExists and silently skip starting the replacement.
        unregister_dead_services(orchestrator).await;

        // If a stale service survived both the graceful stop and the port
        // kill, its row is still registered: the start below would get
        // AlreadyExists and report success while the old process keeps
        // running. Fail honestly instead.
        if !failed_stops.is_empty() {
            let conn = orchestrator.state_tracker.read().await.clone_connection();
            let remaining =
                fed::state::SqliteStateTracker::fetch_services_from_connection(&conn).await;
            let still_alive: Vec<String> = failed_stops
                .into_iter()
                .filter(|name| remaining.iter().any(|(n, _)| n == name))
                .collect();
            if !still_alive.is_empty() {
                anyhow::bail!(
                    "--replace could not stop {} service(s) from the previous run: {}. \
                     Stop them manually (e.g. fed stop or kill the PID shown by fed status) \
                     and retry.",
                    still_alive.len(),
                    still_alive.join(", ")
                );
            }
        }
    }

    if let Some(name) = foreground.as_deref() {
        ensure_not_already_running(orchestrator, name).await?;
    }

    // Every service this run touches, dependencies first.
    let dep_graph = orchestrator.get_dependency_graph();
    let mut all_services: Vec<String> = Vec::new();
    for service in &services_to_start {
        for dep in dep_graph.get_dependencies(service) {
            if !all_services.contains(&dep) {
                all_services.push(dep);
            }
        }
        if !all_services.contains(service) {
            all_services.push(service.clone());
        }
    }

    // Show what we're about to start with their dependencies
    for service in &services_to_start {
        let deps = dep_graph.get_dependencies(service);
        if deps.is_empty() {
            out.status(&format!("Starting: {}", service));
        } else {
            out.status(&format!(
                "Starting: {} (with deps: {})",
                service,
                deps.join(", ")
            ));
        }
    }
    for note in saved_variant_notes(config, &all_services) {
        out.status(&note);
    }
    for resolution in orchestrator.get_port_resolutions() {
        if let Some(note) = moved_port_note(resolution) {
            out.status(&note);
        }
    }
    out.blank();

    // Pre-pull Docker images in parallel before starting services
    {
        let pull_results = orchestrator.pre_pull_images(&all_services).await;
        if !pull_results.is_empty() {
            let label = if pull_results.len() == 1 {
                "image"
            } else {
                "images"
            };
            out.status(&format!(
                "Pulling {} docker {}...",
                pull_results.len(),
                label
            ));

            let mut had_errors = false;
            for result in &pull_results {
                let label = match &result.platform {
                    Some(platform) => format!("{} for {}", result.image, platform),
                    None => result.image.clone(),
                };
                match &result.outcome {
                    Ok(()) => out.success(&format!("  \u{2713} {}", label)),
                    Err(e) => {
                        out.error(&format!("  \u{2717} {} ({})", label, e));
                        had_errors = true;
                    }
                }
            }

            if had_errors {
                orchestrator.cleanup_failed_start().await;
                return Err(anyhow::anyhow!("Failed to pull docker image(s)"));
            }
            out.blank();
        }
    }

    // Set up Ctrl+C handler during startup to allow aborting
    let startup_abort = orchestrator.startup_interrupt();
    let interrupt = startup_abort.clone();
    tokio::spawn(async move {
        tokio::signal::ctrl_c().await.ok();
        interrupt.cancel();
    });

    // Full startup plan: dependencies first, then targets, deduplicated,
    // in dependency order.
    // The foreground service is excluded here; it starts after all output
    // below, because from its spawn onward the terminal belongs to it.
    let mut plan: Vec<String> = Vec::new();
    {
        let dep_graph = orchestrator.get_dependency_graph();
        for service in &services_to_start {
            for dep in dep_graph.get_dependencies(service) {
                if !plan.contains(&dep) {
                    plan.push(dep);
                }
            }
            if !plan.contains(service) && foreground.as_deref() != Some(service.as_str()) {
                plan.push(service.clone());
            }
        }
    }

    // An interactive start with no dependencies leaves the plan empty;
    // the summary and status snapshot below have nothing to report.
    let report_background_start = !plan.is_empty();
    let mut name_width = 0;
    for name in &plan {
        let label = service_label(name, running_variant(orchestrator, config, name).await);
        name_width = name_width.max(label.chars().count());
    }

    // Track which services we've already started (to avoid duplicate messages)
    let mut started: std::collections::HashSet<String> = std::collections::HashSet::new();
    // (service, warning text) for services whose healthcheck never passed
    let mut warnings: Vec<(String, StartHealth)> = Vec::new();
    let startup_timer = std::time::Instant::now();

    // Group the plan into dependency levels. Services within a level start
    // concurrently, bounded by `jobs`; -j 1 keeps the exact sequential plan
    // order (dependencies-first DFS order, matching pre-parallel behavior).
    let groups: Vec<Vec<String>> = if jobs > 1 {
        match parallel_groups_for_plan(orchestrator.get_dependency_graph(), &plan) {
            Ok(groups) => groups,
            Err(FedError::ServiceNotFound(missing)) => {
                return Err(anyhow::anyhow!(unknown_service_error(
                    config, &missing, &profiles
                )));
            }
            Err(e) => {
                return Err(anyhow::anyhow!(
                    "Cannot compute parallel start order: {}",
                    e
                ));
            }
        }
    } else {
        plan.iter().map(|name| vec![name.clone()]).collect()
    };

    for group in &groups {
        // Check if user aborted during startup
        if startup_abort.is_cancelled() {
            return abort_start(orchestrator, out).await;
        }

        let group: Vec<&String> = group.iter().filter(|s| !started.contains(*s)).collect();
        let result = if group.len() == 1 {
            let service = group[0];
            let outcome = start_one_service(
                orchestrator,
                config,
                service,
                name_width,
                true,
                &flags.variants,
                out,
            )
            .await;
            outcome.map(|w| {
                started.insert(service.clone());
                if let Some(w) = w {
                    warnings.push(w);
                }
            })
        } else {
            // Concurrent level: at most `jobs` services start at once. The
            // pending line tracks what's still starting; each completion
            // prints its outcome line above it.
            use futures::StreamExt;

            let orch: &Orchestrator = orchestrator;
            let mut remaining: Vec<&str> = group.iter().map(|s| s.as_str()).collect();
            out.progress(&format!("  ⋯ starting {}", remaining.join(", ")));

            let variant_flags = &flags.variants;
            let mut stream = futures::stream::iter(group.iter().map(|service| async move {
                let outcome =
                    start_one_service(orch, config, service, name_width, false, variant_flags, out)
                        .await;
                (*service, outcome)
            }))
            .buffer_unordered(jobs);

            let mut first_err = None;
            while let Some((service, outcome)) = stream.next().await {
                remaining.retain(|s| *s != service.as_str());
                if remaining.is_empty() {
                    out.clear_progress();
                } else {
                    out.progress(&format!("  ⋯ starting {}", remaining.join(", ")));
                }
                match outcome {
                    Ok(w) => {
                        started.insert(service.clone());
                        if let Some(w) = w {
                            warnings.push(w);
                        }
                    }
                    Err(e) => first_err = first_err.or(Some(e)),
                }
            }
            drop(stream);
            match first_err {
                None => Ok(()),
                Some(e) => Err(e),
            }
        };

        if let Err(e) = result {
            // Ctrl+C also reaches install hooks and other children, so
            // their errors are the interruption too.
            if startup_abort.is_cancelled() {
                return abort_start(orchestrator, out).await;
            }
            orchestrator.cleanup_failed_start().await;

            // Unknown service: build one rich error (did-you-mean + service
            // list) and let main print it once.
            if let FedError::ServiceNotFound(ref missing) = e {
                return Err(anyhow::anyhow!(unknown_service_error(
                    config, missing, &profiles
                )));
            }

            return Err(e.into());
        }
    }

    if startup_abort.is_cancelled() {
        return abort_start(orchestrator, out).await;
    }

    // The unconditional success line is reserved for fully healthy starts.
    // Unverified healthchecks (timed out, or invalid and never run) are
    // non-fatal (processes are up, dependents proceeded), so `fed start`
    // still exits 0 — but the summary must say which services were never
    // verified healthy.
    let elapsed = fmt_duration(startup_timer.elapsed());
    if report_background_start {
        if warnings.is_empty() {
            out.success(&format!(
                "\nAll services started successfully! ({} services in {})",
                started.len(),
                elapsed
            ));
        } else {
            out.warning(&format!(
                "\nServices started with {} health warning(s) ({} services in {}):",
                warnings.len(),
                started.len(),
                elapsed
            ));
            for (name, health) in &warnings {
                out.warning(&format!("  - {}", start_warning_line(name, health)));
            }
        }
    }

    // Print startup messages from the resolved config (templates substituted)
    print_startup_messages(orchestrator.get_config(), &started, out);

    // Mark startup complete - enables monitoring to clean up dead services
    orchestrator.mark_startup_complete();

    // Brief delay to let processes bind ports and potentially fail with EADDRINUSE.
    // Then use active status check to detect processes that crashed after spawn.
    let status = if report_background_start {
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
        out.status("\nService Status:");
        orchestrator.get_status().await
    } else {
        std::collections::HashMap::new()
    };

    // Collect port conflicts for all port parameters
    let mut port_conflicts: Vec<(String, u16, String, Option<u32>)> = Vec::new();
    let has_failing = status.values().any(|s| *s == Status::Failing);

    let mut status_entries: Vec<(&String, &Status)> = status.iter().collect();
    status_entries.sort_by(|a, b| a.0.cmp(b.0));
    for (name, stat) in status_entries {
        let status_str = match stat {
            // Running means "process up, health not verified" — say so
            // explicitly whenever a healthcheck exists, instead of letting
            // Running read as success.
            Status::Running => {
                let warned = warnings
                    .iter()
                    .find(|(warned, _)| warned == name)
                    .map(|(_, health)| health);
                if let Some(health) = warned {
                    match health {
                        StartHealth::CheckerInvalid { .. } => "Running (healthcheck invalid)",
                        _ => "Running (healthcheck timed out)",
                    }
                } else if config
                    .services
                    .get(name)
                    .is_some_and(|s| s.healthcheck.is_some())
                {
                    "Running (health unverified)"
                } else {
                    "Running"
                }
            }
            Status::Healthy => "Healthy",
            Status::Failing => "Failing",
            Status::Stopped => "Stopped",
            Status::Starting => "Starting",
            Status::Stopping => "Stopping",
            Status::Completed => "Completed",
        };
        let label = service_label(name, running_variant(orchestrator, config, name).await);
        out.status(&format!("  {}: {}", label, status_str));
    }

    // If any services are failing, check ALL port parameters for conflicts
    if has_failing {
        // Collect PIDs of all fed-managed services to filter them out
        let mut managed_pids: std::collections::HashSet<u32> = std::collections::HashSet::new();
        for name in status.keys() {
            if let Ok(Some(pid)) = orchestrator.get_service_pid(name).await {
                managed_pids.insert(pid);
            }
        }

        // Collect names of running/healthy services to match against process names
        // This helps identify when our own services are holding ports
        let running_services: std::collections::HashSet<String> = status
            .iter()
            .filter(|(_, s)| matches!(s, Status::Running | Status::Healthy))
            .map(|(name, _)| name.to_lowercase())
            .collect();

        // Check if any Docker services are running (to skip com.docker.backend as "conflict")
        let has_running_docker_services = orchestrator.has_docker_services()
            && running_services
                .iter()
                .any(|name| orchestrator.is_docker_service(name));

        // Check if any process-based services are running (non-Docker, non-Gradle)
        // These typically run as node/npm/bun/python/java etc.
        let has_running_process_services = running_services
            .iter()
            .any(|name| orchestrator.is_process_service(name));

        for resolution in orchestrator.get_port_resolutions() {
            let port = resolution.resolved_port;
            let Some(conflict) = PortConflict::check(port) else {
                continue;
            };

            for process in &conflict.processes {
                // Skip if this is a fed-managed service (by PID)
                if managed_pids.contains(&process.pid) {
                    continue;
                }

                // Skip Docker daemon if we have running Docker services
                // (it holds ports on behalf of containers)
                let name_lower = process.name.to_lowercase();
                if has_running_docker_services
                    && (name_lower.contains("docker") || name_lower.contains("com.docker"))
                {
                    continue;
                }

                // Skip if process name matches a running service name
                // (handles forked processes and containers)
                let matches_service = running_services
                    .iter()
                    .any(|svc| name_lower.contains(svc) || svc.contains(&name_lower));
                if matches_service {
                    continue;
                }

                // Skip common runtime processes if we have running process services
                // (node/npm/bun for JS, python for Python, java for JVM, etc.)
                const COMMON_RUNTIMES: &[&str] = &[
                    "node", "npm", "npx", "bun", "deno", "python", "python3", "java", "gradle",
                    "ruby", "go", "cargo", "rust",
                ];
                if has_running_process_services
                    && COMMON_RUNTIMES.iter().any(|rt| name_lower == *rt)
                {
                    continue;
                }

                port_conflicts.push((
                    resolution.param_name.clone(),
                    port,
                    process.name.clone(),
                    Some(process.pid),
                ));
            }
            // Only report unknown if no processes found at all
            if conflict.processes.is_empty() {
                port_conflicts.push((
                    resolution.param_name.clone(),
                    port,
                    "unknown".to_string(),
                    None,
                ));
            }
        }

        out.blank();
        if !port_conflicts.is_empty() {
            out.error("Port conflicts detected:");
            for (param_name, port, process_name, pid) in &port_conflicts {
                if let Some(p) = pid {
                    out.error(&format!(
                        "  {} (port {}) - occupied by '{}' (PID {})",
                        param_name, port, process_name, p
                    ));
                } else {
                    out.error(&format!(
                        "  {} (port {}) - occupied by external process",
                        param_name, port
                    ));
                }
            }
            out.blank();
            out.status("Hint: If another checkout of this project owns these ports (worktree, parallel agent):");
            out.status("          fed isolate enable      # give this directory its own ports");
            out.status("      If a stray external process holds them:");
            out.status(
                "          fed start --replace     # kills whatever holds the ports — including",
            );
            out.status("                                  # other checkouts' fed services");
        }

        // Show per-service failure details
        let failing_services: Vec<&String> = status
            .iter()
            .filter(|(_, s)| **s == Status::Failing)
            .map(|(name, _)| name)
            .collect();

        if !failing_services.is_empty() {
            out.error("Failing services:");
            for name in &failing_services {
                out.error(&format!("  {}", name));
                if let Some(error) = orchestrator.get_last_error(name).await {
                    for line in error.lines() {
                        out.status(&format!("    {}", line));
                    }
                } else if let Ok(logs) = orchestrator.get_logs(name, Some(5)).await
                    && !logs.is_empty()
                {
                    out.status("    Recent logs:");
                    for line in &logs {
                        out.status(&format!("      {}", line));
                    }
                }
            }
            out.blank();
            out.status("Use 'fed logs <service>' for full logs");
        }
    }

    if let Some(name) = foreground.as_deref() {
        // `started` holds the dependencies only, so the foreground service
        // is never supervised.
        spawn_restart_supervisor(orchestrator, config, &started, config_path, &flags, out);
        warn_ignored_restart_policy(config, name, out);
        // The foreground service prints no line of its own once it owns the
        // terminal, so this is the one place its variant can show.
        if let Some(variant) = config.services.get(name).and_then(|s| s.variant.as_deref()) {
            out.status(&format!(
                "  \u{25b8} {}  runs in this terminal",
                service_label(name, Some(variant.to_string()))
            ));
        }

        // Registration of the foreground service is serialized like every
        // other start; only the wait that follows it happens unlocked.
        let start_result = start_foreground_service(orchestrator, config, name, out).await;
        drop(start_lock);
        let started_anything = !started.is_empty();
        return match start_result {
            Ok(()) => wait_for_foreground_service(orchestrator, name, started_anything, out)
                .await
                .map(Some),
            Err(e) => {
                orchestrator.cleanup_failed_start().await;
                Err(e.into())
            }
        };
    }

    // Parameter resolution, hooks, process spawn, health checks, and the
    // post-start liveness snapshot have converged. A waiting invocation can
    // now initialize afresh from this run's committed state. In watch mode
    // this explicit drop is essential: the event loop below is long-lived.
    drop(start_lock);

    if !watch {
        out.status("\nServices running in background");
        out.status("  Use 'fed stop' to stop them");
        out.status("  Use 'fed tui' for interactive mode");

        // main reattaches the daemon after dispatch, including failure paths.
    } else {
        run_watch_mode(orchestrator, config, config_path, out).await?;
    }

    Ok(None)
}

/// Spawn the `fed supervise` daemon if any service started by this run has a
/// `restart:` policy and no supervisor is live yet.
fn spawn_restart_supervisor(
    orchestrator: &Orchestrator,
    config: &Config,
    started: &std::collections::HashSet<String>,
    config_path: &std::path::Path,
    flags: &super::supervise::InheritedFlags,
    out: &dyn UserOutput,
) {
    if !super::supervise::any_needs_supervision(config, started.iter()) {
        return;
    }
    let work_dir = orchestrator.work_dir().to_path_buf();
    if let Err(e) = super::supervise::spawn_if_needed(&work_dir, config_path, flags) {
        out.warning(&format!(
            "Warning: failed to start the service supervisor: {}",
            e
        ));
    }
}

/// Say that `-i` ignores the service's `restart:` policy, before its output
/// starts arriving and a warning would be lost in it.
fn warn_ignored_restart_policy(config: &Config, name: &str, out: &dyn UserOutput) {
    let has_policy = config
        .services
        .get(name)
        .and_then(|s| s.restart.clone())
        .is_some_and(|policy| !matches!(policy, fed::config::RestartPolicy::No));
    if has_policy {
        out.warning(&format!(
            "Note: '{}' has a restart policy; it is ignored in interactive mode.",
            name
        ));
    }
}

/// Start the foreground service, with fed's own output silenced from the
/// spawn onward: the terminal belongs to the service from here to its exit.
async fn start_foreground_service(
    orchestrator: &Orchestrator,
    config: &Config,
    name: &str,
    out: &dyn UserOutput,
) -> Result<(), FedError> {
    fed::progress::set_silent(true);
    // Output is silenced here, so no other line needs the `--variant` flags.
    let result = start_one_service(
        orchestrator,
        config,
        name,
        name.chars().count(),
        false,
        &[],
        out,
    )
    .await
    .map(|_| ());
    if result.is_err() {
        fed::progress::set_silent(false);
    }
    result
}

/// Wait for the foreground service to exit, clean up after it, and report
/// the exit code fed should adopt.
async fn wait_for_foreground_service(
    orchestrator: &Orchestrator,
    name: &str,
    started_anything: bool,
    out: &dyn UserOutput,
) -> anyhow::Result<i32> {
    // Read before the wait: `wait_foreground` holds the service manager's
    // lock until the process exits. The service leads its own process
    // group, so its PID doubles as the group to forward signals to.
    let pid = orchestrator.get_service_pid(name).await.ok().flatten();
    let signals = spawn_foreground_signal_handling(pid);

    let status = orchestrator.wait_foreground(name).await;

    signals.abort();
    fed::progress::set_silent(false);

    // A failed wait says nothing about the process, so its row stays for
    // `fed stop` to act on.
    let code = exit_code_for(status?);

    if let Err(e) = orchestrator.unregister_foreground(name).await {
        out.warning(&format!(
            "Warning: failed to remove '{}' from fed's state: {}",
            name, e
        ));
    }
    let mut summary = format!("{} exited (code {}).", name, code);
    if started_anything {
        summary.push_str(" Dependencies are still running, use 'fed stop' to stop them.");
    }
    fed::progress::eprintln_above(&summary);

    Ok(code)
}

/// fed's exit code for a foreground service's exit status: its own code, or
/// the shell convention of 128 + signal number when a signal killed it.
fn exit_code_for(status: std::process::ExitStatus) -> i32 {
    if let Some(code) = status.code() {
        return code;
    }
    #[cfg(unix)]
    {
        use std::os::unix::process::ExitStatusExt;
        if let Some(signal) = status.signal() {
            return 128 + signal;
        }
    }
    1
}

/// Forward SIGINT, SIGTERM, and SIGHUP aimed at fed to the foreground
/// service's process group, and keep waiting: the session ends when the
/// service exits.
///
/// The service holds the terminal, so keystrokes never reach fed here;
/// these arrive from `kill`, a closing terminal, or fed's own stdin not
/// being a tty. fed's shell sees fed as the job, so a SIGHUP on hangup is
/// only delivered to fed and has to be passed on by hand.
#[cfg(unix)]
fn spawn_foreground_signal_handling(child_pgid: Option<u32>) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        use nix::sys::signal::{Signal, killpg};
        use nix::unistd::Pid;
        use tokio::signal::unix::{SignalKind, signal};

        let forwarded = [
            (SignalKind::interrupt(), Signal::SIGINT),
            (SignalKind::terminate(), Signal::SIGTERM),
            (SignalKind::hangup(), Signal::SIGHUP),
        ];
        let mut streams = Vec::new();
        for (kind, sig) in forwarded {
            match signal(kind) {
                Ok(stream) => streams.push((stream, sig)),
                Err(e) => tracing::warn!("Failed to create {:?} handler: {}", sig, e),
            }
        }
        let Some(pgid) = child_pgid.and_then(|p| i32::try_from(p).ok()) else {
            std::future::pending::<()>().await;
            return;
        };
        if streams.is_empty() {
            std::future::pending::<()>().await;
            return;
        }

        loop {
            let next = streams
                .iter_mut()
                .map(|(stream, sig)| Box::pin(async move { stream.recv().await.map(|_| *sig) }));
            let (received, _, _) = futures::future::select_all(next).await;
            if let Some(sig) = received {
                let _ = killpg(Pid::from_raw(pgid), sig);
            }
        }
    })
}

#[cfg(not(unix))]
fn spawn_foreground_signal_handling(_child_pid: Option<u32>) -> tokio::task::JoinHandle<()> {
    tokio::spawn(std::future::pending())
}

/// Refuse to take over a service that is already running in the background.
async fn ensure_not_already_running(orchestrator: &Orchestrator, name: &str) -> anyhow::Result<()> {
    let services = orchestrator.state_tracker.read().await.get_services().await;
    let Some(state) = services.get(name) else {
        return Ok(());
    };

    let alive = match state.pid {
        #[cfg(unix)]
        Some(pid) => {
            nix::sys::signal::kill(nix::unistd::Pid::from_raw(pid as i32), None).is_ok()
                && validate_pid_start_time(pid, state.started_at)
        }
        #[cfg(not(unix))]
        Some(_) => true,
        None => state.container_id.is_some(),
    };

    if alive {
        anyhow::bail!(
            "{} is already running. Stop it first: fed stop {}",
            name,
            name
        );
    }
    Ok(())
}

/// Resolve the single service `fed start -i` will run in the foreground.
///
/// Runs before anything starts, so a rejected invocation leaves the stack
/// exactly as it found it.
pub fn resolve_foreground_target(
    config: &Config,
    services: &[String],
    profiles: &[String],
) -> anyhow::Result<String> {
    let name = if services.is_empty() {
        entrypoint_foreground_target(config)?
    } else {
        named_foreground_target(config, services)?
    };

    let Some(service) = config.services.get(&name) else {
        anyhow::bail!(unknown_service_error(config, &name, profiles));
    };

    // `config` here is unfiltered: a profile-gated service is still in it,
    // and reaches the orchestrator's filtered service map as a bare
    // "not found" unless it is caught with its own explanation first.
    let profile_enabled =
        service.profiles.is_empty() || service.profiles.iter().any(|p| profiles.contains(p));
    if !profile_enabled {
        anyhow::bail!(unknown_service_error(config, &name, profiles));
    }

    let kind = service.service_type();
    if kind != ServiceType::Process {
        let mut msg = format!(
            "'{}' is a {} service. Only a process service can run interactively.",
            name, kind
        );
        let mut process_services: Vec<&str> = config
            .services
            .iter()
            .filter(|(_, s)| s.service_type() == ServiceType::Process)
            .map(|(n, _)| n.as_str())
            .collect();
        process_services.sort_unstable();
        if !process_services.is_empty() {
            msg.push_str(&format!(
                " Process services in this config: {}.",
                process_services.join(", ")
            ));
        }
        anyhow::bail!(msg);
    }

    Ok(name)
}

const ONE_AT_A_TIME: &str = "Only one service can run interactively at a time.";

fn named_foreground_target(config: &Config, services: &[String]) -> anyhow::Result<String> {
    let targets = config.expand_service_selection(services);
    match targets.as_slice() {
        [name] => Ok(name.clone()),
        [] => {
            let mut msg = format!("No service matches '{}'.", services.join(" "));
            let tags = config_tags(config);
            if !tags.is_empty() {
                msg.push_str(&format!(" Tags in this config: {}.", tags.join(", ")));
            }
            msg.push_str(" Pick a service to run interactively: fed start -i <service>");
            anyhow::bail!(msg)
        }
        [first, ..] => {
            let given = match services {
                [tag] if tag.starts_with('@') => {
                    format!("Tag '{}' matches {} services", tag, targets.len())
                }
                _ => format!("You gave {} services", targets.len()),
            };
            anyhow::bail!(
                "{}: {}. {} Start the rest with 'fed start' and pick one to run interactively: \
                 fed start -i {}",
                given,
                targets.join(", "),
                ONE_AT_A_TIME,
                first
            )
        }
    }
}

fn entrypoint_foreground_target(config: &Config) -> anyhow::Result<String> {
    if config.entrypoint.as_deref() == Some("*") {
        anyhow::bail!(
            "Entrypoint '*' selects every service. {} Pick one: fed start -i <service>",
            ONE_AT_A_TIME
        );
    }
    let entrypoints = match &config.entrypoint {
        Some(ep) => std::slice::from_ref(ep),
        None => config.entrypoints.as_slice(),
    };
    let name = match entrypoints {
        [name] => name.clone(),
        [] => anyhow::bail!(
            "No service given and no entrypoint configured.\n\n\
             Run a service interactively with 'fed start -i <service>' or set an \
             'entrypoint:' in your config.{}",
            configured_services_list(config)
        ),
        [first, ..] => anyhow::bail!(
            "This config has {} entrypoints: {}. {} Pick one: fed start -i {}",
            entrypoints.len(),
            entrypoints.join(", "),
            ONE_AT_A_TIME,
            first
        ),
    };

    // An entrypoint like `dev: {depends_on: [web, api]}` is a grouping, not
    // a program: there is no process to hand the terminal to.
    if let Some(service) = config.services.get(&name)
        && matches!(
            service.service_type(),
            ServiceType::Oneshot | ServiceType::Undefined
        )
    {
        let mut deps: Vec<&str> = service
            .depends_on
            .iter()
            .map(|d| d.service_name())
            .collect();
        deps.sort_unstable();
        match deps.first() {
            Some(first) => anyhow::bail!(
                "Entrypoint '{}' has no process of its own. It only groups other services \
                 ({}), so there is nothing to run interactively. Pick one: fed start -i {}",
                name,
                deps.join(", "),
                first
            ),
            None => anyhow::bail!(
                "Entrypoint '{}' has no process of its own, so there is nothing to run \
                 interactively. Pick a process service: fed start -i <service>",
                name
            ),
        }
    }

    Ok(name)
}

/// Every tag in the config, as typed on the command line (`@backend`).
fn config_tags(config: &Config) -> Vec<String> {
    let mut tags: Vec<String> = config
        .services
        .values()
        .flat_map(|s| s.tags.iter())
        .map(|t| format!("@{}", t))
        .collect();
    tags.sort_unstable();
    tags.dedup();
    tags
}

/// "Configured services:" and one line per service, or nothing.
fn configured_services_list(config: &Config) -> String {
    if config.services.is_empty() {
        return String::new();
    }
    let mut names: Vec<_> = config.services.keys().collect();
    names.sort();
    let mut out = String::from("\n\nConfigured services:");
    for name in names {
        out.push_str(&format!("\n  - {}", name));
    }
    out
}

/// Group `plan` into dependency levels using the graph's parallel groups.
///
/// Every plan entry must land in a group: a requested service the graph
/// doesn't know would otherwise be silently dropped by the filtering and
/// never started (while the command still reports success). Such names
/// return `ServiceNotFound` instead.
fn parallel_groups_for_plan(
    graph: &fed::dependency::Graph,
    plan: &[String],
) -> Result<Vec<Vec<String>>, FedError> {
    let mut groups = graph.get_parallel_groups()?;
    for group in &mut groups {
        group.retain(|name| plan.iter().any(|p| p == name));
        group.sort();
    }
    groups.retain(|g| !g.is_empty());

    let grouped: std::collections::HashSet<&String> = groups.iter().flatten().collect();
    for name in plan {
        if !grouped.contains(name) {
            return Err(FedError::ServiceNotFound(name.clone()));
        }
    }
    Ok(groups)
}

/// Unknown-service error for `fed start`. `config` is unfiltered, so a
/// profile-gated name is still present here even though the plan rejected it.
fn unknown_service_error(config: &Config, missing: &str, active_profiles: &[String]) -> String {
    if let Some(service) = config
        .services
        .get(missing)
        .filter(|s| !s.profiles.is_empty())
    {
        let requirement = if service.profiles.len() == 1 {
            format!("the profile '{}'", service.profiles[0])
        } else {
            let quoted: Vec<String> = service
                .profiles
                .iter()
                .map(|p| format!("'{}'", p))
                .collect();
            format!("one of the profiles {}", quoted.join(", "))
        };
        let active = if active_profiles.is_empty() {
            "no profile is active".to_string()
        } else {
            format!("active profiles: {}", active_profiles.join(", "))
        };
        let mut msg = format!(
            "Service '{}' must be run with {} ({}).\n\nDid you mean:\n",
            missing, requirement, active
        );
        for profile in &service.profiles {
            msg.push_str(&format!(
                "\n    fed --profile {} start {}",
                profile, missing
            ));
        }
        return msg;
    }

    let mut msg = super::suggest::with_did_you_mean(
        &format!("Service '{}' not found.", missing),
        missing,
        config.services.keys().map(String::as_str),
    );
    if !config.services.is_empty() {
        msg.push_str("\n\nAvailable services:");
        let mut names: Vec<_> = config.services.iter().collect();
        names.sort_by(|a, b| a.0.cmp(b.0));
        for (name, service) in names {
            if service.profiles.is_empty() {
                msg.push_str(&format!("\n  - {}", name));
            } else {
                msg.push_str(&format!(
                    "\n  - {} (profile: {})",
                    name,
                    service.profiles.join(", ")
                ));
            }
        }
    }
    msg
}

/// Human-friendly duration: "0.4s", "12.3s", "2m05s".
fn fmt_duration(d: std::time::Duration) -> String {
    let secs = d.as_secs_f64();
    if secs < 60.0 {
        format!("{:.1}s", secs)
    } else {
        format!("{}m{:02}s", d.as_secs() / 60, d.as_secs() % 60)
    }
}

/// Stop what this run started and report the interruption as SIGINT does.
async fn abort_start(
    orchestrator: &Orchestrator,
    out: &dyn UserOutput,
) -> anyhow::Result<Option<i32>> {
    out.status("\n\nStartup aborted. Cleaning up...");
    orchestrator.cleanup_failed_start().await;
    out.status("Cleanup complete");
    Ok(Some(130))
}

/// Start one service and print a single outcome line for it.
///
/// With `inline_progress`, an in-place "starting" line is drawn first and
/// replaced by the outcome (sequential mode); without it, only the outcome
/// line is printed when done (parallel groups, where several services share
/// the terminal).
///
/// The outcome comes from the [`StartOutcome`] the orchestrator returns —
/// structured healthcheck data, never derived from log text or polled
/// status. Returns `Ok(Some((service, warning)))` when the service started
/// but its healthcheck never passed.
async fn start_one_service(
    orchestrator: &Orchestrator,
    config: &Config,
    name: &str,
    name_width: usize,
    inline_progress: bool,
    variant_flags: &[String],
    out: &dyn UserOutput,
) -> Result<Option<(String, StartHealth)>, FedError> {
    let timer = std::time::Instant::now();
    let chosen_variant = config.services.get(name).and_then(|s| s.variant.clone());
    if inline_progress {
        out.progress(&format!(
            "  ⋯ {:<width$}  starting",
            service_label(name, chosen_variant.clone()),
            width = name_width
        ));
    }

    match orchestrator.start(name).await {
        Ok(start_outcome) => {
            let elapsed = fmt_duration(timer.elapsed());
            // An already-running service is left as it is, so it can still
            // run the variant an earlier start chose.
            let running = running_variant(orchestrator, config, name).await;
            let other_variant_note = match (&running, &chosen_variant) {
                (Some(running), Some(chosen)) if running != chosen => Some(format!(
                    "    {name} was already running as {running}. To switch it to {chosen}: {}",
                    restart_command(name, variant_flags)
                )),
                _ => None,
            };
            let label = service_label(name, running);
            let is_oneshot = config
                .services
                .get(name)
                .map(|s| s.service_type().is_hook_only())
                .unwrap_or(false);

            let (line, warning) = match start_outcome.get(name) {
                Some(StartHealth::Healthy) => (
                    format!("  ✓ {:<w$}  healthy in {}", label, elapsed, w = name_width),
                    None,
                ),
                Some(StartHealth::TimedOut { timeout }) => (
                    format!(
                        "  ⚠ {:<w$}  started, healthcheck timed out after {}",
                        label,
                        fmt_duration(timeout),
                        w = name_width
                    ),
                    Some((name.to_string(), StartHealth::TimedOut { timeout })),
                ),
                Some(StartHealth::CheckerInvalid { reason }) => (
                    format!(
                        "  ⚠ {:<w$}  started, healthcheck invalid ({})",
                        label,
                        elapsed,
                        w = name_width
                    ),
                    Some((name.to_string(), StartHealth::CheckerInvalid { reason })),
                ),
                // Unchecked or absent: no healthcheck configured, an
                // already-running dedup, or a hook-only oneshot.
                _ if is_oneshot => (
                    format!(
                        "  ✓ {:<w$}  completed in {}",
                        label,
                        elapsed,
                        w = name_width
                    ),
                    None,
                ),
                _ => (
                    format!("  ✓ {:<w$}  running ({})", label, elapsed, w = name_width),
                    None,
                ),
            };

            if inline_progress {
                out.finish_progress_with(&line);
            } else {
                out.status(&line);
            }
            if let Some(note) = other_variant_note {
                out.warning(&note);
            }
            Ok(warning)
        }
        Err(e) => {
            let line = format!(
                "  ✗ {:<w$}  failed",
                service_label(name, chosen_variant),
                w = name_width
            );
            if inline_progress {
                out.finish_progress_with(&line);
            } else {
                out.error(&line);
            }
            Err(e)
        }
    }
}

/// Warning-summary line for one service whose startup health went
/// unverified. Structured on [`StartHealth`] so the summary and the
/// post-start status list can never disagree about which kind of warning a
/// service carries.
fn start_warning_line(name: &str, health: &StartHealth) -> String {
    match health {
        StartHealth::TimedOut { timeout } => format!(
            "{}: healthcheck did not pass within {} (process is running, \
             health unverified) — see 'fed logs {}'",
            name,
            fmt_duration(*timeout),
            name
        ),
        StartHealth::CheckerInvalid { reason } => format!(
            "{}: healthcheck is invalid and was never run: {} — fix the \
             healthcheck in your config",
            name, reason
        ),
        // warnings only ever holds warn-worthy variants; keep a sane
        // fallback for completeness.
        _ => format!("{}: health unverified", name),
    }
}

/// A service's name as `fed start` prints it: `catalog (go)` for a service
/// that declares `variants:`, the bare name otherwise. `fed status` prints
/// the same form.
fn service_label(name: &str, variant: Option<String>) -> String {
    match variant {
        Some(variant) => format!("{name} ({variant})"),
        None => name.to_string(),
    }
}

/// The variant `name` runs as: the one recorded for it in state when it is
/// meant to be running, else the one this run chose. `None` for a service
/// without variants.
async fn running_variant(
    orchestrator: &Orchestrator,
    config: &Config,
    name: &str,
) -> Option<String> {
    let chosen = config.services.get(name)?.variant.clone()?;
    let recorded = orchestrator
        .state_tracker
        .read()
        .await
        .get_service(name)
        .await
        .filter(|state| state.desired_state == fed::state::DesiredState::Running)
        .and_then(|state| state.variant);
    Some(recorded.unwrap_or(chosen))
}

/// The `fed restart` command that applies this run's variant choice.
fn restart_command(name: &str, variant_flags: &[String]) -> String {
    let mut command = format!("fed restart {name}");
    for flag in variant_flags {
        command.push_str(&format!(" --variant {flag}"));
    }
    command
}

/// Says that a port is not the one in the config, because that one is taken.
/// Whatever still connects to the old number reaches the other program.
fn moved_port_note(resolution: &fed::parameter::PortResolution) -> Option<String> {
    let PortResolutionReason::ConflictAutoResolved {
        default_port,
        conflict_process,
        ..
    } = &resolution.reason
    else {
        return None;
    };
    if *default_port == resolution.resolved_port {
        return None;
    }
    let user = match conflict_process {
        Some(name) => format!(" by '{name}'"),
        None => String::new(),
    };
    Some(format!(
        "Port {default_port} is in use{user}, so {} is {}",
        resolution.param_name, resolution.resolved_port
    ))
}

/// One line for each of `services` whose variant comes from
/// `.fed/variants.yaml` or from an earlier `fed start --variant`. Unlike this
/// run's `--variant` or `default_variant`, those are out of sight when someone
/// runs `fed start`, so the line says where the choice came from and how to
/// undo it.
fn saved_variant_notes(config: &Config, services: &[String]) -> Vec<String> {
    use fed::config::variants::VariantSource;

    let mut notes = Vec::new();
    for name in services {
        let Some(service) = config.services.get(name) else {
            continue;
        };
        let Some(variant) = service.variant.as_deref() else {
            continue;
        };
        let undo = match service.variant_source {
            Some(VariantSource::FilePin) => format!("fed variant unset {name}"),
            Some(VariantSource::FilePrefer) => "fed variant clear".to_string(),
            Some(VariantSource::SessionPin) => {
                notes.push(format!(
                    "Variant: {name} stays {variant}, as chosen by an earlier 'fed start --variant'. To undo: fed variant unset {name}"
                ));
                continue;
            }
            Some(VariantSource::SessionPrefer) => {
                notes.push(format!(
                    "Variant: {name} stays {variant}, as chosen by an earlier 'fed start --variant'. To undo: fed variant clear"
                ));
                continue;
            }
            _ => continue,
        };
        notes.push(format!(
            "Variant: {name} set to {variant} by 'fed variant set'. To undo: {undo}"
        ));
    }
    notes
}

/// Print startup messages from services in a Unicode box.
///
/// Collects `startup_message` from started services, sorts entrypoint messages
/// last, and renders them in a bordered box.
fn print_startup_messages(
    config: &Config,
    started: &std::collections::HashSet<String>,
    out: &dyn UserOutput,
) {
    // Collect (service_name, message) pairs for started services
    let mut messages: Vec<(&str, &str)> = Vec::new();
    for (name, service) in &config.services {
        if started.contains(name)
            && let Some(ref msg) = service.startup_message
        {
            messages.push((name, msg));
        }
    }

    if messages.is_empty() {
        return;
    }

    // Determine which services are entrypoints
    let entrypoints: std::collections::HashSet<&str> = {
        let mut set = std::collections::HashSet::new();
        if let Some(ref ep) = config.entrypoint {
            set.insert(ep.as_str());
        }
        for ep in &config.entrypoints {
            set.insert(ep.as_str());
        }
        set
    };

    // Stable sort: non-entrypoints first (preserve insertion order), entrypoints last
    messages.sort_by_key(|(name, _)| entrypoints.contains(name));

    // Calculate box width (max message length + 2 for padding)
    let max_len = messages.iter().map(|(_, msg)| msg.len()).max().unwrap_or(0);
    let box_width = max_len + 2; // 1 space padding on each side

    let horizontal = "\u{2500}".repeat(box_width);

    out.blank();
    out.status(&format!("\u{256d}{}\u{256e}", horizontal));
    for (i, (_, msg)) in messages.iter().enumerate() {
        if i > 0 {
            out.status(&format!("\u{251c}{}\u{2524}", horizontal));
        }
        out.status(&format!(
            "\u{2502} {:width$} \u{2502}",
            msg,
            width = max_len
        ));
    }
    out.status(&format!("\u{2570}{}\u{256f}", horizontal));
}

async fn run_watch_mode(
    orchestrator: &mut Orchestrator,
    config: &Config,
    config_path: &std::path::Path,
    out: &dyn UserOutput,
) -> anyhow::Result<()> {
    out.status("\nServices running with watch mode enabled");
    out.status("  Files will be monitored for changes. Press Ctrl+C to stop...");

    // Set up watch mode
    let work_dir = if let Some(parent) = config_path.parent() {
        if parent.as_os_str().is_empty() {
            std::env::current_dir()?
        } else {
            parent.to_path_buf()
        }
    } else {
        std::env::current_dir()?
    };

    let mut watch_mode = match WatchMode::new(config, &work_dir) {
        Ok(wm) => {
            out.status("  Watching for file changes...");
            Some(wm)
        }
        Err(e) => {
            out.warning(&format!("Failed to start watch mode: {}", e));
            out.warning("  Continuing without file watching...");
            None
        }
    };

    // Install signal handler for SIGINT (Ctrl+C) and SIGTERM
    let (shutdown_tx, mut shutdown_rx) = tokio::sync::mpsc::channel::<()>(1);
    let force_quit = Arc::new(AtomicBool::new(false));
    let force_quit_clone = force_quit.clone();

    // Clone state tracker, cancellation token, and services for force quit cleanup
    let state_tracker_clone = orchestrator.state_tracker.clone();
    let cancel_token_clone = orchestrator.child_token();
    let services_clone = orchestrator.get_services_arc();

    // Signal handler runs in a spawned task — uses println! directly since
    // the `out` reference can't be easily passed to a 'static future.
    tokio::spawn(async move {
        use tokio::signal::unix::{SignalKind, signal};

        // Set up signal handlers, logging warnings if they fail
        let mut sigint = match signal(SignalKind::interrupt()) {
            Ok(s) => Some(s),
            Err(e) => {
                tracing::warn!("Failed to create SIGINT handler: {}", e);
                None
            }
        };
        let mut sigterm = match signal(SignalKind::terminate()) {
            Ok(s) => Some(s),
            Err(e) => {
                tracing::warn!("Failed to create SIGTERM handler: {}", e);
                None
            }
        };

        // If neither signal handler works, just wait forever (process can still be killed)
        if sigint.is_none() && sigterm.is_none() {
            tracing::warn!(
                "No signal handlers available - process can only be terminated externally"
            );
            std::future::pending::<()>().await;
            return;
        }

        let mut signal_count = 0;
        loop {
            tokio::select! {
                _ = async {
                    if let Some(ref mut s) = sigint {
                        s.recv().await
                    } else {
                        std::future::pending::<Option<()>>().await
                    }
                } => {
                    signal_count += 1;

                    if signal_count == 1 {
                        println!("\n\nStopping services... (Press Ctrl+C again to force quit)");
                        shutdown_tx.send(()).await.ok();
                    } else {
                        println!("\n\nForce quitting...");
                        force_quit_clone.store(true, Ordering::SeqCst);

                        // Kill all running services before exit
                        let services_map = services_clone.read().await;
                        for service_arc in services_map.values() {
                            if let Ok(mut manager) = service_arc.try_lock() {
                                let _ = manager.kill().await;
                            }
                        }
                        drop(services_map);

                        // Save state tracker before exit
                        if let Err(e) = state_tracker_clone.write().await.save().await {
                            eprintln!("Failed to save state: {}", e);
                        }

                        // Signal monitoring task to shut down
                        cancel_token_clone.cancel();

                        std::process::exit(130);
                    }
                }
                _ = async {
                    if let Some(ref mut s) = sigterm {
                        s.recv().await
                    } else {
                        std::future::pending::<Option<()>>().await
                    }
                } => {
                    println!("\n\nReceived SIGTERM, stopping services gracefully...");
                    shutdown_tx.send(()).await.ok();
                    break;
                }
            }
        }
    });

    // Main event loop: watch for file changes or shutdown signal
    loop {
        tokio::select! {
            _ = shutdown_rx.recv() => {
                break;
            }
            event = async {
                if let Some(ref mut wm) = watch_mode {
                    wm.next_event().await
                } else {
                    std::future::pending::<Option<fed::watch::FileChangeEvent>>().await
                }
            } => {
                if let Some(event) = event {
                    out.status(&format!("\nFile change detected in service '{}': {} file(s) changed",
                        event.service_name, event.changed_paths.len()));
                    out.status(&format!("  Restarting {}...", event.service_name));

                    // Stop the service
                    match orchestrator.stop(&event.service_name).await {
                        Ok(_) => {
                            match orchestrator.start(&event.service_name).await {
                                Ok(restart_outcome) if restart_outcome.has_warnings() => {
                                    out.warning(&format!(
                                        "  {} restarted, but its healthcheck did not pass in time",
                                        event.service_name
                                    ));
                                }
                                Ok(_) => {
                                    out.success(&format!("  {} restarted successfully", event.service_name));
                                }
                                Err(e) => {
                                    out.error(&format!("  Failed to start {}: {}", event.service_name, e));
                                }
                            }
                        }
                        Err(e) => {
                            out.error(&format!("  Failed to stop {}: {}", event.service_name, e));
                        }
                    }
                }
            }
        }
    }

    // Perform cleanup if not force quitting
    if !force_quit.load(Ordering::SeqCst) {
        orchestrator.cleanup().await;
        out.success("All services stopped");
    }

    Ok(())
}

/// Run in dry-run mode: show what would happen without starting services.
///
/// This displays:
/// 1. Services to start (with their dependencies)
/// 2. Start order (topological sort)
/// 3. Port conflict detection
/// 4. Environment variables per service (with secrets masked)
/// 5. Resource limits
/// 6. Validation summary
async fn run_dry_run(
    orchestrator: &Orchestrator,
    config: &Config,
    services_to_start: Vec<String>,
    out: &dyn UserOutput,
) -> anyhow::Result<()> {
    out.status("=== Dry Run Mode ===\n");

    let dep_graph = orchestrator.get_dependency_graph();

    // 1. Show services that would be started with their dependencies
    out.status("Services to start:");
    for service in &services_to_start {
        let deps = dep_graph.get_dependencies(service);
        if deps.is_empty() {
            out.status(&format!("  - {}", service));
        } else {
            out.status(&format!(
                "  - {} (depends on: {})",
                service,
                deps.join(", ")
            ));
        }
    }

    // 2. Calculate and show start order (topological sort of all services to start)
    // Collect all services including dependencies
    let mut all_services: Vec<String> = Vec::new();
    for service in &services_to_start {
        let deps = dep_graph.get_dependencies(service);
        for dep in deps {
            if !all_services.contains(&dep) {
                all_services.push(dep);
            }
        }
        if !all_services.contains(service) {
            all_services.push(service.clone());
        }
    }

    let notes = saved_variant_notes(config, &all_services);
    if !notes.is_empty() {
        out.blank();
        for note in notes {
            out.status(&note);
        }
    }

    out.status("\nStart order:");
    for (i, service) in all_services.iter().enumerate() {
        let service_config = config.services.get(service);
        let service_type = service_config
            .map(|s| s.service_type())
            .unwrap_or(ServiceType::Undefined);
        // A service with `variants:` has already been resolved by the time
        // dry-run runs, so naming the chosen variant here is the only way a
        // preview tells the user *which* implementation `--variant` landed on.
        match service_config.and_then(|s| s.variant.as_deref()) {
            Some(variant) => out.status(&format!(
                "  {}. {} ({:?}, variant: {})",
                i + 1,
                service,
                service_type,
                variant
            )),
            None => out.status(&format!("  {}. {} ({:?})", i + 1, service, service_type)),
        }
    }

    // 3. Check for port conflicts using resolution tracking
    // Release port listeners first so our own listeners don't appear as conflicts.
    // Safe in dry-run since we never start services.
    orchestrator.release_port_listeners();

    out.status("\nPort availability:");
    let port_resolutions = orchestrator.get_port_resolutions();
    let mut conflicts_found = false;
    if port_resolutions.is_empty() {
        out.status("  No port parameters detected");
    } else {
        for resolution in port_resolutions {
            match &resolution.reason {
                PortResolutionReason::Explicit
                | PortResolutionReason::DefaultAvailable
                | PortResolutionReason::Cached => {
                    // Check if port is still available (it might have been taken since resolution)
                    if let Some(conflict) = PortConflict::check(resolution.resolved_port) {
                        conflicts_found = true;
                        out.status(&format!(
                            "  [CONFLICT] Port {} ({}):",
                            resolution.resolved_port, resolution.param_name
                        ));
                        if conflict.processes.is_empty() {
                            out.status("    - Port in use by unknown process");
                        } else {
                            for process in &conflict.processes {
                                out.status(&format!(
                                    "    - '{}' (PID {})",
                                    process.name, process.pid
                                ));
                            }
                        }
                    } else {
                        out.status(&format!(
                            "  [OK] Port {} ({}) is available",
                            resolution.resolved_port, resolution.param_name
                        ));
                    }
                }
                PortResolutionReason::ConflictAutoResolved {
                    default_port,
                    conflict_pid,
                    conflict_process,
                } => {
                    conflicts_found = true;
                    let process_info = match (conflict_pid, conflict_process) {
                        (Some(pid), Some(name)) => format!("'{}' (PID {})", name, pid),
                        (Some(pid), None) => format!("PID {}", pid),
                        _ => "unknown process".to_string(),
                    };
                    out.status(&format!(
                        "  [CONFLICT] Default port {} ({}) occupied by {} - resolved to {}",
                        default_port, resolution.param_name, process_info, resolution.resolved_port
                    ));
                }
                PortResolutionReason::Random => {
                    out.status(&format!(
                        "  [OK] Port {} ({}) randomly allocated",
                        resolution.resolved_port, resolution.param_name
                    ));
                }
            }
        }
        if !conflicts_found {
            out.status(&format!(
                "  All {} port(s) available",
                port_resolutions.len()
            ));
        }
    }

    // 4. Show environment variables per service (mask sensitive values)
    out.status("\nService configuration:");
    for service_name in &all_services {
        if let Some(service_config) = config.services.get(service_name) {
            out.status(&format!("  {}:", service_name));

            // Show service type
            let service_type = service_config.service_type();
            out.status(&format!("    type: {:?}", service_type));
            if let Some(ref variant) = service_config.variant {
                out.status(&format!("    variant: {}", variant));
            }

            // Show process command or image
            if let Some(ref process) = service_config.process {
                out.status(&format!("    command: {}", process));
            }
            if let Some(ref image) = service_config.image {
                out.status(&format!("    image: {}", image));
            }
            if let Some(ref gradle_task) = service_config.gradle_task {
                out.status(&format!("    gradle_task: {}", gradle_task));
            }

            // Show working directory if set
            if let Some(ref cwd) = service_config.cwd {
                out.status(&format!("    cwd: {}", cwd));
            }

            // Show health check if configured
            if let Some(ref healthcheck) = service_config.healthcheck {
                // Name the timings the way the config does, so a preview can
                // actually be used to check them: "timeout" here used to mean
                // the start period, which is exactly the confusion
                // `start_period` exists to end.
                let start_period = service_config.start_period_or_default();
                let probe = healthcheck.get_probe_timeout(start_period);
                let interval = healthcheck.get_interval();
                let probe_description = match healthcheck.get_http_url() {
                    Some(url) => format!("HTTP GET {url}"),
                    None => match healthcheck.get_command() {
                        Some(cmd) => format!("command '{cmd}'"),
                        None => String::new(),
                    },
                };
                if !probe_description.is_empty() {
                    out.status(&format!("    healthcheck: {probe_description}"));
                    out.status(&format!(
                        "      start_period: {:?}, interval: {:?}, probe_timeout: {:?}, retries: {}",
                        start_period,
                        interval,
                        probe,
                        healthcheck.get_retries()
                    ));
                }
            }

            // Show environment variables with masked secrets
            if !service_config.environment.is_empty() {
                out.status("    environment:");
                let mut sorted_env: Vec<_> = service_config.environment.iter().collect();
                sorted_env.sort_by_key(|(k, _)| *k);
                for (key, value) in sorted_env {
                    let display_value = mask_sensitive_value(key, value);
                    out.status(&format!("      {}: {}", key, display_value));
                }
            }

            // Show restart policy if configured
            if let Some(ref restart) = service_config.restart {
                out.status(&format!("    restart: {:?}", restart));
            }
        }
    }

    // 5. Show resource limits
    out.status("\nResource limits:");
    let mut any_limits = false;
    for service_name in &all_services {
        if let Some(service_config) = config.services.get(service_name)
            && let Some(ref resources) = service_config.resources
        {
            any_limits = true;
            out.status(&format!("  {}:", service_name));
            if let Some(ref mem) = resources.memory {
                out.status(&format!("    memory: {}", mem));
            }
            if let Some(ref cpus) = resources.cpus {
                out.status(&format!("    cpus: {}", cpus));
            }
            if let Some(nofile) = resources.nofile {
                out.status(&format!("    nofile: {}", nofile));
            }
            if let Some(pids) = resources.pids {
                out.status(&format!("    pids: {}", pids));
            }
        }
    }
    if !any_limits {
        out.status("  No resource limits configured");
    }

    // 6. Validation summary
    out.status("\n=== Validation Summary ===");
    out.status("  Configuration: OK (parsed successfully)");
    out.status(&format!("  Services to start: {}", all_services.len()));
    if conflicts_found {
        out.status("  Port conflicts: DETECTED (auto-resolved to alternative ports; `fed start --replace` reclaims the defaults by killing their holders)");
    } else {
        out.status("  Port conflicts: None");
    }

    out.status("\n=== Dry run complete ===");
    out.status("Run without --dry-run to actually start services");

    Ok(())
}

/// Mask sensitive environment variable values.
///
/// Returns "***" for values whose keys contain sensitive keywords,
/// otherwise returns the original value.
fn mask_sensitive_value(key: &str, value: &str) -> String {
    let key_lower = key.to_lowercase();
    let sensitive_patterns = [
        "secret",
        "password",
        "token",
        "api_key",
        "apikey",
        "private_key",
        "privatekey",
        "auth",
        "credential",
    ];

    for pattern in &sensitive_patterns {
        if key_lower.contains(pattern) {
            return "***".to_string();
        }
    }

    value.to_string()
}

/// Stop stale services from a previous fed run gracefully.
///
/// This is called by `--replace` to cleanly stop fed-managed services
/// before killing any remaining external processes.
///
/// Returns the number of services stopped.
async fn stop_stale_services(
    orchestrator: &Orchestrator,
    out: &dyn UserOutput,
) -> (usize, Vec<String>) {
    use fed::state::SqliteStateTracker;

    // Clone the database connection while briefly holding the read lock.
    // This avoids holding the RwLock across the async database query,
    // which could cause contention with health monitoring or status checks.
    let conn = orchestrator.state_tracker.read().await.clone_connection();
    // Lock released here - the cloned connection is internally thread-safe

    let services = SqliteStateTracker::fetch_services_from_connection(&conn).await;

    if services.is_empty() {
        return (0, Vec::new());
    }

    let mut stopped = 0;
    let mut failed: Vec<String> = Vec::new();
    // Services whose state row is safe to remove: stopped successfully, or
    // skipped because there is provably nothing to stop.
    let mut cleaned: Vec<String> = Vec::new();

    for (name, state) in &services {
        // Starting/Failing/Stopping services also have (or may have) a live
        // process — skipping them here and then clearing state would orphan
        // exactly the conflicting process --replace exists to remove.
        if !super::stop::state_status_is_active(state.status) {
            cleaned.push(name.clone());
            continue;
        }

        out.progress(&format!("Stopping {} ({})... ", name, state.service_type));

        let success = if let Some(ref container_id) = state.container_id {
            // Docker service - stop and remove container
            graceful_docker_stop(container_id).await
        } else if let Some(pid) = state.pid {
            // Validate PID hasn't been reused by checking process start time
            if !validate_pid_start_time(pid, state.started_at) {
                out.finish_progress(&format!(
                    "skipped (PID {} was reused by another process)",
                    pid
                ));
                cleaned.push(name.clone());
                continue;
            }
            // Process service - graceful kill
            graceful_process_kill(pid).await
        } else {
            // No PID or container - nothing to stop
            out.finish_progress("skipped (no PID/container)");
            cleaned.push(name.clone());
            continue;
        };

        if success {
            out.finish_progress("stopped");
            stopped += 1;
            cleaned.push(name.clone());
        } else {
            out.warning("failed");
            failed.push(name.clone());
        }
    }

    // Remove state rows only for services that were actually stopped (or had
    // nothing to stop). A blanket clear() would erase rows for services whose
    // stop failed, orphaning their still-running processes.
    if !cleaned.is_empty() {
        let mut tracker = orchestrator.state_tracker.write().await;
        for name in &cleaned {
            if let Err(e) = tracker.unregister_service(name).await {
                tracing::warn!("Failed to unregister service '{}' from state: {}", name, e);
            }
        }
        if let Err(e) = tracker.save().await {
            tracing::warn!("Failed to save state after stopping services: {}", e);
        }
    }

    (stopped, failed)
}

/// Unregister state rows for process services whose PID is no longer alive
/// (or was reused by another process). Used by --replace after force-freeing
/// ports, which can kill processes whose rows were deliberately kept when
/// their graceful stop failed.
async fn unregister_dead_services(orchestrator: &Orchestrator) {
    use fed::state::SqliteStateTracker;

    let conn = orchestrator.state_tracker.read().await.clone_connection();
    let services = SqliteStateTracker::fetch_services_from_connection(&conn).await;

    // Consult Docker only if the daemon responds — with the daemon down we
    // can't prove a container is gone, so its row must be kept.
    let docker_available = fed::docker::is_daemon_healthy().await;

    let mut dead: Vec<String> = Vec::new();
    for (name, state) in services {
        let alive = if let Some(ref container_id) = state.container_id {
            // graceful_docker_stop can report failure even after its rm -f
            // removed the container, and the port-free pass can kill one too.
            if !docker_available {
                continue;
            }
            fed::docker::is_container_running(container_id).await
        } else if let Some(pid) = state.pid {
            #[cfg(unix)]
            {
                nix::sys::signal::kill(nix::unistd::Pid::from_raw(pid as i32), None).is_ok()
                    && validate_pid_start_time(pid, state.started_at)
            }
            #[cfg(not(unix))]
            {
                true
            }
        } else {
            continue;
        };

        if !alive {
            dead.push(name);
        }
    }

    if dead.is_empty() {
        return;
    }

    let mut tracker = orchestrator.state_tracker.write().await;
    for name in &dead {
        if let Err(e) = tracker.unregister_service(name).await {
            tracing::warn!("Failed to unregister dead service '{}': {}", name, e);
        }
    }
    if let Err(e) = tracker.save().await {
        tracing::warn!("Failed to save state after removing dead services: {}", e);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_mask_sensitive_value_secrets() {
        // Should mask secrets
        assert_eq!(mask_sensitive_value("API_SECRET", "my-secret"), "***");
        assert_eq!(mask_sensitive_value("secret_key", "value"), "***");
        assert_eq!(mask_sensitive_value("MY_SECRET_VALUE", "hidden"), "***");
    }

    #[test]
    fn test_mask_sensitive_value_passwords() {
        assert_eq!(mask_sensitive_value("PASSWORD", "pass123"), "***");
        assert_eq!(mask_sensitive_value("db_password", "dbpass"), "***");
        assert_eq!(mask_sensitive_value("USER_PASSWORD", "userpass"), "***");
    }

    #[test]
    fn test_mask_sensitive_value_tokens() {
        assert_eq!(mask_sensitive_value("AUTH_TOKEN", "token123"), "***");
        assert_eq!(mask_sensitive_value("access_token", "abc"), "***");
        assert_eq!(mask_sensitive_value("REFRESH_TOKEN", "xyz"), "***");
    }

    #[test]
    fn test_mask_sensitive_value_api_keys() {
        assert_eq!(mask_sensitive_value("API_KEY", "key123"), "***");
        assert_eq!(mask_sensitive_value("APIKEY", "key456"), "***");
        assert_eq!(mask_sensitive_value("my_api_key", "key789"), "***");
    }

    #[test]
    fn test_mask_sensitive_value_auth() {
        assert_eq!(mask_sensitive_value("AUTH_HEADER", "bearer xxx"), "***");
        assert_eq!(mask_sensitive_value("OAUTH_TOKEN", "oauth123"), "***");
    }

    #[test]
    fn test_mask_sensitive_value_credentials() {
        assert_eq!(mask_sensitive_value("CREDENTIAL", "cred123"), "***");
        assert_eq!(mask_sensitive_value("aws_credentials", "xxx"), "***");
    }

    #[test]
    fn test_mask_sensitive_value_private_keys() {
        assert_eq!(mask_sensitive_value("PRIVATE_KEY", "-----BEGIN"), "***");
        assert_eq!(mask_sensitive_value("privatekey", "key"), "***");
    }

    #[test]
    fn test_mask_sensitive_value_non_sensitive() {
        // Non-sensitive values should NOT be masked
        assert_eq!(
            mask_sensitive_value("DATABASE_URL", "postgres://localhost"),
            "postgres://localhost"
        );
        assert_eq!(mask_sensitive_value("PORT", "8080"), "8080");
        assert_eq!(mask_sensitive_value("NODE_ENV", "production"), "production");
        assert_eq!(mask_sensitive_value("DEBUG", "true"), "true");
    }

    #[test]
    fn test_mask_sensitive_value_case_insensitive() {
        // Should be case insensitive
        assert_eq!(mask_sensitive_value("password", "pass"), "***");
        assert_eq!(mask_sensitive_value("PASSWORD", "pass"), "***");
        assert_eq!(mask_sensitive_value("Password", "pass"), "***");
        assert_eq!(mask_sensitive_value("PaSsWoRd", "pass"), "***");
    }

    fn test_graph() -> fed::dependency::Graph {
        // a ── b ── d,  c independent
        let mut graph = fed::dependency::Graph::new();
        graph.add_node("a".to_string());
        graph.add_node("b".to_string());
        graph.add_node("c".to_string());
        graph.add_node("d".to_string());
        graph.add_edge("b".to_string(), "a".to_string());
        graph.add_edge("d".to_string(), "b".to_string());
        graph
    }

    #[test]
    fn parallel_groups_cover_the_plan_in_dependency_order() {
        let graph = test_graph();
        let plan = vec!["a".to_string(), "b".to_string(), "d".to_string()];
        let groups = parallel_groups_for_plan(&graph, &plan).unwrap();

        // c is outside the plan and must be filtered out; levels stay ordered
        assert_eq!(groups, vec![vec!["a"], vec!["b"], vec!["d"]]);
    }

    #[test]
    fn parallel_groups_keep_independent_services_in_one_level() {
        let graph = test_graph();
        let plan = vec!["a".to_string(), "c".to_string()];
        let groups = parallel_groups_for_plan(&graph, &plan).unwrap();
        assert_eq!(groups, vec![vec!["a", "c"]]);
    }

    fn profile_config() -> Config {
        fed::Parser::new()
            .parse_config(
                r#"
services:
  test:
    profiles: [test]
    process: "echo hello"
  web:
    process: "echo web"
  metrics:
    profiles: [prod, staging]
    process: "echo metrics"
"#,
            )
            .unwrap()
    }

    #[test]
    fn unknown_service_error_names_the_profile_flag_for_gated_services() {
        let msg = unknown_service_error(&profile_config(), "test", &[]);
        assert_eq!(
            msg,
            "Service 'test' must be run with the profile 'test' (no profile is active).\n\n\
             Did you mean:\n\n    fed --profile test start test"
        );
    }

    #[test]
    fn unknown_service_error_reports_active_profiles_when_they_do_not_match() {
        let active = vec!["dev".to_string()];
        let msg = unknown_service_error(&profile_config(), "metrics", &active);
        assert_eq!(
            msg,
            "Service 'metrics' must be run with one of the profiles 'prod', 'staging' \
             (active profiles: dev).\n\nDid you mean:\n\n    \
             fed --profile prod start metrics\n    fed --profile staging start metrics"
        );
    }

    #[test]
    fn unknown_service_error_keeps_did_you_mean_for_real_typos() {
        let msg = unknown_service_error(&profile_config(), "wbe", &[]);
        assert!(
            msg.starts_with("Service 'wbe' not found. Did you mean 'web'?"),
            "{msg}"
        );
        assert!(
            msg.contains("  - metrics (profile: prod, staging)"),
            "{msg}"
        );
        assert!(msg.contains("  - test (profile: test)"), "{msg}");
        assert!(
            msg.contains("  - web\n") || msg.ends_with("  - web"),
            "{msg}"
        );
    }

    fn interactive_config() -> Config {
        fed::Parser::new()
            .parse_config(
                r#"
services:
  shell:
    process: sh
  db:
    image: postgres:16
  worker:
    process: "sleep 30"
"#,
            )
            .unwrap()
    }

    #[test]
    fn foreground_target_accepts_a_single_process_service() {
        let name = resolve_foreground_target(&interactive_config(), &["shell".to_string()], &[])
            .expect("a lone process service is a valid target");
        assert_eq!(name, "shell");
    }

    #[test]
    fn foreground_target_rejects_more_than_one_service() {
        let services = vec!["shell".to_string(), "worker".to_string()];
        let err = resolve_foreground_target(&interactive_config(), &services, &[])
            .expect_err("two targets must be rejected");
        assert_eq!(
            err.to_string(),
            "You gave 2 services: shell, worker. Only one service can run interactively \
             at a time. Start the rest with 'fed start' and pick one to run interactively: \
             fed start -i shell"
        );
    }

    fn tagged_config() -> Config {
        fed::Parser::new()
            .parse_config(
                r#"
services:
  api:
    process: "sleep 30"
    tags: [backend]
  worker:
    process: "sleep 30"
    tags: [backend, async]
"#,
            )
            .unwrap()
    }

    #[test]
    fn foreground_target_rejects_a_tag_matching_several_services() {
        let err = resolve_foreground_target(&tagged_config(), &["@backend".to_string()], &[])
            .expect_err("a tag with two members is not one target");
        assert_eq!(
            err.to_string(),
            "Tag '@backend' matches 2 services: api, worker. Only one service can run interactively \
             at a time. Start the rest with 'fed start' and pick one to run \
             interactively: fed start -i api"
        );
    }

    #[test]
    fn foreground_target_rejects_a_tag_matching_nothing() {
        let err = resolve_foreground_target(&tagged_config(), &["@frontend".to_string()], &[])
            .expect_err("a tag with no members is not a target");
        assert_eq!(
            err.to_string(),
            "No service matches '@frontend'. Tags in this config: @async, @backend. \
             Pick a service to run interactively: fed start -i <service>"
        );
    }

    #[test]
    fn foreground_target_rejects_no_service_without_an_entrypoint() {
        let err = resolve_foreground_target(&interactive_config(), &[], &[])
            .expect_err("no target and no entrypoint");
        assert!(
            err.to_string()
                .starts_with("No service given and no entrypoint configured."),
            "{err}"
        );
    }

    fn entrypoint_config(yaml: &str) -> Config {
        fed::Parser::new().parse_config(yaml).unwrap()
    }

    #[test]
    fn foreground_target_defaults_to_a_process_entrypoint() {
        let config = entrypoint_config(
            r#"
entrypoint: shell
services:
  shell:
    process: sh
"#,
        );
        let name = resolve_foreground_target(&config, &[], &[])
            .expect("a process entrypoint is the default target");
        assert_eq!(name, "shell");
    }

    #[test]
    fn foreground_target_defaults_to_a_lone_plural_entrypoint() {
        let config = entrypoint_config(
            r#"
entrypoints: [shell]
services:
  shell:
    process: sh
"#,
        );
        assert_eq!(
            resolve_foreground_target(&config, &[], &[]).unwrap(),
            "shell"
        );
    }

    #[test]
    fn foreground_target_rejects_several_entrypoints() {
        let config = entrypoint_config(
            r#"
entrypoints: [shell, worker]
services:
  shell:
    process: sh
  worker:
    process: "sleep 30"
"#,
        );
        let err = resolve_foreground_target(&config, &[], &[])
            .expect_err("several entrypoints are not one target");
        assert_eq!(
            err.to_string(),
            "This config has 2 entrypoints: shell, worker. Only one service can run interactively \
             at a time. Pick one: fed start -i shell"
        );
    }

    #[test]
    fn foreground_target_rejects_an_aggregate_entrypoint() {
        let config = entrypoint_config(
            r#"
entrypoint: dev
services:
  dev:
    depends_on: [next, model]
    migrate: "true"
  next:
    process: "sleep 30"
  model:
    process: "sleep 30"
"#,
        );
        let err = resolve_foreground_target(&config, &[], &[])
            .expect_err("an aggregate entrypoint has nothing to run");
        assert_eq!(
            err.to_string(),
            "Entrypoint 'dev' has no process of its own. It only groups other services \
             (model, next), so there is nothing to run interactively. Pick one: \
             fed start -i model"
        );
    }

    #[test]
    fn foreground_target_rejects_a_docker_entrypoint() {
        let config = entrypoint_config(
            r#"
entrypoint: db
services:
  db:
    image: postgres:16
"#,
        );
        let err = resolve_foreground_target(&config, &[], &[])
            .expect_err("docker entrypoints are out of scope for interactive mode");
        assert_eq!(
            err.to_string(),
            "'db' is a docker service. Only a process service can run interactively."
        );
    }

    #[test]
    fn foreground_target_rejects_non_process_services() {
        let err = resolve_foreground_target(&interactive_config(), &["db".to_string()], &[])
            .expect_err("docker services are out of scope for interactive mode");
        assert_eq!(
            err.to_string(),
            "'db' is a docker service. Only a process service can run interactively. \
             Process services in this config: shell, worker."
        );
    }

    #[test]
    fn foreground_target_explains_profile_gated_services() {
        let err = resolve_foreground_target(&profile_config(), &["test".to_string()], &[])
            .expect_err("a service gated behind an inactive profile must not resolve");
        assert!(
            err.to_string()
                .starts_with("Service 'test' must be run with the profile 'test'"),
            "{err}"
        );

        let active = vec!["test".to_string()];
        let name = resolve_foreground_target(&profile_config(), &["test".to_string()], &active)
            .expect("an active profile makes the service a valid target");
        assert_eq!(name, "test");
    }

    #[test]
    fn foreground_target_reports_unknown_services_like_start_does() {
        let err = resolve_foreground_target(&interactive_config(), &["shel".to_string()], &[])
            .expect_err("a typo must not resolve");
        assert!(
            err.to_string()
                .starts_with("Service 'shel' not found. Did you mean 'shell'?"),
            "{err}"
        );
    }

    #[test]
    #[cfg(unix)]
    fn foreground_exit_code_follows_the_shell_convention() {
        use std::os::unix::process::ExitStatusExt;
        use std::process::ExitStatus;

        assert_eq!(exit_code_for(ExitStatus::from_raw(0)), 0);
        // Wait status layout: exit code in the high byte, signal in the low
        // seven bits.
        assert_eq!(exit_code_for(ExitStatus::from_raw(3 << 8)), 3);
        assert_eq!(exit_code_for(ExitStatus::from_raw(15)), 143);
    }

    #[test]
    fn a_moved_port_is_mentioned() {
        let mut resolution = fed::parameter::PortResolution {
            param_name: "DB_PORT".to_string(),
            resolved_port: 41195,
            reason: PortResolutionReason::ConflictAutoResolved {
                default_port: 5432,
                conflict_pid: Some(1),
                conflict_process: Some("postgres".to_string()),
            },
        };
        assert_eq!(
            moved_port_note(&resolution).unwrap(),
            "Port 5432 is in use by 'postgres', so DB_PORT is 41195"
        );
        resolution.reason = PortResolutionReason::Random;
        assert_eq!(moved_port_note(&resolution), None);
    }

    #[test]
    fn parallel_groups_reject_unknown_services() {
        // A service missing from the graph must fail loudly, not be
        // silently dropped from the filtered groups.
        let graph = test_graph();
        let plan = vec!["a".to_string(), "typo".to_string()];
        match parallel_groups_for_plan(&graph, &plan) {
            Err(FedError::ServiceNotFound(name)) => assert_eq!(name, "typo"),
            other => panic!("expected ServiceNotFound, got {:?}", other.map(|_| ())),
        }
    }
}
