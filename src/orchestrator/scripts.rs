//! Script execution commands for the orchestrator.
//!
//! This module contains the `ScriptRunner` struct which encapsulates all script
//! execution logic that was previously part of the main Orchestrator. Extracting
//! these operations improves separation of concerns and keeps the orchestrator
//! core focused on service coordination.

use crate::config::Script;
use crate::error::{Error, Result};
use crate::service::Status;
use std::collections::HashSet;
use std::path::Path;
use std::time::Duration;

use super::core::Orchestrator;

/// Short-lived runner for script execution.
///
/// Constructed on-demand from an `Orchestrator` reference. Script methods on
/// `Orchestrator` delegate here after constructing a `ScriptRunner`.
pub(super) struct ScriptRunner<'a> {
    orchestrator: &'a Orchestrator,
}

impl<'a> ScriptRunner<'a> {
    pub fn new(orchestrator: &'a Orchestrator) -> Self {
        Self { orchestrator }
    }

    /// Run a script non-interactively, capturing output.
    ///
    /// Resolves dependencies (starting services or running dependent scripts),
    /// then executes the script with a 5-minute timeout.
    pub async fn run_script(
        &self,
        script_name: &str,
        top_level: bool,
    ) -> Result<std::process::Output> {
        let before = if top_level {
            Some(self.running_services_snapshot().await)
        } else {
            None
        };

        // Don't `?` — cleanup must run on both success and failure.
        let result = self.run_script_captured(script_name).await;

        // `keep_services` leaves the started services running (see the
        // interactive path for the full rationale). An unknown script can't
        // keep anything — `run_script_captured` already surfaced that error.
        let keep_services = self
            .orchestrator
            .config
            .scripts
            .get(script_name)
            .is_some_and(|s| s.keep_services);

        if let Some(before) = before
            && !keep_services
        {
            self.stop_services_started_since(&before).await;
        }

        result
    }

    /// Resolve dependencies and execute a script non-interactively, capturing
    /// output. Does not perform borrow-or-own cleanup — the caller owns that.
    async fn run_script_captured(&self, script_name: &str) -> Result<std::process::Output> {
        let script = self
            .orchestrator
            .config
            .scripts
            .get(script_name)
            .ok_or_else(|| Error::ScriptNotFound(script_name.to_string()))?
            .clone();

        // Resolve dependencies - can be services or other scripts (SF-00035)
        // Note: We handle script deps by running them via run_script_interactive
        // since run_script can't easily be made recursive without boxing
        for dep in &script.depends_on {
            if self.orchestrator.config.scripts.contains_key(dep) {
                self.orchestrator
                    .run_script_interactive_nested(dep, &[])
                    .await?;
            } else {
                if !self.orchestrator.is_service_running(dep).await {
                    self.orchestrator.start(dep).await?;
                }
            }
        }

        // Resolve script at execution time (scripts are not pre-resolved to support isolated)
        let params = self.orchestrator.resolver.get_resolved_parameters().clone();
        let resolved_env = self
            .orchestrator
            .resolver
            .resolve_environment(&script.environment, &params)
            .map_err(|e| {
                Error::TemplateResolution(format!(
                    "Failed to resolve environment for script '{}': {}",
                    script_name, e
                ))
            })?;

        let resolved_script_cmd = self
            .orchestrator
            .resolver
            .resolve_template_shell_safe(&script.script, &params)
            .map_err(|e| {
                Error::TemplateResolution(format!(
                    "Failed to resolve script '{}': {}",
                    script_name, e
                ))
            })?;

        // Determine working directory
        let work_dir = if let Some(ref cwd) = script.cwd {
            std::path::Path::new(cwd).to_path_buf()
        } else {
            self.orchestrator.work_dir.to_path_buf()
        };

        // Build command - handle both single commands and shell scripts
        let mut command = if cfg!(target_os = "windows") {
            let mut cmd = tokio::process::Command::new("cmd");
            cmd.args(["/C", &resolved_script_cmd]);
            cmd
        } else {
            let mut cmd = tokio::process::Command::new("sh");
            cmd.args(["-ec", &resolved_script_cmd]);
            cmd
        };

        if let Some(problem) = crate::fsutil::missing_working_dir(&work_dir) {
            return Err(Error::Filesystem(format!(
                "could not run the script: {problem}"
            )));
        }
        command.current_dir(&work_dir);
        command.envs(&resolved_env);
        // On timeout the future (and its Child) is dropped — without this the
        // script process would keep running after we report the timeout.
        command.kill_on_drop(true);

        // Execute with timeout - configurable, default 5 minutes to prevent hanging
        let timeout = script
            .timeout
            .as_deref()
            .and_then(crate::config::parse_duration_string)
            .unwrap_or(std::time::Duration::from_secs(300));
        let output_result = tokio::time::timeout(timeout, command.output()).await;

        let output = match output_result {
            Ok(Ok(output)) => output,
            Ok(Err(e)) => {
                return Err(Error::Process(format!(
                    "Failed to execute script '{}': {}",
                    script_name, e
                )));
            }
            Err(_) => {
                return Err(Error::Process(format!(
                    "Script '{}' exceeded timeout of {} seconds",
                    script_name,
                    timeout.as_secs()
                )));
            }
        };

        Ok(output)
    }

    /// Run a script interactively with stdin/stdout/stderr passthrough.
    /// This is suitable for interactive TUIs like jest --watch.
    /// Returns only the exit status since output goes directly to terminal.
    ///
    /// Extra arguments are appended to the script command with proper shell escaping.
    /// Example: `fed test -- -t "specific test"` passes `-t "specific test"` to the script.
    ///
    /// If the script has `isolated: true`, it runs in an isolated context
    /// with fresh port allocations and isolated service instances.
    pub async fn run_script_interactive(
        &self,
        script_name: &str,
        extra_args: &[String],
        top_level: bool,
    ) -> Result<std::process::ExitStatus> {
        let script = self
            .orchestrator
            .config
            .scripts
            .get(script_name)
            .ok_or_else(|| Error::ScriptNotFound(script_name.to_string()))?
            .clone();

        let before = if top_level {
            Some(self.running_services_snapshot().await)
        } else {
            None
        };

        // Don't `?` — borrow-or-own cleanup must run on success, failure AND
        // interruption. Each path guards only its own setup+execution (when
        // top-level) and runs its service teardown *after* that guard, so a
        // second Ctrl+C can abandon the script without abandoning cleanup.
        let result = if script.isolated {
            // Execute in isolated context with fresh port allocations
            // Delegated back to Orchestrator since it needs to create a child Orchestrator
            self.run_script_isolated(script_name, &script, extra_args, top_level)
                .await
        } else {
            // Execute in shared context (existing behavior)
            self.run_script_shared(script_name, &script, extra_args, top_level)
                .await
        };

        // `keep_services` opts the top-level run out of ownership: the services
        // it started are left running (like `fed start`) for the caller to use
        // and later tear down with `fed stop`. Nested runs never reach here
        // (`before` is None), so only the invoked script's flag is consulted.
        if let Some(before) = before
            && !script.keep_services
        {
            self.stop_services_started_since(&before).await;
        }

        result
    }

    /// Run a script in shared context (reuses current ports and services).
    ///
    /// Dependency startup and script execution run under the interrupt guard
    /// (when `top_level`); the services started here live in the parent
    /// orchestrator, so the caller's borrow-or-own cleanup tears them down
    /// after the guard returns — even on a second-Ctrl+C abort.
    async fn run_script_shared(
        &self,
        script_name: &str,
        script: &Script,
        extra_args: &[String],
        top_level: bool,
    ) -> Result<std::process::ExitStatus> {
        let run = async {
            // Resolve dependencies - can be services or other scripts (SF-00035)
            for dep in &script.depends_on {
                if self.orchestrator.config.scripts.contains_key(dep) {
                    // Circular dependencies are caught by graph validation during config parsing.
                    // Box::pin to enable async recursion (avoids infinite future size).
                    Box::pin(self.orchestrator.run_script_interactive_nested(dep, &[])).await?;
                } else {
                    if !self.orchestrator.is_service_running(dep).await {
                        self.orchestrator.start(dep).await?;
                    }
                }
            }

            // Resolve script at execution time (scripts are not pre-resolved to support isolated)
            let params = self.orchestrator.resolver.get_resolved_parameters().clone();
            let resolved_env = self
                .orchestrator
                .resolver
                .resolve_environment(&script.environment, &params)
                .map_err(|e| {
                    Error::TemplateResolution(format!(
                        "Failed to resolve environment for script '{}': {}",
                        script_name, e
                    ))
                })?;

            let resolved_script = self
                .orchestrator
                .resolver
                .resolve_template_shell_safe(&script.script, &params)
                .map_err(|e| {
                    Error::TemplateResolution(format!(
                        "Failed to resolve script '{}': {}",
                        script_name, e
                    ))
                })?;

            // Create resolved script for execution. Dependencies are already
            // resolved above and ownership/keep-services decisions belong to the
            // top-level run, so this inner execution script keeps only the command
            // and environment; everything else stays at its default.
            let resolved = Script {
                cwd: script.cwd.clone(),
                environment: resolved_env,
                script: resolved_script,
                ..Default::default()
            };

            // Execute the script command
            execute_script_command(&resolved, extra_args, &self.orchestrator.work_dir).await
        };

        run_guarded(run, top_level).await
    }

    /// Run a script in isolated context with fresh port allocations (SF-00034).
    ///
    /// Creates a child orchestrator that:
    /// 1. Allocates fresh random ports for all port-type parameters
    /// 2. Starts dependencies with the new ports
    /// 3. Runs the script in isolation
    /// 4. Cleans up all services after completion
    async fn run_script_isolated(
        &self,
        script_name: &str,
        _script: &Script, // Unused - we get the script from original_config
        extra_args: &[String],
        top_level: bool,
    ) -> Result<std::process::ExitStatus> {
        tracing::info!(
            "Running script '{}' in isolated context (isolated: true)",
            script_name
        );

        // Use the ORIGINAL unresolved config so the child can re-resolve templates
        // with fresh port allocations. If original_config is None (shouldn't happen),
        // fall back to cloning the resolved config.
        let child_config = self
            .orchestrator
            .original_config
            .as_ref()
            .cloned()
            .unwrap_or_else(|| self.orchestrator.config.clone());

        // Get the script from the original config (has unresolved templates)
        let original_script = child_config
            .scripts
            .get(script_name)
            .ok_or_else(|| Error::ScriptNotFound(script_name.to_string()))?
            .clone();

        // The child orchestrator lives in this stack frame, *outside* the guarded
        // block below. The block only borrows it, so a second-Ctrl+C abort that
        // drops the block still leaves `child_orchestrator` intact for the
        // cleanup that follows — keeping isolated teardown symmetric with the
        // shared path, whose cleanup likewise runs after the guard.
        // ALLOW-RAW-ORCHESTRATOR-CONSTRUCTION: must be constructed before
        // entering run_guarded so a Ctrl+C during the child's initialize()
        // is absorbed by the same interrupt guard as the rest of the
        // isolated run. OrchestratorBuilder::build() always calls
        // initialize() synchronously, which would run outside that guard.
        let uses_docker = config_uses_docker(&child_config);
        #[allow(clippy::disallowed_methods)]
        let mut child_orchestrator =
            Orchestrator::new_ephemeral(child_config, self.orchestrator.work_dir.clone()).await?;
        // Inherit the parent's session settings verbatim — offline,
        // is_interactive, output_mode, required_secret_names, and profiles.
        // `profiles` matters here specifically: the child is
        // built from the parent's *unfiltered* original_config, so an empty
        // active_profiles would silently drop every profile-gated service
        // from the child's config before `depends_on` is ever resolved.
        child_orchestrator.apply_run_context(&self.orchestrator.current_run_context());

        // Give the child its own container namespace so Docker containers don't
        // collide with (or kill) the parent's running containers.
        let isolation_id = format!("iso-{:08x}", rand::random::<u32>());
        child_orchestrator.set_isolation_id(isolation_id.clone());
        child_orchestrator.throwaway = true;

        // Claim the scope before the first container exists. The run holds a
        // lock for as long as this process lives, which is how `fed prune` and
        // the next fed command recognise a run that was SIGKILLed (nothing can
        // catch that, so nothing can clean up): its lock is free but its
        // containers are still there. Without a home directory there is no
        // registry, and the run proceeds unclaimed.
        let script_run =
            crate::stack_registry::StackRegistry::default_location().and_then(|registry| {
                match registry.begin_script_run(
                    &self.orchestrator.work_dir,
                    &isolation_id,
                    uses_docker,
                ) {
                    Ok(run) => Some(run),
                    Err(e) => {
                        tracing::warn!(
                            "Could not register isolated script run {isolation_id}: {e}"
                        );
                        None
                    }
                }
            });

        // Enable randomize mode for port isolation — NoopPortStore forces fresh allocation
        child_orchestrator.set_randomize_ports(true);

        // Install markers are scoped by `(work_dir, isolation_id)`, so the
        // child's isolation_id gives it a fresh, empty marker namespace
        // automatically — install re-runs against the fresh isolated containers.
        // No clearing is needed: the parent's shared-scope markers stay intact.
        // (migrate has no marker in fed 6.0 — it re-runs on every start.)

        // Bring up the isolated stack and run the script under the interrupt
        // guard. Everything here only borrows `child_orchestrator`.
        let run = async {
            // Initialize child orchestrator (allocates fresh ports due to isolated mode)
            child_orchestrator.initialize().await?;

            // Run script dependencies in the child context
            // Script-to-script dependencies run in parent context (they don't need isolation
            // unless they also have isolated)
            let mut service_deps = Vec::new();
            for dep in &original_script.depends_on {
                if self.orchestrator.config.scripts.contains_key(dep) {
                    // Box::pin to enable async recursion (avoids infinite future size).
                    Box::pin(self.orchestrator.run_script_interactive_nested(dep, &[])).await?;
                } else {
                    // Service dependency: start in child context with isolated ports
                    child_orchestrator.start(dep).await?;
                    service_deps.push(dep.clone());
                }
            }

            // Wait for service dependencies to become healthy
            // This is important for isolated scripts that need DB connections etc.
            for dep in &service_deps {
                child_orchestrator
                    .wait_for_healthy(dep, Duration::from_secs(60))
                    .await?;
            }

            // Get the child's resolved parameters for the script environment
            let child_params = child_orchestrator
                .resolver
                .get_resolved_parameters()
                .clone();

            // Re-resolve the script's environment and command with child parameters
            // Using original_script which has unresolved templates like {{DB_PORT}}
            let resolved_env = child_orchestrator
                .resolver
                .resolve_environment(&original_script.environment, &child_params)
                .map_err(|e| {
                    Error::TemplateResolution(format!(
                        "Failed to resolve environment for script '{}': {}",
                        script_name, e
                    ))
                })?;

            let resolved_script_cmd = child_orchestrator
                .resolver
                .resolve_template_shell_safe(&original_script.script, &child_params)
                .map_err(|e| {
                    Error::TemplateResolution(format!(
                        "Failed to resolve script '{}': {}",
                        script_name, e
                    ))
                })?;

            // Create a modified script with resolved environment and command.
            // Deps are already resolved and `isolated`/`keep_services` are decided
            // by the top-level run, so everything else stays at its default
            // (notably `isolated: false` — don't recurse).
            let isolated_script = Script {
                cwd: original_script.cwd.clone(),
                environment: resolved_env,
                script: resolved_script_cmd,
                ..Default::default()
            };

            // Execute script in child context
            execute_script_command(&isolated_script, extra_args, &self.orchestrator.work_dir).await
        };
        let result = run_guarded(run, top_level).await;

        // Cleanup child orchestrator (stops all services started in isolation).
        // Always runs — success, failure, or interrupt — because it lives after
        // the guard and operates on the frame-owned `child_orchestrator`.
        tracing::debug!("Cleaning up isolated context for script '{}'", script_name);
        child_orchestrator.cleanup().await;

        // Reap this throwaway stack's named volumes. cleanup() removed its containers (and,
        // via `docker rm -v`, their anonymous volumes), but any declared named volumes
        // (`fed-{iso}-{name}`) are now dangling. An isolated script owns its whole stack, so
        // dropping them is safe here — this is the "cleaned up on every exit path" the docs
        // promise. Non-isolated / keep_services runs never reach `run_script_isolated`.
        let reaped = crate::docker::DockerClient::new()
            .reap_stack_volumes(&isolation_id)
            .await;
        if reaped > 0 {
            tracing::debug!(
                "Reaped {} isolated-script volume(s) for '{}'",
                reaped,
                script_name
            );
        }

        // Remove the ephemeral marker namespace we created under this
        // isolation_id. Each isolated run gets a fresh random id, so without
        // this cleanup `~/.fed/isolated/` would accumulate one orphan
        // directory per run.
        let child_markers = crate::markers::LifecycleMarkers::new(
            self.orchestrator.work_dir.to_path_buf(),
            Some(isolation_id.clone()),
        );
        let _ = child_markers.clear_all_installed();

        // Forget the run only once Docker confirms nothing of it is left. A run
        // that could not finish its cleanup (a stuck container, a daemon
        // hiccup) keeps its entry with the lock released, so the next fed
        // command or `fed prune` finishes the job instead of nobody knowing the
        // stack is there.
        if let Some(run) = script_run
            && (!run.uses_docker()
                || crate::docker::DockerClient::new()
                    .scope_is_clean(&isolation_id)
                    .await)
        {
            run.finish_clean();
        }

        result
    }

    /// Get list of available scripts.
    pub fn list_scripts(&self) -> Vec<String> {
        self.orchestrator.config.scripts.keys().cloned().collect()
    }

    /// Snapshot the set of services that are already *present* when a run
    /// begins — the services this run must borrow rather than own.
    async fn running_services_snapshot(&self) -> HashSet<String> {
        self.orchestrator
            .get_status_passive()
            .await
            .into_iter()
            .filter(|(_, status)| service_is_present(*status))
            .map(|(name, _)| name)
            .collect()
    }

    /// Stop every service that left `Stopped` since the `before` snapshot —
    /// i.e. the ones this script run started. Any non-`Stopped` state counts
    /// (mirroring the ownership snapshot): a dependency still `Starting`, or
    /// `Failing` its health checks, is a live process this run created and
    /// must not outlive it.
    ///
    /// `Orchestrator::stop` is idempotent and cascades to dependents first, so
    /// re-stopping an already-stopped service in the loop is harmless. A service
    /// running before the run cannot depend on one that wasn't, so the cascade
    /// never reaches a borrowed service.
    async fn stop_services_started_since(&self, before: &HashSet<String>) {
        let now = self.orchestrator.get_status_passive().await;
        for (name, status) in now {
            let live = !matches!(status, Status::Stopped);
            if live
                && !before.contains(&name)
                && let Err(e) = self.orchestrator.stop(&name).await
            {
                tracing::warn!(
                    "borrow-or-own cleanup: failed to stop service '{}': {}",
                    name,
                    e
                );
            }
        }
    }
}

/// Run `exec` while absorbing Ctrl+C so borrow-or-own cleanup can still run.
///
/// The script's child shares fed's process group and receives the same SIGINT
/// from the terminal, so it shuts down on its own; fed must merely stay alive
/// until it does, rather than letting the default SIGINT handler kill the
/// process and orphan every service the run started. A second Ctrl+C is the
/// escape hatch for a child that ignores the first: it abandons the wait
/// (the child is SIGKILLed via `kill_on_drop`) and returns `Aborted`, after
/// which cleanup still runs in the caller.
async fn run_with_interrupt_guard<F>(exec: F) -> Result<std::process::ExitStatus>
where
    F: std::future::Future<Output = Result<std::process::ExitStatus>>,
{
    // SIGTERM and SIGHUP are how an agent's command timeout, `kill`, a closed
    // terminal or a service manager ask fed to go away. Without a handler the
    // default action ends fed on the spot, before the cleanup that follows this
    // guard, and the script's Docker stack is left running.
    let (receiver, _listener) = TerminationListener::listen();
    guard_with_termination(
        exec,
        tokio::signal::ctrl_c,
        receiver,
        terminate_script_child,
        TERMINATION_GRACE,
        || {
            kill_script_tree();
            Err(Error::Aborted)
        },
    )
    .await
}

/// How long a script gets to exit after SIGTERM/SIGHUP before fed abandons it
/// (which kills it) and moves on to cleanup.
const TERMINATION_GRACE: Duration = Duration::from_secs(15);

/// Pid of the script process currently running, 0 when none. The termination
/// handler forwards the signal to it: the script is not necessarily in fed's
/// process group, so signalling fed's group would not reach it.
static SCRIPT_CHILD_PID: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);

/// Every process of the script's tree, with its start time, recorded when
/// termination is first requested so that the abandon path can still reach
/// what survives, and only that (a pid reused in between has another start
/// time).
static SCRIPT_TREE: std::sync::Mutex<Vec<(i32, String)>> = std::sync::Mutex::new(Vec::new());

/// `ps` output: one `pid ppid start-time` line per process.
#[cfg(unix)]
fn process_table() -> String {
    std::process::Command::new("ps")
        .args(["-A", "-o", "pid=", "-o", "ppid=", "-o", "lstart="])
        .output()
        .map(|o| String::from_utf8_lossy(&o.stdout).into_owned())
        .unwrap_or_default()
}

/// `pid -> start time` from `ps -o pid=,ppid=,lstart=` output.
fn start_times_from_ps(ps: &str) -> std::collections::HashMap<i32, String> {
    ps.lines()
        .filter_map(|line| {
            let mut fields = line.split_whitespace();
            let pid = fields.next()?.parse().ok()?;
            fields.next()?;
            Some((pid, fields.collect::<Vec<_>>().join(" ")))
        })
        .collect()
}

/// The descendants of `root` in `ps -A -o pid=,ppid=[,...]` output.
fn descendants_from_ps(ps: &str, root: i32) -> Vec<i32> {
    let mut children: std::collections::HashMap<i32, Vec<i32>> = std::collections::HashMap::new();
    for line in ps.lines() {
        let mut fields = line.split_whitespace().map(str::parse::<i32>);
        if let (Some(Ok(pid)), Some(Ok(parent))) = (fields.next(), fields.next()) {
            children.entry(parent).or_default().push(pid);
        }
    }
    let mut found = Vec::new();
    let mut queue = vec![root];
    while let Some(pid) = queue.pop() {
        for child in children.get(&pid).into_iter().flatten() {
            if !found.contains(child) {
                found.push(*child);
                queue.push(*child);
            }
        }
    }
    found
}

/// Kill `root` and everything it started.
#[cfg(unix)]
pub(super) fn kill_process_tree(root: u32) {
    use nix::sys::signal::{Signal, kill};
    use nix::unistd::Pid;

    let root = root as i32;
    // Stopped first, so that it cannot start more while the table is read.
    let _ = kill(Pid::from_raw(root), Signal::SIGSTOP);
    let mut tree = descendants_from_ps(&process_table(), root);
    tree.push(root);
    for pid in tree {
        let _ = kill(Pid::from_raw(pid), Signal::SIGKILL);
    }
}

/// The script process and its descendants, each with its start time.
#[cfg(unix)]
fn script_tree(ps: &str) -> Vec<(i32, String)> {
    let root = SCRIPT_CHILD_PID.load(std::sync::atomic::Ordering::SeqCst) as i32;
    if root == 0 {
        return Vec::new();
    }
    let starts = start_times_from_ps(ps);
    let mut tree = descendants_from_ps(ps, root);
    tree.push(root);
    tree.into_iter()
        .filter_map(|pid| Some((pid, starts.get(&pid)?.clone())))
        .collect()
}

/// Ask the script, and everything it started, to exit.
///
/// A script is a shell running a test runner that spawns workers. Signalling only
/// the shell would end it and leave the runner and its workers running against
/// a stack that is about to be removed.
///
/// Returns false when no script process is running yet (fed is still bringing
/// up the isolated stack): there is then nothing worth waiting for.
#[cfg(unix)]
fn terminate_script_child() -> bool {
    use nix::sys::signal::{Signal, kill};
    if SCRIPT_CHILD_PID.load(std::sync::atomic::Ordering::SeqCst) == 0 {
        return false;
    }
    let tree = script_tree(&process_table());
    for (pid, _) in &tree {
        let _ = kill(nix::unistd::Pid::from_raw(*pid), Signal::SIGTERM);
    }
    *SCRIPT_TREE.lock().unwrap_or_else(|e| e.into_inner()) = tree;
    true
}

/// The run is being abandoned: kill what is left of the script's tree. That is
/// what was recorded at the first termination request and is still the same
/// process, plus whatever descends from the script now (a second Ctrl+C
/// abandons without any earlier request).
#[cfg(unix)]
fn kill_script_tree() {
    use nix::sys::signal::{Signal, kill};
    let ps = process_table();
    let starts = start_times_from_ps(&ps);
    let mut targets: Vec<i32> =
        std::mem::take(&mut *SCRIPT_TREE.lock().unwrap_or_else(|e| e.into_inner()))
            .into_iter()
            .filter(|(pid, started)| starts.get(pid) == Some(started))
            .map(|(pid, _)| pid)
            .collect();
    for (pid, _) in script_tree(&ps) {
        if !targets.contains(&pid) {
            targets.push(pid);
        }
    }
    for pid in targets {
        let _ = kill(nix::unistd::Pid::from_raw(pid), Signal::SIGKILL);
    }
    SCRIPT_CHILD_PID.store(0, std::sync::atomic::Ordering::SeqCst);
}

#[cfg(not(unix))]
fn terminate_script_child() -> bool {
    false
}

#[cfg(not(unix))]
fn kill_script_tree() {}

/// Turns SIGTERM and SIGHUP into messages for the length of one guarded run.
///
/// A signal fed inherited as ignored stays ignored (`nohup fed test` must
/// survive the terminal closing), and on drop each signal gets back the
/// disposition it had before, so a second SIGTERM during the cleanup that
/// follows the guard ends fed as it always did instead of being swallowed. A
/// run abandoned that way keeps its registry record, and the next fed command
/// finishes the cleanup.
struct TerminationListener {
    task: Option<tokio::task::JoinHandle<()>>,
    #[cfg(unix)]
    restore: Vec<(nix::libc::c_int, nix::libc::sigaction)>,
}

type Terminations = Option<tokio::sync::mpsc::UnboundedReceiver<()>>;

/// The current disposition of `sig`, without changing it.
#[cfg(unix)]
fn current_action(sig: nix::libc::c_int) -> Option<nix::libc::sigaction> {
    // SAFETY: a null new action only reads the current one into `old`.
    unsafe {
        let mut old: nix::libc::sigaction = std::mem::zeroed();
        (nix::libc::sigaction(sig, std::ptr::null(), &mut old) == 0).then_some(old)
    }
}

impl TerminationListener {
    #[cfg(unix)]
    fn listen() -> (Terminations, Self) {
        use tokio::signal::unix::{SignalKind, signal};
        let mut restore = Vec::new();
        let mut streams = Vec::new();
        // Installed here, before the guarded future first runs, so a signal
        // that arrives while the isolated stack is still coming up is caught.
        for (sig, kind) in [
            (nix::libc::SIGTERM, SignalKind::terminate()),
            (nix::libc::SIGHUP, SignalKind::hangup()),
        ] {
            let Some(previous) = current_action(sig) else {
                continue;
            };
            if previous.sa_sigaction == nix::libc::SIG_IGN {
                continue;
            }
            if let Ok(stream) = signal(kind) {
                restore.push((sig, previous));
                streams.push(stream);
            }
        }
        if streams.is_empty() {
            return (
                None,
                Self {
                    task: None,
                    restore,
                },
            );
        }
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        let task = tokio::spawn(async move {
            let mut streams = streams;
            loop {
                let next =
                    futures::future::select_all(streams.iter_mut().map(|s| Box::pin(s.recv())));
                next.await;
                if tx.send(()).is_err() {
                    return;
                }
            }
        });
        (
            Some(rx),
            Self {
                task: Some(task),
                restore,
            },
        )
    }

    #[cfg(not(unix))]
    fn listen() -> (Terminations, Self) {
        (None, Self { task: None })
    }
}

impl Drop for TerminationListener {
    fn drop(&mut self) {
        if let Some(task) = &self.task {
            task.abort();
        }
        #[cfg(unix)]
        for (sig, previous) in &self.restore {
            // SAFETY: reinstalls the disposition read in `listen`.
            unsafe {
                nix::libc::sigaction(*sig, previous, std::ptr::null_mut());
            }
        }
    }
}

/// Run a script's setup+execution future, guarding it against Ctrl+C only when
/// it is the top-level run; nested runs just await.
///
/// Callers place their service teardown *after* awaiting this, operating on
/// resources that outlive `exec` (the parent orchestrator, or a frame-owned
/// child orchestrator the future merely borrows). That way a second-Ctrl+C
/// abort drops `exec` without dropping the resources, so cleanup still runs.
async fn run_guarded<F>(exec: F, top_level: bool) -> Result<std::process::ExitStatus>
where
    F: std::future::Future<Output = Result<std::process::ExitStatus>>,
{
    if top_level {
        run_with_interrupt_guard(exec).await
    } else {
        exec.await
    }
}

/// Core of [`run_with_interrupt_guard`], with the interrupt source and the
/// abort value injected so it can be unit-tested without raising real signals.
///
/// `next_interrupt` is called once per wait to obtain a future that resolves on
/// the next interrupt. If it ever yields an error (no signal handler could be
/// installed), the guard stops watching and simply awaits `exec`.
#[cfg(test)]
async fn guard_against_interrupt<T, F, S, SF>(
    exec: F,
    next_interrupt: S,
    aborted: impl FnOnce() -> T,
) -> T
where
    F: std::future::Future<Output = T>,
    S: FnMut() -> SF,
    SF: std::future::Future<Output = std::io::Result<()>>,
{
    guard_with_termination(
        exec,
        next_interrupt,
        None,
        || false,
        Duration::ZERO,
        aborted,
    )
    .await
}

/// `guard_against_interrupt` plus termination requests (SIGTERM/SIGHUP),
/// delivered as messages on `terminations`.
///
/// The first one calls `forward_terminate`, which asks the script to exit and
/// says whether there was a script to ask. If there was, a `grace` period
/// starts and the script exiting inside it lets cleanup run normally. If not
/// (the request came while the isolated stack was still starting), `exec` is
/// abandoned at once rather than left to start the script after fed was told
/// to stop. A second request, or the grace running out, abandons `exec` like a
/// second Ctrl+C does. A script that cannot be killed gently must not keep the
/// stack's containers alive: the abandon path is what guarantees cleanup runs.
async fn guard_with_termination<T, F, S, SF>(
    exec: F,
    mut next_interrupt: S,
    mut terminations: Option<tokio::sync::mpsc::UnboundedReceiver<()>>,
    mut forward_terminate: impl FnMut() -> bool,
    grace: Duration,
    aborted: impl FnOnce() -> T,
) -> T
where
    F: std::future::Future<Output = T>,
    S: FnMut() -> SF,
    SF: std::future::Future<Output = std::io::Result<()>>,
{
    tokio::pin!(exec);
    let mut interrupts = 0u32;
    let mut deadline: Option<tokio::time::Instant> = None;
    loop {
        let termination = async {
            match terminations.as_mut() {
                Some(rx) => rx.recv().await,
                None => std::future::pending().await,
            }
        };
        let grace_over = async {
            match deadline {
                Some(at) => tokio::time::sleep_until(at).await,
                None => std::future::pending().await,
            }
        };
        tokio::select! {
            // Poll exec first: if it is already done, return it rather than
            // spuriously treating a co-arriving interrupt as a force-quit.
            biased;
            result = &mut exec => return result,
            res = next_interrupt() => {
                if res.is_err() {
                    // Can't observe interrupts — degrade to a plain await so we
                    // don't spin re-arming a failing signal source.
                    return (&mut exec).await;
                }
                interrupts += 1;
                if interrupts >= 2 {
                    return aborted();
                }
                // First interrupt: the child got it too and is winding down.
                // Loop and keep waiting so its exit drives normal cleanup.
            }
            requested = termination => match requested {
                Some(()) if deadline.is_some() => return aborted(),
                Some(()) => {
                    if !forward_terminate() {
                        return aborted();
                    }
                    deadline = Some(tokio::time::Instant::now() + grace);
                }
                // The listener is gone; stop polling it.
                None => terminations = None,
            },
            () = grace_over => return aborted(),
        }
    }
}

/// Whether any service in `config`, or any of its variants, runs in Docker. Used
/// to decide whether an isolated run's stack can leave anything in Docker; an
/// over-estimate only costs a Docker query at the end of the run.
fn config_uses_docker(config: &crate::config::Config) -> bool {
    use crate::config::ServiceType;
    config.services.values().any(|service| {
        std::iter::once(service)
            .chain(service.variants.values())
            .any(|s| {
                s.image.is_some()
                    || s.compose_file.is_some()
                    || matches!(
                        s.service_type(),
                        ServiceType::Docker | ServiceType::DockerCompose
                    )
            })
    })
}

/// Whether a service counts as "already present" when a script run begins.
///
/// Borrow-or-own decides ownership by diffing the set of present services
/// before and after the run. A service that is anything other than fully
/// `Stopped` was brought up by someone else — including one still `Starting`
/// (e.g. a slow first-time Docker pull) or `Failing` a health check — so the
/// run must borrow it and leave it alone, never claim and stop it on exit.
///
/// Counting only `Running`/`Healthy` here was a bug: a service caught mid
/// `Starting` at snapshot time looked absent, then became `Running` during the
/// run and got mis-attributed to (and stopped by) the script.
fn service_is_present(status: Status) -> bool {
    !matches!(status, Status::Stopped)
}

/// Execute a script command with the given environment.
/// This is the common script execution logic shared by both shared and isolated contexts.
pub(super) async fn execute_script_command(
    script: &Script,
    extra_args: &[String],
    work_dir: &Path,
) -> Result<std::process::ExitStatus> {
    use crate::parameter::shell_escape;
    use std::process::Stdio;

    // Determine working directory
    let script_work_dir = if let Some(ref cwd) = script.cwd {
        std::path::Path::new(cwd).to_path_buf()
    } else {
        work_dir.to_path_buf()
    };

    // Check if script uses positional parameters ($@, $*, $1, $2, etc.)
    // If not, we'll auto-append arguments to the command for convenience
    let uses_positional_params = script_uses_positional_params(&script.script);

    // Build command with inherited stdio for full TTY passthrough
    let mut command = if cfg!(target_os = "windows") {
        let mut cmd = tokio::process::Command::new("cmd");
        if extra_args.is_empty() {
            cmd.args(["/C", &script.script]);
        } else {
            // Windows: append args to the command
            let escaped_args: Vec<String> =
                extra_args.iter().map(|arg| shell_escape(arg)).collect();
            let trimmed_script = script.script.trim_end();
            let full_script = format!("{} {}", trimmed_script, escaped_args.join(" "));
            cmd.args(["/C", &full_script]);
        }
        cmd
    } else {
        let mut cmd = tokio::process::Command::new("sh");
        cmd.arg("-ec");

        if extra_args.is_empty() {
            // No arguments - just run the script
            cmd.arg(&script.script);
        } else if uses_positional_params {
            // Script uses $@, $1, etc. - pass args as positional parameters
            // Use: sh -c 'script' script_name arg1 arg2
            // This makes $@, $1, $2, etc. work properly in the script
            // The first arg after the script becomes $0 (shown in error messages)
            cmd.arg(&script.script);
            cmd.arg("script"); // $0 - appears in error messages
            cmd.args(extra_args); // $1, $2, ... and $@
        } else {
            // Script doesn't use positional params - auto-append args to command
            // This allows `script: prisma` to work with `fed prisma generate`
            let escaped_args: Vec<String> =
                extra_args.iter().map(|arg| shell_escape(arg)).collect();
            let trimmed_script = script.script.trim_end();
            let full_script = format!("{} {}", trimmed_script, escaped_args.join(" "));
            cmd.arg(&full_script);
        }
        cmd
    };

    if let Some(problem) = crate::fsutil::missing_working_dir(&script_work_dir) {
        return Err(Error::Filesystem(format!(
            "could not run the script: {problem}"
        )));
    }
    command.current_dir(&script_work_dir);
    command.envs(&script.environment);

    // Inherit stdio for interactive use - enables TUI, colors, and user input
    command.stdin(Stdio::inherit());
    command.stdout(Stdio::inherit());
    command.stderr(Stdio::inherit());

    // If a second Ctrl+C force-quits the run, `run_with_interrupt_guard` drops
    // this future; kill_on_drop then SIGKILLs a child that ignored the first
    // SIGINT so it can't linger after cleanup stops its services.
    command.kill_on_drop(true);

    // Spawn and wait for completion (no timeout for interactive scripts)
    let mut child = command
        .spawn()
        .map_err(|e| Error::Process(format!("Failed to spawn script: {}", e)))?;

    // So a SIGTERM/SIGHUP aimed at fed can be passed on to the script.
    SCRIPT_CHILD_PID.store(child.id().unwrap_or(0), std::sync::atomic::Ordering::SeqCst);
    let status = child.wait().await;
    SCRIPT_CHILD_PID.store(0, std::sync::atomic::Ordering::SeqCst);

    status.map_err(|e| Error::Process(format!("Failed to wait for script: {}", e)))
}

/// Check if a script uses positional parameters ($@, $*, $1, $2, etc.)
/// Used to decide whether to pass args via positional params or auto-append.
pub(super) fn script_uses_positional_params(script: &str) -> bool {
    // Match common positional parameter patterns:
    // $@ $* $1 $2 ... $9 ${1} ${@} ${*} ${10} etc.
    // Also match "$@" "$*" etc. (quoted forms)
    let patterns = [
        "$@", "$*", "$1", "$2", "$3", "$4", "$5", "$6", "$7", "$8", "$9", "${@}", "${*}",
    ];

    for pattern in patterns {
        if script.contains(pattern) {
            return true;
        }
    }

    // Check for ${N} where N is a number (handles $10, $11, etc.)
    // Simple check: look for ${ followed by a digit
    let bytes = script.as_bytes();
    for i in 0..bytes.len().saturating_sub(2) {
        if bytes[i] == b'$'
            && bytes[i + 1] == b'{'
            && let Some(&next) = bytes.get(i + 2)
            && next.is_ascii_digit()
        {
            return true;
        }
    }

    false
}

#[cfg(test)]
mod tests {
    use super::*;

    // ========================================================================
    // service_is_present (borrow-or-own snapshot) tests
    // ========================================================================

    #[test]
    fn present_excludes_only_stopped() {
        // Stopped is the only status that means "not there to borrow".
        assert!(!service_is_present(Status::Stopped));
    }

    #[test]
    fn present_includes_transitional_and_live_states() {
        // Anything live or transitioning was started outside this run and must
        // be borrowed, not owned — this is the Starting-state fix.
        assert!(service_is_present(Status::Starting));
        assert!(service_is_present(Status::Running));
        assert!(service_is_present(Status::Healthy));
        assert!(service_is_present(Status::Failing));
        assert!(service_is_present(Status::Stopping));
    }

    // ========================================================================
    // guard_against_interrupt (Ctrl+C cleanup) tests
    // ========================================================================

    use std::cell::Cell;

    /// An interrupt source that fires (Ok) for its first `n` calls, then parks
    /// forever — models "the user pressed Ctrl+C n times".
    fn interrupts_then_idle(
        n: usize,
    ) -> impl FnMut() -> std::pin::Pin<Box<dyn std::future::Future<Output = std::io::Result<()>>>>
    {
        let calls = Cell::new(0usize);
        move || {
            let fired = calls.get();
            calls.set(fired + 1);
            if fired < n {
                Box::pin(async { Ok(()) })
            } else {
                Box::pin(std::future::pending())
            }
        }
    }

    #[tokio::test]
    async fn guard_returns_exec_result_when_uninterrupted() {
        // No interrupts ever fire; exec's value passes straight through.
        let out = guard_against_interrupt(async { 42 }, interrupts_then_idle(0), || -1).await;
        assert_eq!(out, 42);
    }

    #[tokio::test]
    async fn guard_absorbs_first_interrupt_and_waits_for_exec() {
        // exec completes only after yielding once; a single interrupt arrives
        // first and must be absorbed (not treated as abort).
        let out = guard_against_interrupt(
            async {
                tokio::task::yield_now().await;
                7
            },
            interrupts_then_idle(1),
            || -1,
        )
        .await;
        assert_eq!(out, 7, "first interrupt should be absorbed, exec wins");
    }

    #[tokio::test]
    async fn guard_aborts_on_second_interrupt() {
        // exec never completes; two interrupts force the abort path.
        let out = guard_against_interrupt(
            std::future::pending::<i32>(),
            interrupts_then_idle(2),
            || -1,
        )
        .await;
        assert_eq!(out, -1, "second interrupt should force the abort value");
    }

    #[tokio::test]
    async fn guard_degrades_to_plain_await_when_signal_source_errors() {
        // A signal source that errors immediately must not spin; the guard
        // should fall back to awaiting exec.
        let signal_err =
            || -> std::pin::Pin<Box<dyn std::future::Future<Output = std::io::Result<()>>>> {
                Box::pin(async { Err(std::io::Error::other("no handler")) })
            };
        let out = guard_against_interrupt(async { 5 }, signal_err, || -1).await;
        assert_eq!(out, 5);
    }

    /// A termination source that delivers `n` requests, then stays open and idle.
    fn terminations(n: usize) -> tokio::sync::mpsc::UnboundedReceiver<()> {
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        for _ in 0..n {
            tx.send(()).unwrap();
        }
        std::mem::forget(tx);
        rx
    }

    fn no_interrupts() -> std::pin::Pin<Box<dyn std::future::Future<Output = std::io::Result<()>>>>
    {
        Box::pin(std::future::pending())
    }

    #[test]
    fn start_times_identify_processes() {
        let ps = "  10     1 Thu Nov 19 10:00:00 2026\n 20    10 Thu Nov 19 10:00:05 2026\nbad\n";
        let starts = start_times_from_ps(ps);
        assert_eq!(starts[&10], "Thu Nov 19 10:00:00 2026");
        assert_eq!(starts[&20], "Thu Nov 19 10:00:05 2026");
        assert_eq!(descendants_from_ps(ps, 10), vec![20]);
    }

    #[test]
    fn the_whole_process_tree_of_a_script_is_found() {
        let ps = "  1     0\n 10     1\n 20    10\n 21    10\n 30    20\n 40     1\n garbage\n";
        let mut tree = descendants_from_ps(ps, 10);
        tree.sort();
        assert_eq!(tree, vec![20, 21, 30]);
        assert!(descendants_from_ps(ps, 40).is_empty());
        assert!(descendants_from_ps("", 10).is_empty());
    }

    #[tokio::test]
    async fn termination_is_forwarded_and_the_script_gets_its_grace_period() {
        // The script exits a moment after being asked to: its own result wins,
        // so the cleanup after the guard runs on the normal path.
        let forwarded = Cell::new(0);
        let out = guard_with_termination(
            async {
                tokio::time::sleep(Duration::from_millis(50)).await;
                11
            },
            no_interrupts,
            Some(terminations(1)),
            || {
                forwarded.set(forwarded.get() + 1);
                true
            },
            Duration::from_secs(30),
            || -1,
        )
        .await;
        assert_eq!(out, 11);
        assert_eq!(forwarded.get(), 1);
    }

    #[tokio::test]
    async fn a_script_that_ignores_termination_is_abandoned_after_the_grace_period() {
        let forwarded = Cell::new(0);
        let out = guard_with_termination(
            std::future::pending::<i32>(),
            no_interrupts,
            Some(terminations(1)),
            || {
                forwarded.set(forwarded.get() + 1);
                true
            },
            Duration::from_millis(50),
            || -1,
        )
        .await;
        assert_eq!(out, -1, "cleanup must still get its turn");
        assert_eq!(forwarded.get(), 1);
    }

    #[tokio::test]
    async fn termination_before_the_script_started_abandons_the_run_at_once() {
        // Still bringing up the isolated stack: no script to wait for, and
        // starting one after being told to stop would be wrong.
        let out = guard_with_termination(
            std::future::pending::<i32>(),
            no_interrupts,
            Some(terminations(1)),
            || false,
            Duration::from_secs(3600),
            || -1,
        )
        .await;
        assert_eq!(out, -1);
    }

    #[tokio::test]
    async fn a_second_termination_abandons_the_script_at_once() {
        let out = guard_with_termination(
            std::future::pending::<i32>(),
            no_interrupts,
            Some(terminations(2)),
            || true,
            Duration::from_secs(3600),
            || -1,
        )
        .await;
        assert_eq!(out, -1);
    }

    #[tokio::test]
    async fn a_closed_termination_listener_does_not_spin_or_abort() {
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        drop(tx);
        let out = guard_with_termination(
            async {
                tokio::task::yield_now().await;
                3
            },
            no_interrupts,
            Some(rx),
            || true,
            Duration::ZERO,
            || -1,
        )
        .await;
        assert_eq!(out, 3);
    }

    #[tokio::test]
    async fn cleanup_after_guard_runs_when_block_is_aborted() {
        // Models the isolated path: a resource lives in the frame, the guarded
        // block only *borrows* it and then hangs (a script that ignores the
        // first Ctrl+C). A second interrupt aborts and drops the block — but the
        // resource survives the drop, so the cleanup that runs after the guard
        // can still touch it. This is the property that keeps isolated teardown
        // from leaking on a force-quit.
        let mut resource = String::from("alive");
        {
            let run = async {
                resource.push_str("-borrowed");
                std::future::pending::<i32>().await
            };
            // Two interrupts → abort → `run` is dropped, releasing its borrow.
            let aborted = guard_against_interrupt(run, interrupts_then_idle(2), || -1).await;
            assert_eq!(aborted, -1, "second interrupt should abort the block");
        }
        // The borrow is gone; cleanup still has the frame-owned resource.
        resource.push_str("-cleaned");
        assert_eq!(
            resource, "alive-borrowed-cleaned",
            "resource must survive the aborted block so post-guard cleanup runs"
        );
    }

    // ========================================================================
    // script_uses_positional_params tests
    // ========================================================================

    #[test]
    fn positional_dollar_one() {
        assert!(script_uses_positional_params("echo $1"));
    }

    #[test]
    fn positional_dollar_two() {
        assert!(script_uses_positional_params("echo $2"));
    }

    #[test]
    fn positional_dollar_nine() {
        assert!(script_uses_positional_params("echo $9"));
    }

    #[test]
    fn positional_dollar_at() {
        assert!(script_uses_positional_params("echo $@"));
    }

    #[test]
    fn positional_dollar_star() {
        assert!(script_uses_positional_params("echo $*"));
    }

    #[test]
    fn positional_braced_digit() {
        assert!(script_uses_positional_params("echo ${2}"));
    }

    #[test]
    fn positional_braced_two_digit() {
        // ${10} should match because ${ followed by digit
        assert!(script_uses_positional_params("echo ${10}"));
    }

    #[test]
    fn positional_braced_at() {
        assert!(script_uses_positional_params("echo ${@}"));
    }

    #[test]
    fn positional_braced_star() {
        assert!(script_uses_positional_params("echo ${*}"));
    }

    #[test]
    fn positional_in_quoted_string() {
        // "$@" still contains $@ as a substring
        assert!(script_uses_positional_params(r#"echo "$@""#));
    }

    #[test]
    fn no_params_plain_command() {
        assert!(!script_uses_positional_params("echo hello"));
    }

    #[test]
    fn no_params_empty_string() {
        assert!(!script_uses_positional_params(""));
    }

    #[test]
    fn dollar_zero_is_not_positional() {
        // $0 is the script name, not a positional parameter
        assert!(!script_uses_positional_params("echo $0"));
    }

    #[test]
    fn named_variable_not_positional() {
        // $HOME is a named env var, not positional
        assert!(!script_uses_positional_params("echo $HOME"));
    }

    #[test]
    fn braced_named_variable_not_positional() {
        // ${HOME} starts with ${ followed by a letter, not a digit
        assert!(!script_uses_positional_params("echo ${HOME}"));
    }

    #[test]
    fn dollar_dollar_one_matches() {
        // $$1 contains $1 as a substring, so the function returns true.
        // This is technically $$ (current PID) followed by literal "1",
        // but our simple substring check matches it.
        assert!(script_uses_positional_params("echo $$1"));
    }

    #[test]
    fn positional_mid_script() {
        assert!(script_uses_positional_params("npm test -- $1 --verbose"));
    }

    #[test]
    fn multiple_positional_params() {
        assert!(script_uses_positional_params("cmd $1 $2 $3"));
    }

    #[test]
    fn dollar_hash_not_positional() {
        // $# is the argument count, not a positional param
        assert!(!script_uses_positional_params("echo $#"));
    }

    #[test]
    fn dollar_question_not_positional() {
        // $? is the exit status, not positional
        assert!(!script_uses_positional_params("echo $?"));
    }
}
