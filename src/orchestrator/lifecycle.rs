//! Service lifecycle commands for install and clean operations.
//!
//! This module contains the `ServiceLifecycleCommands` struct which encapsulates
//! all install and clean logic that was previously part of the main Orchestrator.
//! Extracting these operations improves separation of concerns and makes the
//! orchestrator core more focused on service coordination.

use crate::config::Config;
use crate::docker::DockerClient;
use crate::docker::client::BuildOptions;
use crate::error::{Error, Result};
use std::path::Path;
use std::process::Stdio;

/// Commands for managing service lifecycle operations (install/clean).
///
/// This struct provides high-level operations for installing service dependencies
/// and cleaning up service artifacts. It abstracts away the details of running
/// shell commands and managing Docker volumes.
///
/// # Example
///
/// ```ignore
/// use fed::{Config, orchestrator::ServiceLifecycleCommands};
/// use std::path::Path;
///
/// # async fn example() -> Result<(), fed::Error> {
/// let config = Config::default();
/// let work_dir = Path::new(".");
/// let lifecycle = ServiceLifecycleCommands::new(&config, work_dir, None);
///
/// // Run install for a service
/// lifecycle.run_install("my-service").await?;
///
/// // Clean up service artifacts
/// lifecycle.run_clean("my-service").await?;
/// # Ok(())
/// # }
/// ```
pub struct ServiceLifecycleCommands<'a> {
    config: &'a Config,
    work_dir: &'a Path,
    isolation_id: Option<String>,
}

/// The PID of a hook that has not exited. Dropping it kills the hook and what
/// it started, so that nothing keeps installing after fed has given up.
struct UnfinishedHook(Option<u32>);

impl Drop for UnfinishedHook {
    fn drop(&mut self) {
        #[cfg(unix)]
        if let Some(pid) = self.0 {
            super::scripts::kill_process_tree(pid);
        }
    }
}

impl<'a> ServiceLifecycleCommands<'a> {
    /// Create a new lifecycle commands handler.
    ///
    /// Install marker lookups are scoped by `(work_dir, isolation_id)` so
    /// isolated child orchestrators never read or mutate the parent's shared
    /// marker state. (migrate is not marker-gated in fed 6.0.)
    ///
    /// # Arguments
    ///
    /// * `config` - Reference to the service configuration
    /// * `work_dir` - Working directory for resolving relative paths
    /// * `isolation_id` - Isolation session id, or `None` for the shared scope
    pub fn new(config: &'a Config, work_dir: &'a Path, isolation_id: Option<String>) -> Self {
        Self {
            config,
            work_dir,
            isolation_id,
        }
    }

    fn markers(&self) -> crate::markers::LifecycleMarkers {
        crate::markers::LifecycleMarkers::new(
            self.work_dir.to_path_buf(),
            self.isolation_id.clone(),
        )
    }

    /// Run a hook shell command (`install:`/`migrate:`/`build:`/`clean:`),
    /// streaming its output through the progress coordinator: dimmed and
    /// prefixed with the service name, so pnpm/prisma noise reads as
    /// subordinate to fed's own startup lines instead of drowning them.
    ///
    /// Hooks are non-interactive by contract: stdout/stderr are pipes (not
    /// TTYs) and partial lines are only flushed on newline, so a program
    /// that prompts (`Continue? [y/n]`) will appear to hang. Tools that
    /// gate prompts on a TTY (pnpm, npm, prisma) degrade gracefully;
    /// anything genuinely interactive should run outside fed hooks.
    ///
    /// Returns the exit status plus the last lines of combined output so
    /// callers can attach real context to a failure (the live stream may be
    /// silenced, e.g. under the TUI).
    async fn run_streamed_hook(
        &self,
        service_name: &str,
        kind: &str,
        cmd: &str,
        cwd: std::path::PathBuf,
        env_vars: &std::collections::HashMap<String, String>,
    ) -> Result<(std::process::ExitStatus, Vec<String>)> {
        use tokio::io::{AsyncBufReadExt, BufReader};

        const TAIL_LINES: usize = 15;

        if let Some(problem) = crate::fsutil::missing_working_dir(&cwd) {
            return Err(Error::Filesystem(format!(
                "could not run the {kind} command for '{service_name}': {problem}"
            )));
        }

        let mut child = tokio::process::Command::new("sh")
            .kill_on_drop(true)
            .arg("-ec")
            .arg(cmd)
            .current_dir(cwd)
            .envs(env_vars)
            .stdin(Stdio::inherit())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .map_err(|e| {
                Error::Process(format!(
                    "Failed to execute {} command for '{}': {}",
                    kind, service_name, e
                ))
            })?;

        let tail = std::sync::Arc::new(std::sync::Mutex::new(
            std::collections::VecDeque::<String>::with_capacity(TAIL_LINES),
        ));
        let mut readers = Vec::new();

        if let Some(stdout) = child.stdout.take() {
            let service = service_name.to_string();
            let tail = tail.clone();
            readers.push(tokio::spawn(async move {
                let mut lines = BufReader::new(stdout).lines();
                while let Ok(Some(line)) = lines.next_line().await {
                    crate::progress::hook_output_line(&service, &line);
                    let mut t = tail.lock().unwrap();
                    if t.len() == TAIL_LINES {
                        t.pop_front();
                    }
                    t.push_back(line);
                }
            }));
        }
        if let Some(stderr) = child.stderr.take() {
            let service = service_name.to_string();
            let tail = tail.clone();
            readers.push(tokio::spawn(async move {
                let mut lines = BufReader::new(stderr).lines();
                while let Ok(Some(line)) = lines.next_line().await {
                    crate::progress::hook_output_line(&service, &line);
                    let mut t = tail.lock().unwrap();
                    if t.len() == TAIL_LINES {
                        t.pop_front();
                    }
                    t.push_back(line);
                }
            }));
        }

        // A startup timeout or a cancelled start drops this future.
        let mut unfinished = UnfinishedHook(child.id());
        let status = child.wait().await.map_err(|e| {
            Error::Process(format!(
                "Failed to wait for {} command for '{}': {}",
                kind, service_name, e
            ))
        })?;
        unfinished.0 = None;

        // Drain remaining output before reporting
        for reader in readers {
            let _ = reader.await;
        }

        let tail_lines: Vec<String> = tail.lock().unwrap().iter().cloned().collect();
        Ok((status, tail_lines))
    }

    /// Build a hook failure error that carries the tail of the command output.
    fn hook_failure(service_name: &str, kind: &str, tail: &[String]) -> Error {
        if tail.is_empty() {
            Error::Process(format!(
                "{} command failed for '{}'",
                capitalize(kind),
                service_name
            ))
        } else {
            Error::Process(format!(
                "{} command failed for '{}'. Last output:\n  {}",
                capitalize(kind),
                service_name,
                tail.join("\n  ")
            ))
        }
    }

    /// Force run install command for a service (clears install state first).
    ///
    /// This method will:
    /// 1. Clear any existing install state
    /// 2. Run the install command unconditionally
    ///
    /// # Arguments
    ///
    /// * `service_name` - Name of the service to install
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - Service not found in configuration
    /// - Install command fails
    /// - Marker directory is inaccessible
    pub async fn run_install(&self, service_name: &str) -> Result<()> {
        // Clear install state first
        let ctx = self.markers();
        ctx.clear_installed(service_name)?;

        // Run install
        self.run_install_if_needed(service_name).await
    }

    /// Run install command for a service if needed.
    ///
    /// This checks if the service has already been installed (via marker files).
    /// If already installed, it skips the install step.
    ///
    /// The install command runs in the service's configured working directory with
    /// its environment variables. Special handling is included for npm's ENOTEMPTY
    /// error which can occur when node_modules already exists.
    ///
    /// # Arguments
    ///
    /// * `service_name` - Name of the service to install
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - Service not found in configuration
    /// - Install command execution fails
    /// - Install command returns non-zero exit code
    pub async fn run_install_if_needed(&self, service_name: &str) -> Result<()> {
        // Get service config
        let service_config = self
            .config
            .services
            .get(service_name)
            .ok_or_else(|| Error::ServiceNotFound(service_name.to_string()))?;

        // Check if service has install command
        let install_cmd = match &service_config.install {
            Some(cmd) => cmd,
            None => return Ok(()), // No install command, skip
        };

        // Check if already installed
        let ctx = self.markers();
        let is_installed = ctx.is_installed(service_name)?;

        if is_installed {
            tracing::debug!(
                "Service '{}' already installed, skipping install step",
                service_name
            );
            return Ok(());
        }

        // Run install command
        tracing::info!(
            "Running install command for service '{}': {}",
            service_name,
            install_cmd
        );

        // Get working directory from service config, relative to orchestrator work_dir
        let cwd = if let Some(ref service_cwd) = service_config.cwd {
            let cwd_path = std::path::Path::new(service_cwd);
            if cwd_path.is_absolute() {
                cwd_path.to_path_buf()
            } else {
                self.work_dir.join(service_cwd)
            }
        } else {
            self.work_dir.to_path_buf()
        };

        // Get environment variables (need to resolve parameters first)
        let mut env_vars = std::collections::HashMap::new();
        for (key, value) in &service_config.environment {
            env_vars.insert(key.clone(), value.clone());
        }

        // Run the install command with streaming (prefixed, dimmed) output
        let (status, tail) = self
            .run_streamed_hook(service_name, "install", install_cmd, cwd, &env_vars)
            .await?;

        if !status.success() {
            return Err(Self::hook_failure(service_name, "install", &tail));
        }

        // Mark as installed
        let ctx = self.markers();
        ctx.mark_installed(service_name)?;

        tracing::info!(
            "Successfully completed install for service '{}'",
            service_name
        );
        Ok(())
    }

    /// Run migrate command for a service, on demand (`fed migrate`-style).
    ///
    /// In fed 6.0 migrate has no marker — it runs on every start — so a forced
    /// run and the startup run are identical. This is a thin alias kept for the
    /// public API surface.
    pub async fn run_migrate(&self, service_name: &str) -> Result<()> {
        self.run_migrate_if_needed(service_name).await
    }

    /// Run a service's migrate command, if it has one.
    ///
    /// fed 6.0 semantics: migrate runs on EVERY start of its service, after
    /// dependencies are healthy and before the service starts / counts as ready.
    /// There is no marker and no fingerprint — idempotency is the documented
    /// contract (migration tools are no-ops when the schema is already current).
    /// The "if needed" is purely "does this service declare a migrate command".
    pub async fn run_migrate_if_needed(&self, service_name: &str) -> Result<()> {
        let service_config = self
            .config
            .services
            .get(service_name)
            .ok_or_else(|| Error::ServiceNotFound(service_name.to_string()))?;

        let migrate_cmd = match &service_config.migrate {
            Some(cmd) => cmd,
            None => return Ok(()),
        };

        tracing::info!(
            "Running migrate command for service '{}': {}",
            service_name,
            migrate_cmd
        );

        let cwd = if let Some(ref service_cwd) = service_config.cwd {
            let cwd_path = std::path::Path::new(service_cwd);
            if cwd_path.is_absolute() {
                cwd_path.to_path_buf()
            } else {
                self.work_dir.join(service_cwd)
            }
        } else {
            self.work_dir.to_path_buf()
        };

        let mut env_vars = std::collections::HashMap::new();
        for (key, value) in &service_config.environment {
            env_vars.insert(key.clone(), value.clone());
        }

        let (status, tail) = self
            .run_streamed_hook(service_name, "migrate", migrate_cmd, cwd, &env_vars)
            .await?;

        if !status.success() {
            return Err(Self::hook_failure(service_name, "migrate", &tail));
        }

        tracing::info!(
            "Successfully completed migrate for service '{}'",
            service_name
        );
        Ok(())
    }

    /// Run build command for a service.
    ///
    /// Handles two build types:
    /// - `BuildConfig::Command` — runs a shell command (existing behavior)
    /// - `BuildConfig::DockerBuild` — builds a Docker image with `docker build`
    ///
    /// For Docker builds, images are tagged with the git short hash by default,
    /// or with an explicit `--tag` value. CLI build args are appended as `--build-arg`.
    ///
    /// # Arguments
    ///
    /// * `service_name` - Name of the service to build
    /// * `tag` - Optional Docker image tag (overrides git hash default)
    /// * `cli_build_args` - Additional `--build-arg` values from the CLI
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - Service not found in configuration
    /// - Service has no build config defined
    /// - Build command or docker build execution fails
    /// - Build returns non-zero exit code
    pub async fn run_build(
        &self,
        service_name: &str,
        tag: Option<&str>,
        cli_build_args: &[String],
    ) -> Result<Option<crate::config::DockerBuildResult>> {
        use crate::config::BuildConfig;

        let service_config = self
            .config
            .services
            .get(service_name)
            .ok_or_else(|| Error::ServiceNotFound(service_name.to_string()))?;

        let build_config = match &service_config.build {
            Some(config) => config,
            None => {
                return Err(Error::Config(format!(
                    "Service '{}' has no build command defined",
                    service_name
                )));
            }
        };

        // Get working directory
        let cwd = if let Some(ref service_cwd) = service_config.cwd {
            let cwd_path = std::path::Path::new(service_cwd);
            if cwd_path.is_absolute() {
                cwd_path.to_path_buf()
            } else {
                self.work_dir.join(service_cwd)
            }
        } else {
            self.work_dir.to_path_buf()
        };

        // Get environment variables
        let mut env_vars = std::collections::HashMap::new();
        for (key, value) in &service_config.environment {
            env_vars.insert(key.clone(), value.clone());
        }

        match build_config {
            BuildConfig::Command(cmd) => {
                tracing::info!(
                    "Running build command for service '{}': {}",
                    service_name,
                    cmd
                );

                let (status, tail) = self
                    .run_streamed_hook(service_name, "build", cmd, cwd.clone(), &env_vars)
                    .await?;

                if !status.success() {
                    return Err(Self::hook_failure(service_name, "build", &tail));
                }
            }
            BuildConfig::DockerBuild(docker_config) => {
                // Resolve tag: CLI flag > git short hash
                let resolved_tag = if let Some(t) = tag {
                    t.to_string()
                } else {
                    // Get git short hash
                    let output = tokio::process::Command::new("git")
                        .args(["rev-parse", "--short", "HEAD"])
                        .current_dir(&cwd)
                        .output()
                        .await
                        .map_err(|e| {
                            Error::Process(format!(
                                "Failed to get git hash for Docker tag: {}. Use --tag to specify a tag manually.",
                                e
                            ))
                        })?;

                    if !output.status.success() {
                        return Err(Error::Process(
                            "Failed to get git hash for Docker tag. Use --tag to specify a tag manually.".to_string()
                        ));
                    }

                    String::from_utf8_lossy(&output.stdout).trim().to_string()
                };

                let full_image = format!("{}:{}", docker_config.image, resolved_tag);

                tracing::info!(
                    "Building Docker image for service '{}': {}",
                    service_name,
                    full_image
                );

                let mut build_args: Vec<String> = vec![
                    "-t".to_string(),
                    full_image.clone(),
                    "-f".to_string(),
                    docker_config.dockerfile.clone(),
                ];

                // Add build args from config
                for (key, value) in &docker_config.args {
                    build_args.push("--build-arg".to_string());
                    build_args.push(format!("{}={}", key, value));
                }

                // Add build args from CLI
                for arg in cli_build_args {
                    build_args.push("--build-arg".to_string());
                    build_args.push(arg.clone());
                }

                // Context is the cwd
                build_args.push(".".to_string());

                let arg_refs: Vec<&str> = build_args.iter().map(String::as_str).collect();
                // The service name, not the argv, identifies the build in
                // errors — `fed build` runs one of these per service and the
                // full argv buries which one failed.
                let options = BuildOptions {
                    cwd: Some(cwd),
                    env: env_vars,
                    command_label: Some(format!(
                        "{} build ({})",
                        crate::docker::runtime::binary(),
                        service_name
                    )),
                    failure_message: Some(format!("Docker build failed for '{}'", service_name)),
                };

                DockerClient::new().build_with(&arg_refs, &options).await?;

                tracing::info!(
                    "Successfully completed build for service '{}'",
                    service_name
                );
                return Ok(Some(crate::config::DockerBuildResult {
                    service: service_name.to_string(),
                    image: docker_config.image.clone(),
                    tag: resolved_tag,
                }));
            }
        }

        tracing::info!(
            "Successfully completed build for service '{}'",
            service_name
        );
        Ok(None)
    }

    /// Run clean command for a service.
    ///
    /// This will:
    /// 1. Run the user-defined clean command (if present)
    /// 2. Remove any Docker volumes associated with the service
    /// 3. Clear the install state (migrate has no state in fed 6.0)
    ///
    /// Only Docker volumes with the `fed-` prefix are automatically removed for safety.
    ///
    /// # Arguments
    ///
    /// * `service_name` - Name of the service to clean
    ///
    /// Every step is attempted even if an earlier one fails: a `clean:` command
    /// that exits non-zero must not strand this service's Docker volumes or its
    /// install marker. The most common failure is a command like
    /// `rm -r node_modules` in a fresh worktree, where the path is simply
    /// already absent — the least useful moment to abandon the rest of the
    /// cleanup. The first error is still returned, so the caller reports a
    /// failure and exits non-zero.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - Service not found in configuration
    /// - Clean command execution fails
    /// - Clean command returns non-zero exit code
    /// - Volume removal or install-marker clearing fails
    pub async fn run_clean(&self, service_name: &str) -> Result<()> {
        // Get service config
        let service_config = self
            .config
            .services
            .get(service_name)
            .ok_or_else(|| Error::ServiceNotFound(service_name.to_string()))?;

        let has_clean_cmd = service_config.clean.is_some();
        // Outside isolation, an imported Compose service keeps the volume names
        // Compose gives them. They are Compose's to remove, and the names built
        // below would be those of fed's own services.
        let compose_owned = service_config.compose_imported && self.isolation_id.is_none();
        let has_volumes = !service_config.volumes.is_empty() && !compose_owned;

        // Nothing to run or remove, but `install:` must run again.
        if !has_clean_cmd && !has_volumes {
            return self.markers().clear_installed(service_name);
        }

        // Collected rather than returned early — see the doc comment.
        let mut failures: Vec<Error> = Vec::new();

        // Run user-defined clean command if present
        if let Some(ref clean_cmd) = service_config.clean {
            tracing::info!(
                "Running clean command for service '{}': {}",
                service_name,
                clean_cmd
            );

            // Get working directory from service config, relative to orchestrator work_dir
            let cwd = if let Some(ref service_cwd) = service_config.cwd {
                let cwd_path = std::path::Path::new(service_cwd);
                if cwd_path.is_absolute() {
                    cwd_path.to_path_buf()
                } else {
                    self.work_dir.join(service_cwd)
                }
            } else {
                self.work_dir.to_path_buf()
            };

            // Get environment variables
            let mut env_vars = std::collections::HashMap::new();
            for (key, value) in &service_config.environment {
                env_vars.insert(key.clone(), value.clone());
            }

            // Run the clean command with streaming (prefixed, dimmed) output
            match self
                .run_streamed_hook(service_name, "clean", clean_cmd, cwd, &env_vars)
                .await
            {
                Ok((status, tail)) if !status.success() => {
                    failures.push(Self::hook_failure(service_name, "clean", &tail));
                }
                Ok(_) => {}
                Err(e) => failures.push(e),
            }
        }

        // Clean up Docker volumes if present. Deliberately still attempted
        // after a failed clean command — the volumes are the part the user
        // cannot easily remove by hand.
        if has_volumes
            && let Err(e) = self
                .clean_docker_volumes(service_name, &service_config.volumes)
                .await
        {
            failures.push(e);
        }

        // Clear install state since we cleaned up. (migrate has no marker in
        // fed 6.0 — it re-runs on every start — so there is nothing to clear.)
        // Cleared even after a failure: forcing a re-install on the next start
        // is the safe direction when cleanup was only partial.
        let ctx = self.markers();
        if let Err(e) = ctx.clear_installed(service_name) {
            failures.push(e);
        }

        let mut failures = failures.into_iter();
        if let Some(first) = failures.next() {
            for extra in failures {
                tracing::warn!(
                    "Additional failure while cleaning '{}': {}",
                    service_name,
                    extra
                );
            }
            return Err(first);
        }

        tracing::info!(
            "Successfully completed clean for service '{}'",
            service_name
        );
        Ok(())
    }

    /// Clean up Docker volumes for a service.
    ///
    /// Only removes named volumes (not bind mounts) that follow the fed naming convention.
    /// Named volumes are identified by not starting with `.` or `/`.
    /// For safety, only volumes prefixed with `fed-` are removed to prevent accidental
    /// deletion of user-managed volumes.
    ///
    /// # Arguments
    ///
    /// * `service_name` - Name of the service
    /// * `volumes` - List of volume specifications from service config
    ///
    /// # Errors
    ///
    /// This method logs warnings for failed volume removals but does not return an error.
    /// It's designed to be resilient - if some volumes can't be removed, it continues
    /// attempting to remove the rest.
    async fn clean_docker_volumes(&self, service_name: &str, volumes: &[String]) -> Result<()> {
        // Extract all named volumes from config (unscoped names like "postgres_data")
        let all_named_volumes: Vec<String> = volumes
            .iter()
            .filter_map(|v| Self::extract_named_volume(v))
            .collect();

        if all_named_volumes.is_empty() {
            tracing::debug!(
                "No named volumes found for service '{}' to clean",
                service_name
            );
            return Ok(());
        }

        // Scope id MUST mirror the create path (service/docker.rs, `scope_volume_with_session`):
        // the isolation ID when isolated, else the work-dir hash. Hardcoding the work-dir hash
        // here made `fed clean` a silent no-op under isolation — it removed `fed-{hash}-{vol}`
        // while the container's real volume was `fed-{iso}-{vol}`, so the named volume leaked.
        let scope_id = match &self.isolation_id {
            Some(id) => id.clone(),
            None => crate::service::hash_work_dir(self.work_dir),
        };

        let fed_volumes: Vec<String> = all_named_volumes
            .iter()
            .map(|v| format!("fed-{}-{}", scope_id, v))
            .collect();

        if fed_volumes.is_empty() {
            tracing::debug!(
                "No fed-managed volumes found for service '{}' to clean",
                service_name
            );
            return Ok(());
        }

        // Ownership gate: only remove volumes fed actually created (carrying the ownership
        // label) — the same rule `fed prune` uses. A user volume that merely matches
        // fed-{scope}-{name} but lacks the label is left alone; volumes from a fed older than
        // labeling are unlabeled and skipped by design.
        let labeled: std::collections::HashSet<String> = DockerClient::new()
            .labeled_fed_volumes()
            .await
            .unwrap_or_default()
            .into_iter()
            .collect();
        let fed_volumes: Vec<String> = fed_volumes
            .into_iter()
            .filter(|v| labeled.contains(v))
            .collect();
        if fed_volumes.is_empty() {
            tracing::debug!(
                "No labeled fed volumes to clean for service '{}'",
                service_name
            );
            return Ok(());
        }

        tracing::info!(
            "Removing Docker volumes for service '{}': {:?}",
            service_name,
            fed_volumes
        );

        let mut removed: Vec<String> = Vec::new();
        let mut failed: Vec<(String, String)> = Vec::new();

        for volume in &fed_volumes {
            match DockerClient::new().volume_rm(volume).await {
                Ok(output) if output.status.success() => {
                    tracing::info!("Removed Docker volume: {}", volume);
                    removed.push(volume.clone());
                }
                Ok(output) => {
                    let stderr = String::from_utf8_lossy(&output.stderr);
                    // Volume might not exist, which is fine
                    if stderr.contains("No such volume") {
                        tracing::debug!("Volume '{}' does not exist, skipping", volume);
                    } else {
                        tracing::warn!(
                            "Failed to remove Docker volume '{}': {}",
                            volume,
                            stderr.trim()
                        );
                        failed.push((volume.clone(), stderr.trim().to_string()));
                    }
                }
                Err(e) => {
                    let err_msg = format!("Failed to run docker volume rm: {}", e);
                    tracing::warn!("Failed to remove volume '{}': {}", volume, err_msg);
                    failed.push((volume.clone(), err_msg));
                }
            }
        }

        // Report summary
        if !removed.is_empty() {
            tracing::info!(
                "Successfully removed {} volume(s) for service '{}'",
                removed.len(),
                service_name
            );
        }

        if !failed.is_empty() {
            tracing::warn!(
                "Failed to remove {} volume(s) for service '{}': {:?}",
                failed.len(),
                service_name,
                failed
                    .iter()
                    .map(|(name, _)| name.as_str())
                    .collect::<Vec<_>>()
            );
        }

        Ok(())
    }

    /// Extract named volume from a volume spec.
    ///
    /// Returns Some(volume_name) for named volumes, None for bind mounts.
    /// Named volumes don't start with `.`, `/`, or `~`, don't contain path separators,
    /// and don't look like Windows drive letters.
    ///
    /// # Examples
    ///
    /// ```
    /// use fed::orchestrator::ServiceLifecycleCommands;
    ///
    /// // Named volumes
    /// assert_eq!(
    ///     ServiceLifecycleCommands::extract_named_volume("myvolume:/data"),
    ///     Some("myvolume".to_string())
    /// );
    ///
    /// // Bind mounts
    /// assert_eq!(ServiceLifecycleCommands::extract_named_volume("./data:/data"), None);
    /// assert_eq!(ServiceLifecycleCommands::extract_named_volume("/host/path:/data"), None);
    ///
    /// // With options
    /// assert_eq!(
    ///     ServiceLifecycleCommands::extract_named_volume("myvolume:/data:ro"),
    ///     Some("myvolume".to_string())
    /// );
    ///
    /// // Windows paths
    /// assert_eq!(ServiceLifecycleCommands::extract_named_volume("C:/data:/app"), None);
    /// assert_eq!(ServiceLifecycleCommands::extract_named_volume("C:\\data:/app"), None);
    /// ```
    pub fn extract_named_volume(spec: &str) -> Option<String> {
        let parts: Vec<&str> = spec.split(':').collect();
        if parts.is_empty() {
            return None;
        }

        let source = parts[0];

        // Empty source is not a valid volume
        if source.is_empty() {
            return None;
        }

        // Windows drive letter detection: single letter that looks like a drive
        // This catches cases where the spec is "C:/path:/container" which splits to ["C", "/path", "/container"]
        // The source would be just "C" - a single ASCII letter
        if source.len() == 1 {
            let first_char = source.chars().next().unwrap();
            if first_char.is_ascii_alphabetic() {
                // Single letter source with more parts suggests Windows drive path
                // e.g., "C:/foo:/bar" splits to ["C", "/foo", "/bar"]
                if parts.len() >= 2 && (parts[1].starts_with('/') || parts[1].starts_with('\\')) {
                    return None;
                }
            }
        }

        // Bind mounts start with `.`, `/`, or `~`
        if source.starts_with('.')
            || source.starts_with('/')
            || source.starts_with('~')
            || source.contains('/')
            || source.contains('\\')
        {
            return None;
        }

        // It's a named volume
        Some(source.to_string())
    }
}

/// Uppercase the first ASCII character ("install" → "Install").
fn capitalize(s: &str) -> String {
    let mut chars = s.chars();
    match chars.next() {
        Some(first) => first.to_ascii_uppercase().to_string() + chars.as_str(),
        None => String::new(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_extract_named_volume_basic() {
        assert_eq!(
            ServiceLifecycleCommands::extract_named_volume("myvolume:/data"),
            Some("myvolume".to_string())
        );
    }

    #[test]
    fn test_extract_named_volume_with_options() {
        assert_eq!(
            ServiceLifecycleCommands::extract_named_volume("myvolume:/data:ro"),
            Some("myvolume".to_string())
        );
        assert_eq!(
            ServiceLifecycleCommands::extract_named_volume("myvolume:/data:ro,cached"),
            Some("myvolume".to_string())
        );
    }

    #[test]
    fn test_extract_named_volume_bind_mount_relative() {
        assert_eq!(
            ServiceLifecycleCommands::extract_named_volume("./data:/data"),
            None
        );
        assert_eq!(
            ServiceLifecycleCommands::extract_named_volume("../data:/data"),
            None
        );
    }

    #[test]
    fn test_extract_named_volume_bind_mount_absolute() {
        assert_eq!(
            ServiceLifecycleCommands::extract_named_volume("/host/path:/data"),
            None
        );
        assert_eq!(
            ServiceLifecycleCommands::extract_named_volume("/var/lib/data:/data"),
            None
        );
    }

    #[test]
    fn test_extract_named_volume_tilde_path() {
        assert_eq!(
            ServiceLifecycleCommands::extract_named_volume("~/data:/data"),
            None
        );
    }

    #[test]
    fn test_extract_named_volume_empty() {
        assert_eq!(ServiceLifecycleCommands::extract_named_volume(""), None);
    }

    #[test]
    fn test_extract_named_volume_container_only() {
        // Container-only paths (no source) should return None
        assert_eq!(
            ServiceLifecycleCommands::extract_named_volume("/data"),
            None
        );
    }

    #[test]
    fn test_extract_named_volume_with_slashes_in_name() {
        // Volume names with slashes are bind mounts
        assert_eq!(
            ServiceLifecycleCommands::extract_named_volume("path/to/data:/data"),
            None
        );
    }

    #[test]
    fn test_extract_named_volume_windows_drive_forward_slash() {
        // Windows paths with forward slashes: "C:/data:/container" splits to ["C", "/data", "/container"]
        assert_eq!(
            ServiceLifecycleCommands::extract_named_volume("C:/data:/data"),
            None
        );
        assert_eq!(
            ServiceLifecycleCommands::extract_named_volume("D:/Users/me:/home"),
            None
        );
        assert_eq!(
            ServiceLifecycleCommands::extract_named_volume("E:/Projects:/work"),
            None
        );
    }

    #[test]
    fn test_extract_named_volume_windows_drive_backslash() {
        // Windows paths with backslashes contain \ so are already filtered
        assert_eq!(
            ServiceLifecycleCommands::extract_named_volume("C:\\data:/data"),
            None
        );
        assert_eq!(
            ServiceLifecycleCommands::extract_named_volume("D:\\Users\\me:/home"),
            None
        );
    }

    #[test]
    fn test_extract_named_volume_single_letter_not_windows() {
        // Single letter volume names without Windows-style paths should work
        // "v:/data" where the second part doesn't start with / or \ is a valid named volume
        assert_eq!(
            ServiceLifecycleCommands::extract_named_volume("v:data"),
            Some("v".to_string())
        );
    }

    #[test]
    fn test_extract_named_volume_fed_prefix() {
        // Fed-prefixed volumes should be extracted normally
        assert_eq!(
            ServiceLifecycleCommands::extract_named_volume("fed-myapp-data:/data"),
            Some("fed-myapp-data".to_string())
        );
        assert_eq!(
            ServiceLifecycleCommands::extract_named_volume("fed-cache:/cache"),
            Some("fed-cache".to_string())
        );
        assert_eq!(
            ServiceLifecycleCommands::extract_named_volume(
                "fed-session-abc123-postgres:/var/lib/postgresql"
            ),
            Some("fed-session-abc123-postgres".to_string())
        );
    }

    #[test]
    fn test_extract_named_volume_not_fed_prefix() {
        // Non-fed volumes are still extracted (filtering happens in clean_docker_volumes)
        assert_eq!(
            ServiceLifecycleCommands::extract_named_volume("postgres-data:/data"),
            Some("postgres-data".to_string())
        );
        assert_eq!(
            ServiceLifecycleCommands::extract_named_volume("myapp-cache:/cache"),
            Some("myapp-cache".to_string())
        );
    }
}
