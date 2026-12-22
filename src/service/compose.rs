use super::{BaseService, ServiceManager, Status};
use crate::compose_import::{ComposePlan, ComposeScope};
use crate::config::Service as ServiceConfig;
use crate::docker::runtime;
use crate::error::{Error, Result};
use async_trait::async_trait;
use parking_lot::{Mutex, RwLock};
use std::collections::{BTreeSet, HashMap};
use std::path::{Path, PathBuf};
use std::process::{Output, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::io::AsyncWriteExt;
use tokio::sync::OnceCell;

const LOG_CACHE_TTL: Duration = Duration::from_secs(1);
const HEALTH_CACHE_TTL: Duration = Duration::from_millis(500); // Cache health results (compose ps is expensive)
/// How long to go on after Compose calls a container unhealthy. A database that
/// creates its files on the first start often recovers within seconds.
const UNHEALTHY_GRACE: Duration = Duration::from_secs(10);
/// Kept free of the startup timeout, so that a slow healthcheck ends in a
/// warning and not in a failed start.
const STARTUP_MARGIN: Duration = Duration::from_secs(20);
const HEALTH_CHECK_TIMEOUT: Duration = Duration::from_secs(30); // Bound `compose ps` subprocess

/// Docker Compose command type (v1 or v2)
#[derive(Debug, Clone, Copy)]
enum ComposeCommand {
    V2, // docker compose
    V1, // docker-compose
}

/// Global cache for compose command detection
static COMPOSE_COMMAND: OnceCell<ComposeCommand> = OnceCell::const_new();

impl ComposeCommand {
    /// Detect which docker compose command is available
    async fn detect() -> Result<ComposeCommand> {
        // Try docker compose (v2) first. v2 is a plugin of the container
        // runtime, so its program name is whatever the runtime resolved to.
        let v2_check = tokio::process::Command::new(runtime::binary())
            .args(["compose", "version"])
            .output()
            .await;

        if let Ok(output) = v2_check
            && output.status.success()
        {
            return Ok(ComposeCommand::V2);
        }

        // Try docker-compose (v1) as fallback — a standalone binary with a
        // fixed name, unrelated to the resolved runtime.
        let v1_check = tokio::process::Command::new(runtime::COMPOSE_V1_BINARY)
            .args(["--version"])
            .output()
            .await;

        if let Ok(output) = v1_check
            && output.status.success()
        {
            return Ok(ComposeCommand::V1);
        }

        // Renders the binaries actually probed above, so the message stays
        // truthful when the runtime is overridden.
        Err(Error::Config(format!(
            "Neither '{} compose' (v2) nor '{}' (v1) found. Please install Docker Compose.",
            runtime::binary(),
            runtime::COMPOSE_V1_BINARY,
        )))
    }

    /// Get the compose command (cached)
    async fn get() -> Result<ComposeCommand> {
        COMPOSE_COMMAND
            .get_or_try_init(|| async { Self::detect().await })
            .await
            .copied()
    }

    /// Get command and args for running compose
    fn command_and_args(&self) -> (&'static str, Vec<&'static str>) {
        match self {
            ComposeCommand::V2 => (runtime::binary(), vec!["compose"]),
            ComposeCommand::V1 => (runtime::COMPOSE_V1_BINARY, vec![]),
        }
    }
}

/// Docker Compose service manager
pub struct DockerComposeService {
    name: String,
    base: Arc<RwLock<BaseService>>,
    compose_file: PathBuf,
    compose_service: String,
    compose_profiles: Vec<String>,
    compose_imported: bool,
    compose_plan: Arc<ComposePlan>,
    ports: Vec<String>,
    /// The service's named volumes, as `name:target`.
    volumes: Vec<String>,
    /// How long `start` waits for the healthcheck in the Compose file.
    health_timeout: Duration,
    /// The last start gave up on that healthcheck after this long.
    unverified_after: Option<Duration>,
    scope: ComposeScope,
    /// Volumes this isolated checkout used with an older fed. They hold its data,
    /// so they stay in use. Known once the service starts.
    kept_volumes: Vec<String>,
    project_name: String,
    /// Container id captured after `compose up`, so the state tracker can do
    /// real container-liveness checks across processes. Without it a compose
    /// row has neither pid nor container id and `mark_dead_services` assumes
    /// the service is dead the moment a new fed process looks at it.
    container_id: Option<String>,
    /// Cached logs to avoid spawning compose subprocess on every call
    log_cache: Arc<tokio::sync::RwLock<(Vec<String>, Instant)>>,
    /// Cached health result to avoid spawning `compose ps` on every call.
    /// Locked for the whole check so concurrent callers don't duplicate work.
    health_cache: Arc<tokio::sync::Mutex<(Option<bool>, Instant)>>,
}

impl DockerComposeService {
    pub fn new(
        name: String,
        config: ServiceConfig,
        environment: HashMap<String, String>,
        work_dir: String,
        scope: ComposeScope,
    ) -> Result<Self> {
        let compose_file = config
            .compose_file
            .as_ref()
            .ok_or_else(|| Error::DockerCompose("No compose_file specified".to_string()))?;

        let compose_service = config
            .compose_service
            .as_ref()
            .ok_or_else(|| Error::DockerCompose("No compose_service specified".to_string()))?
            .clone();

        // Resolve compose file path relative to work_dir
        let compose_file_path = if PathBuf::from(compose_file).is_absolute() {
            PathBuf::from(compose_file)
        } else {
            PathBuf::from(&work_dir).join(compose_file)
        };

        // Validate compose file exists and is readable
        if !compose_file_path.exists() {
            return Err(Error::Filesystem(format!(
                "Compose file does not exist: {}",
                compose_file_path.display()
            )));
        }

        if !compose_file_path.is_file() {
            return Err(Error::Filesystem(format!(
                "Compose file path is not a file: {}",
                compose_file_path.display()
            )));
        }

        // Validate we can read the file
        if let Err(e) = std::fs::metadata(&compose_file_path) {
            return Err(Error::Filesystem(format!(
                "Cannot access compose file {}: {}",
                compose_file_path.display(),
                e
            )));
        }

        // The older per-service form (`compose_file` + `compose_service`) always
        // runs in the checkout's own project.
        let scope = match config.compose_imported {
            true => scope,
            false => ComposeScope::Checkout,
        };

        let startup_timeout = config
            .get_startup_timeout()
            .unwrap_or(crate::orchestrator::DEFAULT_STARTUP_TIMEOUT);

        // Generate project name based on compose file path
        // This ensures services from the same compose file share a project
        let project_name = Self::get_project_name(&compose_file_path, &scope);

        Ok(Self {
            name: name.clone(),
            base: Arc::new(RwLock::new(BaseService::new(name, environment, work_dir))),
            compose_file: compose_file_path,
            compose_service,
            compose_profiles: config.compose_profiles,
            compose_imported: config.compose_imported,
            compose_plan: config.compose_plan.unwrap_or_default(),
            ports: config.ports,
            volumes: config.volumes,
            health_timeout: startup_timeout
                .saturating_sub(STARTUP_MARGIN)
                .max(Duration::from_secs(1)),
            unverified_after: None,
            scope,
            kept_volumes: Vec::new(),
            project_name,
            container_id: None,
            // Initialize with empty cache that's already expired
            log_cache: Arc::new(tokio::sync::RwLock::new((
                Vec::new(),
                Instant::now() - LOG_CACHE_TTL - Duration::from_secs(1),
            ))),
            health_cache: Arc::new(tokio::sync::Mutex::new((None, Instant::now()))),
        })
    }

    /// Invalidate the cached health result (e.g. after start/stop transitions).
    async fn clear_health_cache(&self) {
        *self.health_cache.lock().await = (None, Instant::now());
    }

    /// Generate a short hash of the compose file path for project naming.
    ///
    /// Uses FNV-1a (32-bit) for deterministic, stable hashing across Rust versions.
    /// The path is canonicalized first so that relative and absolute paths to the
    /// same file produce the same project name.
    fn hash_path(path: &Path) -> String {
        let canonical = std::fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf());
        let bytes = canonical.as_os_str().as_encoded_bytes();
        let hash = super::fnv1a_32(bytes);
        format!("{hash:08x}")
    }

    /// Get project name from hash of compose file path.
    ///
    /// Format: `fed-{hash}`, or `fed-{scope}-{hash}` for a throwaway stack. The
    /// scope comes first because fed finds what a stack left behind by its
    /// `fed-{scope}-` prefix.
    fn get_project_name(compose_file_path: &Path, scope: &ComposeScope) -> String {
        let hash = Self::hash_path(compose_file_path);
        match scope {
            ComposeScope::Throwaway(id) => format!("fed-{id}-{hash}"),
            _ => format!("fed-{hash}"),
        }
    }

    /// The override for this service, or `None` when the Compose file can run
    /// as written.
    fn override_yaml(&self) -> Option<String> {
        self.compose_plan.override_yaml(
            &self.compose_service,
            &self.ports,
            &self.base.read().environment,
            &self.project_name,
            &self.scope,
            &self.kept_volumes,
        )
    }

    /// fed runs Compose under a project name of its own. Someone who ran plain
    /// `docker compose` before has their data in another volume than the one
    /// fed is about to create, and an empty database looks like lost data.
    async fn warn_about_compose_volumes(&self) {
        // Several services may mount one volume.
        static SAID: Mutex<BTreeSet<String>> = Mutex::new(BTreeSet::new());

        let volumes = self.compose_plan.volumes_named_after_project(&self.volumes);
        if volumes.is_empty() {
            return;
        }
        let docker = crate::docker::DockerClient::new();
        let Ok(existing) = docker.list_volumes(&[]).await else {
            return;
        };
        let file = self.compose_file.file_name().unwrap_or_default();
        for (key, old) in volumes {
            let new = format!("{}_{key}", self.project_name);
            if existing.contains(&old)
                && !existing.contains(&new)
                && SAID.lock().insert(new.clone())
            {
                tracing::warn!(
                    "Plain `docker compose` keeps the data of volume '{key}' in '{old}'. fed \
                     starts with an empty volume, '{new}', and leaves the old one as it is. To use \
                     the old data, add `name: {old}` to '{key}' under `volumes:` in {} and run \
                     `fed restart`.",
                    file.to_string_lossy()
                );
            }
        }
    }

    /// Run a command from [`Self::build_base_command`], with the override on
    /// its stdin. A file would have to be cleaned up after every throwaway
    /// stack, and two fed processes could write it at once.
    async fn output(&self, command: tokio::process::Command) -> std::io::Result<Output> {
        Self::output_with(command, self.override_yaml()).await
    }

    async fn output_with(
        mut command: tokio::process::Command,
        stdin: Option<String>,
    ) -> std::io::Result<Output> {
        let Some(yaml) = stdin else {
            return command.output().await;
        };
        let mut child = command
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()?;
        if let Some(mut stdin) = child.stdin.take() {
            // A command that fails early closes its stdin. Its own error
            // message says more than the broken pipe does.
            let _ = stdin.write_all(yaml.as_bytes()).await;
        }
        child.wait_with_output().await
    }

    /// Run a command that only looks at the service's containers.
    ///
    /// `fed status` and `fed logs` do not resolve parameters, so the file could
    /// get `{{PORT}}` for a variable and be invalid. Compose finds a project's
    /// containers by their labels, and for that a stub with the service's name
    /// does as well as the file.
    async fn look(&self, args: &[&str]) -> Result<Output> {
        let resolved = !self
            .get_environment_vars()
            .values()
            .any(|value| value.contains("{{"));
        let (mut command, stdin) = match resolved {
            true => (self.build_base_command().await?, self.override_yaml()),
            false => {
                let (program, base_args) = ComposeCommand::get().await?.command_and_args();
                let mut command = tokio::process::Command::new(program);
                command
                    .args(base_args)
                    .args(["-p", &self.project_name, "-f", "-"]);
                let service = serde_json::json!({ &self.compose_service: { "image": "unused" } });
                (command, Some(format!("services: {service}\n")))
            }
        };
        command.args(args).arg(&self.compose_service);
        // A caller may give up on a Docker daemon that hangs.
        command.kill_on_drop(true);
        Ok(Self::output_with(command, stdin).await?)
    }

    /// Restore status from persisted state. Compose services have no PID; a
    /// fresh process would otherwise report a running Compose child as
    /// Stopped. Callers should verify against `health()` (a real `compose ps`)
    /// before restoring a live status.
    pub fn restore_status(&mut self, status: Status) {
        self.base.write().set_status(status);
    }

    /// Build base compose command with file and project
    async fn build_base_command(&self) -> Result<tokio::process::Command> {
        let compose_cmd = ComposeCommand::get().await?;
        let (cmd, base_args) = compose_cmd.command_and_args();

        let mut command = tokio::process::Command::new(cmd);
        command.args(base_args);

        // Add compose file and project name
        command.args([
            "-f",
            self.compose_file
                .to_str()
                .ok_or_else(|| Error::DockerCompose("Invalid compose file path".to_string()))?,
            "-p",
            &self.project_name,
        ]);
        if let Some(user_override) = &self.compose_plan.user_override {
            command.arg("-f").arg(user_override);
        }
        if self.override_yaml().is_some() {
            command.args(["-f", "-"]);
        }

        for profile in &self.compose_profiles {
            command.args(["--profile", profile]);
        }

        // Compose parses and interpolates its model for every subcommand, not
        // only `up`; every lifecycle command must see the same environment.
        command.envs(self.get_environment_vars());

        Ok(command)
    }

    /// Get environment variables to pass to compose command
    /// Docker compose doesn't support -e flag for `up`, so we pass via command environment
    fn get_environment_vars(&self) -> HashMap<String, String> {
        let base = self.base.read();
        base.environment.clone()
    }

    /// Whether the healthcheck in the Compose file passes at the moment.
    async fn passes_own_healthcheck(&self) -> Result<bool> {
        let containers = self.containers(&[]).await?;
        Ok(containers.iter().any(|c| c["Health"] == "healthy"))
    }

    /// The service's containers as `compose ps` describes them.
    async fn containers(&self, options: &[&str]) -> Result<Vec<serde_json::Value>> {
        let args = [&["ps"], options, &["--format", "json"]].concat();
        let output = self.look(&args).await?;
        if !output.status.success() {
            return Err(Error::DockerCompose(format!(
                "compose ps for '{}' failed: {}",
                self.name,
                String::from_utf8_lossy(&output.stderr).trim()
            )));
        }
        // One object per line, or one array, depending on the Compose version.
        let stdout = String::from_utf8_lossy(&output.stdout);
        Ok(serde_json::Deserializer::from_str(&stdout)
            .into_iter::<serde_json::Value>()
            .filter_map(|value| value.ok())
            .flat_map(|value| match value {
                serde_json::Value::Array(containers) => containers,
                container => vec![container],
            })
            .collect())
    }

    /// The actual health check: `compose ps` and parse container state.
    async fn check_health_uncached(&self) -> Result<bool> {
        if self.compose_plan.one_shot {
            return Ok(self.exit_code().await? == Some(0));
        }
        // Bound the subprocess: a hung docker daemon must not wedge callers
        // (the TUI refresh loop polls this) indefinitely.
        let look = self.look(&["ps", "--format", "json"]);
        let output = match tokio::time::timeout(HEALTH_CHECK_TIMEOUT, look).await {
            Ok(result) => result?,
            Err(_) => {
                return Err(Error::DockerCompose(format!(
                    "compose ps for '{}' timed out after {:?}",
                    self.name, HEALTH_CHECK_TIMEOUT
                )));
            }
        };

        if !output.status.success() {
            return Err(Error::DockerCompose(format!(
                "compose ps for '{}' failed: {}",
                self.name,
                String::from_utf8_lossy(&output.stderr).trim()
            )));
        }

        // Parse JSON output to check if service is running
        let stdout = String::from_utf8_lossy(&output.stdout);

        // Docker compose v2 returns JSON array, v1 may return newline-delimited JSON
        // Try parsing as JSON array first
        if let Ok(containers) = serde_json::from_str::<Vec<serde_json::Value>>(&stdout) {
            for container in containers {
                if let Some(state) = container.get("State").and_then(|s| s.as_str()) {
                    // Check if state is "running" or starts with "Up" (case-insensitive)
                    let state_lower = state.to_lowercase();
                    if state_lower == "running" || state_lower.starts_with("up") {
                        return Ok(true);
                    }
                }
            }
            return Ok(false);
        }

        // Fallback: try parsing each line as separate JSON object (newline-delimited JSON)
        for line in stdout.lines() {
            if line.trim().is_empty() {
                continue;
            }
            if let Ok(container) = serde_json::from_str::<serde_json::Value>(line)
                && let Some(state) = container.get("State").and_then(|s| s.as_str())
            {
                let state_lower = state.to_lowercase();
                if state_lower == "running" || state_lower.starts_with("up") {
                    return Ok(true);
                }
            }
        }

        // Last fallback: if JSON parsing completely failed, use string matching
        // This handles edge cases where compose output format is unexpected
        Ok(stdout.contains("running") || stdout.contains("Up"))
    }

    /// An older Compose ignores or rejects the tags in fed's override, and its
    /// message does not say what to do about it.
    async fn mention_old_compose(&self, error: String) -> String {
        if !self.compose_imported {
            return error;
        }
        let Ok(output) = crate::docker::DockerClient::new().compose_version().await else {
            return error;
        };
        let version = String::from_utf8_lossy(&output.stdout);
        if !crate::docker::compose_is_too_old(&version) {
            return error;
        }
        format!(
            "fed needs Docker Compose {} or newer to import a Compose file, and this is '{}'. {error}",
            crate::docker::MIN_COMPOSE_VERSION,
            version.trim()
        )
    }

    /// Exit code of the service's container, or `None` when it has not run or has
    /// not finished.
    async fn exit_code(&self) -> Result<Option<i64>> {
        let containers = self.containers(&["-a"]).await?;
        Ok(containers
            .iter()
            .filter(|c| c["State"] == "exited")
            .find_map(|c| c["ExitCode"].as_i64()))
    }

    /// Wait until a one-shot service's container exits, and fail with the end
    /// of its output when the exit code is not zero.
    async fn wait_until_finished(&self) -> Result<()> {
        let code = loop {
            if let Some(code) = self.exit_code().await? {
                break code;
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        };
        if code == 0 {
            return Ok(());
        }
        let mut command = self.build_base_command().await?;
        command.args([
            "logs",
            "--no-log-prefix",
            "--tail",
            "20",
            &self.compose_service,
        ]);
        let output = self.output(command).await?;
        Err(Error::ServiceStartFailed(
            self.name.clone(),
            format!(
                "exited with code {code}\n{}{}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            ),
        ))
    }

    /// Remove project-level resources only after every Compose container in
    /// the project is gone. This keeps sibling services intact while still
    /// cleaning the network after the last managed service stops.
    async fn cleanup_project_if_empty(&self) -> Result<()> {
        let mut ps = self.build_base_command().await?;
        ps.args(["ps", "-q"]);
        let output = self.output(ps).await?;
        if !output.status.success() {
            return Err(Error::DockerCompose(format!(
                "could not verify whether Compose project '{}' is empty: {}",
                self.project_name,
                String::from_utf8_lossy(&output.stderr).trim()
            )));
        }
        if !String::from_utf8_lossy(&output.stdout).trim().is_empty() {
            return Ok(());
        }

        let mut down = self.build_base_command().await?;
        down.args(["down", "--remove-orphans"]);
        let output = self.output(down).await?;
        if !output.status.success() {
            return Err(Error::DockerCompose(format!(
                "could not clean empty Compose project '{}': {}",
                self.project_name,
                String::from_utf8_lossy(&output.stderr).trim()
            )));
        }
        Ok(())
    }
}

#[async_trait]
impl ServiceManager for DockerComposeService {
    async fn start(&mut self) -> Result<()> {
        {
            let mut base = self.base.write();
            if base.status == Status::Running || base.status == Status::Healthy {
                return Ok(());
            }
            base.set_status(Status::Starting);
        }
        self.clear_health_cache().await;

        let work_dir = PathBuf::from(&self.base.read().work_dir);
        if let ComposeScope::Isolated(id) = &self.scope
            && crate::state::StateTracker::isolated_by_older_fed(&work_dir, id)?
        {
            let docker = crate::docker::DockerClient::new();
            let existing = docker.list_volumes(&[]).await?;
            let mut kept = self
                .compose_plan
                .compose_volumes(&self.project_name, &self.volumes);
            kept.retain(|volume| existing.contains(&volume.name));
            for volume in kept.iter().filter(|volume| volume.shared) {
                tracing::warn!(
                    "'{}' still uses the volume '{}', which other checkouts may use too, because an \
                     older fed isolated this checkout. `fed isolate rotate` gives it an empty volume \
                     of its own.",
                    self.name,
                    volume.name
                );
            }
            self.kept_volumes = kept.into_iter().map(|volume| volume.key).collect();
        }

        if self.scope == ComposeScope::Checkout {
            self.warn_about_compose_volumes().await;
        }

        let mut command = self.build_base_command().await?;

        // Add up command with detached mode
        command.arg("up").arg("-d");
        if self.compose_imported {
            command.arg("--no-deps");
        }
        let waits = self.compose_plan.has_healthcheck && !self.compose_plan.one_shot;
        if waits {
            // Dependents may connect at once, so running is not enough.
            command.arg("--wait");
            command.kill_on_drop(true);
        }

        // Add environment variables via command environment (not -e flag)
        let env_vars = self.get_environment_vars();
        let workspace = self.base.read().work_dir.clone();
        command
            .envs(&env_vars)
            // Markers for the recursion check in main.rs.
            .env("FED_SPAWNED_BY_SERVICE", &self.name)
            .env("FED_SPAWNED_FROM_WORKSPACE", &workspace);

        // Add service name
        command.arg(&self.compose_service);

        // Execute command
        let service_name = self.name.clone();
        let compose_service = self.compose_service.clone();
        let started = Instant::now();
        self.unverified_after = None;
        let limit = match waits {
            true => self.health_timeout,
            false => Duration::MAX,
        };
        let output = match tokio::time::timeout(limit, self.output(command)).await {
            Ok(output) => Some(output.map_err(|e| {
                self.base.write().set_status(Status::Failing);
                Error::ServiceStartFailed(service_name.clone(), e.to_string())
            })?),
            Err(_) => None,
        };
        let failed = output.as_ref().is_none_or(|o| !o.status.success());
        // A container that runs without passing its healthcheck gets a warning,
        // like every other fed service.
        let runs_anyway = waits && failed && self.check_health_uncached().await?;
        if runs_anyway {
            let deadline = Instant::now() + UNHEALTHY_GRACE;
            while !self.passes_own_healthcheck().await? {
                if Instant::now() >= deadline {
                    self.unverified_after = Some(started.elapsed());
                    break;
                }
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
        }

        if failed && !runs_anyway {
            let error_msg = {
                let mut base = self.base.write();
                base.set_status(Status::Failing);
                let error = match &output {
                    Some(output) => String::from_utf8_lossy(&output.stderr),
                    None => format!("did not start within {:?}", self.health_timeout).into(),
                };

                // Provide more context for common errors
                if error.contains("no such service")
                    || error.contains("service") && error.contains("not found")
                {
                    format!(
                        "Service '{}' not found in compose file. Error: {}",
                        compose_service, error
                    )
                } else if error.contains("Cannot connect to the Docker daemon") {
                    format!("Docker daemon not running. Error: {}", error)
                } else if error.contains("port") && error.contains("already allocated") {
                    format!("Port conflict - port already in use. Error: {}", error)
                } else if error.contains("network") {
                    format!("Network error starting service. Error: {}", error)
                } else {
                    error.to_string()
                }
                // Lock is dropped here before await
            };

            let error_msg = self.mention_old_compose(error_msg).await;

            // Clean up only this service. Project-wide `down` would destroy
            // healthy sibling services backed by the same Compose file.
            let mut cleanup_cmd = self.build_base_command().await?;
            cleanup_cmd.args(["rm", "-f", "-s", &self.compose_service]);
            let _ = self.output(cleanup_cmd).await; // Best effort cleanup

            return Err(Error::ServiceStartFailed(service_name, error_msg));
        }

        if self.compose_plan.one_shot {
            let finished = self.wait_until_finished().await;
            self.base.write().set_status(match finished {
                Ok(()) => Status::Completed,
                Err(_) => Status::Failing,
            });
            return finished;
        }

        // Capture the container id for cross-process liveness checks (see the
        // field doc). Best effort: a miss leaves the pre-fix behavior.
        let mut ps_cmd = self.build_base_command().await?;
        ps_cmd.args(["ps", "-q", &self.compose_service]);
        if let Ok(out) = self.output(ps_cmd).await
            && out.status.success()
        {
            let stdout = String::from_utf8_lossy(&out.stdout);
            let id = stdout.lines().next().unwrap_or("").trim().to_string();
            if !id.is_empty() {
                self.container_id = Some(id);
            }
        }

        {
            let mut base = self.base.write();
            let verified = waits && self.unverified_after.is_none();
            base.set_status(match verified {
                true => Status::Healthy,
                false => Status::Running,
            });
        }

        Ok(())
    }

    async fn stop(&mut self) -> Result<()> {
        let thinks_stopped = { self.base.read().status == Status::Stopped };
        if thinks_stopped {
            // In-memory status is per-process: a fresh `fed stop` starts at
            // Stopped even when the compose project is up. Trust it only when
            // `compose ps` agrees, otherwise fall through to service-scoped
            // removal.
            match self.health().await {
                Ok(true) => {}
                Ok(false) => {
                    if let Err(error) = self.cleanup_project_if_empty().await {
                        self.base.write().set_status(Status::Failing);
                        return Err(error);
                    }
                    return Ok(());
                }
                Err(error) => {
                    self.base.write().set_status(Status::Failing);
                    return Err(error);
                }
            }
        }
        {
            let mut base = self.base.write();
            base.set_status(Status::Stopping);
        }

        // Stop and remove only the selected service. Multiple fed services may
        // intentionally share one Compose project, so project-wide `down`
        // would destroy their healthy siblings.
        let mut command = self.build_base_command().await?;
        command.args(["rm", "-f", "-s"]);
        if matches!(self.scope, ComposeScope::Throwaway(_)) {
            // Nothing in a throwaway stack is kept, anonymous volumes included.
            command.arg("-v");
        }
        command.arg(&self.compose_service);

        let output = self.output(command).await?;
        if !output.status.success() {
            self.base.write().set_status(Status::Failing);
            return Err(Error::DockerCompose(format!(
                "could not stop Compose service '{}' in project '{}': {}",
                self.compose_service,
                self.project_name,
                String::from_utf8_lossy(&output.stderr).trim()
            )));
        }

        self.clear_health_cache().await;
        match self.check_health_uncached().await {
            Ok(false) => {}
            Ok(true) => {
                self.base.write().set_status(Status::Failing);
                return Err(Error::DockerCompose(format!(
                    "Compose reported that '{}' stopped, but its container is still running",
                    self.compose_service
                )));
            }
            Err(error) => {
                self.base.write().set_status(Status::Failing);
                return Err(error);
            }
        }

        if let Err(error) = self.cleanup_project_if_empty().await {
            self.base.write().set_status(Status::Failing);
            return Err(error);
        }

        {
            let mut base = self.base.write();
            base.set_status(Status::Stopped);
        }

        Ok(())
    }

    async fn kill(&mut self) -> Result<()> {
        let mut command = self.build_base_command().await?;
        command.args(["kill", &self.compose_service]);

        let output = self.output(command).await?;
        if !output.status.success() {
            return Err(Error::DockerCompose(format!(
                "could not kill Compose service '{}': {}",
                self.compose_service,
                String::from_utf8_lossy(&output.stderr).trim()
            )));
        }

        self.stop().await
    }

    /// The usual container that creates a bucket or seeds a database, which
    /// others only wait for to have started.
    async fn finished(&self) -> bool {
        self.compose_imported && matches!(self.exit_code().await, Ok(Some(0)))
    }

    async fn health(&self) -> Result<bool> {
        // Serialize checks through the cache lock so concurrent callers
        // (TUI ticks, health monitor) don't each spawn a `compose ps`.
        let mut cache = self.health_cache.lock().await;
        if let (Some(result), timestamp) = *cache
            && timestamp.elapsed() < HEALTH_CACHE_TTL
        {
            return Ok(result);
        }

        let result = self.check_health_uncached().await;
        if let Ok(healthy) = result {
            *cache = (Some(healthy), Instant::now());
        }
        result
    }

    fn status(&self) -> Status {
        self.base.read().status
    }

    fn mark_healthy(&self) {
        let mut base = self.base.write();
        if base.status == Status::Running {
            base.set_status(Status::Healthy);
        }
    }

    fn unverified_after(&self) -> Option<Duration> {
        self.unverified_after
    }

    fn get_container_id(&self) -> Option<String> {
        self.container_id.clone()
    }

    async fn get_port_mappings(&self) -> HashMap<String, String> {
        match &self.container_id {
            Some(id) => {
                crate::docker::DockerClient::new()
                    .inspect_ports(id, HEALTH_CHECK_TIMEOUT)
                    .await
            }
            None => HashMap::new(),
        }
    }

    fn name(&self) -> &str {
        &self.name
    }

    async fn logs(&self, tail: Option<usize>) -> Result<Vec<String>> {
        // Check cache first to avoid spawning compose subprocess on every call
        {
            let cache = self.log_cache.read().await;
            if cache.1.elapsed() < LOG_CACHE_TTL {
                // Apply tail to cached logs
                if let Some(n) = tail {
                    return Ok(cache.0.iter().rev().take(n).rev().cloned().collect());
                }
                return Ok(cache.0.clone());
            }
        }

        // Always fetch a reasonable number of logs for caching
        let output = self.look(&["logs", "--tail", "200"]).await?;

        if !output.status.success() {
            return Ok(Vec::new());
        }

        let logs_str = String::from_utf8_lossy(&output.stdout);
        let combined_logs: Vec<String> = logs_str.lines().map(String::from).collect();

        // Update cache
        {
            let mut cache = self.log_cache.write().await;
            *cache = (combined_logs.clone(), Instant::now());
        }

        // Apply tail to result
        if let Some(n) = tail {
            Ok(combined_logs.into_iter().rev().take(n).rev().collect())
        } else {
            Ok(combined_logs)
        }
    }
    fn as_any_mut(&mut self) -> &mut dyn std::any::Any {
        self
    }
}
