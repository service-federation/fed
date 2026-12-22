//! Centralized Docker CLI client.
//!
//! All Docker CLI interactions go through `DockerClient`, which provides
//! consistent timeout handling, error mapping to [`DockerError`], and a single
//! point where the container-runtime subprocess is constructed. The program
//! name itself comes from [`runtime::binary`] — never a literal — so switching
//! runtimes is a change in one module rather than here.

use super::DockerError;
use super::registry_auth::{self, RegistryCredential, RuntimeFlavor, TempAuthDir};
use super::runtime::{self, COMPOSE_V1_BINARY};
use super::stderr::{
    stderr_indicates_missing_container, stderr_indicates_no_matching_platform,
    stderr_indicates_not_running, stderr_indicates_pull_noop,
};
use std::collections::HashMap;
use std::path::PathBuf;
use std::process::Output;
use std::time::Duration;

/// The label fed stamps on every Docker volume it creates. Ownership proof for `fed prune`,
/// `fed doctor`, and isolated-script reaping (a label proves fed made a resource; the stack
/// registry, not Docker, says whether its owner is gone): a `fed-`-named volume WITHOUT this label was not
/// created by this fed (an older fed, or a user's own), so it is never auto-deleted.
pub const FED_MANAGED_LABEL: &str = "com.service-federation.managed=true";
/// Names the stack of a container whose own name cannot: Compose names the
/// containers of a replicated service after the project.
pub const FED_SCOPE_LABEL: &str = "com.service-federation.scope";
const FED_MANAGED_LABEL_FILTER: &str = "label=com.service-federation.managed=true";

/// A container fed created, as `docker ps -a` reports it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FedContainer {
    pub id: String,
    pub name: String,
    /// `docker ps` state: `running`, `exited`, `created`, `paused`, ...
    pub state: String,
    pub created: Option<chrono::DateTime<chrono::Utc>>,
    /// The Compose project it belongs to, when Compose made it.
    pub compose_project: Option<String>,
    /// From [`FED_SCOPE_LABEL`], for the containers that have it.
    pub scope: Option<String>,
}

impl FedContainer {
    pub fn is_running(&self) -> bool {
        matches!(self.state.as_str(), "running" | "restarting" | "paused")
    }
}

/// A network Compose made for a project of fed's.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FedNetwork {
    pub name: String,
    pub compose_project: String,
    pub created: Option<chrono::DateTime<chrono::Utc>>,
}

/// Compose names a project's own networks `<project>_<key>`. A network with a
/// name of its own may be shared with other projects and is not listed.
fn parse_network_line(line: &str) -> Option<FedNetwork> {
    let mut parts = line.split('\t');
    let name = parts.next()?.trim();
    let project = parts.next()?.trim();
    let own = name.strip_prefix(project)?.starts_with('_');
    (project.starts_with("fed-") && own).then(|| FedNetwork {
        name: name.to_string(),
        compose_project: project.to_string(),
        created: parse_created(parts.next().unwrap_or("")),
    })
}

/// A volume fed created.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FedVolume {
    pub name: String,
    pub created: Option<chrono::DateTime<chrono::Utc>>,
    /// Referenced by no container, running or stopped.
    pub dangling: bool,
}

/// Parse one `{{.ID}}\t{{.Names}}\t{{.State}}\t{{.CreatedAt}}` line of `docker ps`.
fn parse_container_line(line: &str) -> Option<FedContainer> {
    let mut parts = line.split('\t');
    let id = parts.next()?.trim();
    let name = parts.next()?.trim();
    let state = parts.next()?.trim();
    let created = parts.next().unwrap_or("").trim();
    if id.is_empty() || name.is_empty() {
        return None;
    }
    let compose_project = parts.next().map(str::trim).filter(|p| !p.is_empty());
    let scope = parts.next().map(str::trim).filter(|s| !s.is_empty());
    Some(FedContainer {
        id: id.to_string(),
        name: name.to_string(),
        state: state.to_string(),
        created: parse_created(created),
        compose_project: compose_project.map(str::to_string),
        scope: scope.map(str::to_string),
    })
}

/// A creation time as `docker ps` and `docker network ls` print it, such as
/// "2026-11-18 16:20:11 +0100 CET". Networks add fractions of a second.
fn parse_created(created: &str) -> Option<chrono::DateTime<chrono::Utc>> {
    // The zone name after the offset is noise.
    let stamp: Vec<&str> = created.split_whitespace().take(3).collect();
    chrono::DateTime::parse_from_str(&stamp.join(" "), "%Y-%m-%d %H:%M:%S%.f %z")
        .ok()
        .map(|t| t.with_timezone(&chrono::Utc))
}

/// Stderr text attributed to a build that exited non-zero. The runtime already
/// printed the real diagnostics to the inherited stderr, so this is only a
/// label for the failure, not an explanation of it.
const DEFAULT_BUILD_FAILURE_MESSAGE: &str = "build failed";

/// Per-invocation knobs for [`DockerClient::build_with`].
///
/// Every field is optional and defaults to the plain-`build` behavior, so a
/// caller only names what it actually needs to change.
#[derive(Debug, Default, Clone)]
pub struct BuildOptions {
    /// Working directory for the child. The build context argument (`.`) is
    /// resolved against it, so it is not merely cosmetic.
    pub cwd: Option<PathBuf>,
    /// Extra environment for the child, merged over the inherited environment.
    pub env: HashMap<String, String>,
    /// Replaces the rendered argv in error messages.
    pub command_label: Option<String>,
    /// Replaces the default build-failure message in the non-zero-exit error.
    pub failure_message: Option<String>,
}

/// Whether a runtime's output names Podman.
fn mentions_podman(output: &Output) -> bool {
    let text = format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    text.to_ascii_lowercase().contains("podman")
}

/// Centralized client for Docker CLI operations.
///
/// Wraps all `docker` subprocess invocations with consistent timeout handling
/// and structured [`DockerError`] returns. Construct once and thread through
/// the application — the struct is cheap (zero-sized today).
#[derive(Debug, Clone)]
pub struct DockerClient;

/// `pull [extra...] [--platform P] IMAGE`.
fn pull_args(extra: &[String], image: &str, platform: Option<&str>) -> Vec<String> {
    let mut args = vec!["pull".to_string()];
    args.extend(extra.iter().cloned());
    if let Some(platform) = platform {
        args.push("--platform".to_string());
        args.push(platform.to_string());
    }
    args.push(image.to_string());
    args
}

/// Go template that prints an image's platform as `os/arch[/variant]`.
const IMAGE_PLATFORM_FORMAT: &str = "{{.Os}}/{{.Architecture}}{{with .Variant}}/{{.}}{{end}}";

/// `image inspect [--platform P] --format <os/arch> IMAGE`.
fn platform_inspect_args(image: &str, platform: Option<&str>) -> Vec<String> {
    let mut args = vec!["image".to_string(), "inspect".to_string()];
    if let Some(platform) = platform {
        args.push("--platform".to_string());
        args.push(platform.to_string());
    }
    args.extend(["--format", IMAGE_PLATFORM_FORMAT, image].map(String::from));
    args
}

/// Whether a local image's platform, as printed by [`IMAGE_PLATFORM_FORMAT`],
/// satisfies the platform a service asks for.
///
/// OS and architecture must match. The variant is compared only when both
/// sides have one, because Docker often leaves it out (`linux/arm64` for
/// `linux/arm64/v8`).
fn platform_matches(wanted: &str, found: &str) -> bool {
    fn parts(platform: &str) -> Vec<String> {
        platform
            .split('/')
            .map(|part| match part.to_ascii_lowercase().as_str() {
                "x86_64" | "x86-64" => "amd64".to_string(),
                "aarch64" => "arm64".to_string(),
                other => other.to_string(),
            })
            .collect()
    }
    let (wanted, found) = (parts(wanted), parts(found));
    if wanted.len() < 2 || found.len() < 2 || found[0].is_empty() || found[1].is_empty() {
        return false;
    }
    let variants_agree = match (wanted.get(2), found.get(2)) {
        (Some(w), Some(f)) => w == f,
        _ => true,
    };
    wanted[0] == found[0] && wanted[1] == found[1] && variants_agree
}

/// The sentence fed adds when a pull fails because the image has no build
/// for this machine and the service sets no `platform:`.
const NO_MATCHING_PLATFORM_HINT: &str = "This image has no build for this machine. If it has one for another platform, set `platform:` on the service, for example `platform: linux/amd64`.";

/// Runs `binary` with `args` and returns its output, or `None` when it runs
/// longer than `timeout`.
///
/// The command gets a process group of its own, and a timeout kills the
/// whole group. `docker` starts helper processes, such as one per CLI plugin
/// for `docker info`. Killing only `docker` leaves a helper that hangs
/// against a stuck daemon running forever, and a supervisor that polls the
/// daemon then fills the process table.
async fn output_within(
    binary: &str,
    args: &[&str],
    env: &[(String, String)],
    timeout: Duration,
) -> Option<std::io::Result<Output>> {
    let mut command = tokio::process::Command::new(binary);
    command
        .args(args)
        .envs(env.iter().map(|(k, v)| (k, v)))
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .kill_on_drop(true);
    #[cfg(unix)]
    command.process_group(0);
    let child = match command.spawn() {
        Ok(child) => child,
        Err(e) => return Some(Err(e)),
    };
    let group = child.id();
    let output = child.wait_with_output();
    tokio::pin!(output);
    tokio::select! {
        result = &mut output => Some(result),
        () = tokio::time::sleep(timeout) => {
            #[cfg(unix)]
            if let Some(group) = group.and_then(|id| i32::try_from(id).ok()) {
                let _ = nix::sys::signal::killpg(nix::unistd::Pid::from_raw(group), nix::sys::signal::Signal::SIGKILL);
            }
            None
        }
    }
}

/// The arguments that ask the daemon for its version. A daemon that does not
/// answer makes the command fail.
///
/// Docker is asked with `version`, which starts no CLI plugins. `info` starts
/// every plugin on each call, which is costly for a check that runs often.
/// Other runtimes keep `info`.
fn daemon_version_args(binary: &str) -> [&'static str; 3] {
    match RuntimeFlavor::of_binary(binary) {
        RuntimeFlavor::Docker => ["version", "--format", "{{.Server.Version}}"],
        RuntimeFlavor::Podman => ["info", "--format", "{{.ServerVersion}}"],
    }
}

impl DockerClient {
    pub fn new() -> Self {
        DockerClient
    }

    // ========================================================================
    // Internal helpers
    // ========================================================================

    /// Render a command for error messages. Uses the resolved binary so the
    /// text names the process that actually ran (or failed to).
    fn cmd_str(args: &[&str]) -> String {
        format!("{} {}", runtime::binary(), args.join(" "))
    }

    /// Run a docker command with a timeout, returning raw Output.
    async fn run(&self, args: &[&str], timeout: Duration) -> Result<Output, DockerError> {
        self.run_with_env(args, &[], timeout).await
    }

    /// Run a docker command with extra environment for that one child.
    async fn run_with_env(
        &self,
        args: &[&str],
        env: &[(String, String)],
        timeout: Duration,
    ) -> Result<Output, DockerError> {
        let cmd_str = Self::cmd_str(args);
        match output_within(runtime::binary(), args, env, timeout).await {
            Some(Ok(output)) => Ok(output),
            Some(Err(e)) => Err(DockerError::exec_failed(cmd_str, e)),
            None => Err(DockerError::timeout(cmd_str, timeout)),
        }
    }

    /// Run a docker command with a timeout, returning Output only if exit 0.
    async fn run_success(&self, args: &[&str], timeout: Duration) -> Result<Output, DockerError> {
        let output = self.run(args, timeout).await?;
        if output.status.success() {
            Ok(output)
        } else {
            let cmd_str = Self::cmd_str(args);
            Err(DockerError::failed(&cmd_str, &output))
        }
    }

    /// Run a docker command synchronously, returning raw Output.
    fn run_sync(&self, args: &[&str]) -> Result<Output, DockerError> {
        let cmd_str = Self::cmd_str(args);
        std::process::Command::new(runtime::binary())
            .args(args)
            .output()
            .map_err(|e| DockerError::exec_failed(cmd_str, e))
    }

    // ========================================================================
    // Container lifecycle
    // ========================================================================

    /// Force-remove a container. Returns `Ok(())` if container doesn't exist.
    ///
    /// `-v` removes the container's *anonymous* volumes (the throwaway data dirs images
    /// declare via `VOLUME`, e.g. postgres' /var/lib/postgresql/data when no named volume
    /// is bound). Without it every stop of such a container orphans one anonymous volume,
    /// the largest source of fed's volume accumulation. Named volumes are unaffected by
    /// `-v` — they persist by design and are reaped explicitly via `clean`/`prune`.
    pub async fn rm_force(&self, container: &str, timeout: Duration) -> Result<(), DockerError> {
        let output = self.run(&["rm", "-f", "-v", container], timeout).await?;
        if output.status.success() {
            return Ok(());
        }
        let stderr = String::from_utf8_lossy(&output.stderr);
        if stderr_indicates_missing_container(&stderr) {
            return Ok(());
        }
        Err(DockerError::failed(Self::cmd_str(&["rm", "-f"]), &output))
    }

    /// Force-remove a container (synchronous). Returns `Ok(())` if container doesn't exist.
    ///
    /// `-v` reaps anonymous volumes on removal — see [`Self::rm_force`] for why.
    pub fn rm_force_sync(&self, container: &str) -> Result<(), DockerError> {
        let output = self.run_sync(&["rm", "-f", "-v", container])?;
        if output.status.success() {
            return Ok(());
        }
        let stderr = String::from_utf8_lossy(&output.stderr);
        if stderr_indicates_missing_container(&stderr) {
            return Ok(());
        }
        Err(DockerError::failed(Self::cmd_str(&["rm", "-f"]), &output))
    }

    /// Stop a container gracefully.
    pub async fn stop(&self, container: &str, timeout: Duration) -> Result<(), DockerError> {
        let output = self.run(&["stop", container], timeout).await?;
        if output.status.success() {
            return Ok(());
        }
        Err(DockerError::failed(Self::cmd_str(&["stop"]), &output))
    }

    /// Stop a container, and kill it if it is still running after `grace`
    /// instead of after the time Docker or the image chose.
    pub async fn stop_with_grace(
        &self,
        container: &str,
        grace: Duration,
        timeout: Duration,
    ) -> Result<(), DockerError> {
        // Docker takes whole seconds.
        let seconds = grace.as_millis().div_ceil(1000).to_string();
        self.run_success(&["stop", "-t", &seconds, container], grace + timeout)
            .await
            .map(|_| ())
    }

    /// Stop a container with a specific grace period, then remove it.
    pub async fn stop_and_remove(
        &self,
        container: &str,
        grace_secs: u32,
        timeout: Duration,
    ) -> Result<bool, DockerError> {
        let grace = grace_secs.to_string();
        let output = self
            .run(&["stop", "-t", &grace, container], timeout)
            .await?;
        let stopped = output.status.success();
        // Always try to remove, even if stop failed
        let _ = self.rm_force(container, timeout).await;
        Ok(stopped)
    }

    /// Kill a container (SIGKILL).
    pub async fn kill(&self, container: &str, timeout: Duration) -> Result<(), DockerError> {
        let output = self.run(&["kill", container], timeout).await?;
        if output.status.success() {
            return Ok(());
        }
        let stderr = String::from_utf8_lossy(&output.stderr);
        // Container already stopped or doesn't exist — not an error
        if stderr_indicates_missing_container(&stderr) || stderr_indicates_not_running(&stderr) {
            return Ok(());
        }
        Err(DockerError::failed(Self::cmd_str(&["kill"]), &output))
    }

    /// Run a container in detached mode. Returns the container ID on success.
    pub async fn run_detached(
        &self,
        args: &[String],
        timeout: Duration,
    ) -> Result<Output, DockerError> {
        // args should include everything after "docker" (e.g. ["run", "-d", ...])
        let arg_refs: Vec<&str> = args.iter().map(String::as_str).collect();
        self.run(&arg_refs, timeout).await
    }

    /// Pull a Docker image with the environment's own credentials.
    pub async fn pull(
        &self,
        image: &str,
        platform: Option<&str>,
        timeout: Duration,
    ) -> Result<(), DockerError> {
        let args = pull_args(&[], image, platform);
        let arg_refs: Vec<&str> = args.iter().map(String::as_str).collect();
        let output = self.run(&arg_refs, timeout).await?;
        Self::pull_outcome(output, platform)
    }

    /// Pull an image, using a team credential from `registry_auth` when one
    /// is supplied for the image's registry.
    ///
    /// Without a credential this is [`Self::pull`]. With one, the pull runs
    /// against a throwaway auth file ([`TempAuthDir`]) that is deleted when
    /// this returns or is cancelled. If the registry refuses the credential,
    /// fed warns once and retries with the environment's own credentials.
    pub async fn pull_with_credential(
        &self,
        image: &str,
        platform: Option<&str>,
        credential: Option<&RegistryCredential>,
        timeout: Duration,
    ) -> Result<(), DockerError> {
        let Some(credential) = credential else {
            return self.pull(image, platform, timeout).await;
        };
        let flavor = RuntimeFlavor::of_binary(runtime::binary());
        let user_dir = registry_auth::user_docker_config_dir();
        let auth_dir = match TempAuthDir::create(credential, flavor, user_dir.as_deref()) {
            Ok(dir) => dir,
            Err(e) => {
                tracing::warn!(
                    "Could not prepare the registry credential for {} ({}). Pulling with your own Docker credentials instead.",
                    credential.registry(),
                    e
                );
                return self.pull(image, platform, timeout).await;
            }
        };

        let args = pull_args(&auth_dir.pull_args(), image, platform);
        let arg_refs: Vec<&str> = args.iter().map(String::as_str).collect();
        let result = self
            .run_with_env(&arg_refs, &auth_dir.pull_env(), timeout)
            .await
            .and_then(|output| Self::pull_outcome(output, platform));
        drop(auth_dir);

        match result {
            Err(DockerError::CommandFailed { ref stderr, .. })
                if registry_auth::stderr_indicates_auth_failure(stderr) =>
            {
                registry_auth::warn_auth_failure_once(credential);
                self.pull(image, platform, timeout).await
            }
            other => other,
        }
    }

    /// Map a finished `pull` to success or a [`DockerError`].
    fn pull_outcome(output: Output, platform: Option<&str>) -> Result<(), DockerError> {
        if output.status.success() {
            return Ok(());
        }
        let stderr = String::from_utf8_lossy(&output.stderr);
        // "up to date" or "already exists" aren't real failures
        if stderr_indicates_pull_noop(&stderr) {
            return Ok(());
        }
        if platform.is_none() && stderr_indicates_no_matching_platform(&stderr) {
            return Err(DockerError::cmd_failed(
                Self::cmd_str(&["pull"]),
                format!("{}. {}", stderr.trim(), NO_MATCHING_PLATFORM_HINT),
                output.status.code(),
            ));
        }
        Err(DockerError::failed(Self::cmd_str(&["pull"]), &output))
    }

    // ========================================================================
    // Inspection
    // ========================================================================

    /// Check if a container is running (async).
    pub async fn is_running(&self, container: &str, timeout: Duration) -> bool {
        let output = self
            .run(&["inspect", "-f", "{{.State.Running}}", container], timeout)
            .await;
        match output {
            Ok(o) if o.status.success() => String::from_utf8_lossy(&o.stdout).trim() == "true",
            _ => false,
        }
    }

    /// Check if a container is running (synchronous).
    pub fn is_running_sync(&self, container: &str) -> bool {
        match self.run_sync(&["inspect", "-f", "{{.State.Running}}", container]) {
            Ok(o) if o.status.success() => String::from_utf8_lossy(&o.stdout).trim() == "true",
            _ => false,
        }
    }

    /// Check if a container exists and is running using `docker ps -q`.
    pub async fn is_alive(&self, container_id: &str, timeout: Duration) -> bool {
        let output = self
            .run(
                &[
                    "ps",
                    "-q",
                    "--no-trunc",
                    "-f",
                    &format!("id={}", container_id),
                ],
                timeout,
            )
            .await;
        match output {
            Ok(o) => !o.stdout.is_empty(),
            Err(_) => false,
        }
    }

    /// Whether `docker version` describes Podman, as it does when Podman
    /// answers as `docker`. False when the command fails.
    pub async fn reports_podman(&self, timeout: Duration) -> bool {
        match self.run(&["version"], timeout).await {
            Ok(output) => mentions_podman(&output),
            Err(_) => false,
        }
    }

    /// Get port mappings for a container.
    /// Returns a map from container port (e.g. "5432/tcp") to host port (e.g. "59890").
    pub async fn inspect_ports(
        &self,
        container: &str,
        timeout: Duration,
    ) -> HashMap<String, String> {
        let output = self
            .run(
                &[
                    "inspect",
                    "--format={{json .NetworkSettings.Ports}}",
                    container,
                ],
                timeout,
            )
            .await;

        let Ok(output) = output else {
            return HashMap::new();
        };
        if !output.status.success() {
            return HashMap::new();
        }

        let json_str = String::from_utf8_lossy(&output.stdout);
        let Ok(ports_json) = serde_json::from_str::<serde_json::Value>(&json_str) else {
            return HashMap::new();
        };

        let mut mappings = HashMap::new();
        if let Some(ports_obj) = ports_json.as_object() {
            for (container_port, bindings) in ports_obj {
                if let Some(bindings_array) = bindings.as_array()
                    && let Some(first_binding) = bindings_array.first()
                    && let Some(host_port) = first_binding.get("HostPort").and_then(|v| v.as_str())
                {
                    mappings.insert(container_port.clone(), host_port.to_string());
                }
            }
        }
        mappings
    }

    /// List container names matching a filter.
    pub async fn ps_names(
        &self,
        filter: &str,
        timeout: Duration,
    ) -> Result<Vec<String>, DockerError> {
        let output = self
            .run_success(
                &["ps", "-a", "--filter", filter, "--format", "{{.Names}}"],
                timeout,
            )
            .await?;
        Ok(String::from_utf8_lossy(&output.stdout)
            .lines()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .collect())
    }

    /// List names of RUNNING containers matching a filter (no `-a`).
    /// Used to attribute port conflicts: only a running container can hold a
    /// host port, so stopped ones would misattribute.
    pub async fn ps_running_names(
        &self,
        filter: &str,
        timeout: Duration,
    ) -> Result<Vec<String>, DockerError> {
        let output = self
            .run_success(
                &["ps", "--filter", filter, "--format", "{{.Names}}"],
                timeout,
            )
            .await?;
        Ok(String::from_utf8_lossy(&output.stdout)
            .lines()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .collect())
    }

    /// List container names and ports (for port conflict detection, synchronous).
    pub fn ps_names_and_ports_sync(&self) -> Vec<(String, String)> {
        let output = match self.run_sync(&["ps", "--format", "{{.Names}}\t{{.Ports}}"]) {
            Ok(o) if o.status.success() => o,
            _ => return Vec::new(),
        };

        String::from_utf8_lossy(&output.stdout)
            .lines()
            .filter_map(|line| {
                let parts: Vec<&str> = line.splitn(2, '\t').collect();
                if parts.len() >= 2 {
                    Some((parts[0].to_string(), parts[1].to_string()))
                } else {
                    None
                }
            })
            .collect()
    }

    /// List containers matching a filter with a custom format string.
    pub async fn ps_formatted(
        &self,
        filter: &str,
        format: &str,
        timeout: Duration,
    ) -> Result<Output, DockerError> {
        self.run_success(
            &["ps", "-a", "--filter", filter, "--format", format],
            timeout,
        )
        .await
    }

    /// Check if an image exists locally, for `platform` when one is given.
    ///
    /// With a platform, a local copy for another architecture does not count:
    /// skipping the pull would leave `run --platform` without the image it
    /// needs. The exit code of `image inspect --platform` is not enough. With
    /// the containerd image store it succeeds when the image index lists the
    /// platform but its content was never pulled, and prints an empty
    /// platform. So the printed platform is compared instead.
    ///
    /// When `image inspect --platform` fails (an older runtime has no such
    /// flag, or the image lacks the platform), a plain `image inspect` prints
    /// the platform of the local image, which is compared the same way. When
    /// that differs, fed pulls, which is a no-op for an image that is up to date.
    pub async fn image_exists(&self, image: &str, platform: Option<&str>) -> bool {
        let Some(wanted) = platform else {
            return self
                .run(&["inspect", "--type=image", image], Duration::from_secs(10))
                .await
                .is_ok_and(|o| o.status.success());
        };
        for args in [
            platform_inspect_args(image, Some(wanted)),
            platform_inspect_args(image, None),
        ] {
            let arg_refs: Vec<&str> = args.iter().map(String::as_str).collect();
            if let Ok(o) = self.run(&arg_refs, Duration::from_secs(10)).await
                && o.status.success()
                && platform_matches(wanted, String::from_utf8_lossy(&o.stdout).trim())
            {
                return true;
            }
        }
        false
    }

    // ========================================================================
    // Exec / Logs
    // ========================================================================

    /// Run a command inside a running container.
    pub async fn exec(
        &self,
        container: &str,
        cmd: &[&str],
        timeout: Duration,
    ) -> Result<Output, DockerError> {
        let mut args = vec!["exec", container];
        args.extend_from_slice(cmd);
        self.run(&args, timeout).await
    }

    /// Run a command inside a container using `sh -c`.
    pub async fn exec_sh(
        &self,
        container: &str,
        shell_cmd: &str,
        timeout: Duration,
    ) -> Result<Output, DockerError> {
        self.run(&["exec", container, "/bin/sh", "-c", shell_cmd], timeout)
            .await
    }

    /// Fetch container logs.
    pub async fn logs(
        &self,
        container: &str,
        tail: usize,
        timeout: Duration,
    ) -> Result<Output, DockerError> {
        let tail_str = tail.to_string();
        self.run(&["logs", "--tail", &tail_str, container], timeout)
            .await
    }

    // ========================================================================
    // Build / Push
    // ========================================================================

    /// Build a Docker image. Inherits stdio for interactive output.
    pub async fn build(&self, args: &[&str]) -> Result<(), DockerError> {
        self.build_with(args, &BuildOptions::default()).await
    }

    /// Build a Docker image with control over the child's working directory,
    /// environment, and error wording.
    ///
    /// The extra knobs exist because a build is the one runtime invocation that
    /// is not self-contained: the build context is a path resolved against the
    /// service's `cwd`, and `--build-arg` values may reference the service's
    /// environment. Without them a caller has to spawn the runtime itself,
    /// which is exactly the bypass this client exists to prevent.
    pub async fn build_with(
        &self,
        args: &[&str],
        options: &BuildOptions,
    ) -> Result<(), DockerError> {
        let mut full_args = vec!["build"];
        full_args.extend_from_slice(args);

        // A build's full argv is long enough to be noise in an error; callers
        // that have a better name for the operation supply one.
        let cmd_str = options
            .command_label
            .clone()
            .unwrap_or_else(|| Self::cmd_str(&full_args));

        let mut command = tokio::process::Command::new(runtime::binary());
        command.args(&full_args);
        if let Some(cwd) = &options.cwd {
            command.current_dir(cwd);
        }
        let status = command
            .envs(&options.env)
            .stdin(std::process::Stdio::inherit())
            .stdout(if crate::progress::stdout_is_data_only() {
                std::process::Stdio::from(std::io::stderr())
            } else {
                std::process::Stdio::inherit()
            })
            .stderr(std::process::Stdio::inherit())
            .status()
            .await
            .map_err(|e| DockerError::exec_failed(&cmd_str, e))?;

        if status.success() {
            Ok(())
        } else {
            Err(DockerError::cmd_failed(
                cmd_str,
                options
                    .failure_message
                    .as_deref()
                    .unwrap_or(DEFAULT_BUILD_FAILURE_MESSAGE),
                status.code(),
            ))
        }
    }

    /// Push a Docker image. Inherits stdio for interactive output.
    pub async fn push(&self, image: &str) -> Result<(), DockerError> {
        let cmd_str = Self::cmd_str(&["push", image]);
        let status = tokio::process::Command::new(runtime::binary())
            .args(["push", image])
            .stdin(std::process::Stdio::inherit())
            .stdout(std::process::Stdio::inherit())
            .stderr(std::process::Stdio::inherit())
            .status()
            .await
            .map_err(|e| DockerError::exec_failed(&cmd_str, e))?;

        if status.success() {
            Ok(())
        } else {
            Err(DockerError::cmd_failed(
                cmd_str,
                "push failed",
                status.code(),
            ))
        }
    }

    /// Check if an image exists locally (returns `Result` for error propagation).
    pub async fn image_exists_checked(&self, image: &str) -> Result<bool, DockerError> {
        match self
            .run(&["image", "inspect", image], Duration::from_secs(10))
            .await
        {
            Ok(o) => Ok(o.status.success()),
            Err(DockerError::CommandFailed { .. }) => Ok(false),
            Err(e) => Err(e),
        }
    }

    // ========================================================================
    // Volume management
    // ========================================================================

    /// Force-remove a Docker volume.
    ///
    /// `-f` only suppresses the "no such volume" error. Docker still refuses to remove a
    /// volume in use by any container, running or stopped — so a volume attached in the race
    /// window after a dangling check fails to remove here rather than deleting live data.
    pub async fn volume_rm(&self, volume: &str) -> Result<Output, DockerError> {
        self.run(&["volume", "rm", "-f", volume], Duration::from_secs(10))
            .await
    }

    /// Create `name` (if absent) carrying fed's ownership label ([`FED_MANAGED_LABEL`]).
    /// Called before `docker run`, which would otherwise auto-create the named volume
    /// unlabeled. Idempotent: on a volume that already exists this is a no-op and does NOT
    /// add the label — so volumes from an older fed stay unlabeled and prune leaves them be.
    pub async fn ensure_labeled_volume(&self, name: &str) -> Result<(), DockerError> {
        self.run(
            &["volume", "create", "--label", FED_MANAGED_LABEL, name],
            Duration::from_secs(10),
        )
        .await
        .map(|_| ())
    }

    /// List names of volumes matching the given `docker volume ls --filter` predicates,
    /// e.g. `["dangling=true", "name=fed-"]`. Returns the `-q` output, one name per line.
    pub async fn list_volumes(&self, filters: &[&str]) -> Result<Vec<String>, DockerError> {
        let mut args: Vec<String> = vec!["volume".into(), "ls".into(), "-q".into()];
        for f in filters {
            args.push(format!("--filter={f}"));
        }
        let arg_refs: Vec<&str> = args.iter().map(String::as_str).collect();
        let output = self.run(&arg_refs, Duration::from_secs(10)).await?;
        if !output.status.success() {
            return Err(DockerError::failed(
                Self::cmd_str(&["volume", "ls"]),
                &output,
            ));
        }
        Ok(String::from_utf8_lossy(&output.stdout)
            .lines()
            .map(str::trim)
            .filter(|l| !l.is_empty())
            .map(String::from)
            .collect())
    }

    /// Names of all volumes carrying fed's ownership label ([`FED_MANAGED_LABEL`]) — the
    /// volumes fed created. Used to gate destructive ops (like `fed clean`) so a user volume
    /// that merely matches fed's naming but lacks the label is never removed.
    pub async fn labeled_fed_volumes(&self) -> Result<Vec<String>, DockerError> {
        self.list_volumes(&[FED_MANAGED_LABEL_FILTER]).await
    }

    /// Reap the dangling volumes of one fed stack (`fed-{scope}-*`).
    ///
    /// Used to fully tear down a throwaway isolated-script stack: once its containers are
    /// removed, its declared named volumes are dangling and belong to nobody else, so they
    /// are safe to drop. The `fed-{scope}-` prefix is enforced in code (Docker's `name=`
    /// filter is a substring match). Best-effort — never errors; returns the count removed.
    pub async fn reap_stack_volumes(&self, scope_id: &str) -> usize {
        let prefix = format!("fed-{scope_id}-");
        let name_filter = format!("name={prefix}");
        let dangling = match self
            .list_volumes(&[
                "dangling=true",
                FED_MANAGED_LABEL_FILTER,
                name_filter.as_str(),
            ])
            .await
        {
            Ok(v) => v,
            Err(_) => return 0,
        };
        let mut removed = 0;
        for v in dangling.into_iter().filter(|v| v.starts_with(&prefix)) {
            if matches!(self.volume_rm(&v).await, Ok(o) if o.status.success()) {
                removed += 1;
            }
        }
        removed
    }

    // ========================================================================
    // Inventory of fed's own resources (for `fed prune`)
    // ========================================================================

    /// Every container fed created (running or not): those carrying
    /// [`FED_MANAGED_LABEL`]. A container without it was not made by a fed
    /// that stamps ownership, and is not listed.
    pub async fn list_fed_containers(&self) -> Result<Vec<FedContainer>, DockerError> {
        let format = format!(
            "{{{{.ID}}}}\t{{{{.Names}}}}\t{{{{.State}}}}\t{{{{.CreatedAt}}}}\t\
             {{{{.Label \"com.docker.compose.project\"}}}}\t{{{{.Label \"{FED_SCOPE_LABEL}\"}}}}"
        );
        let output = self
            .run_success(
                &[
                    "ps",
                    "-a",
                    "--no-trunc",
                    "--filter",
                    FED_MANAGED_LABEL_FILTER,
                    "--format",
                    &format,
                ],
                Duration::from_secs(30),
            )
            .await?;
        Ok(String::from_utf8_lossy(&output.stdout)
            .lines()
            .filter_map(parse_container_line)
            .collect())
    }

    /// Every volume fed created ([`FED_MANAGED_LABEL`]), with its creation time
    /// and whether no container references it.
    pub async fn list_fed_volumes(&self) -> Result<Vec<FedVolume>, DockerError> {
        let names = self.list_volumes(&[FED_MANAGED_LABEL_FILTER]).await?;
        let dangling: std::collections::HashSet<String> = self
            .list_volumes(&["dangling=true", FED_MANAGED_LABEL_FILTER])
            .await?
            .into_iter()
            .collect();
        let mut created: HashMap<String, chrono::DateTime<chrono::Utc>> = HashMap::new();
        for chunk in names.chunks(100) {
            let mut args: Vec<&str> =
                vec!["volume", "inspect", "--format", "{{.Name}}\t{{.CreatedAt}}"];
            args.extend(chunk.iter().map(String::as_str));
            // A volume removed between the listing and the inspect only costs
            // its creation time.
            let Ok(output) = self.run(&args, Duration::from_secs(30)).await else {
                continue;
            };
            for line in String::from_utf8_lossy(&output.stdout).lines() {
                if let Some((name, at)) = line.split_once('\t')
                    && let Ok(at) = chrono::DateTime::parse_from_rfc3339(at.trim())
                {
                    created.insert(name.to_string(), at.with_timezone(&chrono::Utc));
                }
            }
        }
        Ok(names
            .into_iter()
            .map(|name| FedVolume {
                created: created.get(&name).copied(),
                dangling: dangling.contains(&name),
                name,
            })
            .collect())
    }

    /// The networks Compose made for fed's projects. They carry no label of
    /// fed's, only Compose's and the project's name.
    pub async fn list_fed_networks(&self) -> Result<Vec<FedNetwork>, DockerError> {
        let output = self
            .run_success(
                &[
                    "network",
                    "ls",
                    "--filter",
                    "label=com.docker.compose.project",
                    "--format",
                    "{{.Name}}\t{{.Label \"com.docker.compose.project\"}}\t{{.CreatedAt}}",
                ],
                Duration::from_secs(30),
            )
            .await?;
        Ok(String::from_utf8_lossy(&output.stdout)
            .lines()
            .filter_map(parse_network_line)
            .collect())
    }

    /// The Compose project of a container, if Compose made it.
    pub async fn compose_project_of(&self, container: &str) -> Option<String> {
        let format = "{{index .Config.Labels \"com.docker.compose.project\"}}";
        let args = ["inspect", "--format", format, container];
        let output = self
            .run_success(&args, Duration::from_secs(10))
            .await
            .ok()?;
        let project = String::from_utf8_lossy(&output.stdout).trim().to_string();
        (!project.is_empty()).then_some(project)
    }

    /// Remove the network unless its project still has a container. A stopped
    /// one needs the network to start again. Returns whether it was removed.
    pub async fn remove_unused_network(&self, network: &FedNetwork) -> Result<bool, DockerError> {
        let label = format!(
            "label=com.docker.compose.project={}",
            network.compose_project
        );
        let containers = self
            .run_success(&["ps", "-aq", "--filter", &label], Duration::from_secs(20))
            .await?;
        if !containers.stdout.trim_ascii().is_empty() {
            return Ok(false);
        }
        self.run_success(&["network", "rm", &network.name], Duration::from_secs(20))
            .await?;
        Ok(true)
    }

    /// Force-remove containers by id, with their anonymous volumes (`-v`).
    /// Returns the ids that could not be removed, with docker's reason.
    pub async fn rm_containers(&self, ids: &[String]) -> Vec<(String, String)> {
        let mut failed = Vec::new();
        for chunk in ids.chunks(50) {
            let mut args: Vec<&str> = vec!["rm", "-f", "-v"];
            args.extend(chunk.iter().map(String::as_str));
            if matches!(self.run(&args, Duration::from_secs(120)).await, Ok(o) if o.status.success())
            {
                continue;
            }
            // Docker does not say which of several failed, so find out one by one.
            for id in chunk {
                match self
                    .run(&["rm", "-f", "-v", id], Duration::from_secs(60))
                    .await
                {
                    Ok(o) if o.status.success() => {}
                    // The batch may already have removed it before failing on another.
                    Ok(o)
                        if stderr_indicates_missing_container(&String::from_utf8_lossy(
                            &o.stderr,
                        )) => {}
                    Ok(o) => failed.push((
                        id.clone(),
                        String::from_utf8_lossy(&o.stderr).trim().to_string(),
                    )),
                    Err(e) => failed.push((id.clone(), e.to_string())),
                }
            }
        }
        failed
    }

    /// True when Docker confirms no container and no fed volume of `scope`
    /// remains, or when there is no container runtime to run at all (then
    /// nothing of the scope can be in it). A daemon that is installed but
    /// cannot answer is "not clean": the caller keeps the record that the
    /// stack may still be there.
    pub async fn scope_is_clean(&self, scope: &str) -> bool {
        let prefix = format!("fed-{scope}-");
        let name_filter = format!("name={prefix}");
        let containers = match self.ps_names(&name_filter, Duration::from_secs(20)).await {
            Ok(containers) => containers,
            Err(DockerError::ExecFailed { .. }) => return true,
            Err(_) => return false,
        };
        if containers.iter().any(|n| n.starts_with(&prefix)) {
            return false;
        }
        match self
            .list_volumes(&[FED_MANAGED_LABEL_FILTER, name_filter.as_str()])
            .await
        {
            Ok(volumes) => !volumes.iter().any(|v| v.starts_with(&prefix)),
            Err(_) => false,
        }
    }

    // ========================================================================
    // Daemon health
    // ========================================================================

    /// Check if the Docker daemon is healthy (async).
    pub async fn daemon_healthy(&self, timeout: Duration) -> bool {
        match self
            .run(&daemon_version_args(runtime::binary()), timeout)
            .await
        {
            Ok(o) => o.status.success(),
            Err(_) => false,
        }
    }

    /// Check if the Docker daemon is healthy (synchronous).
    pub fn daemon_healthy_sync(&self) -> bool {
        match self.run_sync(&daemon_version_args(runtime::binary())) {
            Ok(o) => o.status.success(),
            Err(_) => false,
        }
    }

    /// Get Docker version string.
    pub async fn version(&self) -> Result<Output, DockerError> {
        self.run(&["--version"], Duration::from_secs(5)).await
    }

    /// Run `docker info` (for daemon status checks).
    pub async fn info_status(&self) -> bool {
        match self.run(&["info"], Duration::from_secs(5)).await {
            Ok(o) => o.status.success(),
            Err(_) => false,
        }
    }

    /// Detect Docker Compose variant (v1 or v2).
    pub async fn compose_version(&self) -> Result<Output, DockerError> {
        // Try v2 first
        let v2 = self
            .run(&["compose", "version"], Duration::from_secs(5))
            .await;
        if let Ok(ref o) = v2
            && o.status.success()
        {
            return v2;
        }
        // Fall back to v1's standalone binary — never a subcommand of the
        // runtime, so it does not go through `runtime::binary()`.
        let cmd_str = format!("{} --version", COMPOSE_V1_BINARY);
        let result = tokio::process::Command::new(COMPOSE_V1_BINARY)
            .args(["--version"])
            .output()
            .await
            .map_err(|e| DockerError::exec_failed(cmd_str, e))?;
        Ok(result)
    }
}

impl Default for DockerClient {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod image_platform_tests {
    use super::{mentions_podman, platform_inspect_args, platform_matches};
    use std::process::Output;

    #[test]
    fn podman_answering_as_docker_is_recognised() {
        use std::os::unix::process::ExitStatusExt;
        let output = |stdout: &str| Output {
            status: std::process::ExitStatus::from_raw(0),
            stdout: stdout.as_bytes().to_vec(),
            stderr: Vec::new(),
        };
        assert!(mentions_podman(&output(
            "Client:       Podman Engine\nVersion:      5.2.0\n"
        )));
        assert!(!mentions_podman(&output(
            "Client: Docker Engine - Community\n Version: 27.3.1\n"
        )));
    }

    #[test]
    fn the_inspect_asks_for_the_platform_and_prints_it() {
        assert_eq!(
            platform_inspect_args("app", Some("linux/amd64")),
            [
                "image",
                "inspect",
                "--platform",
                "linux/amd64",
                "--format",
                "{{.Os}}/{{.Architecture}}{{with .Variant}}/{{.}}{{end}}",
                "app"
            ]
        );
    }

    #[test]
    fn the_fallback_inspect_only_prints_the_platform() {
        assert_eq!(
            platform_inspect_args("app", None),
            [
                "image",
                "inspect",
                "--format",
                "{{.Os}}/{{.Architecture}}{{with .Variant}}/{{.}}{{end}}",
                "app"
            ]
        );
    }

    #[test]
    fn a_local_image_for_the_platform_matches() {
        assert!(platform_matches("linux/amd64", "linux/amd64"));
        assert!(platform_matches("linux/arm64/v8", "linux/arm64"));
        assert!(platform_matches("linux/arm/v7", "linux/arm/v7"));
        assert!(platform_matches("linux/x86_64", "linux/amd64"));
    }

    #[test]
    fn a_local_image_for_another_platform_does_not_match() {
        assert!(!platform_matches("linux/amd64", "linux/arm64"));
        assert!(!platform_matches("linux/arm/v7", "linux/arm/v6"));
    }

    /// The containerd store prints an empty platform when the index lists
    /// the platform but its content was never pulled.
    #[test]
    fn an_empty_platform_does_not_match() {
        assert!(!platform_matches("linux/amd64", "/"));
        assert!(!platform_matches("linux/amd64", ""));
    }
}

#[cfg(test)]
mod pull_args_tests {
    use super::pull_args;

    #[test]
    fn a_platform_goes_before_the_image() {
        assert_eq!(
            pull_args(&[], "rg.example/app:latest", Some("linux/amd64")),
            ["pull", "--platform", "linux/amd64", "rg.example/app:latest"]
        );
    }

    #[test]
    fn without_a_platform_the_pull_is_unchanged() {
        assert_eq!(
            pull_args(&["--authfile".into(), "/tmp/a".into()], "app", None),
            ["pull", "--authfile", "/tmp/a", "app"]
        );
    }
}

#[cfg(test)]
mod inventory_tests {
    use super::*;

    #[test]
    fn parses_a_docker_ps_line() {
        let c = parse_container_line(
            "abc123\tfed-iso-2a09648b-redis\texited\t2026-11-18 16:20:11 +0100 CET",
        )
        .unwrap();
        assert_eq!(c.name, "fed-iso-2a09648b-redis");
        assert!(!c.is_running());
        assert_eq!(c.created.unwrap().to_rfc3339(), "2026-11-18T15:20:11+00:00");
    }

    #[test]
    fn only_the_networks_a_fed_project_named_are_listed() {
        let line = |name: &str, project: &str| {
            format!("{name}\t{project}\t2026-11-18 16:20:11.060641697 +0100 CET")
        };
        let network = parse_network_line(&line("fed-0a1b2c3d_default", "fed-0a1b2c3d")).unwrap();
        assert_eq!(network.compose_project, "fed-0a1b2c3d");
        assert!(network.created.is_some());
        // Someone's own project, and a name that other projects may share.
        assert!(parse_network_line(&line("shop_default", "shop")).is_none());
        assert!(parse_network_line(&line("edge", "fed-0a1b2c3d")).is_none());
    }

    #[test]
    fn an_unparseable_creation_time_only_loses_the_age() {
        let c = parse_container_line("abc\tfed-x\trunning\tyesterday").unwrap();
        assert!(c.created.is_none());
        assert!(c.is_running());
        assert!(parse_container_line("").is_none());
    }
}

#[cfg(all(test, unix))]
mod timeout_tests {
    use super::{daemon_version_args, output_within};
    use std::time::Duration;

    /// True while a process with this id exists.
    fn alive(pid: i32) -> bool {
        nix::sys::signal::kill(nix::unistd::Pid::from_raw(pid), None).is_ok()
    }

    #[tokio::test]
    async fn a_timeout_also_stops_the_helpers_the_command_started() {
        let dir = tempfile::tempdir().unwrap();
        let pid_file = dir.path().join("helper.pid");
        // The command starts a helper that outlives it, as `docker info`
        // starts its CLI plugins, and then hangs.
        let script = format!("sleep 300 & echo $! > {}; wait", pid_file.display());

        let output = output_within("sh", &["-c", &script], &[], Duration::from_millis(500)).await;
        assert!(output.is_none(), "the command runs past its timeout");

        let helper: i32 = std::fs::read_to_string(&pid_file)
            .expect("the command wrote its helper's id")
            .trim()
            .parse()
            .unwrap();
        for _ in 0..40 {
            if !alive(helper) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        let _ = nix::sys::signal::kill(
            nix::unistd::Pid::from_raw(helper),
            nix::sys::signal::Signal::SIGKILL,
        );
        panic!("the helper {helper} still runs after the timeout");
    }

    #[tokio::test]
    async fn a_command_that_ends_in_time_gives_its_output() {
        let output = output_within("sh", &["-c", "printf hello"], &[], Duration::from_secs(5))
            .await
            .expect("the command ends in time")
            .expect("sh starts");
        assert!(output.status.success());
        assert_eq!(output.stdout, b"hello");
    }

    #[test]
    fn docker_is_asked_for_its_version_without_starting_plugins() {
        assert_eq!(
            daemon_version_args("docker"),
            ["version", "--format", "{{.Server.Version}}"]
        );
        assert_eq!(
            daemon_version_args("/opt/homebrew/bin/docker"),
            ["version", "--format", "{{.Server.Version}}"]
        );
    }

    #[test]
    fn another_runtime_keeps_its_info_call() {
        assert_eq!(
            daemon_version_args("podman"),
            ["info", "--format", "{{.ServerVersion}}"]
        );
    }
}
