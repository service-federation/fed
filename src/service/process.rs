use super::{BaseService, LogCapture, OutputMode, ServiceManager, Status};
use crate::config::Service as ServiceConfig;
use crate::error::{Error, Result, validate_pid, validate_pid_for_check};
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use nix::sys::signal::{self, Signal, killpg};
use parking_lot::RwLock;
use std::collections::HashMap;
use std::process::Stdio;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::process::{Child, Command};

/// Health check cache TTL: 500ms - short enough to be responsive but reduces load
const HEALTH_CACHE_TTL: Duration = Duration::from_millis(500);

fn log_writer_executable() -> std::io::Result<std::path::PathBuf> {
    let current = std::env::current_exe()?;
    // A test harness cannot dispatch the internal log-writer subcommand: it
    // reads `log-writer` as a test filter, runs nothing and exits, and the
    // service's output goes nowhere. Use the `fed` binary Cargo built next to it.
    if let Some(artifacts) = test_harness_artifact_dir(&current) {
        let binary = artifacts.join(format!("fed{}", std::env::consts::EXE_SUFFIX));
        if binary.is_file() {
            return Ok(binary);
        }
        return Err(std::io::Error::new(
            std::io::ErrorKind::NotFound,
            format!(
                "fed log writer executable not found at {}",
                binary.display()
            ),
        ));
    }
    Ok(current)
}

/// The `target/<profile>` directory of a Cargo test harness, or `None` for
/// anything else (an installed `fed`, wherever it lives).
///
/// Cargo has two layouts. Before its build-dir change a harness sits at
/// `target/<profile>/deps/<name>-<hash>`. After it, at
/// `target/<profile>/build/<package>/<hash>/out/<name>-<hash>`, while the
/// `fed` binary stays at `target/<profile>/fed`. Recognising only the first
/// made every unit test that reads a service log fail on current stable Rust.
fn test_harness_artifact_dir(exe: &std::path::Path) -> Option<&std::path::Path> {
    let parent = exe.parent()?;
    match parent.file_name()?.to_str()? {
        "deps" => parent.parent(),
        "out" => {
            let build = parent.parent()?.parent()?.parent()?;
            if build.file_name()? == "build" {
                build.parent()
            } else {
                None
            }
        }
        _ => None,
    }
}

/// Synchronous mutex for fields that are never held across await points.
/// Uses parking_lot for better performance in uncontended cases.
///
/// This type alias makes it explicit that we're using a synchronous mutex
/// (parking_lot) rather than an async mutex (tokio::sync::Mutex), which
/// is important for understanding the concurrency model.
type SyncMutex<T> = parking_lot::Mutex<T>;

/// Process-based service manager
///
/// # Mutex Type Selection
///
/// This struct deliberately uses different mutex types based on access patterns:
///
/// - **`parking_lot::RwLock`/`Mutex`**: For synchronous, CPU-bound operations that
///   never cross `.await` boundaries. These are faster for short critical sections.
///
/// - **`tokio::sync::Mutex`**: For async operations that may hold the lock across
///   `.await` points. Using parking_lot here would block the tokio runtime.
///
/// This design prevents deadlocks while maximizing performance.
pub struct ProcessService {
    name: String,
    /// Service state (status, environment, work_dir).
    /// Uses parking_lot::RwLock - access is brief and synchronous.
    base: Arc<RwLock<BaseService>>,
    config: ServiceConfig,
    /// Child process handle.
    /// Uses tokio::sync::Mutex - operations (wait, kill) are async.
    process: Arc<tokio::sync::Mutex<Option<Child>>>,
    /// Output capture mode.
    output_mode: OutputMode,
    /// Process ID for signal operations.
    /// Uses SyncMutex (parking_lot::Mutex) - quick synchronous access, never held across await.
    pid: Arc<SyncMutex<Option<u32>>>,
    /// Process group created for the service. Unlike `pid`, this remains a
    /// usable ownership handle when a launcher exits but descendants survive.
    process_group_id: Arc<SyncMutex<Option<u32>>>,
    /// Log capture and management (encapsulates log buffer, file path, tasks, and shutdown).
    log_capture: LogCapture,
    logging: crate::config::LoggingConfig,
    /// Cached health check result with timestamp.
    /// Uses tokio::sync::Mutex - serializes async health checks to prevent duplicate work.
    health_cache: Arc<tokio::sync::Mutex<(Option<bool>, Instant)>>,
    /// Grace period for graceful shutdown before SIGKILL
    grace_period: Duration,
    /// When the process was started (used to detect PID reuse in detached stop)
    started_at: Arc<SyncMutex<Option<DateTime<Utc>>>>,
    /// Run this service in fed's terminal, with fed waiting for it
    /// (`fed start -i`). See [`Self::run_in_foreground`].
    foreground: bool,
    hosted: bool,
    host_pid: Option<u32>,
    attach_socket: Option<std::path::PathBuf>,
}

impl ProcessService {
    pub fn new(
        name: String,
        config: ServiceConfig,
        environment: HashMap<String, String>,
        work_dir: String,
        output_mode: OutputMode,
        log_file_path: Option<std::path::PathBuf>,
    ) -> Self {
        let grace_period = config.get_grace_period();
        Self {
            name: name.clone(),
            base: Arc::new(RwLock::new(BaseService::new(
                name.clone(),
                environment,
                work_dir,
            ))),
            config,
            process: Arc::new(tokio::sync::Mutex::new(None)),
            output_mode,
            pid: Arc::new(SyncMutex::new(None)),
            process_group_id: Arc::new(SyncMutex::new(None)),
            log_capture: LogCapture::new(name, log_file_path, output_mode),
            logging: crate::config::LoggingConfig::default(),
            health_cache: Arc::new(tokio::sync::Mutex::new((None, Instant::now()))),
            grace_period,
            started_at: Arc::new(SyncMutex::new(None)),
            foreground: false,
            hosted: false,
            host_pid: None,
            attach_socket: None,
        }
    }

    pub fn with_logging(mut self, logging: crate::config::LoggingConfig) -> Self {
        self.logging = logging;
        self.log_capture.set_logging(logging);
        self
    }

    /// Run this service in the foreground: inherited stdio, no log capture,
    /// no crash window, and its own process group made the terminal's
    /// foreground group (see the `foreground` module).
    ///
    /// Expects [`OutputMode::Passthrough`], which is what gives it inherited
    /// stdio and an inert [`LogCapture`].
    pub fn run_in_foreground(mut self) -> Self {
        self.foreground = true;
        self
    }

    pub fn run_hosted(mut self) -> Self {
        self.hosted = true;
        self
    }

    pub fn restore_host(
        &mut self,
        host_pid: Option<u32>,
        socket: Option<std::path::PathBuf>,
        process_group_id: Option<u32>,
        started_at: DateTime<Utc>,
    ) {
        self.host_pid = host_pid;
        self.attach_socket = socket;
        if host_pid.is_some() {
            *self.started_at.lock() = Some(started_at);
            *self.process_group_id.lock() = process_group_id;
            if self.base.read().status == Status::Stopped {
                self.base.write().set_status(Status::Failing);
            }
        }
    }

    #[cfg(unix)]
    async fn start_hosted(&mut self) -> Result<()> {
        let spec =
            {
                let base = self.base.read();
                let work_dir = std::path::PathBuf::from(&base.work_dir);
                crate::attach::launch::LaunchSpec {
                    service: self.name.clone(),
                    command: self
                        .config
                        .process
                        .clone()
                        .ok_or_else(|| Error::Config("No process command specified".into()))?,
                    cwd: self
                        .config
                        .cwd
                        .as_ref()
                        .map(|cwd| work_dir.join(cwd))
                        .unwrap_or_else(|| work_dir.clone()),
                    environment: base.environment.clone(),
                    log_path: self.log_capture.log_file_path().cloned().ok_or_else(|| {
                        Error::Config("Hosted service requires a log file".into())
                    })?,
                    logging: self.logging,
                    socket_path: crate::fed_dir::attach_socket_path(&work_dir, &self.name),
                    work_dir,
                    resources: self.config.resources.clone(),
                }
            };
        *self.started_at.lock() = Some(Utc::now());
        *self.health_cache.lock().await = (None, Instant::now());
        match super::hosted::launch(&spec).await {
            Ok((pid, host_pid)) => {
                *self.pid.lock() = Some(pid);
                *self.process_group_id.lock() = Some(pid);
                self.host_pid = Some(host_pid);
                self.attach_socket = Some(spec.socket_path);
                self.base.write().set_status(Status::Running);
                Ok(())
            }
            Err(error) => {
                let mut base = self.base.write();
                base.set_error(error.to_string());
                base.set_status(Status::Failing);
                Err(error)
            }
        }
    }

    async fn reap_host(&mut self) {
        #[cfg(unix)]
        {
            let started_at = self.started_at.lock().unwrap_or_else(Utc::now);
            let work_dir = std::path::PathBuf::from(&self.base.read().work_dir);
            super::hosted::reap_host(
                &self.name,
                self.host_pid,
                self.attach_socket.as_deref(),
                started_at,
                &work_dir,
            )
            .await;
        }
        self.host_pid = None;
        self.attach_socket = None;
    }

    /// Restore PID from state (used when reattaching to detached processes)
    pub fn set_pid(&self, pid: u32) {
        self.set_pid_with_start_time(pid, None);
    }

    /// Restore PID from state with a known start time (used when reattaching to detached processes).
    /// The start time enables PID reuse detection during stop.
    pub fn set_pid_with_start_time(&self, pid: u32, started_at: Option<DateTime<Utc>>) {
        if let Err(e) = self.validate_and_store_pid(pid) {
            tracing::error!("Failed to restore PID for '{}': {}", self.name, e);
            return;
        }
        *self.started_at.lock() = started_at;
        // Also set status to Running since we're restoring an existing process
        let mut base = self.base.write();
        base.set_status(Status::Running);
    }

    /// Validates that a PID can be safely converted to i32 for Unix signal operations
    /// Returns an error if PID exceeds i32::MAX
    fn validate_and_store_pid(&self, pid: u32) -> Result<()> {
        if pid > i32::MAX as u32 {
            return Err(Error::Validation(format!(
                "Service '{}': PID {} exceeds i32::MAX, cannot be used for signal operations on this platform",
                self.name, pid
            )));
        }
        if pid == 0 {
            return Err(Error::Validation(format!(
                "Service '{}': PID cannot be 0",
                self.name
            )));
        }
        *self.pid.lock() = Some(pid);
        *self.process_group_id.lock() =
            Self::get_process_group(pid).map(|process_group| process_group.as_raw() as u32);
        Ok(())
    }

    async fn spawn_process(&self) -> Result<Child> {
        let process_cmd = self
            .config
            .process
            .as_ref()
            .ok_or_else(|| Error::Config("No process command specified".to_string()))?;

        // Extract values from base lock before any async operations
        let (work_dir, environment, service_name) = {
            let base = self.base.read();
            let work_dir = if let Some(ref cwd) = self.config.cwd {
                // Check if cwd is already an absolute path
                let cwd_path = std::path::Path::new(cwd);
                if cwd_path.is_absolute() {
                    cwd.clone()
                } else {
                    format!("{}/{}", base.work_dir, cwd)
                }
            } else {
                base.work_dir.clone()
            };
            (work_dir, base.environment.clone(), base.name.clone())
        };

        tracing::debug!(
            "Spawning process for '{}' in work_dir: {:?}, command: {:?}, output_mode: {}",
            service_name,
            work_dir,
            process_cmd,
            self.output_mode
        );

        let mut cmd = Command::new("/bin/bash");

        // NOTE: We do NOT shell-escape the process command here because:
        // 1. The command comes from the fed config (trusted)
        // 2. We pass it to bash -c which expects a shell command string to parse
        // 3. Shell-escaping would break commands with quotes/args (e.g., `echo "hello"`
        //    becomes `'echo "hello"'` which bash treats as a literal filename)
        //
        // The config file is the trust boundary - if an attacker can modify it,
        // they already have write access to the project.
        //
        // In File mode (below), there's nothing to escape at all: process_cmd and
        // the log path are never string-interpolated into the wrapper script's
        // text. They're forwarded as the wrapper's own positional parameters
        // (`"$1"`, `"$2"`), which bash substitutes as opaque, single-word values
        // with no re-tokenization. That's what makes embedded quotes, `$VAR`
        // references, backticks, and newlines in the user's command (or a log
        // path containing spaces) safe regardless of content: a literal `'` in
        // either value is just a character in a string by the time it's used —
        // there's no surrounding wrapper quoting left for it to prematurely
        // close, because the wrapper text containing quote characters is 100%
        // static and never contains any of the user's data.

        // In File mode, wrap command with nohup to truly detach from terminal
        if self.output_mode.is_file() {
            let log_settings = self.logging;
            let log_path = self
                .log_capture
                .log_file_path()
                .ok_or_else(|| Error::Config("File output requires a service log path".into()))?;
            // Fail startup while the caller can still report an I/O error.
            crate::log_rotation::RotatingWriter::open(log_path.clone(), log_settings).map_err(
                |error| {
                    Error::Filesystem(format!(
                        "opening service log {}: {error}",
                        log_path.display()
                    ))
                },
            )?;
            // PID Capture Strategy:
            // The inner bash first prints its own PID ($$) to stdout, then redirects stdout/stderr
            // to the log file. This ensures we capture the PID of the actual long-running process,
            // not a wrapper shell that might exit immediately.
            //
            // Previous approaches using 'exec $cmd' failed because exec only replaces the shell
            // with the FIRST command in a multi-line script. When that command terminates,
            // the shell exits and we capture a stale PID.
            //
            // This approach works correctly for all cases:
            // - Single-line commands (e.g., sleep 300)
            // - Multi-line scripts (e.g., YAML | blocks with multiple commands)
            // - Commands with output that needs logging
            //
            // The final step execs `bash -c "$1"` rather than the user's command
            // directly: `bash -c` runs its *entire* string argument as a script
            // (not just the first line), so multi-line scripts are unaffected,
            // and `exec` still preserves the PID captured by `echo $$` across the
            // replacement (it replaces the process image, not the process).

            // Bash prints its PID, redirects I/O, then execs the user's command
            // (forwarded as "$1") as its entire script.
            // Note: The PGID may differ from the PID due to how nohup/backgrounding works.
            // The stop() method looks up the actual PGID to ensure all children are killed.
            // Process substitution keeps the service PID unchanged. The
            // fed sink leaves the service process group and drains to EOF.
            let outer_script = r#"nohup bash -c 'echo $$; exec 1> >( "$3" log-writer "$2" "$4" "$5" ) 2>&1; exec bash -c "$1"' bash-wrapper "$1" "$2" "$3" "$4" "$5" &"#;

            cmd.arg("-ec")
                .arg(outer_script)
                .arg("fed-service") // $0 for the outer script, cosmetic (shows in error messages)
                .arg(process_cmd); // $1 for the outer script
            cmd.arg(log_path) // $2, native path bytes
                .arg(log_writer_executable()?) // $3
                .arg(log_settings.max_size.to_string()) // $4
                .arg(log_settings.max_files.to_string()); // $5
        } else {
            // Non-detached: hand bash the command as written. For a single
            // simple command bash execs it in place, so the PID fed tracks
            // is the real program. Anything else (`a && b`, pipelines,
            // multi-line scripts) keeps bash as the parent; stop() signals
            // the process group, so its children go with it. fed used to
            // prefix single-line commands with `exec` itself, which turned
            // `mkdir -p data && cargo run` into an exec of mkdir alone:
            // the rest of the line never ran and the service exited 0 at
            // once.
            cmd.arg("-ec").arg(process_cmd);
        }

        cmd.current_dir(&work_dir)
            .envs(&environment)
            // Markers for the recursion check in main.rs. Service name
            // is identity for the error message; workspace path lets
            // the child fed distinguish same-workspace recursion (real
            // problem) from cross-workspace invocation (legitimate).
            .env("FED_SPAWNED_BY_SERVICE", &service_name)
            .env("FED_SPAWNED_FROM_WORKSPACE", &work_dir);

        // Configure stdio based on output mode
        match self.output_mode {
            OutputMode::File => {
                // File mode: capture stdout to read the background PID
                cmd.stdout(Stdio::piped())
                    .stderr(Stdio::null())
                    .stdin(Stdio::null());
            }
            OutputMode::Captured => {
                // Captured mode: capture logs via pipes to memory buffer
                cmd.stdout(Stdio::piped()).stderr(Stdio::piped());
            }
            OutputMode::Passthrough => {
                // Passthrough mode: inherit parent's stdio for direct visibility
                cmd.stdout(Stdio::inherit())
                    .stderr(Stdio::inherit())
                    .stdin(Stdio::inherit());
            }
        }

        cmd.kill_on_drop(false) // Don't kill on drop to support detach mode
            .process_group(0); // Create new process group for proper signal handling

        // The foreground service's group becomes the terminal's foreground
        // group before exec, so its first tty read never stops it with
        // SIGTTIN and Ctrl+C reaches it rather than fed.
        if self.foreground
            && let Some(tty) = super::foreground::controlling_tty()
        {
            // SAFETY: the closure only changes a signal disposition and the
            // terminal's foreground group, both async-signal-safe.
            unsafe {
                cmd.pre_exec(move || super::foreground::claim_terminal_in_child(tty));
            }
        }

        // Apply resource limits on Unix systems
        #[cfg(unix)]
        if let Some(ref resources) = self.config.resources {
            // CRITICAL: Parse ALL resource limits BEFORE fork() to ensure async-signal-safety.
            // String parsing (parse_memory_to_bytes) is NOT async-signal-safe and must happen here.
            let mut parsed_limits = resource_limits::ParsedResourceLimits::from_config(resources);

            // Validate limits against system hard limits BEFORE fork.
            // If limits exceed the hard limit, they will be capped and warnings logged.
            let validation = parsed_limits.validate_against_system();

            // Log warnings for any capped limits so users understand what happened
            if let Some(resource_limits::LimitValidationResult::Capped {
                requested,
                hard_limit,
            }) = validation.memory
            {
                tracing::warn!(
                    "Service '{}': Requested memory limit {} exceeds system hard limit {}, capping to hard limit",
                    service_name,
                    resource_limits::format_bytes(requested),
                    resource_limits::format_bytes(hard_limit)
                );
            }

            if let Some(resource_limits::LimitValidationResult::Capped {
                requested,
                hard_limit,
            }) = validation.nofile
            {
                tracing::warn!(
                    "Service '{}': Requested nofile limit {} exceeds system hard limit {}, capping to hard limit",
                    service_name,
                    requested,
                    hard_limit
                );
            }

            #[cfg(target_os = "linux")]
            if let Some(resource_limits::LimitValidationResult::Capped {
                requested,
                hard_limit,
            }) = validation.pids
            {
                tracing::warn!(
                    "Service '{}': Requested pids limit {} exceeds system hard limit {}, capping to hard limit",
                    service_name,
                    requested,
                    hard_limit
                );
            }

            // SAFETY: pre_exec is unsafe because the closure runs after fork() but before
            // exec() in the child of what is, in fed, always a multithreaded process — a
            // thread other than the one that forked may hold the allocator lock, and the
            // child can never release it, so allocating here can deadlock the child.
            // `parsed_limits` holds only pre-resolved Copy values (all string parsing
            // happened earlier, in `from_config`), and `apply()` (see its doc comment)
            // avoids `format!`/`eprintln!`/`std::io::stderr()` in favor of a raw
            // `libc::write` of a `'static` byte string on its error paths. POSIX does not
            // list `setrlimit` itself as async-signal-safe, so this relies on it behaving
            // as a plain syscall on the platforms fed supports (Linux, macOS), not on a
            // formal guarantee.
            //
            // See: https://man7.org/linux/man-pages/man7/signal-safety.7.html
            unsafe {
                #[allow(unused_imports)]
                use std::os::unix::process::CommandExt;
                cmd.pre_exec(move || parsed_limits.apply());
            }
        }

        let mut child = cmd.spawn().map_err(|e| {
            tracing::error!(
                "Failed to spawn process for '{}': {} (work_dir: {:?})",
                service_name,
                e,
                work_dir
            );
            Error::ServiceStartFailed(service_name.clone(), e.to_string())
        })?;

        // Spawn log capture tasks only in Captured mode.
        // In File mode, we need stdout to read the background PID first.
        // In Passthrough mode, output goes directly to parent (no capture needed).
        if self.output_mode.is_captured() {
            self.log_capture
                .spawn_capture_tasks(child.stdout.take(), child.stderr.take())
                .await;
        }

        Ok(child)
    }
}

#[async_trait]
impl ServiceManager for ProcessService {
    #[tracing::instrument(skip(self), fields(service.name = %self.name))]
    async fn start(&mut self) -> Result<()> {
        {
            let mut base = self.base.write();
            if base.status == Status::Running || base.status == Status::Healthy {
                return Ok(());
            }
            base.set_status(Status::Starting);
        }

        // Note: Install command is handled by orchestrator.run_install_if_needed()
        // before calling start(). Don't duplicate that logic here.

        if let Some(cwd) = &self.config.cwd {
            let dir = std::path::Path::new(&self.base.read().work_dir).join(cwd);
            if let Some(problem) = crate::fsutil::missing_working_dir(&dir) {
                self.base.write().set_status(Status::Failing);
                return Err(Error::ServiceStartFailed(self.name.clone(), problem));
            }
        }

        #[cfg(unix)]
        if self.hosted && !self.foreground {
            return self.start_hosted().await;
        }

        // Start the process
        let mut child = self.spawn_process().await?;

        // Record start time for PID reuse detection in detached stop
        *self.started_at.lock() = Some(Utc::now());

        if self.output_mode.is_file() {
            // In File mode: Read the background PID from stdout
            if let Some(stdout) = child.stdout.take() {
                use tokio::io::AsyncBufReadExt;
                let mut reader = tokio::io::BufReader::new(stdout);
                let mut pid_str = String::new();

                // Read PID with timeout - the wrapper script should print the PID immediately
                // after spawning the process, so 3s is more than enough
                let read_result =
                    tokio::time::timeout(Duration::from_secs(3), reader.read_line(&mut pid_str))
                        .await;

                match read_result {
                    Ok(Ok(bytes_read)) => {
                        tracing::debug!(
                            "Read {} bytes from stdout for '{}': '{}'",
                            bytes_read,
                            self.name,
                            pid_str.trim()
                        );
                        if let Ok(bg_pid) = pid_str.trim().parse::<u32>() {
                            if let Err(e) = self.validate_and_store_pid(bg_pid) {
                                tracing::error!(
                                    "Invalid PID {} for '{}': {}",
                                    bg_pid,
                                    self.name,
                                    e
                                );
                            } else {
                                tracing::debug!(
                                    "Captured and stored background PID {} for '{}'",
                                    bg_pid,
                                    self.name
                                );
                            }
                        } else {
                            tracing::warn!(
                                "Failed to parse background PID for '{}': got '{}'",
                                self.name,
                                pid_str.trim()
                            );
                        }
                    }
                    Ok(Err(e)) => {
                        tracing::warn!("Failed to read background PID for '{}': {}", self.name, e);
                    }
                    Err(_) => {
                        tracing::warn!(
                            "Timeout reading background PID for '{}' - process may be slow to start",
                            self.name
                        );
                    }
                }
            }

            // Wait for bash wrapper to exit
            let _ = child.wait().await;

            // DX improvement: In detached mode, wait briefly and check if process crashed
            // This catches immediate startup failures (missing env vars, syntax errors, etc.)
            tokio::time::sleep(Duration::from_millis(500)).await;

            let is_alive = self.health().await.unwrap_or(false);
            if !is_alive {
                // Process crashed during startup - read logs from file
                let log_preview = if let Some(log_path) = self.log_capture.log_file_path() {
                    match crate::log_rotation::tail(log_path, self.logging, 15) {
                        Ok(last_lines) => {
                            if last_lines.is_empty() {
                                format!(
                                    "Log file is empty (process may have crashed before writing \
                                     output).\n\nNote: background services have no stdin. A \
                                     process that waits for terminal input, such as a shell or a \
                                     REPL, exits as soon as 'fed start' launches it.\n\
                                     Run it in the foreground with: fed start -i {}",
                                    self.name
                                )
                            } else {
                                format!(
                                    "Last {} lines from logs:\n{}",
                                    last_lines.len(),
                                    last_lines.join("\n")
                                )
                            }
                        }
                        Err(_) => "Could not read log file".to_string(),
                    }
                } else {
                    "No log file available".to_string()
                };

                let error_msg = format!(
                    "Service '{}' crashed immediately after starting.\n\n{}",
                    self.name, log_preview
                );

                // Store error message for visibility
                {
                    let mut base = self.base.write();
                    base.set_error(error_msg.clone());
                    base.set_status(Status::Failing);
                }

                return Err(Error::ServiceStartFailed(self.name.clone(), error_msg));
            }
        } else {
            // In interactive mode: Store Child for log capture and proper cleanup
            // Also store PID
            if let Some(pid) = child.id()
                && let Err(e) = self.validate_and_store_pid(pid)
            {
                tracing::error!("Invalid PID {} for '{}': {}", pid, self.name, e);
            }
            *self.process.lock().await = Some(child);
        }

        {
            let mut base = self.base.write();
            base.set_status(Status::Running);
        }

        // DX improvement: Wait briefly to catch immediate crashes and capture startup logs
        // This helps detect processes that fail within the first few hundred milliseconds
        // (Only in Captured/Passthrough modes - File mode has its own crash detection above)
        if !self.output_mode.is_file() && !self.foreground {
            tokio::time::sleep(Duration::from_millis(300)).await;

            // Check if the process is still alive
            let is_alive = self.health().await.unwrap_or(false);
            if !is_alive {
                // Process crashed during startup - capture logs for error reporting
                let logs = self
                    .logs(Some(super::FAILURE_OUTPUT_LINES))
                    .await
                    .unwrap_or_default();
                let log_preview = super::failure_output_preview(&logs).unwrap_or_else(|| {
                    "No logs captured (process may have crashed too quickly)".to_string()
                });

                let error_msg = format!("Process crashed during startup. {}", log_preview);

                // Store error message for visibility
                {
                    let mut base = self.base.write();
                    base.set_error(error_msg.clone());
                }

                return Err(Error::ServiceStartFailed(self.name.clone(), error_msg));
            }
        }

        Ok(())
    }

    #[tracing::instrument(skip(self), fields(service.name = %self.name))]
    async fn stop(&mut self) -> Result<()> {
        {
            let mut base = self.base.write();
            if base.status == Status::Stopped && self.host_pid.is_none() {
                return Ok(());
            }
            base.set_status(Status::Stopping);
        }

        // If we have a Child handle (interactive mode), use it for clean shutdown
        let process_handle = Arc::clone(&self.process);
        let mut process = process_handle.lock().await;
        if let Some(child) = process.as_mut() {
            if let Some(raw_pid) = child.id() {
                // Validate PID: rejects 0, 1, and values > i32::MAX
                let pid = validate_pid(raw_pid, &self.name)?;

                // Send SIGTERM to process group first, fall back to individual process
                // Use killpg() for process group signaling (more explicit than negative PID)
                let signal_result =
                    killpg(pid, Signal::SIGTERM).or_else(|_| signal::kill(pid, Signal::SIGTERM));

                if signal_result.is_ok() {
                    // Wait for graceful shutdown using configured grace period
                    match tokio::time::timeout(self.grace_period, child.wait()).await {
                        Ok(Ok(_)) => {
                            tracing::debug!("Process {} exited gracefully", self.name);
                        }
                        Ok(Err(e)) => {
                            tracing::warn!("Error waiting for process {}: {}", self.name, e);
                            let _ = killpg(pid, Signal::SIGKILL)
                                .or_else(|_| signal::kill(pid, Signal::SIGKILL));
                            let _ =
                                tokio::time::timeout(Duration::from_secs(2), child.wait()).await;
                        }
                        Err(_) => {
                            tracing::warn!(
                                "Process {} did not exit after SIGTERM (grace period: {:?}), sending SIGKILL",
                                self.name,
                                self.grace_period
                            );
                            let _ = killpg(pid, Signal::SIGKILL)
                                .or_else(|_| signal::kill(pid, Signal::SIGKILL));
                            let _ =
                                tokio::time::timeout(Duration::from_secs(2), child.wait()).await;
                        }
                    }
                }
            }
            *process = None;
        } else {
            // Detached mode - only have a PID, no Child handle
            drop(process);

            let pid_opt = *self.pid.lock();
            if let Some(pid_val) = pid_opt {
                // Validate PID: rejects 0, 1, and values > i32::MAX
                let pid = validate_pid(pid_val, &self.name)?;

                // Check for PID reuse before sending signals to avoid killing the wrong process
                let started_at = *self.started_at.lock();
                if let Some(expected_start) = started_at
                    && !crate::error::validate_pid_start_time(pid_val, expected_start)
                {
                    tracing::warn!(
                        "PID {} for service '{}' was reused by another process, skipping kill",
                        pid_val,
                        self.name
                    );
                    *self.pid.lock() = None;
                    *self.process_group_id.lock() = None;

                    self.reap_host().await;

                    // Shutdown log capture tasks
                    self.log_capture.shutdown().await;
                    *self.health_cache.lock().await = (None, Instant::now());

                    let mut base = self.base.write();
                    base.set_status(Status::Stopped);
                    return Ok(());
                }

                // Try to get the actual process group ID (PGID) of the process.
                // This is important because the PGID may differ from the PID if the process
                // was reparented or created without setsid. Using the correct PGID ensures
                // we kill all child processes, not just the leader.
                let pgid = self
                    .process_group_id
                    .lock()
                    .and_then(|stored| validate_pid(stored, &self.name).ok())
                    .or_else(|| Self::get_process_group(pid_val))
                    .unwrap_or(pid);

                // Send SIGTERM to process group first
                let signal_result = killpg(pgid, Signal::SIGTERM);
                let signal_result = if signal_result.is_err() {
                    // Process group kill failed, try individual process
                    tracing::debug!(
                        "killpg failed for PGID {} (service: {}), trying individual PID",
                        pgid.as_raw(),
                        self.name
                    );
                    signal::kill(pid, Signal::SIGTERM)
                } else {
                    signal_result
                };

                if signal_result.is_ok() {
                    let hosted = self.host_pid.is_some();
                    let still_running = || {
                        if hosted {
                            killpg(pgid, None).is_ok()
                        } else {
                            crate::error::process_runs(pid)
                        }
                    };
                    // Poll for process exit using configured grace period
                    let poll_interval = Duration::from_millis(100);
                    let poll_count =
                        (self.grace_period.as_millis() / poll_interval.as_millis()).max(1) as u64;
                    for _ in 0..poll_count {
                        tokio::time::sleep(poll_interval).await;
                        if !still_running() {
                            break;
                        }
                    }

                    // If still running, send SIGKILL to process group
                    if still_running() {
                        tracing::warn!(
                            "Process {} did not exit after SIGTERM (grace period: {:?}), sending SIGKILL",
                            self.name,
                            self.grace_period
                        );
                        let _ = killpg(pgid, Signal::SIGKILL)
                            .or_else(|_| signal::kill(pid, Signal::SIGKILL));
                        tokio::time::sleep(Duration::from_millis(500)).await;
                    }
                } else {
                    tracing::warn!(
                        "Failed to send signal to PID {} (service: {})",
                        pid_val,
                        self.name
                    );
                }

                *self.pid.lock() = None;
                *self.process_group_id.lock() = None;
            }
        }
        self.reap_host().await;

        // Shutdown log capture tasks
        self.log_capture.shutdown().await;

        // Clear health check cache to prevent stale "healthy" status after stop
        *self.health_cache.lock().await = (None, Instant::now());

        {
            let mut base = self.base.write();
            base.set_status(Status::Stopped);
        }

        Ok(())
    }

    async fn kill(&mut self) -> Result<()> {
        // Immediate SIGKILL without SIGTERM first (unlike stop())
        {
            let mut base = self.base.write();
            if base.status == Status::Stopped && self.host_pid.is_none() {
                return Ok(());
            }
            base.set_status(Status::Stopping);
        }

        let mut pid_opt = *self.pid.lock();
        if self.host_pid.is_some()
            && let (Some(pid), Some(started_at)) = (pid_opt, *self.started_at.lock())
            && !crate::error::validate_pid_start_time(pid, started_at)
        {
            pid_opt = None;
        }

        if let Some(pid_val) = pid_opt {
            // Validate PID: rejects 0, 1, and values > i32::MAX
            let pid = validate_pid(pid_val, &self.name)?;

            // Send SIGKILL immediately (no SIGTERM first). File-mode launchers
            // are not necessarily their process-group leader, so prefer the
            // group captured while the launcher was alive.
            let pgid = self
                .process_group_id
                .lock()
                .and_then(|stored| validate_pid(stored, &self.name).ok())
                .unwrap_or(pid);
            let _ = killpg(pgid, Signal::SIGKILL).or_else(|_| signal::kill(pid, Signal::SIGKILL));

            // Brief wait for process to be reaped
            tokio::time::sleep(Duration::from_millis(50)).await;
        }

        // If we have a Child handle (interactive mode), wait for it to exit
        // IMPORTANT: Wait for child BEFORE clearing PID to ensure accurate state tracking
        let mut process = self.process.lock().await;
        if let Some(child) = process.as_mut() {
            let _ = child.wait().await;
        }
        *process = None;
        drop(process);

        // Now that the process is confirmed dead, clear PID
        *self.pid.lock() = None;
        *self.process_group_id.lock() = None;

        self.reap_host().await;

        // Shutdown log capture tasks
        self.log_capture.shutdown().await;

        // Clear health check cache to prevent stale "healthy" status after kill
        *self.health_cache.lock().await = (None, Instant::now());

        {
            let mut base = self.base.write();
            base.set_status(Status::Stopped);
        }

        Ok(())
    }

    async fn health(&self) -> Result<bool> {
        // Lock cache for the entire operation to serialize health checks.
        // This prevents multiple concurrent threads from all performing expensive
        // health checks when the cache expires.
        let mut cache = self.health_cache.lock().await;

        // Check if cached result is still valid
        if let (Some(result), timestamp) = *cache
            && timestamp.elapsed() < HEALTH_CACHE_TTL
        {
            return Ok(result);
        }

        // Cache expired or empty - perform actual health check while holding lock.
        // This serializes health checks but prevents duplicate work.
        let result = self.check_health_internal().await;

        // Update cache with new result
        if let Ok(healthy) = result {
            *cache = (Some(healthy), Instant::now());

            // Update status if process has exited - this ensures TUI sees the change immediately
            if !healthy {
                let current_status = self.base.read().status;
                if current_status == Status::Running || current_status == Status::Healthy {
                    let mut base = self.base.write();
                    base.set_status(Status::Failing);
                }
            }

            Ok(healthy)
        } else {
            result
        }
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

    fn name(&self) -> &str {
        &self.name
    }

    async fn logs(&self, tail: Option<usize>) -> Result<Vec<String>> {
        self.log_capture.read_logs(tail).await
    }

    fn log_file_path(&self) -> Option<&std::path::Path> {
        self.log_capture.log_file_path().map(|path| path.as_path())
    }

    fn get_pid(&self) -> Option<u32> {
        // Return stored PID (works for both detached and interactive mode)
        *self.pid.lock()
    }

    fn get_host_pid(&self) -> Option<u32> {
        self.host_pid
    }

    fn attach_socket(&self) -> Option<&std::path::Path> {
        self.attach_socket.as_deref()
    }

    async fn wait_foreground(&mut self) -> Result<std::process::ExitStatus> {
        if !self.foreground {
            return Err(Error::Validation(format!(
                "Service '{}' is not running in the foreground",
                self.name
            )));
        }

        // Taken out of the option: the child is reaped here, so a later
        // stop()/health() must fall back to the (now cleared) PID rather
        // than wait on an already-reaped handle.
        let child = self.process.lock().await.take();
        let Some(child) = child else {
            return Err(Error::Process(format!(
                "Service '{}' has no foreground process to wait for",
                self.name
            )));
        };
        let Some(pid) = child.id() else {
            return Err(Error::Process(format!(
                "Service '{}' foreground process has already exited",
                self.name
            )));
        };

        // A blocking wait with job control (see `super::foreground`), not
        // `child.wait()`: stops and continues have to be relayed between
        // the child and the shell. The tokio handle stays alive until the
        // wait is over so tokio never reaps the child underneath it.
        let tty = super::foreground::controlling_tty();
        let status = tokio::task::spawn_blocking(move || {
            super::foreground::wait_with_job_control(nix::unistd::Pid::from_raw(pid as i32), tty)
        })
        .await
        .map_err(|e| Error::Process(format!("Foreground wait task failed: {}", e)))?
        .map_err(|e| {
            Error::Process(format!(
                "Failed to wait for foreground service '{}': {}",
                self.name, e
            ))
        })?;
        drop(child);

        *self.pid.lock() = None;
        *self.process_group_id.lock() = None;
        self.base.write().set_status(Status::Stopped);

        Ok(status)
    }

    fn get_process_group_id(&self) -> Option<u32> {
        *self.process_group_id.lock()
    }

    fn get_last_error(&self) -> Option<String> {
        self.base.read().last_error.clone()
    }

    async fn get_resource_usage(&self) -> Option<super::ResourceUsage> {
        // Only query resources if we have a PID
        let pid = self.get_pid()?;

        // Query resource usage using platform-specific methods
        Some(super::ResourceUsage::query(pid).await)
    }

    fn as_any_mut(&mut self) -> &mut dyn std::any::Any {
        self
    }
}

// Private helper implementation for ProcessService
impl ProcessService {
    async fn check_health_internal(&self) -> Result<bool> {
        // DX improvement: In Captured/Passthrough mode, prefer Child handle check to properly detect defunct/zombie processes
        // Child::try_wait() is more reliable as it reaps zombies and detects actual process state
        if !self.output_mode.is_file() {
            let mut process = self.process.lock().await;
            if let Some(child) = process.as_mut() {
                // Check if process has exited (reaps zombie/defunct processes)
                match child.try_wait() {
                    Ok(Some(_status)) => return Ok(false), // Process exited
                    Ok(None) => return Ok(true),           // Still running
                    Err(_) => return Ok(false),            // Error checking status
                }
            }
        }

        // For File mode or when Child handle is unavailable, check PID
        // Improved approach: Use /proc/[pid]/status on Linux (container-safe), fallback to signal check
        let pid_val = *self.pid.lock(); // Extract value before await
        tracing::trace!(
            "Health check for '{}': stored PID = {:?}",
            self.name,
            pid_val
        );
        if let Some(pid_val) = pid_val {
            // Validate PID for read-only check (allows PID 1, rejects 0 and >i32::MAX)
            let Some(pid) = validate_pid_for_check(pid_val) else {
                tracing::error!("PID {} is invalid, cannot check health", pid_val);
                return Ok(false); // Treat as unhealthy
            };
            // First check if process exists with signal(0)
            if signal::kill(pid, None).is_err() {
                return Ok(false); // Process doesn't exist
            }

            // Process exists - check if it's defunct/zombie using /proc (most reliable, container-safe)
            #[cfg(target_os = "linux")]
            {
                let proc_status_path = format!("/proc/{}/status", pid_val);
                if let Ok(status_content) = tokio::fs::read_to_string(&proc_status_path).await {
                    // Look for "State:" line which contains single letter state code
                    for line in status_content.lines() {
                        if let Some(state) = line.strip_prefix("State:") {
                            // Format: "State:\tZ (zombie)" or "State:\tT (stopped)"
                            let state_char = state.trim_start().chars().next();
                            if let Some(state) = state_char {
                                match state {
                                    'Z' | 'T' | 'X' | 'x' => return Ok(false), // Zombie, stopped, or dead
                                    'R' | 'S' | 'D' | 'W' => return Ok(true), // Running, sleeping, disk sleep, paging
                                    _ => {} // Unknown state, continue with fallback
                                }
                            }
                            break;
                        }
                    }
                }
            }

            // Fallback to ps command only on non-Linux or if /proc unavailable
            #[cfg(not(target_os = "linux"))]
            {
                let output = tokio::process::Command::new("ps")
                    .args(["-p", &pid_val.to_string(), "-o", "stat="])
                    .output()
                    .await;

                if let Ok(output) = output
                    && output.status.success()
                {
                    let stat = String::from_utf8_lossy(&output.stdout).trim().to_string();
                    // Process state codes: Z = zombie, T = stopped
                    if stat.starts_with('Z') || stat.starts_with('T') {
                        return Ok(false); // Defunct/zombie or stopped
                    }
                    return Ok(true); // Process is alive and running
                }
            }

            // Fallback: if all checks pass (signal check succeeded), assume running
            return Ok(true);
        }

        Ok(false)
    }

    /// Get the process group ID (PGID) for a given PID.
    ///
    /// This is used for proper signal delivery in detached mode, where the PGID
    /// may differ from the PID if the process was reparented or started without setsid.
    #[cfg(unix)]
    fn get_process_group(pid: u32) -> Option<nix::unistd::Pid> {
        use nix::unistd::{Pid, getpgid};

        // Validate PID can be converted to i32 safely
        if pid == 0 || pid > i32::MAX as u32 {
            return None;
        }

        let nix_pid = Pid::from_raw(pid as i32);

        // getpgid() is a direct syscall wrapper - no subprocess overhead
        match getpgid(Some(nix_pid)) {
            Ok(pgid) => {
                // Validate PGID (must be > 0)
                if pgid.as_raw() <= 0 {
                    return None;
                }
                Some(pgid)
            }
            Err(e) => {
                tracing::debug!(
                    "Failed to get PGID for PID {}: {} (process may have exited)",
                    pid,
                    e
                );
                None
            }
        }
    }

    #[cfg(not(unix))]
    fn get_process_group(_pid: u32) -> Option<nix::unistd::Pid> {
        None
    }
}

#[cfg(unix)]
/// Helper functions for setting process resource limits on Unix systems
pub mod resource_limits {
    use crate::config::ResourceLimits;
    use nix::sys::resource::{Resource, getrlimit, setrlimit};

    /// Result of validating a single resource limit against system hard limits.
    #[derive(Debug, Clone, PartialEq, Eq)]
    pub enum LimitValidationResult {
        /// Requested value is within the system hard limit.
        Valid,
        /// Requested value exceeds hard limit and was capped.
        Capped {
            /// The originally requested limit value.
            requested: u64,
            /// The system hard limit that will be used instead.
            hard_limit: u64,
        },
        /// Could not determine system hard limit (e.g., getrlimit failed).
        Unknown,
    }

    /// Results of validating all resource limits against system hard limits.
    #[derive(Debug, Clone, Default)]
    pub struct ResourceLimitValidation {
        /// Validation result for memory limit (RLIMIT_AS).
        pub memory: Option<LimitValidationResult>,
        /// Validation result for pids limit (RLIMIT_NPROC) - Linux only.
        pub pids: Option<LimitValidationResult>,
        /// Validation result for nofile limit (RLIMIT_NOFILE).
        pub nofile: Option<LimitValidationResult>,
    }

    /// Pre-parsed resource limits containing only Copy types.
    ///
    /// Holding only `Copy` data is necessary but not sufficient for `pre_exec`
    /// use — see `apply()`'s doc comment for what else that requires of its
    /// own implementation.
    #[derive(Clone, Copy)]
    #[allow(dead_code)] // pids_limit is Linux-only, unused on macOS
    pub struct ParsedResourceLimits {
        /// Memory limit in bytes (RLIMIT_AS)
        pub memory_bytes: Option<u64>,
        /// Max number of processes/threads (RLIMIT_NPROC) - Linux only
        pub pids_limit: Option<u64>,
        /// Max open file descriptors (RLIMIT_NOFILE)
        pub nofile_limit: Option<u64>,
        /// Whether to strictly enforce limits (fail on error vs. warn)
        pub strict_limits: bool,
    }

    impl ParsedResourceLimits {
        /// Parse resource limits from config BEFORE fork().
        /// This performs all string parsing so the closure only needs to call setrlimit().
        pub fn from_config(resources: &ResourceLimits) -> Self {
            Self {
                memory_bytes: resources
                    .memory
                    .as_ref()
                    .and_then(|m| parse_memory_to_bytes(m)),
                pids_limit: resources.pids.map(|p| p as u64),
                nofile_limit: resources.nofile.map(|n| n as u64),
                strict_limits: resources.strict_limits,
            }
        }

        /// Validate requested limits against system hard limits.
        ///
        /// This method queries the current system hard limits using `getrlimit()` and
        /// compares them to the requested limits. If a requested limit exceeds the
        /// system hard limit, the limit is capped to the hard limit value.
        ///
        /// This validation should be called BEFORE fork() so that appropriate warnings
        /// can be logged. The `apply()` method will use the (potentially capped) values.
        ///
        /// # Returns
        ///
        /// A `ResourceLimitValidation` struct containing the validation result for each
        /// limit type. Each result indicates whether the limit was valid, capped, or
        /// could not be validated.
        pub fn validate_against_system(&mut self) -> ResourceLimitValidation {
            let mut validation = ResourceLimitValidation::default();

            // Validate memory limit (RLIMIT_AS - address space)
            if let Some(requested) = self.memory_bytes {
                validation.memory = Some(match getrlimit(Resource::RLIMIT_AS) {
                    Ok((_, hard)) => {
                        if requested > hard {
                            self.memory_bytes = Some(hard);
                            LimitValidationResult::Capped {
                                requested,
                                hard_limit: hard,
                            }
                        } else {
                            LimitValidationResult::Valid
                        }
                    }
                    Err(_) => LimitValidationResult::Unknown,
                });
            }

            // Validate nofile limit (RLIMIT_NOFILE - open file descriptors)
            if let Some(requested) = self.nofile_limit {
                validation.nofile = Some(match getrlimit(Resource::RLIMIT_NOFILE) {
                    Ok((_, hard)) => {
                        if requested > hard {
                            self.nofile_limit = Some(hard);
                            LimitValidationResult::Capped {
                                requested,
                                hard_limit: hard,
                            }
                        } else {
                            LimitValidationResult::Valid
                        }
                    }
                    Err(_) => LimitValidationResult::Unknown,
                });
            }

            // Validate pids limit (RLIMIT_NPROC - max processes) - Linux only
            #[cfg(target_os = "linux")]
            if let Some(requested) = self.pids_limit {
                validation.pids = Some(match getrlimit(Resource::RLIMIT_NPROC) {
                    Ok((_, hard)) => {
                        if requested > hard {
                            self.pids_limit = Some(hard);
                            LimitValidationResult::Capped {
                                requested,
                                hard_limit: hard,
                            }
                        } else {
                            LimitValidationResult::Valid
                        }
                    }
                    Err(_) => LimitValidationResult::Unknown,
                });
            }

            validation
        }

        /// Apply pre-parsed resource limits using setrlimit.
        ///
        /// If `strict_limits` is false (default), warns and continues on error.
        /// If `strict_limits` is true, returns error immediately on any setrlimit failure.
        ///
        /// Called from `pre_exec`, so this runs after `fork()` but before `exec()` in
        /// the child of what is, in `fed`, always a multithreaded process — a thread
        /// other than the one that forked may hold the allocator lock, and the child
        /// has no way to release it, so allocating here can deadlock the child.
        /// `setrlimit()` itself takes only pre-computed numeric values; its error
        /// paths used to call `format!` (allocates) and `eprintln!` (uses
        /// formatting machinery and, more importantly, acquires
        /// `std::io::stderr()`'s global reentrant lock, which another thread could
        /// hold at the moment of `fork()` and which the child can never release).
        /// They're replaced with a raw errno-to-`io::Error` conversion (no
        /// formatting) and a direct `libc::write(2, ...)` of a `'static` byte string
        /// (no allocation, no locking; a closed fd 2 just returns `EBADF`). This
        /// removes the known allocation/locking/stdio hazards; it is not a formal
        /// proof of async-signal-safety, since POSIX does not list `setrlimit`
        /// itself among the guaranteed-safe functions — this relies on it behaving
        /// as a plain syscall on the platforms fed supports (Linux, macOS).
        pub fn apply(self) -> std::io::Result<()> {
            // Set memory limit (RLIMIT_AS - address space)
            if let Some(bytes) = self.memory_bytes {
                apply_one(
                    Resource::RLIMIT_AS,
                    bytes,
                    bytes,
                    self.strict_limits,
                    b"fed: warning: failed to set memory limit\n",
                )?;
            }

            // Set max number of processes/threads (RLIMIT_NPROC)
            // Note: RLIMIT_NPROC is available on Linux but not all Unix systems
            #[cfg(target_os = "linux")]
            if let Some(limit) = self.pids_limit {
                apply_one(
                    Resource::RLIMIT_NPROC,
                    limit,
                    limit,
                    self.strict_limits,
                    b"fed: warning: failed to set pids limit\n",
                )?;
            }

            // Set max open file descriptors (RLIMIT_NOFILE)
            if let Some(limit) = self.nofile_limit {
                apply_one(
                    Resource::RLIMIT_NOFILE,
                    limit,
                    limit,
                    self.strict_limits,
                    b"fed: warning: failed to set nofile limit\n",
                )?;
            }

            Ok(())
        }
    }

    /// Set one resource limit, warning (non-strict) or failing (strict) on
    /// error. Soft and hard are taken separately — production always calls
    /// this with `soft == hard`, but tests use `soft > hard` to force a
    /// deterministic `EINVAL` regardless of the ambient hard limit or
    /// process privilege (unlike, say, requesting a value close to
    /// `RLIM_INFINITY`, which a sufficiently privileged process could
    /// legitimately satisfy).
    ///
    /// Called only from [`ParsedResourceLimits::apply`] — see that
    /// function's doc comment for the `pre_exec`/async-signal-safety
    /// constraints this must uphold.
    #[cfg(unix)]
    pub(super) fn apply_one(
        resource: Resource,
        soft: u64,
        hard: u64,
        strict: bool,
        warning: &'static [u8],
    ) -> std::io::Result<()> {
        if let Err(errno) = setrlimit(resource, soft, hard) {
            if strict {
                return Err(std::io::Error::from(errno));
            }
            // No format!/eprintln! here: format! allocates, and eprintln!
            // uses formatting machinery and, more importantly, acquires
            // std::io::stderr()'s global reentrant lock — not a safety
            // contract this close to fork(). `warning` is a
            // 'static byte string, and this calls libc::write directly
            // rather than nix::unistd::write (which needs fd 2 to still
            // be open, via BorrowedFd). A closed or invalid fd 2 just
            // makes the raw syscall return EBADF, which is ignored the
            // same as any other failure to warn.
            let _ = unsafe {
                nix::libc::write(
                    nix::libc::STDERR_FILENO,
                    warning.as_ptr().cast(),
                    warning.len(),
                )
            };
        }
        Ok(())
    }

    /// Parse memory string (e.g., "512m", "2g") to bytes
    ///
    /// Returns `None` for:
    /// - Invalid format or unrecognized suffix
    /// - Negative values
    /// - Values that would overflow u64
    pub fn parse_memory_to_bytes(memory: &str) -> Option<u64> {
        // Find where suffix starts using char_indices for UTF-8 safety
        // (chars().position() returns character index, not byte index)
        let suffix_start = memory
            .char_indices()
            .find(|(_, c)| !c.is_ascii_digit() && *c != '.')
            .map(|(byte_idx, _)| byte_idx)
            .unwrap_or(memory.len());

        let num_part = &memory[..suffix_start];
        let suffix = &memory[suffix_start..];

        // Parse numeric part
        let value: f64 = num_part.parse().ok()?;

        // Reject negative values (would produce undefined behavior when cast to u64)
        if value < 0.0 {
            return None;
        }

        // Convert based on suffix
        let bytes = match suffix.to_lowercase().as_str() {
            "" | "b" => value,
            "k" | "kb" => value * 1024.0,
            "m" | "mb" => value * 1024.0 * 1024.0,
            "g" | "gb" => value * 1024.0 * 1024.0 * 1024.0,
            "t" | "tb" => value * 1024.0 * 1024.0 * 1024.0 * 1024.0,
            _ => return None,
        };

        // Check for overflow before casting (u64::MAX is ~18.4 exabytes)
        if bytes > u64::MAX as f64 {
            return None;
        }

        Some(bytes as u64)
    }

    /// Format a byte count as a human-readable string (e.g., "512.0 MB", "2.5 GB").
    ///
    /// This function converts raw byte counts into human-friendly formats,
    /// using binary prefixes (KiB, MiB, GiB, TiB) for consistency with
    /// how memory is typically measured in computing contexts.
    ///
    /// # Examples
    ///
    /// ```ignore
    /// assert_eq!(format_bytes(1024), "1.0 KB");
    /// assert_eq!(format_bytes(1024 * 1024), "1.0 MB");
    /// assert_eq!(format_bytes(2 * 1024 * 1024 * 1024), "2.0 GB");
    /// ```
    pub fn format_bytes(bytes: u64) -> String {
        const KB: u64 = 1024;
        const MB: u64 = KB * 1024;
        const GB: u64 = MB * 1024;
        const TB: u64 = GB * 1024;

        if bytes >= TB {
            format!("{:.1} TB", bytes as f64 / TB as f64)
        } else if bytes >= GB {
            format!("{:.1} GB", bytes as f64 / GB as f64)
        } else if bytes >= MB {
            format!("{:.1} MB", bytes as f64 / MB as f64)
        } else if bytes >= KB {
            format!("{:.1} KB", bytes as f64 / KB as f64)
        } else {
            format!("{} bytes", bytes)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(target_os = "linux")]
    async fn wait_for_proc_state(pid: u32, expected: char) {
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let status = tokio::fs::read_to_string(format!("/proc/{pid}/status"))
                    .await
                    .expect("child process status should exist");
                if status.lines().any(|line| {
                    line.strip_prefix("State:")
                        .and_then(|state| state.trim_start().chars().next())
                        == Some(expected)
                }) {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("child should reach the requested process state");
    }

    #[cfg(target_os = "linux")]
    struct TestChild(std::process::Child);

    #[cfg(target_os = "linux")]
    impl Drop for TestChild {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }

    #[tokio::test]
    #[cfg(target_os = "linux")]
    async fn detached_health_rejects_zombie_process() {
        // Keep a std Child unreaped: signal(0) succeeds for a zombie, so
        // detached health must read the actual state from /proc.
        let child = TestChild(std::process::Command::new("true").spawn().unwrap());
        wait_for_proc_state(child.0.id(), 'Z').await;
        let temp_dir = tempfile::tempdir().unwrap();
        let service = file_mode_service("true", HashMap::new(), temp_dir.path());
        service.set_pid(child.0.id());

        assert!(!service.health().await.unwrap());
        assert_eq!(service.status(), Status::Failing);
    }

    #[tokio::test]
    #[cfg(target_os = "linux")]
    async fn detached_stop_does_not_wait_for_a_zombie() {
        use std::os::unix::process::CommandExt;

        // The test never collects the child, like PID 1 in a container that has
        // no init process.
        let child = TestChild(
            std::process::Command::new("sleep")
                .arg("300")
                .process_group(0)
                .spawn()
                .unwrap(),
        );
        let temp_dir = tempfile::tempdir().unwrap();
        let mut service = file_mode_service("sleep 300", HashMap::new(), temp_dir.path());
        service.set_pid(child.0.id());
        service.base.write().set_status(Status::Running);

        let started = Instant::now();
        service.stop().await.unwrap();
        assert!(started.elapsed() < Duration::from_secs(5));
        wait_for_proc_state(child.0.id(), 'Z').await;
    }

    #[tokio::test]
    #[cfg(target_os = "linux")]
    async fn detached_health_rejects_stopped_process() {
        let child = TestChild(
            std::process::Command::new("sleep")
                .arg("300")
                .spawn()
                .unwrap(),
        );
        let temp_dir = tempfile::tempdir().unwrap();
        let service = file_mode_service("sleep 300", HashMap::new(), temp_dir.path());
        service.set_pid(child.0.id());
        assert!(service.check_health_internal().await.unwrap());

        signal::kill(
            nix::unistd::Pid::from_raw(child.0.id() as i32),
            Signal::SIGSTOP,
        )
        .unwrap();
        wait_for_proc_state(child.0.id(), 'T').await;
        assert!(!service.health().await.unwrap());
        assert_eq!(service.status(), Status::Failing);
    }

    // ========================================================================
    // Process Group (PGID) Lookup Tests
    // ========================================================================

    #[test]
    #[cfg(unix)]
    fn test_get_process_group_current_process() {
        // We can reliably get the PGID for our own process
        use nix::unistd::getpid;
        let current_pid = getpid().as_raw() as u32;
        let pgid = ProcessService::get_process_group(current_pid);
        assert!(pgid.is_some(), "Should get PGID for current process");
        // PGID should be positive
        assert!(pgid.unwrap().as_raw() > 0, "PGID should be positive");
    }

    #[test]
    #[cfg(unix)]
    fn test_get_process_group_pid_zero() {
        // PID 0 should return None (invalid)
        let pgid = ProcessService::get_process_group(0);
        assert!(pgid.is_none(), "PID 0 should return None");
    }

    #[test]
    #[cfg(unix)]
    fn test_get_process_group_pid_max() {
        // PID > i32::MAX should return None (invalid)
        let pgid = ProcessService::get_process_group(i32::MAX as u32 + 1);
        assert!(pgid.is_none(), "PID > i32::MAX should return None");
    }

    #[test]
    #[cfg(unix)]
    fn test_get_process_group_nonexistent_pid() {
        // Spawn a short-lived process and wait for it to finish, giving us a
        // PID that is guaranteed to be dead without relying on magic constants.
        let mut child = std::process::Command::new("true").spawn().unwrap();
        let dead_pid = child.id();
        child.wait().unwrap();

        let pgid = ProcessService::get_process_group(dead_pid);
        // This should return None gracefully (ESRCH error)
        assert!(
            pgid.is_none(),
            "Non-existent PID should return None gracefully"
        );
    }

    // ========================================================================
    // Memory Parsing Tests
    // ========================================================================

    #[test]
    #[cfg(unix)]
    fn test_parse_memory_bytes() {
        assert_eq!(resource_limits::parse_memory_to_bytes("1024"), Some(1024));
        assert_eq!(resource_limits::parse_memory_to_bytes("1024b"), Some(1024));
    }

    #[test]
    #[cfg(unix)]
    fn test_parse_memory_kilobytes() {
        assert_eq!(resource_limits::parse_memory_to_bytes("1k"), Some(1024));
        assert_eq!(resource_limits::parse_memory_to_bytes("1kb"), Some(1024));
    }

    #[test]
    #[cfg(unix)]
    fn test_parse_memory_megabytes() {
        assert_eq!(
            resource_limits::parse_memory_to_bytes("1m"),
            Some(1024 * 1024)
        );
        assert_eq!(
            resource_limits::parse_memory_to_bytes("512mb"),
            Some(512 * 1024 * 1024)
        );
    }

    #[test]
    #[cfg(unix)]
    fn test_parse_memory_gigabytes() {
        assert_eq!(
            resource_limits::parse_memory_to_bytes("1g"),
            Some(1024 * 1024 * 1024)
        );
        assert_eq!(
            resource_limits::parse_memory_to_bytes("2gb"),
            Some(2 * 1024 * 1024 * 1024)
        );
    }

    #[test]
    #[cfg(unix)]
    fn test_parse_memory_rejects_negative_values() {
        // SF-00017: Negative values should return None, not wrap around
        assert_eq!(resource_limits::parse_memory_to_bytes("-512m"), None);
        assert_eq!(resource_limits::parse_memory_to_bytes("-1g"), None);
        assert_eq!(resource_limits::parse_memory_to_bytes("-100"), None);
    }

    #[test]
    #[cfg(unix)]
    fn test_parse_memory_rejects_overflow_values() {
        // SF-00015: Values that would overflow u64 should return None
        // u64::MAX is ~18.4 exabytes (~16.7 million TB)
        // Values >= 17,000,000 TB will overflow
        assert_eq!(resource_limits::parse_memory_to_bytes("20000000tb"), None);
        assert_eq!(
            resource_limits::parse_memory_to_bytes("999999999999tb"),
            None
        );

        // Large but valid values should still work
        // 1000000tb = ~1.1 exabytes, well under u64::MAX
        assert!(resource_limits::parse_memory_to_bytes("1000000tb").is_some());
    }

    #[test]
    #[cfg(unix)]
    fn test_parse_memory_handles_invalid_suffix() {
        assert_eq!(resource_limits::parse_memory_to_bytes("512xyz"), None);
        assert_eq!(resource_limits::parse_memory_to_bytes("100pb"), None); // petabytes not supported
    }

    // ========================================================================
    // Resource Limit Validation Tests
    // ========================================================================

    #[test]
    #[cfg(unix)]
    fn test_resource_limit_validation_caps_excessive_memory() {
        use resource_limits::{LimitValidationResult, ParsedResourceLimits};

        // Request an impossibly high memory limit that will definitely exceed the hard limit
        let mut limits = ParsedResourceLimits {
            memory_bytes: Some(u64::MAX),
            pids_limit: None,
            nofile_limit: None,
            strict_limits: false,
        };

        let validation = limits.validate_against_system();

        // Memory should be capped (unless the system has unlimited memory, which is very unlikely)
        match validation.memory {
            Some(LimitValidationResult::Capped {
                requested,
                hard_limit,
            }) => {
                assert_eq!(requested, u64::MAX);
                // After validation, the limit should be capped to the hard limit
                assert_eq!(limits.memory_bytes, Some(hard_limit));
                assert!(hard_limit < u64::MAX);
            }
            Some(LimitValidationResult::Valid) => {
                // This would mean the system has unlimited memory - very unlikely but possible
                assert_eq!(limits.memory_bytes, Some(u64::MAX));
            }
            Some(LimitValidationResult::Unknown) => {
                // getrlimit failed - acceptable on some systems
            }
            None => panic!("Expected Some validation result for memory"),
        }
    }

    #[test]
    #[cfg(unix)]
    fn test_resource_limit_validation_accepts_reasonable_limits() {
        use resource_limits::{LimitValidationResult, ParsedResourceLimits};

        // Request very small, reasonable limits that should always be valid
        let mut limits = ParsedResourceLimits {
            memory_bytes: Some(1024), // 1 KB - trivially small
            pids_limit: None,
            nofile_limit: Some(10), // 10 file descriptors - very small
            strict_limits: false,
        };

        let validation = limits.validate_against_system();

        // These small limits should be valid (not capped)
        match validation.memory {
            Some(LimitValidationResult::Valid) => {
                assert_eq!(limits.memory_bytes, Some(1024));
            }
            Some(LimitValidationResult::Capped { .. }) => {
                panic!("1 KB memory limit should not be capped");
            }
            Some(LimitValidationResult::Unknown) | None => {
                // Acceptable - getrlimit may not work on all systems
            }
        }

        match validation.nofile {
            Some(LimitValidationResult::Valid) => {
                assert_eq!(limits.nofile_limit, Some(10));
            }
            Some(LimitValidationResult::Capped { .. }) => {
                panic!("10 file descriptor limit should not be capped");
            }
            Some(LimitValidationResult::Unknown) | None => {
                // Acceptable - getrlimit may not work on all systems
            }
        }
    }

    #[test]
    #[cfg(unix)]
    fn test_resource_limit_validation_caps_excessive_nofile() {
        use resource_limits::{LimitValidationResult, ParsedResourceLimits};

        // Request an impossibly high nofile limit
        let mut limits = ParsedResourceLimits {
            memory_bytes: None,
            pids_limit: None,
            nofile_limit: Some(u64::MAX),
            strict_limits: false,
        };

        let validation = limits.validate_against_system();

        match validation.nofile {
            Some(LimitValidationResult::Capped {
                requested,
                hard_limit,
            }) => {
                assert_eq!(requested, u64::MAX);
                assert_eq!(limits.nofile_limit, Some(hard_limit));
                assert!(hard_limit < u64::MAX);
            }
            Some(LimitValidationResult::Valid) => {
                // Very unlikely - would mean unlimited file descriptors
            }
            Some(LimitValidationResult::Unknown) | None => {
                // Acceptable on some systems
            }
        }
    }

    #[test]
    #[cfg(unix)]
    fn test_resource_limit_validation_no_limits_set() {
        use resource_limits::ParsedResourceLimits;

        // No limits set - validation should return None for all fields
        let mut limits = ParsedResourceLimits {
            memory_bytes: None,
            pids_limit: None,
            nofile_limit: None,
            strict_limits: false,
        };

        let validation = limits.validate_against_system();

        assert!(validation.memory.is_none());
        assert!(validation.nofile.is_none());
        // pids is only validated on Linux, so we don't check it here
    }

    #[test]
    #[cfg(unix)]
    fn test_apply_via_pre_exec_succeeds_with_valid_limits() {
        use resource_limits::ParsedResourceLimits;
        use std::os::unix::process::CommandExt;

        let mut limits = ParsedResourceLimits {
            memory_bytes: None,
            pids_limit: None,
            nofile_limit: Some(1024),
            strict_limits: true,
        };
        // Values applied inside pre_exec must already be resolved against the
        // system's hard limit, exactly as the real spawn path does in
        // start_native_process before registering the closure.
        limits.validate_against_system();

        let mut cmd = std::process::Command::new("true");
        // SAFETY: apply() only calls setrlimit()/write(2) with pre-resolved,
        // Copy-only data — see apply()'s doc comment for the invariant this
        // relies on.
        unsafe {
            cmd.pre_exec(move || limits.apply());
        }
        let status = cmd.status().expect("spawn with pre_exec resource limits");
        assert!(status.success(), "child should exit 0: {status:?}");
    }

    #[test]
    #[cfg(unix)]
    fn test_apply_via_pre_exec_nonstrict_warns_and_execs() {
        use nix::sys::resource::Resource;
        use resource_limits::apply_one;
        use std::io::Read;
        use std::os::unix::process::CommandExt;
        use std::process::Stdio;

        let mut cmd = std::process::Command::new("true");
        cmd.stderr(Stdio::piped());
        // SAFETY: see test_apply_via_pre_exec_succeeds_with_valid_limits.
        // soft(17) > hard(16) makes setrlimit() fail with EINVAL
        // unconditionally — no dependency on the ambient hard limit or on
        // whether the test process is privileged enough to raise one.
        unsafe {
            cmd.pre_exec(move || {
                apply_one(
                    Resource::RLIMIT_NOFILE,
                    17,
                    16,
                    false,
                    b"fed: warning: failed to set nofile limit\n",
                )
            });
        }
        let mut child = cmd.spawn().expect("spawn with a failing non-strict limit");
        let mut stderr = String::new();
        child
            .stderr
            .take()
            .unwrap()
            .read_to_string(&mut stderr)
            .unwrap();
        let status = child.wait().unwrap();

        assert!(
            status.success(),
            "non-strict setrlimit failure must warn, not abort exec: {status:?}"
        );
        assert_eq!(
            stderr, "fed: warning: failed to set nofile limit\n",
            "the write(2) warning should reach the child's stderr verbatim"
        );
    }

    #[test]
    #[cfg(unix)]
    fn test_apply_via_pre_exec_strict_mode_fails_spawn_on_setrlimit_error() {
        use nix::sys::resource::Resource;
        use resource_limits::apply_one;
        use std::os::unix::process::CommandExt;

        let mut cmd = std::process::Command::new("true");
        // SAFETY: see test_apply_via_pre_exec_succeeds_with_valid_limits.
        // Same soft(17) > hard(16) as the non-strict test above.
        unsafe {
            cmd.pre_exec(move || {
                apply_one(
                    Resource::RLIMIT_NOFILE,
                    17,
                    16,
                    true,
                    b"fed: warning: failed to set nofile limit\n",
                )
            });
        }
        let err = cmd
            .status()
            .expect_err("strict mode should surface the setrlimit failure as a spawn error");
        assert_eq!(
            err.raw_os_error(),
            Some(nix::libc::EINVAL),
            "should fail specifically because soft > hard, not for an unrelated spawn reason: {err}"
        );
    }

    // ========================================================================
    // format_bytes Tests
    // ========================================================================

    #[test]
    #[cfg(unix)]
    fn test_format_bytes_bytes() {
        assert_eq!(resource_limits::format_bytes(0), "0 bytes");
        assert_eq!(resource_limits::format_bytes(100), "100 bytes");
        assert_eq!(resource_limits::format_bytes(1023), "1023 bytes");
    }

    #[test]
    #[cfg(unix)]
    fn test_format_bytes_kilobytes() {
        assert_eq!(resource_limits::format_bytes(1024), "1.0 KB");
        assert_eq!(resource_limits::format_bytes(2048), "2.0 KB");
        assert_eq!(resource_limits::format_bytes(1536), "1.5 KB"); // 1.5 KB
    }

    #[test]
    #[cfg(unix)]
    fn test_format_bytes_megabytes() {
        assert_eq!(resource_limits::format_bytes(1024 * 1024), "1.0 MB");
        assert_eq!(resource_limits::format_bytes(512 * 1024 * 1024), "512.0 MB");
    }

    #[test]
    #[cfg(unix)]
    fn test_format_bytes_gigabytes() {
        assert_eq!(resource_limits::format_bytes(1024 * 1024 * 1024), "1.0 GB");
        assert_eq!(
            resource_limits::format_bytes(2 * 1024 * 1024 * 1024),
            "2.0 GB"
        );
    }

    #[test]
    #[cfg(unix)]
    fn test_format_bytes_terabytes() {
        assert_eq!(
            resource_limits::format_bytes(1024 * 1024 * 1024 * 1024),
            "1.0 TB"
        );
    }

    // ========================================================================
    // File-mode wrapper quoting tests (spawn_process's `is_file()` branch)
    //
    // These exercise the bash wrapper built for `OutputMode::File` (the
    // `fed start` default), which forwards `process_cmd` and the log file
    // path as bash positional parameters ("$1", "$2") instead of
    // interpolating them into a quoted wrapper string. Each test mirrors a
    // shape called out in the fix's design doc as needing to keep working
    // (or start working) exactly as the user wrote it.
    // ========================================================================

    #[test]
    fn test_harnesses_are_recognised_in_both_cargo_layouts() {
        use std::path::Path;
        assert_eq!(
            test_harness_artifact_dir(Path::new("/w/target/debug/deps/fed-0123abcd")),
            Some(Path::new("/w/target/debug"))
        );
        assert_eq!(
            test_harness_artifact_dir(Path::new(
                "/w/target/debug/build/fed/9a52726f81f54797/out/fed-9a52726f81f54797"
            )),
            Some(Path::new("/w/target/debug"))
        );
        // An installed binary is its own log writer.
        assert_eq!(
            test_harness_artifact_dir(Path::new("/usr/local/bin/fed")),
            None
        );
        assert_eq!(test_harness_artifact_dir(Path::new("/opt/x/out/fed")), None);
        assert_eq!(test_harness_artifact_dir(Path::new("fed")), None);
    }

    /// Builds a `ProcessService` in `OutputMode::File` with a log file under
    /// `log_dir`, for tests that need to read back captured stdout/stderr.
    fn file_mode_service(
        process_cmd: &str,
        environment: HashMap<String, String>,
        log_dir: &std::path::Path,
    ) -> ProcessService {
        let config = crate::config::Service {
            process: Some(process_cmd.to_string()),
            ..Default::default()
        };
        let log_file_path = log_dir.join("service.log");
        ProcessService::new(
            "test-service".to_string(),
            config,
            environment,
            log_dir.to_string_lossy().into_owned(),
            OutputMode::File,
            Some(log_file_path),
        )
    }

    /// Polls `service.logs()` until the joined log text contains `needle` or
    /// `timeout` elapses, returning whatever text was last read (so a
    /// failing assertion downstream shows useful context either way).
    async fn wait_for_log_contains(
        service: &ProcessService,
        needle: &str,
        timeout: Duration,
    ) -> String {
        let deadline = Instant::now() + timeout;
        loop {
            let logs = service.logs(None).await.unwrap_or_default();
            let joined = logs.join("\n");
            if joined.contains(needle) || Instant::now() >= deadline {
                return joined;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    #[tokio::test]
    #[cfg(unix)]
    async fn test_spawn_process_with_embedded_single_quote() {
        // Mirrors the exact reported bug: a `process:` command whose value
        // contains a single quote used to splice open the wrapper's own
        // quoting and corrupt the command (`sh -c 'sleep 1'` used to run
        // as a bare `sleep` with the wrong argument).
        let temp_dir = tempfile::tempdir().unwrap();
        let mut service = file_mode_service("sh -c 'sleep 1'", HashMap::new(), temp_dir.path());

        service
            .start()
            .await
            .expect("start should succeed with an embedded single quote");
        assert!(
            service.health().await.unwrap_or(false),
            "process should be alive shortly after starting"
        );

        service.stop().await.expect("stop should succeed");
    }

    #[tokio::test]
    #[cfg(unix)]
    async fn test_spawn_process_with_double_quotes() {
        let temp_dir = tempfile::tempdir().unwrap();
        let mut service = file_mode_service(
            r#"echo "hello world"; sleep 2"#,
            HashMap::new(),
            temp_dir.path(),
        );

        service
            .start()
            .await
            .expect("start should succeed with double-quoted output");

        let logs = wait_for_log_contains(&service, "hello world", Duration::from_secs(2)).await;
        assert!(
            logs.contains("hello world"),
            "log should contain the full double-quoted string intact, got: {:?}",
            logs
        );

        service.stop().await.expect("stop should succeed");
    }

    #[tokio::test]
    #[cfg(unix)]
    async fn test_spawn_process_with_double_ampersand() {
        // Keep the simple, unquoted shell-operator case working alongside
        // the quote-sensitive wrapper cases above.
        let temp_dir = tempfile::tempdir().unwrap();
        let mut service = file_mode_service(
            "echo one && echo two; sleep 2",
            HashMap::new(),
            temp_dir.path(),
        );

        service.start().await.expect("start should succeed with &&");

        let logs = wait_for_log_contains(&service, "two", Duration::from_secs(2)).await;
        let one_pos = logs.find("one");
        let two_pos = logs.find("two");
        assert!(
            one_pos.is_some() && two_pos.is_some(),
            "both echo lines should be present, got: {:?}",
            logs
        );
        assert!(
            one_pos.unwrap() < two_pos.unwrap(),
            "lines should appear in the order the command ran, got: {:?}",
            logs
        );

        service.stop().await.expect("stop should succeed");
    }

    #[tokio::test]
    #[cfg(unix)]
    async fn test_spawn_process_with_dollar_var_not_expanded_at_wrapper_level() {
        // THE_VAR is part of the service's own configured environment, so
        // it must be expanded exactly once, at the user's command's own
        // execution level (the nested `bash -c "$1"`), not by the outer
        // wrapper script (which is 100% static text and never re-parses
        // process_cmd's value).
        let mut environment = HashMap::new();
        environment.insert("THE_VAR".to_string(), "wrapper-value-42".to_string());

        let temp_dir = tempfile::tempdir().unwrap();
        let mut service = file_mode_service(
            "echo LITERAL:$THE_VAR; sleep 2",
            environment,
            temp_dir.path(),
        );

        service.start().await.expect("start should succeed");

        let logs = wait_for_log_contains(&service, "LITERAL:", Duration::from_secs(2)).await;
        assert!(
            logs.contains("LITERAL:wrapper-value-42"),
            "$THE_VAR should expand to the configured value exactly once, got: {:?}",
            logs
        );
        // A variable that is neither part of the service's configured
        // environment nor referenced by the command must never appear in
        // its output - confirms the wrapper doesn't do any ambient
        // expansion of its own (its text contains no such reference at all).
        assert!(
            !logs.contains("CONTROL_SHOULD_NOT_LEAK"),
            "a control value never referenced by the command must not \
             appear in its output, got: {:?}",
            logs
        );

        service.stop().await.expect("stop should succeed");
    }

    #[tokio::test]
    #[cfg(unix)]
    async fn test_spawn_process_multiline_script() {
        let temp_dir = tempfile::tempdir().unwrap();
        let script = "echo line1\necho line2\necho line3\nsleep 2";
        let mut service = file_mode_service(script, HashMap::new(), temp_dir.path());

        service
            .start()
            .await
            .expect("start should succeed for a multi-line script");

        let pid_after_start = service.get_pid();
        assert!(
            pid_after_start.is_some(),
            "PID should be captured after start"
        );

        let logs = wait_for_log_contains(&service, "line3", Duration::from_secs(2)).await;
        assert!(logs.contains("line1"), "got: {:?}", logs);
        assert!(logs.contains("line2"), "got: {:?}", logs);
        assert!(logs.contains("line3"), "got: {:?}", logs);

        // `exec bash -c "$1"` runs the ENTIRE value of $1 as one script, so
        // all three lines run under the one PID captured at the top -
        // never a stale wrapper PID from only the first line.
        assert_eq!(
            service.get_pid(),
            pid_after_start,
            "PID must remain the same detached process throughout the multi-line script"
        );

        service.stop().await.expect("stop should succeed");
    }

    #[tokio::test]
    #[cfg(unix)]
    async fn test_spawn_process_log_path_with_space() {
        // Regression test for the second bug found during this
        // investigation: the log path used to be shell_escape'd and then
        // interpolated into the same already-single-quoted wrapper as
        // process_cmd, so a space (forcing quoting) hit the identical
        // quote-splicing failure - silently truncating the path instead
        // of crashing.
        let temp_dir = tempfile::tempdir().unwrap();
        let log_dir = temp_dir.path().join("with space");
        std::fs::create_dir_all(&log_dir).unwrap();
        let log_path = log_dir.join("service.log");

        let config = crate::config::Service {
            process: Some("echo hello-from-spaced-path; sleep 2".to_string()),
            ..Default::default()
        };
        let mut service = ProcessService::new(
            "test-service".to_string(),
            config,
            HashMap::new(),
            temp_dir.path().to_string_lossy().into_owned(),
            OutputMode::File,
            Some(log_path.clone()),
        );

        service
            .start()
            .await
            .expect("start should succeed with a spaced log path");

        let deadline = Instant::now() + Duration::from_secs(2);
        while !log_path.exists() && Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert!(
            log_path.exists(),
            "log file should exist at the exact spaced path {:?}, not a \
             truncated path from quote-splicing on the space",
            log_path
        );

        // The independent writer may still be draining the service pipe
        // after the launcher reports its PID.
        let contents = loop {
            let contents = tokio::fs::read_to_string(&log_path).await.unwrap();
            if contents.contains("hello-from-spaced-path") || Instant::now() >= deadline {
                break contents;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        };
        assert!(
            contents.contains("hello-from-spaced-path"),
            "log content should be intact, got: {:?}",
            contents
        );

        service.stop().await.expect("stop should succeed");
    }

    #[tokio::test]
    #[cfg(unix)]
    async fn test_spawn_process_backtick_and_command_substitution() {
        // Command substitution is intended shell behavior at the user's
        // command level (not something to escape away) - confirm it still
        // runs, since the fix must not shell-escape process_cmd itself.
        let temp_dir = tempfile::tempdir().unwrap();
        let mut service = file_mode_service(
            "echo `date +%Y` static; sleep 2",
            HashMap::new(),
            temp_dir.path(),
        );

        service
            .start()
            .await
            .expect("start should succeed with backtick command substitution");

        let logs = wait_for_log_contains(&service, "static", Duration::from_secs(2)).await;
        let year = Utc::now().format("%Y").to_string();
        assert!(
            logs.contains(&year) && logs.contains("static"),
            "backtick command substitution should still run and produce \
             two words (year + 'static'), got: {:?}",
            logs
        );

        service.stop().await.expect("stop should succeed");
    }

    /// A compound one-liner in a non-file mode must run in full. fed used
    /// to prefix single-line commands with `exec`, so `mkdir && sleep`
    /// exec'd mkdir alone and the service was gone before it began.
    #[tokio::test]
    #[cfg(unix)]
    async fn test_compound_one_liner_runs_past_its_first_command() {
        let temp_dir = tempfile::tempdir().unwrap();
        let marker = temp_dir.path().join("made");
        let config = crate::config::Service {
            process: Some(format!("mkdir -p {} && sleep 30", marker.display())),
            ..Default::default()
        };
        let mut service = ProcessService::new(
            "test-service".to_string(),
            config,
            HashMap::new(),
            temp_dir.path().to_string_lossy().into_owned(),
            OutputMode::Captured,
            None,
        );

        service.start().await.expect("start should succeed");
        assert!(marker.is_dir(), "the first command must have run");
        assert!(
            service.health().await.unwrap_or(false),
            "the service must still be alive on its second command"
        );

        service.stop().await.expect("stop should succeed");
    }

    /// A single simple command in a non-file mode is exec'd by bash, so the
    /// tracked PID is the program itself rather than a wrapper shell.
    #[tokio::test]
    #[cfg(unix)]
    async fn test_simple_command_pid_is_the_program() {
        let temp_dir = tempfile::tempdir().unwrap();
        let config = crate::config::Service {
            process: Some("sleep 30".to_string()),
            ..Default::default()
        };
        let mut service = ProcessService::new(
            "test-service".to_string(),
            config,
            HashMap::new(),
            temp_dir.path().to_string_lossy().into_owned(),
            OutputMode::Captured,
            None,
        );

        service.start().await.expect("start should succeed");
        let pid = service.get_pid().expect("a pid");
        let comm = tokio::process::Command::new("ps")
            .args(["-o", "comm=", "-p", &pid.to_string()])
            .output()
            .await
            .expect("ps");
        let comm = String::from_utf8_lossy(&comm.stdout).trim().to_string();
        assert!(
            comm.ends_with("sleep"),
            "tracked pid should be the program, got {comm:?}"
        );

        service.stop().await.expect("stop should succeed");
    }
}
