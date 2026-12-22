use crate::cli::PortsCommands;
use crate::output::UserOutput;
use fed::Parser as ConfigParser;
use fed::RunContext;
use fed::state::StateTracker;
use std::path::PathBuf;

pub async fn run_ports(
    cmd: &PortsCommands,
    workdir: Option<PathBuf>,
    config_path: Option<PathBuf>,
    _ctx: RunContext,
    out: &dyn UserOutput,
) -> anyhow::Result<()> {
    match cmd {
        PortsCommands::List { json } => {
            let work_dir = resolve_work_dir(workdir, config_path.as_deref())?;
            list_ports(&work_dir, *json, out).await
        }
    }
}

pub(super) fn resolve_work_dir(
    workdir: Option<PathBuf>,
    config_path: Option<&std::path::Path>,
) -> anyhow::Result<PathBuf> {
    if let Some(w) = workdir {
        return Ok(w);
    }
    // Try to derive from config path
    let parser = ConfigParser::new();
    let resolved_config = if let Some(path) = config_path {
        path.to_path_buf()
    } else {
        parser.find_config_file()?
    };
    if let Some(parent) = resolved_config.parent() {
        if parent.as_os_str().is_empty() {
            Ok(std::env::current_dir()?)
        } else {
            Ok(parent.to_path_buf())
        }
    } else {
        Ok(std::env::current_dir()?)
    }
}

async fn list_ports(
    work_dir: &std::path::Path,
    json: bool,
    out: &dyn UserOutput,
) -> anyhow::Result<()> {
    let tracker = StateTracker::new(work_dir.to_path_buf()).await?;
    // Show the allocations for the currently-active scope: the isolation session
    // if enabled, otherwise the shared (non-isolated) scope.
    let (enabled, isolation_id) = tracker.get_isolation_mode().await;
    let scope = if enabled {
        isolation_id.as_deref()
    } else {
        None
    };
    let ports = tracker.get_global_port_allocations(scope).await;

    if json {
        out.status(&serde_json::to_string_pretty(&ports)?);
    } else {
        out.status("\nPort Allocations");
        out.status("================\n");

        if ports.is_empty() {
            out.status("No ports are currently allocated.");
            out.status("Ports are allocated on `fed start` or `fed isolate enable`.\n");
            return Ok(());
        }

        let mut sorted: Vec<_> = ports.iter().collect();
        sorted.sort_by_key(|(_, port)| *port);

        for (param, port) in &sorted {
            out.status(&format!("  {:>5}  {}", port, param));
        }
        out.blank();
    }

    Ok(())
}

/// The names of the services that are running, from the state database.
pub(super) async fn running_services(work_dir: &std::path::Path) -> anyhow::Result<Vec<String>> {
    let tracker = StateTracker::new(work_dir.to_path_buf()).await?;
    let services = tracker.get_services().await;

    let running: Vec<_> = services
        .iter()
        // Failing and Stopping services can still own processes and ports.
        // Match the state-based stop path, including terminal hosts that may
        // outlive a completed child, before changing the isolation scope.
        .filter(|(_, state)| {
            super::stop::state_status_is_active(state.status) || state.host_pid.is_some()
        })
        .map(|(name, _)| name.clone())
        .collect();

    Ok(running)
}

/// Ensure no services are running. With --force, auto-stop them.
/// Without --force, prompt the user.
pub(super) async fn ensure_services_stopped(
    work_dir: &std::path::Path,
    force: bool,
    out: &dyn UserOutput,
) -> anyhow::Result<()> {
    let running = running_services(work_dir).await?;

    if running.is_empty() {
        return Ok(());
    }

    if force {
        out.status(&format!("Stopping {} running service(s)...", running.len()));
        // Use the state-tracker-based stop (no config needed)
        super::run_stop_from_state(work_dir, vec![], out).await?;
    } else {
        let refusal = "Aborted: services must be stopped first. Run `fed stop`, or pass `--force`.";
        out.status(&format!(
            "The following services are running: {}",
            running.join(", ")
        ));
        if std::env::var_os("FED_NON_INTERACTIVE").is_some() {
            anyhow::bail!(refusal);
        }
        out.progress("Stop them to continue? [y/N] ");

        if !read_answer().await?.trim().eq_ignore_ascii_case("y") {
            anyhow::bail!(refusal);
        }

        super::run_stop_from_state(work_dir, vec![], out).await?;
    }

    Ok(())
}

/// Read one line from stdin. A terminal is waited for. A pipe gets a moment to
/// deliver a scripted answer, and no more: nobody is going to type into it.
async fn read_answer() -> std::io::Result<String> {
    use std::io::IsTerminal;

    let (sender, receiver) = tokio::sync::oneshot::channel();
    // Not `spawn_blocking`: the runtime would wait for the read on exit.
    std::thread::spawn(move || {
        let mut line = String::new();
        let read = std::io::stdin().read_line(&mut line);
        let _ = sender.send(read.map(|_| line));
    });
    let answer = if std::io::stdin().is_terminal() {
        receiver.await
    } else {
        match tokio::time::timeout(std::time::Duration::from_secs(2), receiver).await {
            Ok(answer) => answer,
            Err(_) => return Ok(String::new()),
        }
    };
    answer.unwrap_or_else(|_| Ok(String::new()))
}
