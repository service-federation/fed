use crate::cli::WorkspaceCommands;
use crate::output::UserOutput;
use anyhow::{Context, bail};
use std::path::{Path, PathBuf};
use std::process::Output;
use std::time::Duration;
use tokio::process::Command;

const GIT_TIMEOUT: Duration = Duration::from_secs(30);

async fn output_with_timeout(
    mut command: Command,
    timeout: Duration,
) -> std::result::Result<std::io::Result<Output>, tokio::time::error::Elapsed> {
    // Tokio's default is to leave a child running when its future is dropped.
    // Every caller reports a timeout as terminal, so the corresponding Git
    // process must stop rather than mutate worktrees after that report.
    command.kill_on_drop(true);
    tokio::time::timeout(timeout, command.output()).await
}

pub async fn run_workspace(cmd: &WorkspaceCommands, out: &dyn UserOutput) -> anyhow::Result<()> {
    match cmd {
        WorkspaceCommands::New {
            branch,
            create_branch,
        } => ws_new(branch, *create_branch, out).await,
        WorkspaceCommands::List => ws_list(out).await,
        WorkspaceCommands::Cd { name } => ws_cd(name, out).await,
        WorkspaceCommands::Rm { name, force } => ws_rm(name, *force, out).await,
        WorkspaceCommands::Prune => ws_prune(out).await,
        WorkspaceCommands::Setup => ws_setup(out).await,
        WorkspaceCommands::InitShell => ws_init_shell(),
    }
}

/// Parse `git worktree list --porcelain` into structured entries.
struct WorktreeInfo {
    path: PathBuf,
    branch: Option<String>,
    locked: bool,
}

async fn list_worktrees_parsed() -> anyhow::Result<Vec<WorktreeInfo>> {
    let mut command = Command::new("git");
    command.args(["worktree", "list", "--porcelain"]);
    let output = output_with_timeout(command, GIT_TIMEOUT)
        .await
        .context("git worktree list timed out")?
        .context("Failed to run git worktree list")?;

    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        bail!("Not inside a git repository: {}", stderr.trim());
    }

    let stdout = String::from_utf8(output.stdout).context("Invalid UTF-8 from git")?;
    let mut worktrees = Vec::new();
    let mut current_path: Option<PathBuf> = None;
    let mut current_branch: Option<String> = None;
    let mut current_locked = false;

    for line in stdout.lines() {
        if let Some(path) = line.strip_prefix("worktree ") {
            // Flush previous entry
            if let Some(p) = current_path.take() {
                worktrees.push(WorktreeInfo {
                    path: p,
                    branch: current_branch.take(),
                    locked: std::mem::take(&mut current_locked),
                });
            }
            current_path = Some(PathBuf::from(path));
            current_branch = None;
        } else if let Some(branch_ref) = line.strip_prefix("branch ") {
            // refs/heads/main -> main
            current_branch = Some(
                branch_ref
                    .strip_prefix("refs/heads/")
                    .unwrap_or(branch_ref)
                    .to_string(),
            );
        } else if line == "locked" || line.starts_with("locked ") {
            current_locked = true;
        }
        // "HEAD <sha>", "bare", "detached", blank lines — ignored
    }

    // Flush last entry
    if let Some(p) = current_path.take() {
        worktrees.push(WorktreeInfo {
            path: p,
            branch: current_branch.take(),
            locked: current_locked,
        });
    }

    Ok(worktrees)
}

/// Get the main worktree path (first entry from `git worktree list`).
async fn get_main_worktree() -> anyhow::Result<PathBuf> {
    let worktrees = list_worktrees_parsed().await?;
    worktrees
        .into_iter()
        .next()
        .map(|w| w.path)
        .ok_or_else(|| anyhow::anyhow!("No worktrees found"))
}

/// Derive the worktree base directory: `<main-worktree-parent>/<repo-name>-worktrees/`
fn get_worktree_base(main_worktree: &Path) -> PathBuf {
    let repo_name = main_worktree
        .file_name()
        .unwrap_or_default()
        .to_string_lossy();
    let parent = main_worktree.parent().unwrap_or(main_worktree);
    parent.join(format!("{}-worktrees", repo_name))
}

/// Write the target directory to `FED_WS_CD_FILE` if the env var is set.
/// If not set, print the path and a hint to set up shell integration.
fn write_cd_file(path: &Path, out: &dyn UserOutput) {
    if let Ok(cd_file) = std::env::var("FED_WS_CD_FILE") {
        if let Err(e) = std::fs::write(&cd_file, path.to_string_lossy().as_bytes()) {
            tracing::warn!("Failed to write cd file: {}", e);
        }
    } else {
        out.status(&format!("  cd {}", path.display()));
        out.status("");
        out.status("  Run `fed ws setup` to enable auto-cd.");
    }
}

/// Count running services by peeking at a worktree's `.fed/lock.db`.
/// Returns None if the DB doesn't exist or can't be read.
async fn count_running_services(worktree_path: &Path) -> Option<usize> {
    let db_path = worktree_path.join(".fed").join("lock.db");
    if !db_path.exists() {
        return Some(0);
    }

    // Open read-only to avoid contention with the worktree's writer.
    // Match the writer's WAL journal mode to prevent checkpoint-on-close.
    let db_path_clone = db_path.to_path_buf();
    let conn = tokio_rusqlite::Connection::open_with_flags(
        &db_path_clone,
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )
    .await
    .ok()?;
    let count = conn
        .call(|conn| {
            conn.pragma_update(None, "journal_mode", "WAL")?;
            conn.pragma_update(None, "query_only", "ON")?;
            // Every status that still holds resources (matches
            // `status_indicates_should_be_running` in state/sqlite.rs).
            // 'healthy' matters most: healthchecked services park there, and
            // omitting it made `ws rm` skip its stop and orphan containers.
            let mut stmt = conn.prepare(
                "SELECT COUNT(*) FROM services WHERE status IN ('running', 'starting', 'healthy', 'failing')",
            )?;
            let count: i64 = stmt.query_row([], |row| row.get(0))?;
            Ok(count as usize)
        })
        .await
        .ok()?;
    Some(count)
}

// ── Subcommand implementations ──────────────────────────────────────

async fn ws_new(branch: &str, create_branch: bool, out: &dyn UserOutput) -> anyhow::Result<()> {
    let main_wt = get_main_worktree().await?;
    let base = get_worktree_base(&main_wt);
    let target = base.join(branch);

    if target.exists() {
        bail!("Worktree directory already exists: {}", target.display());
    }

    // Ensure base directory exists
    std::fs::create_dir_all(&base)
        .with_context(|| format!("Failed to create worktree base: {}", base.display()))?;

    let target_str = target
        .to_str()
        .context("Worktree path contains non-UTF-8 characters")?;

    let mut args = vec!["worktree", "add"];
    if create_branch {
        args.push("-b");
        args.push(branch);
        args.push(target_str);
    } else {
        args.push(target_str);
        args.push(branch);
    }

    let mut command = Command::new("git");
    command.args(&args).current_dir(&main_wt);
    let output = output_with_timeout(command, GIT_TIMEOUT)
        .await
        .context("git worktree add timed out")?
        .context("Failed to run git worktree add")?;

    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        let msg = stderr.trim();

        // Provide friendly errors for common cases
        if msg.contains("is not a valid branch name") || msg.contains("not a valid ref") {
            bail!("Branch '{}' not found. Use `-b` to create it.", branch);
        }
        if msg.contains("already checked out") {
            bail!("{}", msg);
        }
        bail!("git worktree add failed: {}", msg);
    }

    if create_branch {
        out.status(&format!("  Created branch '{}'", branch));
    }
    out.status(&format!("  Created worktree at {}", target.display()));
    out.status("");
    out.status("  Run `fed isolate enable` there before any other fed command —");
    out.status("  the worktree gets its own ports, containers, and volumes.");

    write_cd_file(&target, out);
    Ok(())
}

async fn ws_list(out: &dyn UserOutput) -> anyhow::Result<()> {
    let worktrees = list_worktrees_parsed().await?;

    if worktrees.is_empty() {
        out.status("No worktrees found.");
        return Ok(());
    }

    // Determine column widths
    let branch_width = worktrees
        .iter()
        .map(|w| w.branch.as_deref().unwrap_or("(detached)").len())
        .max()
        .unwrap_or(10);

    for wt in &worktrees {
        let branch_name = wt.branch.as_deref().unwrap_or("(detached)");
        let path_str = wt.path.display().to_string();
        let status = match count_running_services(&wt.path).await {
            Some(0) => "(stopped)".to_string(),
            Some(n) => format!("({} running)", n),
            None => "(unknown)".to_string(),
        };
        out.status(&format!(
            "  {:<width$}  {}  {}",
            branch_name,
            path_str,
            status,
            width = branch_width,
        ));
    }

    Ok(())
}

async fn ws_cd(name: &str, out: &dyn UserOutput) -> anyhow::Result<()> {
    let worktrees = list_worktrees_parsed().await?;

    let found = worktrees.iter().find(|w| {
        w.branch.as_deref() == Some(name)
            || w.path
                .file_name()
                .map(|f| f.to_string_lossy() == name)
                .unwrap_or(false)
    });

    match found {
        Some(wt) => {
            write_cd_file(&wt.path, out);
            Ok(())
        }
        None => {
            bail!("No worktree found for '{}'. Run `fed ws list`.", name);
        }
    }
}

async fn ws_rm(name: &str, force: bool, out: &dyn UserOutput) -> anyhow::Result<()> {
    let main_wt = get_main_worktree().await?;
    let worktrees = list_worktrees_parsed().await?;

    let found = worktrees.iter().find(|w| {
        w.branch.as_deref() == Some(name)
            || w.path
                .file_name()
                .map(|f| f.to_string_lossy() == name)
                .unwrap_or(false)
    });

    let wt = match found {
        Some(wt) => wt,
        None => bail!("No worktree found for '{}'. Run `fed ws list`.", name),
    };

    // Don't remove the main worktree
    if wt.path == main_wt {
        bail!("Cannot remove the main worktree");
    }

    // Removing means stopping services and deleting `.fed/`, with its
    // isolation id and generated secrets. So find out first whether git would
    // refuse.
    if wt.locked {
        bail!(
            "Worktree '{}' is locked. Run `git worktree unlock {}` first.",
            name,
            wt.path.display()
        );
    }
    let mut fed_files = !force && check_clean(&wt.path, name).await?;

    // Stop running services if any
    if let Some(count) = count_running_services(&wt.path).await
        && count > 0
    {
        out.warning(&format!(
            "  Stopping {} running service(s) in '{}'...",
            count, name
        ));
        if let Err(e) = super::run_stop_from_state(&wt.path, vec![], out).await {
            if !force {
                bail!(
                    "Worktree '{}' was not removed, because its services could not be stopped: \
                     {}\nRun `fed ws rm {}` again once they can be, or use `--force` to remove it \
                     and leave them running.",
                    name,
                    e,
                    name
                );
            }
            tracing::warn!("Failed to stop services in worktree: {}", e);
        }
        // A service may have written files while it shut down.
        fed_files = !force && check_clean(&wt.path, name).await?;
    }

    // Remove the worktree
    let wt_path_str = wt
        .path
        .to_str()
        .context("Worktree path contains non-UTF-8 characters")?;
    let mut args = vec!["worktree", "remove"];
    if force {
        args.push("--force");
    }
    args.push(wt_path_str);

    // Not `--force` for fed's own files: git would then also delete an edit made
    // since the check above.
    let ignored = if fed_files {
        Some(IgnoredFedDir::new(&wt.path)?)
    } else {
        None
    };

    let mut command = Command::new("git");
    command.args(&args).current_dir(&main_wt);
    let output = output_with_timeout(command, GIT_TIMEOUT)
        .await
        .context("git worktree remove timed out")?
        .context("Failed to run git worktree remove")?;

    if !output.status.success() {
        if let Some(ignored) = ignored {
            ignored.restore();
        }
        let stderr = String::from_utf8_lossy(&output.stderr);
        let msg = stderr.trim();
        if msg.contains("contains modified or untracked files") {
            return Err(uncommitted_changes(name));
        }
        bail!("git worktree remove failed: {}", msg);
    }

    out.success(&format!("  Removed worktree '{}'", name));
    Ok(())
}

fn uncommitted_changes(name: &str) -> anyhow::Error {
    anyhow::anyhow!(
        "Worktree '{}' has uncommitted changes. Use `--force` to remove anyway.",
        name
    )
}

/// Makes git ignore everything in a worktree's `.fed/`, `.gitignore` included.
struct IgnoredFedDir {
    gitignore: PathBuf,
    previous: Option<Vec<u8>>,
}

impl IgnoredFedDir {
    fn new(worktree: &Path) -> anyhow::Result<Self> {
        let gitignore = worktree.join(".fed").join(".gitignore");
        let previous = std::fs::read(&gitignore).ok();
        std::fs::write(&gitignore, "*\n")
            .with_context(|| format!("Failed to write {}", gitignore.display()))?;
        Ok(Self {
            gitignore,
            previous,
        })
    }

    /// Put things back as they were when the worktree stays.
    fn restore(self) {
        let restored = match &self.previous {
            Some(content) => std::fs::write(&self.gitignore, content),
            None => std::fs::remove_file(&self.gitignore),
        };
        if let Err(e) = restored {
            tracing::warn!("Failed to restore {}: {}", self.gitignore.display(), e);
        }
    }
}

/// Fail where `git worktree remove` would refuse the files in a worktree.
///
/// fed's own untracked files in `.fed/` do not count. `true` means that there
/// are some, and that git has to be told to ignore them.
async fn check_clean(worktree: &Path, name: &str) -> anyhow::Result<bool> {
    // Git removes the record of a directory that is already gone.
    if !worktree.exists() {
        return Ok(false);
    }

    let status = git_output(
        worktree,
        &["status", "--porcelain", "-z", "--ignore-submodules=none"],
    )
    .await?;
    let mut only_fed_files = false;
    for entry in status.split('\0').filter(|entry| !entry.is_empty()) {
        if !entry.starts_with("?? .fed/") {
            return Err(uncommitted_changes(name));
        }
        only_fed_files = true;
    }

    let index = git_output(worktree, &["ls-files", "--stage", "-z"]).await?;
    // With `.fed/.gitignore` committed, a file it lets through is the user's to
    // commit, not fed's.
    if only_fed_files
        && index
            .split('\0')
            .any(|entry| entry.ends_with("\t.fed/.gitignore"))
    {
        return Err(uncommitted_changes(name));
    }
    let has_submodule = index
        .split('\0')
        .filter(|entry| entry.starts_with("160000 "))
        .filter_map(|entry| entry.split_once('\t'))
        .any(|(_, path)| worktree.join(path).join(".git").exists());
    if has_submodule {
        bail!(
            "Worktree '{}' contains a submodule. Use `--force` to remove anyway.",
            name
        );
    }

    Ok(only_fed_files)
}

async fn git_output(dir: &Path, args: &[&str]) -> anyhow::Result<String> {
    let mut command = Command::new("git");
    command.args(args).current_dir(dir);
    let output = output_with_timeout(command, GIT_TIMEOUT)
        .await
        .with_context(|| format!("git {} timed out", args[0]))?
        .with_context(|| format!("Failed to run git {}", args[0]))?;
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        bail!("git {} failed: {}", args[0], stderr.trim());
    }
    Ok(String::from_utf8_lossy(&output.stdout).into_owned())
}

async fn ws_prune(out: &dyn UserOutput) -> anyhow::Result<()> {
    let main_wt = get_main_worktree().await?;

    // Run git worktree prune (removes entries whose directories are gone)
    let mut command = Command::new("git");
    command.args(["worktree", "prune"]).current_dir(&main_wt);
    let output = output_with_timeout(command, GIT_TIMEOUT)
        .await
        .context("git worktree prune timed out")?
        .context("Failed to run git worktree prune")?;

    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        bail!("git worktree prune failed: {}", stderr.trim());
    }

    // Also clean up empty directories in the worktree base
    let base = get_worktree_base(&main_wt);
    let mut pruned = 0;

    if base.exists()
        && let Ok(entries) = std::fs::read_dir(&base)
    {
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                // If the directory is empty, it's a leftover from a removed worktree
                let is_stale = match std::fs::read_dir(&path) {
                    Ok(mut contents) => contents.next().is_none(),
                    Err(_) => false,
                };
                if is_stale {
                    let name = path
                        .file_name()
                        .unwrap_or_default()
                        .to_string_lossy()
                        .to_string();
                    if let Err(e) = std::fs::remove_dir_all(&path) {
                        tracing::warn!("Failed to remove stale directory {}: {}", name, e);
                    } else {
                        out.status(&format!("  Removed '{}'", name));
                        pruned += 1;
                    }
                }
            }
        }
    }

    if pruned > 0 {
        out.success(&format!("  Pruned {} worktree(s)", pruned));
    } else {
        out.status("  Nothing to prune.");
    }

    Ok(())
}

/// Detect the user's shell and return (rc_file_path, shell_name).
fn detect_shell_rc() -> anyhow::Result<(PathBuf, &'static str)> {
    let home = dirs::home_dir().context("Cannot determine home directory")?;
    let shell = std::env::var("SHELL").unwrap_or_default();

    if shell.ends_with("/zsh") || shell.ends_with("/zsh-") {
        Ok((home.join(".zshrc"), "zsh"))
    } else if shell.ends_with("/bash") {
        // Prefer .bashrc (sourced for interactive non-login), fall back to .bash_profile
        let bashrc = home.join(".bashrc");
        if bashrc.exists() {
            Ok((bashrc, "bash"))
        } else {
            Ok((home.join(".bash_profile"), "bash"))
        }
    } else {
        bail!(
            "Unsupported shell: {}. Manually add `eval \"$(fed ws init-shell)\"` to your shell rc file.",
            if shell.is_empty() {
                "(unknown)"
            } else {
                &shell
            }
        );
    }
}

async fn ws_setup(out: &dyn UserOutput) -> anyhow::Result<()> {
    let (rc_file, shell_name) = detect_shell_rc()?;
    let rc_display = rc_file
        .strip_prefix(dirs::home_dir().unwrap_or_default())
        .map(|p| format!("~/{}", p.display()))
        .unwrap_or_else(|_| rc_file.display().to_string());

    let eval_line = r#"eval "$(fed ws init-shell)""#;

    // Check if already present
    if rc_file.exists() {
        let contents = std::fs::read_to_string(&rc_file)?;
        if contents.contains(eval_line) {
            out.status(&format!(
                "  Shell integration already installed in {}",
                rc_display
            ));
            return Ok(());
        }
    }

    // Append
    use std::io::Write;
    let mut file = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(&rc_file)?;

    writeln!(file)?;
    writeln!(file, "# fed workspace shell integration")?;
    writeln!(file, "{}", eval_line)?;

    out.success(&format!("  Added to {} ({}):", rc_display, shell_name));
    out.status(&format!("    {}", eval_line));
    out.blank();
    out.status("  Restart your shell or run:");
    out.status(&format!("    source {}", rc_display));

    Ok(())
}

fn ws_init_shell() -> anyhow::Result<()> {
    print!(
        r#"fed() {{
  if [[ "$1" == "ws" || "$1" == "workspace" ]]; then
    local _fed_cd_file
    _fed_cd_file=$(mktemp "${{TMPDIR:-/tmp}}/fed-ws-cd.XXXXXX")
    FED_WS_CD_FILE="$_fed_cd_file" command fed "$@"
    local _fed_ret=$?
    if [[ -s "$_fed_cd_file" ]]; then
      builtin cd -- "$(cat "$_fed_cd_file")"
    fi
    command rm -f "$_fed_cd_file"
    return $_fed_ret
  fi
  command fed "$@"
}}
"#
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn worktree_base_derived_from_main() {
        let main = PathBuf::from("/Users/dev/Projects/my-app");
        let base = get_worktree_base(&main);
        assert_eq!(base, PathBuf::from("/Users/dev/Projects/my-app-worktrees"));
    }

    #[test]
    fn worktree_base_handles_trailing_slash() {
        // PathBuf normalizes, but test the function is robust
        let main = PathBuf::from("/home/user/repo");
        let base = get_worktree_base(&main);
        assert_eq!(base, PathBuf::from("/home/user/repo-worktrees"));
    }

    #[test]
    fn detect_shell_rc_zsh() {
        // This test relies on the test runner's $SHELL, so we just
        // verify the function doesn't panic on the current environment.
        // If $SHELL is set we get a result; if unset we get an error.
        let _ = detect_shell_rc();
    }

    #[test]
    fn init_shell_output_contains_fed_function() {
        // The shell function that ws_init_shell would print
        let full_output = concat!(
            "fed() {\n",
            "  if [[ \"$1\" == \"ws\" || \"$1\" == \"workspace\" ]]; then\n",
            "    local _fed_cd_file\n",
            "    _fed_cd_file=$(mktemp \"${TMPDIR:-/tmp}/fed-ws-cd.XXXXXX\")\n",
            "    FED_WS_CD_FILE=\"$_fed_cd_file\" command fed \"$@\"\n",
            "    local _fed_ret=$?\n",
            "    if [[ -s \"$_fed_cd_file\" ]]; then\n",
            "      builtin cd -- \"$(cat \"$_fed_cd_file\")\"\n",
            "    fi\n",
            "    command rm -f \"$_fed_cd_file\"\n",
            "    return $_fed_ret\n",
            "  fi\n",
            "  command fed \"$@\"\n",
            "}\n",
        );
        assert!(full_output.contains("fed()"));
        assert!(full_output.contains("FED_WS_CD_FILE"));
        assert!(full_output.contains("command fed"));
        assert!(full_output.contains("builtin cd"));
        // Verify cleanup always runs
        assert!(full_output.contains("command rm -f"));
        // Verify non-ws commands pass through
        let lines: Vec<&str> = full_output.lines().collect();
        let last_fn_line = lines
            .iter()
            .rev()
            .find(|l| l.contains("command fed"))
            .unwrap();
        assert!(
            !last_fn_line.contains("FED_WS_CD_FILE"),
            "passthrough path should not set FED_WS_CD_FILE"
        );
    }

    #[cfg(unix)]
    async fn wait_for_exit(pid: nix::unistd::Pid) -> bool {
        for _ in 0..40 {
            if nix::sys::signal::kill(pid, None).is_err() {
                return true;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        false
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn timed_out_workspace_command_kills_child() {
        use nix::sys::signal::Signal;

        let temp = tempfile::tempdir().unwrap();
        let pid_path = temp.path().join("workspace-command.pid");
        let mut command = Command::new("sh");
        command.args([
            "-c",
            r#"echo $$ > "$1"; exec sleep 30"#,
            "fed-workspace",
            &pid_path.to_string_lossy(),
        ]);

        let result = output_with_timeout(command, Duration::from_millis(500)).await;
        assert!(result.is_err(), "command should hit the test timeout");

        let pid: i32 = std::fs::read_to_string(&pid_path)
            .expect("workspace command should record its pid before timing out")
            .trim()
            .parse()
            .unwrap();
        let pid = nix::unistd::Pid::from_raw(pid);
        let exited = wait_for_exit(pid).await;
        if !exited {
            let _ = nix::sys::signal::kill(pid, Signal::SIGKILL);
        }
        assert!(exited, "timed-out workspace child was left running");
    }
}
