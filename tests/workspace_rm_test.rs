//! `fed ws rm` must not lose a worktree's state unless it removes the worktree.

use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};

fn git(dir: &Path, args: &[&str]) {
    let output = Command::new("git")
        .args([
            "-c",
            "user.name=test",
            "-c",
            "user.email=test@example.com",
            "-c",
            "commit.gpgsign=false",
        ])
        .args(args)
        .current_dir(dir)
        .output()
        .expect("git runs");
    assert!(
        output.status.success(),
        "git {:?}: {}",
        args,
        String::from_utf8_lossy(&output.stderr)
    );
}

fn fed(home: &Path, dir: &Path, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_fed"))
        .args(args)
        .current_dir(dir)
        .env("HOME", home)
        .env("FED_STACK_REGISTRY_DIR", home.join("stacks"))
        .env("FED_NON_INTERACTIVE", "1")
        .output()
        .expect("fed runs")
}

fn pid_is_alive(pid: &str) -> bool {
    Command::new("kill")
        .args(["-0", pid])
        .stderr(std::process::Stdio::null())
        .status()
        .is_ok_and(|status| status.success())
}

/// A repository with one committed service, and a worktree `feat` next to it.
fn repository_with_worktree(temp: &Path) -> (PathBuf, PathBuf) {
    let repo = temp.join("repo");
    fs::create_dir(&repo).unwrap();
    git(&repo, &["init", "-q", "-b", "main"]);
    fs::write(
        repo.join("fed.yaml"),
        "services:\n  web:\n    process: echo $$ > ../web.pid; exec sleep 300\nentrypoint: web\n",
    )
    .unwrap();
    fs::write(repo.join("app.txt"), "one\n").unwrap();
    git(&repo, &["add", "."]);
    git(&repo, &["commit", "-q", "-m", "init"]);
    git(&repo, &["worktree", "add", "-q", "-b", "feat", "../feat"]);
    (repo, temp.join("feat"))
}

#[test]
fn refused_removal_keeps_state_and_services() {
    let temp = tempfile::tempdir().unwrap();
    let home = temp.path();
    let (repo, worktree) = repository_with_worktree(temp.path());

    let start = fed(home, &worktree, &["start"]);
    assert!(start.status.success(), "{:?}", start);
    let pid = fs::read_to_string(temp.path().join("web.pid")).unwrap();
    let pid = pid.trim();
    fs::write(worktree.join("app.txt"), "work in progress\n").unwrap();

    let refused = fed(home, &repo, &["ws", "rm", "feat"]);

    let message = String::from_utf8_lossy(&refused.stderr).into_owned();
    let still_running = pid_is_alive(pid);
    let state_kept = worktree.join(".fed/lock.db").exists();
    let removed = fed(home, &repo, &["ws", "rm", "feat", "--force"]);

    assert!(!refused.status.success());
    assert!(message.contains("uncommitted changes"), "{message}");
    assert!(state_kept, "the refused removal deleted .fed/");
    assert!(still_running, "the refused removal stopped the service");
    assert!(removed.status.success(), "{:?}", removed);
    assert!(!worktree.exists());
    assert!(!pid_is_alive(pid));
}

/// A repository that does not ignore `.fed/` still sees fed's files as fed's
/// own, and a committed `.fed/cloud.yaml` is not a change.
#[test]
fn fed_files_alone_do_not_refuse_the_removal() {
    let temp = tempfile::tempdir().unwrap();
    let home = temp.path();
    let (repo, worktree) = repository_with_worktree(temp.path());
    fs::create_dir(worktree.join(".fed")).unwrap();
    fs::write(worktree.join(".fed/notes"), "untracked\n").unwrap();

    let removed = fed(home, &repo, &["ws", "rm", "feat"]);
    assert!(removed.status.success(), "{:?}", removed);
    assert!(!worktree.exists());

    fs::create_dir(repo.join(".fed")).unwrap();
    fs::write(repo.join(".fed/cloud.yaml"), "org: acme\nproject: web\n").unwrap();
    git(&repo, &["add", "-f", ".fed/cloud.yaml"]);
    git(&repo, &["commit", "-q", "-m", "link"]);
    git(
        &repo,
        &["worktree", "add", "-q", "-b", "linked", "../linked"],
    );

    let removed = fed(home, &repo, &["ws", "rm", "linked"]);
    assert!(removed.status.success(), "{:?}", removed);
    assert!(!temp.path().join("linked").exists());
}

#[test]
fn locked_worktree_keeps_its_state() {
    let temp = tempfile::tempdir().unwrap();
    let home = temp.path();
    let (repo, worktree) = repository_with_worktree(temp.path());
    fs::create_dir(worktree.join(".fed")).unwrap();
    fs::write(worktree.join(".fed/notes"), "keep\n").unwrap();
    git(&repo, &["worktree", "lock", "../feat"]);

    let refused = fed(home, &repo, &["ws", "rm", "feat", "--force"]);

    assert!(!refused.status.success());
    assert!(worktree.join(".fed/notes").exists());
}
