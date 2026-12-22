//! fed must not report success for containers it cannot reach.
//!
//! A shell script stands in for `docker`, so these need no daemon and can make
//! one unreachable at will.

#![cfg(unix)]

use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::process::{Command, Output};

const FAKE_DOCKER: &str = r#"#!/bin/sh
# The plugin version needs no daemon.
if [ "$1 $2" = "compose version" ]; then
  echo "Docker Compose version v2.30.0"
  exit 0
fi
if [ -e "$(dirname "$0")/down" ]; then
  echo "Cannot connect to the Docker daemon. Is the docker daemon running?" >&2
  exit 1
fi
case "$1" in
  rm) echo "$*" >> "$(dirname "$0")/removals" ;;
  ps) echo fed-cache ;;
  run) echo 0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef ;;
  inspect) echo true ;;
  compose)
    removed="$(dirname "$0")/removed"
    case "$*" in
      *" up "*) rm -f "$removed" ;;
      *" rm "*) : > "$removed" ;;
      *"ps --format json"*) [ -e "$removed" ] || echo '[{"State":"running"}]' ;;
      *" ps -q"*) [ -e "$removed" ] || echo 0123456789ab ;;
    esac ;;
esac
exit 0
"#;

struct Project {
    temp: tempfile::TempDir,
}

impl Project {
    fn new(services: &str) -> Self {
        let temp = tempfile::tempdir().unwrap();
        let docker = temp.path().join("docker");
        fs::write(&docker, FAKE_DOCKER).unwrap();
        fs::set_permissions(&docker, fs::Permissions::from_mode(0o755)).unwrap();
        fs::write(
            temp.path().join("compose.yaml"),
            "services:\n  queue:\n    image: redis:7-alpine\n",
        )
        .unwrap();
        fs::write(temp.path().join("fed.yaml"), services).unwrap();
        Self { temp }
    }

    fn fed(&self, args: &[&str]) -> Output {
        Command::new(env!("CARGO_BIN_EXE_fed"))
            .args(args)
            .current_dir(self.temp.path())
            .env("HOME", self.temp.path())
            .env("FED_STACK_REGISTRY_DIR", self.temp.path().join("stacks"))
            .env("FED_NON_INTERACTIVE", "1")
            .env("FED_CONTAINER_RUNTIME", self.temp.path().join("docker"))
            .output()
            .expect("fed runs")
    }

    fn set_docker_down(&self, down: bool) {
        let marker = self.temp.path().join("down");
        if down {
            fs::write(marker, "").unwrap();
        } else {
            fs::remove_file(marker).unwrap();
        }
    }

    fn tracked(&self) -> Vec<String> {
        let db = rusqlite::Connection::open(self.temp.path().join(".fed/lock.db")).unwrap();
        let mut statement = db.prepare("SELECT id FROM services ORDER BY id").unwrap();
        statement
            .query_map([], |row| row.get(0))
            .unwrap()
            .map(Result::unwrap)
            .collect()
    }

    fn pid(&self, service: &str) -> String {
        let db = rusqlite::Connection::open(self.temp.path().join(".fed/lock.db")).unwrap();
        db.query_row("SELECT pid FROM services WHERE id = ?1", [service], |row| {
            row.get::<_, u32>(0)
        })
        .unwrap()
        .to_string()
    }
}

fn pid_is_alive(pid: &str) -> bool {
    Command::new("kill")
        .args(["-0", pid])
        .stderr(std::process::Stdio::null())
        .status()
        .is_ok_and(|status| status.success())
}

fn output_text(output: &Output) -> String {
    format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    )
}

const STACK: &str = r#"
services:
  cache:
    image: redis:7-alpine
  queue:
    compose_file: compose.yaml
    compose_service: queue
  web:
    process: exec sleep 300
entrypoints: [cache, queue, web]
"#;

#[test]
fn stop_keeps_containers_it_could_not_stop() {
    let project = Project::new(STACK);
    let start = project.fed(&["start"]);
    assert!(start.status.success(), "{}", output_text(&start));
    let pid = project.pid("web");

    project.set_docker_down(true);
    let status = project.fed(&["status"]);
    assert!(status.status.success(), "{}", output_text(&status));
    let stop = project.fed(&["stop"]);
    let text = output_text(&stop);
    let tracked = project.tracked();
    let process_alive = pid_is_alive(&pid);
    let named = project.fed(&["stop", "cache"]);

    project.set_docker_down(false);
    let stop_again = project.fed(&["stop"]);

    assert!(!stop.status.success(), "{text}");
    assert!(!text.contains("Services stopped"), "{text}");
    assert_eq!(tracked, ["cache", "queue"], "{text}");
    assert!(!process_alive, "the process service was not stopped");
    assert!(!named.status.success(), "{}", output_text(&named));
    assert!(stop_again.status.success(), "{}", output_text(&stop_again));
    assert!(project.tracked().is_empty());
}

#[test]
fn start_fails_when_docker_cannot_confirm_a_tracked_container() {
    let project = Project::new(
        "services:\n  cache:\n    compose_file: compose.yaml\n    compose_service: queue\nentrypoint: cache\n",
    );
    let start = project.fed(&["start"]);
    assert!(start.status.success(), "{}", output_text(&start));

    project.set_docker_down(true);
    let again = project.fed(&["start"]);
    let text = output_text(&again);

    assert!(!again.status.success(), "{text}");
    assert!(text.contains("Docker is not reachable"), "{text}");
    assert_eq!(project.tracked(), ["cache"], "{text}");
}

/// Stopping one service without a config that resolves works from state. The
/// other containers of the checkout are not orphans.
#[test]
fn stopping_one_service_leaves_the_containers_of_others() {
    let project = Project::new(STACK);
    let start = project.fed(&["start"]);
    assert!(start.status.success(), "{}", output_text(&start));
    let config = project.temp.path().join("fed.yaml");
    let removals = project.temp.path().join("removals");
    fs::write(
        &config,
        STACK.replace(
            "    image: redis:7-alpine\n",
            "    image: redis:7-alpine\n    environment: { TOKEN: '{{MISSING}}' }\n",
        ),
    )
    .unwrap();
    let _ = fs::remove_file(&removals);

    let stop = project.fed(&["stop", "web"]);
    let removed = fs::read_to_string(&removals).unwrap_or_default();
    let tracked = project.tracked();
    let stop_all = project.fed(&["stop"]);

    assert!(stop.status.success(), "{}", output_text(&stop));
    assert_eq!(tracked, ["cache", "queue"]);
    assert_eq!(removed, "", "containers of other services were removed");
    assert!(stop_all.status.success(), "{}", output_text(&stop_all));
}
