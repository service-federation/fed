//! A `compose:` import end to end: the documented example, `fed init` from a
//! Compose file, a second checkout, and a throwaway script stack.

use std::fs;
use std::path::Path;
use std::process::{Command, Output};
use tempfile::TempDir;

const COMPOSE: &str = r#"
services:
  db:
    image: redis:7-alpine
    ports: ["127.0.0.1:26379:6379"]
    volumes: ["data:/data"]
    healthcheck:
      test: ["CMD", "redis-cli", "ping"]
      interval: 1s
  seed:
    image: redis:7-alpine
    command: redis-cli -h db set seeded yes
    depends_on:
      db: { condition: service_healthy }
  # Runs on the host instead. Its condition says that seed exits by design.
  api:
    image: redis:7-alpine
    command: sleep 600
    depends_on:
      seed: { condition: service_completed_successfully }
volumes:
  data:
    name: NAME
"#;

const FED: &str = r#"
compose: [./compose.yaml]
services:
  api:
    process: 'echo "db is on {{DB_PORT}}"; exec sleep 600'
entrypoint: api
scripts:
  overwrite:
    isolated: true
    depends_on: [api]
    script: 'docker run --rm --network host redis:7-alpine redis-cli -p {{DB_PORT}} set owner script'
"#;

/// A checkout that is stopped and cleaned when the test ends, also on failure.
struct Checkout(TempDir);

impl Checkout {
    fn new(volume: &str, fed_yaml: Option<&str>) -> Self {
        let dir = TempDir::new().unwrap();
        fs::write(
            dir.path().join("compose.yaml"),
            COMPOSE.replace("NAME", volume),
        )
        .unwrap();
        if let Some(fed_yaml) = fed_yaml {
            fs::write(dir.path().join("fed.yaml"), fed_yaml).unwrap();
        }
        Self(dir)
    }

    fn run(&self, args: &[&str]) -> Output {
        Command::new(env!("CARGO_BIN_EXE_fed"))
            .args(args)
            .current_dir(self.0.path())
            .env("FED_NON_INTERACTIVE", "1")
            .output()
            .unwrap()
    }

    fn fed(&self, args: &[&str]) -> String {
        let output = self.run(args);
        let text = format!(
            "{}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(output.status.success(), "fed {args:?} failed:\n{text}");
        text
    }

    /// Matches the containers that Compose runs for this checkout.
    fn label(&self) -> String {
        format!(
            "label=com.docker.compose.project.working_dir={}",
            self.0.path().canonicalize().unwrap().display()
        )
    }

    fn port(&self) -> String {
        let list = self.fed(&["ports", "list"]);
        let line = list.lines().find(|line| line.ends_with("DB_PORT")).unwrap();
        line.split_whitespace().next().unwrap().to_string()
    }

    fn redis(&self, args: &[&str]) -> String {
        docker(
            &[
                &["run", "--rm", "--network", "host", "redis:7-alpine"][..],
                &["redis-cli", "-p", &self.port()],
                args,
            ]
            .concat(),
        )
    }
}

impl Drop for Checkout {
    fn drop(&mut self) {
        self.run(&["stop"]);
        self.run(&["clean"]);
    }
}

fn docker(args: &[&str]) -> String {
    let output = Command::new("docker").args(args).output().unwrap();
    String::from_utf8_lossy(&output.stdout).trim().to_string()
}

#[test]
#[cfg_attr(not(feature = "docker-tests"), ignore)] // Requires Docker (CI: cargo test --features docker-tests)
fn the_documented_imports_validate() {
    let docs = include_str!("../docs/advanced.md")
        .split_once("## Existing Docker Compose projects")
        .expect("docs/advanced.md must keep its Compose section")
        .1;
    let readme = include_str!("../README.md");
    let examples = [(readme, 0), (docs, 0), (docs, 1)];
    for (text, index) in examples {
        let block = text.split("```yaml").nth(index + 1).unwrap();
        let checkout = Checkout::new("unused", Some(block.split_once("```").unwrap().0));
        // The examples name the database `db` or `postgres`, and README.md uses
        // the port that the Compose file publishes for `api`.
        let compose = COMPOSE
            .replace(
                "  db:\n    image",
                "  postgres:\n    image: redis\n    ports: ['5432:5432']\n  db:\n    image",
            )
            .replace("command: sleep 600", "ports: ['3000:3000']")
            .replace("NAME", "unused");
        fs::write(checkout.0.path().join("compose.yaml"), compose).unwrap();
        checkout.fed(&["validate"]);
    }
}

#[test]
#[cfg_attr(not(feature = "docker-tests"), ignore)] // Requires Docker (CI: cargo test --features docker-tests)
fn init_writes_a_config_that_runs_the_compose_file() {
    let checkout = Checkout::new("unused", None);
    let missing = checkout.run(&["start"]);
    let hint = String::from_utf8_lossy(&missing.stderr).to_string();
    assert!(
        hint.contains("Create one from compose.yaml with `fed init`"),
        "{hint}"
    );

    checkout.fed(&["init"]);
    let written = fs::read_to_string(checkout.0.path().join("fed.yaml")).unwrap();
    assert!(written.contains("{{DB_PORT}} is 26379 here"), "{written}");
    assert!(written.contains("entrypoint: api"), "{written}");
    checkout.fed(&["validate"]);
}

#[test]
#[cfg_attr(not(feature = "docker-tests"), ignore)] // Requires Docker (CI: cargo test --features docker-tests)
fn checkouts_and_scripts_get_their_own_database() {
    let volume = format!("fed-test-{:08x}", rand_suffix());
    let main = Checkout::new(&volume, Some(FED));
    main.fed(&["start"]);
    assert_eq!(main.port(), "26379", "the main checkout keeps the port");
    assert!(main.fed(&["logs", "api"]).contains("db is on 26379"));
    assert_eq!(main.redis(&["get", "seeded"]), "yes");
    main.redis(&["set", "owner", "main"]);

    let status = main.fed(&["status"]);
    assert!(
        status.contains("completed") && status.contains("healthy"),
        "{status}"
    );

    // The file names its volume, so without isolation both would share it.
    let second = Checkout::new(&volume, Some(FED));
    second.fed(&["isolate", "enable"]);
    second.fed(&["start"]);
    assert_ne!(second.port(), "26379");
    assert_eq!(second.redis(&["get", "seeded"]), "yes");
    assert_eq!(second.redis(&["get", "owner"]), "");
    second.redis(&["set", "owner", "second"]);

    second.fed(&["overwrite"]);
    assert_eq!(second.redis(&["get", "owner"]), "second");
    assert_eq!(main.redis(&["get", "owner"]), "main");

    let id = isolation_id(second.0.path());
    second.fed(&["stop"]);
    second.fed(&["clean"]);
    let filter = format!("name=fed-{id}-");
    assert_eq!(docker(&["ps", "-aq", "--filter", &filter]), "");
    assert_eq!(docker(&["volume", "ls", "-q", "--filter", &filter]), "");
    assert_eq!(main.redis(&["get", "owner"]), "main");

    drop(main);
    assert_eq!(
        docker(&["volume", "rm", &volume]),
        volume,
        "fed leaves the main checkout's Compose volume to Compose"
    );
}

#[test]
#[cfg_attr(not(feature = "docker-tests"), ignore)] // Requires Docker (CI: cargo test --features docker-tests)
fn fed_yaml_adds_to_a_container() {
    let checkout = Checkout::new(
        "unused",
        Some(
            r#"
compose: [./compose.yaml]
parameters: { STORE: { type: port, default: 26380 } }
services:
  db:
    ports: ["127.0.0.1:{{STORE}}:6379"]
    environment: { GREETING: 'a $HOME b' }
entrypoint: db
"#,
        ),
    );
    // A healthcheck that cannot pass, as in images that lack the tool it uses.
    let compose = checkout.0.path().join("compose.yaml");
    let broken = fs::read_to_string(&compose)
        .unwrap()
        .replace(r#""redis-cli", "ping"]"#, r#""no-such-tool"]"#)
        .replace(r#"["data:/data"]"#, "[]");
    fs::write(&compose, broken).unwrap();

    let started = checkout.fed(&["start"]);
    assert!(started.contains("healthcheck did not pass"), "{started}");
    let id = docker(&["ps", "-q", "--filter", "publish=26380"]);
    assert_eq!(docker(&["exec", &id, "printenv", "GREETING"]), "a $HOME b");
}

/// The volume has no name of its own here, so Compose names it after the project,
/// and fed's own service has one that is also called `data`.
#[test]
#[cfg_attr(not(feature = "docker-tests"), ignore)] // Requires Docker (CI: cargo test --features docker-tests)
fn isolation_and_clean_leave_the_checkout_s_data_alone() {
    let checkout = Checkout::new(
        "unused",
        Some(
            r#"
compose: [./compose.yaml]
services:
  own: { image: "redis:7-alpine", volumes: ["data:/data"] }
entrypoints: [db, own]
"#,
        ),
    );
    let compose = checkout.0.path().join("compose.yaml");
    let text = fs::read_to_string(&compose).unwrap();
    fs::write(
        &compose,
        text.replace("  data:\n    name: unused", "  data: {}")
            .replace("26379", "26381"),
    )
    .unwrap();

    checkout.fed(&["start"]);
    checkout.redis(&["set", "owner", "checkout"]);
    checkout.fed(&["stop"]);

    checkout.fed(&["isolate", "enable"]);
    checkout.fed(&["start"]);
    assert_eq!(checkout.redis(&["get", "owner"]), "");
    checkout.redis(&["set", "owner", "isolated"]);
    let id = isolation_id(checkout.0.path());
    let volumes = docker(&["volume", "ls", "-q", "--filter", &format!("name=fed-{id}-")]);
    assert_eq!(volumes.lines().count(), 2, "{volumes}");
    checkout.fed(&["stop"]);
    checkout.fed(&["clean"]);
    checkout.fed(&["isolate", "disable"]);

    checkout.fed(&["start"]);
    checkout.redis(&["save"]);
    let own = docker(&[
        "volume",
        "ls",
        "-q",
        "--filter",
        "label=com.service-federation.managed=true",
    ]);
    checkout.fed(&["stop"]);
    checkout.fed(&["clean", "db"]);
    let left = docker(&[
        "volume",
        "ls",
        "-q",
        "--filter",
        "label=com.service-federation.managed=true",
    ]);
    let mine = own_volume(checkout.0.path());
    assert!(own.lines().any(|volume| volume == mine), "{own}");
    assert!(left.lines().any(|volume| volume == mine), "{left}");
    checkout.fed(&["start", "db"]);
    assert_eq!(checkout.redis(&["get", "owner"]), "checkout");
    let container = docker(&["ps", "-q", "--filter", &checkout.label()]);
    let volume = docker(&[
        "inspect",
        "--format",
        "{{range .Mounts}}{{.Name}}{{end}}",
        &container,
    ]);
    checkout.fed(&["stop"]);
    assert_eq!(docker(&["volume", "rm", &volume]), volume);
}

/// The volume of the `own` service outside isolation.
fn own_volume(checkout: &Path) -> String {
    format!("fed-{}-data", fed::service::hash_work_dir(checkout))
}

fn isolation_id(checkout: &Path) -> String {
    let output = Command::new(env!("CARGO_BIN_EXE_fed"))
        .args(["isolate", "status"])
        .current_dir(checkout)
        .output()
        .unwrap();
    let text = String::from_utf8_lossy(&output.stdout).to_string()
        + &String::from_utf8_lossy(&output.stderr);
    let start = text.find("iso-").expect("an isolation id");
    text[start..start + "iso-00000000".len()].to_string()
}

fn rand_suffix() -> u32 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .subsec_nanos()
}

/// A bucket or a table that a container creates and then exits, with the short
/// `depends_on` that most Compose files use for it.
#[test]
#[cfg_attr(not(feature = "docker-tests"), ignore)] // Requires Docker (CI: cargo test --features docker-tests)
fn a_dependency_that_exits_does_not_stop_the_app() {
    let fed_yaml = r#"
compose:
  - file: ./compose.yaml
    namespace: infra
    environment: { DIR: "{{DIR}}/sub", PORT: "{{PORT}}" }
parameters:
  DIR: { default: ./data }
  PORT: { type: port, default: 26391 }
services:
  api:
    process: exec sleep 600
    depends_on: [infra/setup]
entrypoints: [api, infra/app]
"#;
    let compose = r#"
services:
  setup:
    image: redis:7-alpine
    command: sleep 4
  app:
    image: redis:7-alpine
    ports: ["127.0.0.1:${PORT}:6379"]
    volumes: ["${DIR}:/data"]
    depends_on: [setup]
"#;
    let checkout = Checkout::new("unused", Some(fed_yaml));
    fs::write(checkout.0.path().join("compose.yaml"), compose).unwrap();
    checkout.fed(&["start"]);
    // Longer than setup runs plus a few rounds of the supervisor.
    std::thread::sleep(std::time::Duration::from_secs(20));

    let status = checkout.run(&["status", "--json"]).stdout;
    let status: serde_json::Value = serde_json::from_slice(&status).unwrap();
    for service in ["api", "infra/app"] {
        let state = &status[service]["status"];
        assert_eq!(state, "running", "{service} in {status:#}");
    }

    let running = || docker(&["ps", "-q", "--filter", &checkout.label()]);
    assert!(!running().is_empty());
    checkout.fed(&["stop", "infra/app"]);
    assert!(running().is_empty(), "`fed stop infra/app` must stop it");
}

#[test]
#[cfg_attr(not(feature = "docker-tests"), ignore)] // Requires Docker (CI: cargo test --features docker-tests)
fn containers_reach_each_other_by_container_name_in_isolation() {
    let name = format!("fed-test-db-{:08x}", rand_suffix());
    let compose = r#"
services:
  db:
    image: redis:7-alpine
    container_name: NAME
    healthcheck:
      test: ["CMD", "redis-cli", "ping"]
      interval: 1s
  ping:
    image: redis:7-alpine
    command: redis-cli -e -h NAME ping
    depends_on:
      db: { condition: service_healthy }
  app:
    image: redis:7-alpine
    command: sleep 600
    depends_on:
      ping: { condition: service_completed_successfully }
"#;
    let fed_yaml = r#"
compose: [./compose.yaml]
entrypoint: app
scripts:
  check:
    isolated: true
    depends_on: [app]
    script: 'true'
"#;
    let checkout = Checkout::new("unused", Some(fed_yaml));
    fs::write(
        checkout.0.path().join("compose.yaml"),
        compose.replace("NAME", &name),
    )
    .unwrap();

    checkout.fed(&["isolate", "enable"]);
    checkout.fed(&["start"]);
    checkout.fed(&["check"]);
}

/// Removes volumes when a test ends. Declare it before the [`Checkout`], so
/// that their containers are gone by then.
struct Volumes(Vec<String>);

impl Drop for Volumes {
    fn drop(&mut self) {
        for volume in &self.0 {
            docker(&["volume", "rm", volume]);
        }
    }
}

#[test]
#[cfg_attr(not(feature = "docker-tests"), ignore)] // Requires Docker (CI: cargo test --features docker-tests)
fn data_from_plain_compose_is_pointed_out_once() {
    let project = format!("fed-test-shop-{:08x}", rand_suffix());
    // The volume that `docker compose up` would have left behind.
    let old = format!("{project}_data");
    let mut volumes = Volumes(vec![old.clone()]);
    docker(&["volume", "create", &old]);
    let checkout = Checkout::new(
        "unused",
        Some("compose: [./compose.yaml]\nentrypoint: db\n"),
    );
    let compose = format!(
        "name: {project}\nservices:\n  db:\n    image: redis:7-alpine\n    command: sleep 600\n    volumes: ['data:/data']\nvolumes:\n  data:\n"
    );
    fs::write(checkout.0.path().join("compose.yaml"), compose).unwrap();

    let first = checkout.fed(&["start"]);
    let container = docker(&["ps", "-q", "--filter", &checkout.label()]);
    let new = docker(&[
        "inspect",
        "--format",
        "{{range .Mounts}}{{.Name}}{{end}}",
        &container,
    ]);
    volumes.0.push(new.clone());
    assert_ne!(new, old);
    for said in [&old, &new, &format!("`name: {old}`")] {
        assert!(first.contains(said.as_str()), "{said} in {first}");
    }

    checkout.fed(&["stop"]);
    let second = checkout.fed(&["start"]);
    assert!(!second.contains(&old), "{second}");
}

/// The name is the one Compose would choose, so it looks like no choice at all.
#[test]
#[cfg_attr(not(feature = "docker-tests"), ignore)] // Requires Docker (CI: cargo test --features docker-tests)
fn a_volume_named_as_advised_keeps_the_data_of_plain_compose() {
    let project = format!("fed-test-shop-{:08x}", rand_suffix());
    let old = format!("{project}_data");
    let _volumes = Volumes(vec![old.clone()]);
    docker(&["volume", "create", &old]);
    let checkout = Checkout::new(
        "unused",
        Some("compose: [./compose.yaml]\nentrypoint: db\n"),
    );
    let compose = format!(
        "name: {project}\nservices:\n  db:\n    image: redis:7-alpine\n    command: sleep 600\n    volumes: ['data:/data']\nvolumes:\n  data:\n    name: {old}\n"
    );
    fs::write(checkout.0.path().join("compose.yaml"), compose).unwrap();

    let start = checkout.fed(&["start"]);
    let container = docker(&["ps", "-q", "--filter", &checkout.label()]);
    let used = docker(&[
        "inspect",
        "--format",
        "{{range .Mounts}}{{.Name}}{{end}}",
        &container,
    ]);

    assert_eq!(used, old);
    assert!(!start.contains(&old), "{start}");
}

#[test]
#[cfg_attr(not(feature = "docker-tests"), ignore)] // Requires Docker (CI: cargo test --features docker-tests)
fn isolated_files_still_share_a_network_that_one_of_them_creates() {
    let network = format!("fed-test-net-{:08x}", rand_suffix());
    let db = format!(
        "services:\n  db:\n    image: redis:7-alpine\nnetworks:\n  default:\n    name: {network}\n"
    );
    let app = format!(
        "services:\n  app:\n    image: redis:7-alpine\n    command: sleep 600\n    depends_on:\n      ping: {{ condition: service_completed_successfully }}\n  ping:\n    image: redis:7-alpine\n    command: redis-cli -e -h db ping\nnetworks:\n  default:\n    name: {network}\n    external: true\n"
    );
    let fed_yaml = r#"
compose: [./app.yaml, ./compose.yaml]
services:
  ping:
    depends_on: [db]
entrypoint: app
"#;
    let checkout = Checkout::new("unused", Some(fed_yaml));
    fs::write(checkout.0.path().join("compose.yaml"), db).unwrap();
    fs::write(checkout.0.path().join("app.yaml"), app).unwrap();

    checkout.fed(&["isolate", "enable"]);
    checkout.fed(&["start"]);
    checkout.fed(&["stop"]);
}
