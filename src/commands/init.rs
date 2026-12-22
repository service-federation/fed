use crate::output::UserOutput;
use fed::config::{ComposeImport, Config};
use std::collections::BTreeSet;
use std::path::Path;

const TEMPLATE: &str = r#"# fed.yaml — your repository's runnable dev stack.
# `fed start` brings the whole thing up in dependency order, waiting on each healthcheck.
# This is a starting point: rename the services, swap the commands, delete what you don't use.
# Full reference: https://www.service-federation.com/docs/

parameters:
  # `type: port` grabs a free port, preferring the default. In a second checkout
  # or worktree, run `fed isolate enable` once to give it its own ports.
  API_PORT:
    type: port
    default: 8080
  FRONTEND_PORT:
    type: port
    default: 3000
  DB_PORT:
    type: port
    default: 5432

  DB_NAME:
    default: myapp_dev
  DB_USER:
    default: postgres

  # `type: secret` is generated on the first `fed start` and stored in
  # .fed/secrets.generated.env — fed keeps that directory out of git for you.
  # No password in your config, no secret in git.
  DB_PASSWORD:
    type: secret

services:
  database:
    image: postgres:16-alpine
    ports: ["{{DB_PORT}}:5432"]
    environment:
      POSTGRES_DB: '{{DB_NAME}}'
      POSTGRES_USER: '{{DB_USER}}'
      POSTGRES_PASSWORD: '{{DB_PASSWORD}}'
    # Dependents wait for this to pass, so nothing starts against a database that isn't
    # accepting connections yet.
    healthcheck:
      command: 'pg_isready -U {{DB_USER}}'

  backend:
    process: npm start
    cwd: ./backend
    depends_on: [database]
    # `install:` runs once per checkout — the first `fed start` runs it, later starts skip
    # it. Re-run it with `fed install`; clear it with `fed clean`. Use it for the slow setup
    # that only changes when you say so.
    install: npm install
    # `migrate:` runs on every `fed start`, after the database is healthy and before the
    # backend starts — so the schema is always current. Keep it idempotent.
    migrate: npm run migrate
    environment:
      PORT: '{{API_PORT}}'
      DATABASE_URL: 'postgres://{{DB_USER}}:{{DB_PASSWORD}}@localhost:{{DB_PORT}}/{{DB_NAME}}'
    healthcheck:
      http_get: 'http://localhost:{{API_PORT}}/health'

  frontend:
    process: npm run dev
    cwd: ./frontend
    depends_on: [backend]
    environment:
      PORT: '{{FRONTEND_PORT}}'
      BACKEND_URL: 'http://localhost:{{API_PORT}}'
    # Printed once the stack is up. In isolated mode it shows the port this checkout
    # actually got, so you always know where to open the app.
    startup_message: 'http://localhost:{{FRONTEND_PORT}}'

# The service `fed start` brings up by default (its dependencies come along).
entrypoint: frontend

# Scripts run a one-off task against this stack, with the same ports and secrets your
# services got. Run them with `fed <name>` — e.g. `fed test`.
scripts:
  test:
    depends_on: [backend]
    environment:
      API_URL: 'http://localhost:{{API_PORT}}'
    script: |
      npm test

# Profiles switch services on by context: tag one with `profiles: [production]`, then
# `fed -p production start`.
#
# Variants keep one service name over several implementations — useful during a
# rewrite. Give the service `variants:` instead of a `process:`, then
# `fed start --variant go` or `fed variant set go`.
#
# See https://www.service-federation.com/docs/configuration/
"#;

/// A `fed.yaml` that runs the services of an existing Compose file.
fn from_compose(compose_file: &Path) -> anyhow::Result<String> {
    let name = compose_file
        .file_name()
        .unwrap_or_default()
        .to_string_lossy();
    let mut config = Config {
        compose: vec![ComposeImport::File(format!("./{name}"))],
        ..Default::default()
    };
    let dir = compose_file.parent().unwrap_or(Path::new("."));
    fed::compose_import::expand(&mut config, dir)?;

    let needed: BTreeSet<&str> = config
        .services
        .values()
        .flat_map(|service| &service.depends_on)
        .map(|dependency| dependency.service_name())
        .collect();
    // Starting these starts the rest.
    let mut entrypoints: Vec<&str> = config
        .services
        .keys()
        .map(String::as_str)
        .filter(|service| !needed.contains(service))
        .collect();
    entrypoints.sort_unstable();
    let mut ports: Vec<(&str, String)> = config
        .parameters
        .iter()
        .filter_map(|(name, parameter)| {
            let port = parameter.default.as_ref()?.as_u64()?;
            Some((name.as_str(), port.to_string()))
        })
        .collect();
    ports.sort_unstable();

    let mut yaml = format!(
        "# Runs the services in {name} together with the programs you run outside Docker.\n\
         # fed never changes {name}, and `docker compose up` keeps working.\n\
         # Full reference: https://www.service-federation.com/docs/\n\n\
         compose: [./{name}]\n"
    );
    if !ports.is_empty() {
        yaml.push_str(&format!(
            "\n# The ports {name} publishes. A second checkout gets its own after\n\
             # `fed isolate enable`, so write {{{{{}}}}} instead of the number.\n",
            ports[0].0
        ));
        for (parameter, port) in &ports {
            yaml.push_str(&format!("#   {{{{{parameter}}}}} is {port} here\n"));
        }
    }
    // The service with the repo's own code is the one to run outside Docker.
    let own = config
        .services
        .iter()
        .filter(|(_, service)| {
            let plan = service.compose_plan.as_ref();
            plan.is_some_and(|plan| plan.builds && !plan.one_shot)
        })
        .min_by_key(|(name, service)| (service.ports.is_empty(), *name));
    if let Some((service, own)) = own {
        yaml.push_str(&format!(
            "\n# To run a service outside Docker, say how. It replaces the container and still\n\
             # waits for what the container waits for.\n\
             # services:\n#   {service}:\n#     process: npm run dev\n"
        ));
        let parameter = own.ports.iter().find_map(|port| {
            let (_, rest) = port.split_once("{{")?;
            Some(rest.split_once("}}")?.0)
        });
        if let Some(parameter) = parameter {
            yaml.push_str(&format!(
                "#     environment:\n#       PORT: '{{{{{parameter}}}}}'\n"
            ));
        }
    } else {
        yaml.push_str(&format!(
            "\n# A program that runs outside Docker, next to the containers.\n\
             # services:\n#   api:\n#     process: npm run dev\n#     depends_on: [{}]\n",
            entrypoints.join(", ")
        ));
        if let Some((parameter, _)) = ports.first() {
            yaml.push_str(&format!(
                "#     environment:\n#       SERVICE_URL: 'http://localhost:{{{{{parameter}}}}}'\n"
            ));
        }
    }
    yaml.push_str("\n# What `fed start` starts, along with everything it depends on.\n");
    yaml.push_str(&match entrypoints.as_slice() {
        [entrypoint] => format!("entrypoint: {entrypoint}\n"),
        _ => format!("entrypoints: [{}]\n", entrypoints.join(", ")),
    });
    Ok(yaml)
}

pub fn run_init(output: &Path, force: bool, out: &dyn UserOutput) -> anyhow::Result<()> {
    // Check if file exists and force flag not set
    if output.exists() && !force {
        out.error(&format!("Error: {} already exists", output.display()));
        out.error("Use --force to overwrite");
        return Err(anyhow::anyhow!("File already exists"));
    }

    if let Some(compose_file) = fed::compose_import::file_in_dir(match output.parent() {
        Some(dir) if !dir.as_os_str().is_empty() => dir,
        _ => Path::new("."),
    }) {
        std::fs::write(output, from_compose(&compose_file)?)?;
        out.success(&format!("Created {}", output.display()));
        out.status("\nNext steps:");
        out.status("  1. Run: fed start");
        out.status(&format!(
            "  2. Add the programs you run outside Docker to {}",
            output.display()
        ));
        return Ok(());
    }

    std::fs::write(output, TEMPLATE)?;
    out.success(&format!("Created {}", output.display()));
    out.status("\nNext steps:");
    out.status(&format!(
        "  1. Edit {} to match your services",
        output.display()
    ));
    let dir = output.parent().unwrap_or(Path::new(""));
    let missing: Vec<&str> = ["./backend", "./frontend"]
        .into_iter()
        .filter(|cwd| !dir.join(cwd).is_dir())
        .collect();
    if !missing.is_empty() {
        out.status(&format!(
            "     It is an example: {} {} not exist here, so `fed start` fails as written.",
            missing.join(" and "),
            if missing.len() == 1 { "does" } else { "do" }
        ));
    }
    out.status("  2. Run: fed start");

    Ok(())
}
