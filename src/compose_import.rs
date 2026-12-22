//! Top-level `compose:` imports.
//!
//! The Compose file stays the source of truth. fed asks `docker compose config`
//! what it means, adds one fed service per Compose service, and changes only
//! what two checkouts of the same repo would fight over. Those changes go to
//! Compose as a second file on stdin ([`ComposePlan::override_yaml`]), never
//! into the user's file.
//!
//! Imports are expanded while the config loads, so `entrypoint`, `depends_on`
//! and script dependencies can name Compose services, and `{{POSTGRES_PORT}}`
//! is declared before parameters are resolved.

use crate::config::{
    ComposeImport, ComposeImportOptions, Config, DependencyFailurePolicy, DependsOn, Parameter,
    Service, ServiceType,
};
use crate::docker::{FED_MANAGED_LABEL, FED_SCOPE_LABEL, runtime};
use crate::error::{Error, Result};
use crate::package::ServiceMerger;
use serde_json::{Value, json};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;

/// Stands in for a templated `environment:` value while the file is inspected,
/// because parameters are not resolved yet. A published port that comes out as
/// this value is one the user already passes in, so fed leaves it alone.
const TEMPLATED_VALUE: &str = "1";

/// Which stack of a checkout a Compose service runs in.
#[derive(Debug, Clone, Default, PartialEq)]
pub enum ComposeScope {
    /// The checkout's normal stack.
    #[default]
    Checkout,
    /// The checkout's stack after `fed isolate enable`, with the isolation id.
    /// It keeps the Compose project, which is already per checkout, so a stack
    /// an older fed started stays the same stack.
    Isolated(String),
    /// The short-lived stack of an `isolated: true` script. It runs next to the
    /// checkout's own stack, so it needs a project of its own.
    Throwaway(String),
}

impl ComposeScope {
    fn id(&self) -> Option<&str> {
        match self {
            Self::Checkout => None,
            Self::Isolated(id) | Self::Throwaway(id) => Some(id),
        }
    }

    /// The Compose project this stack runs `compose_file` in.
    ///
    /// Format: `fed-{hash of the path}`, or `fed-{scope}-{hash}` for a throwaway
    /// stack. The scope comes first because fed finds what a stack left behind
    /// by its `fed-{scope}-` prefix.
    pub fn project_name(&self, compose_file: &Path) -> String {
        let hash = crate::service::hash_work_dir(compose_file);
        match self {
            Self::Throwaway(id) => format!("fed-{id}-{hash}"),
            _ => format!("fed-{hash}"),
        }
    }
}

/// A network with a name of its own that an imported file creates.
#[derive(Debug, Clone, PartialEq)]
struct CreatedNetwork {
    file: PathBuf,
    key: String,
}

/// A Compose volume the project owns.
#[derive(Debug, Clone, PartialEq)]
struct OwnVolume {
    key: String,
    /// The name without fed's `fed-{scope}-` prefix.
    name: String,
    /// The name the file gives it, which every checkout would share.
    fixed_name: Option<String>,
}

impl OwnVolume {
    /// Whether `mounts`, which is [`Service::volumes`], uses it.
    fn is_in(&self, mounts: &[String]) -> bool {
        mounts
            .iter()
            .any(|mount| mount.split(':').next() == Some(&self.name))
    }
}

/// A volume under the name Compose uses for it when fed does not rename it.
#[derive(Debug, Clone, PartialEq)]
pub struct ComposeVolume {
    pub key: String,
    pub name: String,
    /// The service in question uses it, and so do other checkouts.
    pub shared: bool,
}

/// What fed needs to know about an imported Compose service beyond the fields
/// of [`Service`].
#[derive(Debug, Clone, Default, PartialEq)]
pub struct ComposePlan {
    /// `ports` come from fed.yaml instead of the Compose file.
    ports_from_fed: bool,
    /// Names of the variables fed.yaml adds to the container. Their values are
    /// in [`Service::environment`], next to the ones for the Compose command.
    container_environment: Vec<String>,
    /// The user's own `compose.override.yaml`, which `docker compose` would
    /// also have read.
    pub user_override: Option<PathBuf>,
    /// The service's ports as the Compose file publishes them, in the same
    /// order and form as [`Service::ports`]. Empty when fed does not manage them.
    pub declared_ports: Vec<String>,
    /// The file defines a healthcheck, so starting waits for it.
    pub has_healthcheck: bool,
    /// Another service waits for this one with `service_completed_successfully`.
    pub one_shot: bool,
    /// Compose builds the image, so the code is likely in this repo.
    pub builds: bool,
    /// The file's `container_name`, which other containers may use as a host
    /// name.
    container_name: Option<String>,
    /// Keys of the networks the service joins that are not external.
    own_networks: Vec<String>,
    /// Compose refuses a container name on a service with several containers.
    replicated: bool,
    /// The fed service name, as part of a container name.
    container: String,
    /// The service builds an image under a fixed tag no other service pulls.
    /// Two checkouts would otherwise run each other's build.
    has_private_image_tag: bool,
    /// The project name plain `docker compose` would use.
    project: String,
    volumes: Vec<OwnVolume>,
    /// Networks with an explicit, non-external name.
    named_networks: Vec<String>,
    /// Networks the file calls external that another imported file creates,
    /// under this file's key for them.
    sibling_networks: Vec<(String, CreatedNetwork)>,
}

impl ComposePlan {
    /// The override for `service`, or `None` when the file can run as written.
    ///
    /// Outside isolation only moved ports and what fed.yaml itself adds are
    /// overridden, so the main checkout keeps the names people already use.
    /// `environment` is [`Service::environment`]. `kept_volumes` are the keys of volumes
    /// that stay under the name Compose gives them.
    pub fn override_yaml(
        &self,
        service: &str,
        ports: &[String],
        environment: &HashMap<String, String>,
        project: &str,
        scope: &ComposeScope,
        kept_volumes: &[String],
    ) -> Option<String> {
        let scope_id = scope.id();
        let mut lines = Vec::new();
        // Commands that only look at a stack may not have resolved the ports.
        let resolved = !ports.iter().any(|port| port.contains("{{"));
        let moved = !self.declared_ports.is_empty() && ports != self.declared_ports;
        if resolved && (moved || self.ports_from_fed) {
            // Compose appends to `ports` by default; `!override` replaces it.
            lines.push(format!("    ports: !override {}", json!(ports)));
        }
        if !self.container_environment.is_empty() {
            let variables: BTreeMap<&String, String> = self
                .container_environment
                .iter()
                // Compose would read a `$` as the start of a variable.
                .filter_map(|name| Some((name, environment.get(name)?.replace('$', "$$"))))
                .collect();
            lines.push(format!("    environment: {}", json!(variables)));
        }
        // The names and the label below are the ones fed's own containers and
        // volumes have, so `fed clean` and `fed prune` find these too.
        match scope {
            ComposeScope::Isolated(id) if !self.replicated => {
                let name = json!(format!("fed-{id}-{}", self.container));
                lines.push(format!("    container_name: {name}"));
            }
            ComposeScope::Checkout => {}
            _ if self.container_name.is_some() => {
                lines.push("    container_name: !reset null".to_string());
            }
            _ => {}
        }
        // Keep the file's name resolvable for the containers in this stack. Not
        // on an external network, where the checkout's own stack answers to it.
        if let Some(name) = &self.container_name
            && scope_id.is_some()
            && !self.own_networks.is_empty()
        {
            let networks: BTreeMap<&String, Value> = self
                .own_networks
                .iter()
                .map(|key| (key, json!({ "aliases": [name] })))
                .collect();
            lines.push(format!("    networks: {}", json!(networks)));
        }
        if let Some(id) = scope_id {
            let mut labels = vec![FED_MANAGED_LABEL.to_string()];
            // Its containers are named after the project, which says nothing
            // about the stack to `fed prune`.
            if self.replicated {
                labels.push(format!("{FED_SCOPE_LABEL}={id}"));
            }
            lines.push(format!("    labels: {}", json!(labels)));
        }
        if scope_id.is_some() && self.has_private_image_tag {
            lines.push("    image: !reset null".to_string());
        }
        let mut yaml = String::new();
        if !lines.is_empty() {
            yaml = format!("services:\n  {}:\n{}\n", json!(service), lines.join("\n"));
        }
        if let Some(id) = scope_id {
            let moved: Vec<_> = self
                .volumes
                .iter()
                .filter(|volume| !kept_volumes.contains(&volume.key))
                .collect();
            if !moved.is_empty() {
                yaml.push_str("volumes:\n");
                for OwnVolume { key, name, .. } in moved {
                    yaml.push_str(&format!(
                        "  {}:\n    name: {}\n    labels: [{}]\n",
                        json!(key),
                        json!(format!("fed-{id}-{name}")),
                        json!(FED_MANAGED_LABEL)
                    ));
                }
            }
            let own = self
                .named_networks
                .iter()
                .map(|key| (key, format!("{project}_{key}")));
            // Where the other file's network goes, this one has to follow.
            let followed = self.sibling_networks.iter().map(|(key, other)| {
                let project = scope.project_name(&other.file);
                (key, format!("{project}_{}", other.key))
            });
            let networks: Vec<(&String, String)> = own.chain(followed).collect();
            if !networks.is_empty() {
                yaml.push_str("networks:\n");
                for (key, name) in networks {
                    yaml.push_str(&format!("  {}:\n    name: {}\n", json!(key), json!(name)));
                }
            }
        }
        (!yaml.is_empty()).then_some(yaml)
    }

    /// The volumes in `mounts` that Compose names after the project, as their
    /// key and the name plain `docker compose` gives them.
    pub fn volumes_named_after_project(&self, mounts: &[String]) -> Vec<(&str, String)> {
        self.volumes
            .iter()
            .filter(|volume| volume.fixed_name.is_none() && volume.is_in(mounts))
            .map(|volume| {
                let name = format!("{}_{}", self.project, volume.key);
                (volume.key.as_str(), name)
            })
            .collect()
    }

    /// The project's volumes under the names they have without the override.
    /// `mounts` is [`Service::volumes`].
    pub fn compose_volumes(&self, project: &str, mounts: &[String]) -> Vec<ComposeVolume> {
        self.volumes
            .iter()
            .map(|volume| ComposeVolume {
                key: volume.key.clone(),
                name: volume
                    .fixed_name
                    .clone()
                    .unwrap_or_else(|| format!("{project}_{}", volume.key)),
                shared: volume.fixed_name.is_some() && volume.is_in(mounts),
            })
            .collect()
    }
}

/// Expand the imports whose file exists relative to the config's directory.
/// The rest stay for [`expand`], which knows the work dir (`-w`).
///
/// Without a `docker` program nothing is expanded, so that `fed validate` still
/// checks the rest of the config, for example in CI.
pub fn expand_at_load(config: &mut Config, config_dir: &Path) -> Result<()> {
    if config.compose.is_empty() {
        return Ok(());
    }
    if which::which(runtime::binary()).is_err() {
        tracing::warn!(
            "The services in the Compose file are unknown, because '{}' is not installed",
            runtime::binary()
        );
        return Ok(());
    }
    if config
        .compose
        .iter()
        .all(|import| config_dir.join(import.options().file).exists())
    {
        expand(config, config_dir)?;
    }
    Ok(())
}

/// Names that generated ones must not repeat.
#[derive(Default)]
struct TakenNames {
    /// Volume names without the `fed-{scope}-` prefix.
    volumes: HashSet<String>,
    /// Port parameters this expansion has generated.
    parameters: HashSet<String>,
}

/// Expand every top-level Compose import into fed services.
pub fn expand(config: &mut Config, work_dir: &Path) -> Result<()> {
    let imports: Vec<ComposeImport> = std::mem::take(&mut config.compose);
    let mut files = HashSet::new();
    let mut names = TakenNames {
        // fed's own services put their volumes under `fed-{scope}-` too.
        volumes: config
            .services
            .values()
            .flat_map(|service| std::iter::once(service).chain(service.variants.values()))
            .flat_map(|service| &service.volumes)
            .filter_map(|volume| Some(volume.split_once(':')?.0.to_string()))
            .collect(),
        parameters: HashSet::new(),
    };
    let mut inspected = Vec::new();
    for import in imports {
        let options = import.options();
        let path = absolute_path(work_dir, &options.file)?;
        if !files.insert(path.clone()) {
            return Err(Error::Config(format!(
                "Compose file '{}' is imported more than once; include it once and use the generated services",
                options.file
            )));
        }
        let user_override = override_beside(&path);
        let environment = environment_at_load(&options, &config.parameters);
        let mut model = inspect(
            &options,
            &path,
            user_override.as_deref(),
            &environment,
            None,
        )?;
        if names_its_default(&model, &path, user_override.as_deref()) {
            let other = inspect(
                &options,
                &path,
                user_override.as_deref(),
                &environment,
                Some("fed-other-project"),
            )?;
            mark_explicit_names(&mut model, &other);
        }
        inspected.push((options, path, user_override, model));
    }
    // All files first: one may join a network that a later one creates.
    let created: HashMap<String, CreatedNetwork> = inspected
        .iter()
        .flat_map(|(_, path, _, model)| created_networks(path, model))
        .collect();
    for (options, path, user_override, model) in inspected {
        add_services(
            config,
            &options,
            &path,
            user_override,
            &model,
            &created,
            &mut names,
        )?;
    }
    Ok(())
}

/// The networks `model` creates under a name it chooses, by that name.
fn created_networks<'a>(
    file: &'a Path,
    model: &'a Value,
) -> impl Iterator<Item = (String, CreatedNetwork)> + 'a {
    own_resources(model, "networks").filter_map(|(key, value)| {
        let name = value.get("name")?.as_str()?.to_string();
        let network = CreatedNetwork {
            file: file.to_path_buf(),
            key: key.clone(),
        };
        explicitly_named(model, key, value).then_some((name, network))
    })
}

/// Set by [`mark_explicit_names`].
const EXPLICIT_NAME: &str = "x-fed-explicit-name";

/// Whether the file names the volume or network itself, instead of leaving it to
/// Compose.
fn explicitly_named(model: &Value, key: &str, value: &Value) -> bool {
    value.get(EXPLICIT_NAME).is_some() || !has_default_name(model, key, value)
}

fn has_default_name(model: &Value, key: &str, value: &Value) -> bool {
    let project = model.get("name").and_then(Value::as_str).unwrap_or("");
    value.get("name").and_then(Value::as_str) == Some(&format!("{project}_{key}"))
}

/// Whether the file may give a volume or network the very name that Compose
/// would. That is how a volume made by `docker compose up` is kept in use.
fn names_its_default(model: &Value, path: &Path, user_override: Option<&Path>) -> bool {
    let has_default_names = ["volumes", "networks"].iter().any(|kind| {
        own_resources(model, kind).any(|(key, value)| has_default_name(model, key, value))
    });
    has_default_names
        && [Some(path), user_override]
            .into_iter()
            .flatten()
            .any(|file| {
                // Asking Compose again takes time, so only when the text allows it.
                std::fs::read_to_string(file).is_ok_and(|text| {
                    text.lines().any(|line| {
                        line.starts_with("include:")
                            || (line.contains("name:") && !line.starts_with("name:"))
                    })
                })
            })
}

/// Mark the names in `model` that stay the same in `other`, which is the same
/// file under another project name.
fn mark_explicit_names(model: &mut Value, other: &Value) {
    for kind in ["volumes", "networks"] {
        let Some(resources) = model.get_mut(kind).and_then(Value::as_object_mut) else {
            continue;
        };
        for (key, value) in resources {
            let name_in_other = other
                .get(kind)
                .and_then(|resources| resources.get(key)?.get("name"));
            if value.get("name") == name_in_other
                && let Some(value) = value.as_object_mut()
            {
                value.insert(EXPLICIT_NAME.to_string(), Value::Bool(true));
            }
        }
    }
}

/// The file `docker compose` uses in `dir` when it is not told which one, in
/// Compose's own order of preference.
pub fn file_in_dir(dir: &Path) -> Option<PathBuf> {
    [
        "compose.yaml",
        "compose.yml",
        "docker-compose.yml",
        "docker-compose.yaml",
    ]
    .iter()
    .map(|name| dir.join(name))
    .find(|path| path.is_file())
}

/// The override file `docker compose` reads next to `file` when it is not told
/// which files to use. It looks for the same ones, in this order, whichever of
/// its own file names `file` has.
fn override_beside(file: &Path) -> Option<PathBuf> {
    let name = file.file_name()?.to_str()?;
    let found_without_flags = matches!(
        name,
        "compose.yaml" | "compose.yml" | "docker-compose.yaml" | "docker-compose.yml"
    );
    if !found_without_flags {
        return None;
    }
    [
        "compose.override.yml",
        "compose.override.yaml",
        "docker-compose.override.yml",
        "docker-compose.override.yaml",
    ]
    .iter()
    .map(|name| file.with_file_name(name))
    .find(|path| path.is_file())
}

/// The import's `environment:` as far as it is known before parameters are
/// resolved. A text parameter counts as its default, so that a path or an
/// address made from it is valid. Anything else becomes [`TEMPLATED_VALUE`].
fn environment_at_load(
    options: &ComposeImportOptions,
    parameters: &HashMap<String, Parameter>,
) -> HashMap<String, String> {
    let default_of = |template: &str| -> Option<String> {
        let name = template.strip_prefix("{{")?.strip_suffix("}}")?.trim();
        let default = parameters.get(name)?.default.as_ref()?.as_str()?;
        // A number may be a port, which has to stay recognisable.
        let usable = !default.contains("{{") && default.parse::<f64>().is_err();
        usable.then(|| default.to_string())
    };
    let known = |value: &String| match value.contains("{{") {
        true => default_of(value).unwrap_or_else(|| TEMPLATED_VALUE.to_string()),
        false => value.clone(),
    };
    options
        .environment
        .iter()
        .map(|(key, value)| (key.clone(), known(value)))
        .collect()
}

fn inspect(
    options: &ComposeImportOptions,
    path: &Path,
    user_override: Option<&Path>,
    environment: &HashMap<String, String>,
    project: Option<&str>,
) -> Result<Value> {
    let mut command = std::process::Command::new(runtime::binary());
    command.arg("compose");
    if let Some(project) = project {
        command.args(["-p", project]);
    }
    command.arg("-f").arg(path);
    if let Some(user_override) = user_override {
        command.arg("-f").arg(user_override);
    }
    for profile in &options.profiles {
        command.args(["--profile", profile]);
    }
    command.args(["config", "--format", "json"]);
    command.envs(environment);
    let mut output = command.output().map_err(|e| {
        Error::Config(format!(
            "Could not inspect Compose import '{}': {}",
            options.file, e
        ))
    })?;
    let templated = options.environment.values().any(|v| v.contains("{{"));
    if !output.status.success() && templated {
        // The stand-in may not fit where the file uses the variable, for example
        // as a path. The services and what they depend on are known without it.
        command.arg("--no-interpolate");
        if let Ok(uninterpolated) = command.output()
            && uninterpolated.status.success()
        {
            output = uninterpolated;
        }
    }
    if !output.status.success() {
        return Err(Error::Config(format!(
            "Could not normalize Compose import '{}': {}",
            options.file,
            String::from_utf8_lossy(&output.stderr).trim()
        )));
    }
    serde_json::from_slice(&output.stdout).map_err(|e| {
        Error::Config(format!(
            "Compose returned invalid JSON for '{}': {}",
            options.file, e
        ))
    })
}

fn add_services(
    config: &mut Config,
    options: &ComposeImportOptions,
    path: &Path,
    user_override: Option<PathBuf>,
    model: &Value,
    created: &HashMap<String, CreatedNetwork>,
    names: &mut TakenNames,
) -> Result<()> {
    let services = model
        .get("services")
        .and_then(Value::as_object)
        .ok_or_else(|| {
            Error::Config(format!("Compose import '{}' has no services", options.file))
        })?;
    let project = model.get("name").and_then(Value::as_str).unwrap_or("");
    let namespace = options.namespace.as_deref();

    let dependencies = |service: &Value| -> Vec<(String, String)> {
        service
            .get("depends_on")
            .and_then(Value::as_object)
            .into_iter()
            .flatten()
            // `required: false` may name a service whose profile is off.
            .filter(|(name, _)| services.contains_key(*name))
            .map(|(name, detail)| {
                let condition = detail.get("condition").and_then(Value::as_str);
                (name.clone(), condition.unwrap_or_default().to_string())
            })
            .collect()
    };
    let waited_for = |wanted: &str| -> HashSet<String> {
        services
            .values()
            .flat_map(&dependencies)
            .filter(|(_, condition)| condition == wanted)
            .map(|(name, _)| name)
            .collect()
    };
    let one_shots = waited_for("service_completed_successfully");
    // The healthcheck may be in the image, where Compose does not show it.
    let expected_healthy = waited_for("service_healthy");

    let mut volumes = Vec::new();
    for (key, value) in own_resources(model, "volumes") {
        let mut name = match namespace {
            Some(namespace) => format!("{namespace}_{key}"),
            None => key.clone(),
        };
        if !names.volumes.insert(name.clone()) {
            // Another file, or a service in fed.yaml, may also have a `data`.
            name = format!("{}_{name}", crate::service::hash_work_dir(path));
            names.volumes.insert(name.clone());
        }
        volumes.push(OwnVolume {
            key: key.clone(),
            name,
            fixed_name: explicitly_named(model, key, value)
                .then(|| {
                    value
                        .get("name")
                        .and_then(Value::as_str)
                        .map(str::to_string)
                })
                .flatten(),
        });
    }
    let named_networks: Vec<String> = own_resources(model, "networks")
        .filter(|(key, value)| explicitly_named(model, key, value))
        .map(|(key, _)| key.clone())
        .collect();
    let sibling_networks: Vec<(String, CreatedNetwork)> = model
        .get("networks")
        .and_then(Value::as_object)
        .into_iter()
        .flatten()
        .filter(|(_, value)| value.get("external").and_then(Value::as_bool) == Some(true))
        .filter_map(|(key, value)| {
            let other = created.get(value.get("name")?.as_str()?)?;
            (other.file != path).then(|| (key.clone(), other.clone()))
        })
        .collect();

    for (compose_name, value) in services {
        let fed_name = match namespace {
            Some(namespace) => format!("{namespace}/{compose_name}"),
            None => compose_name.clone(),
        };
        let existing = config.services.remove(&fed_name);
        if existing.as_ref().is_some_and(|s| s.compose_imported) {
            return Err(Error::Config(format!(
                "Compose import '{}' generates service '{}', but another import already does; add a namespace to one of them",
                options.file, fed_name
            )));
        }

        let one_shot = one_shots.contains(compose_name);
        let depends_on = dependencies(value)
            .into_iter()
            .map(|(dependency, _)| DependsOn::Structured {
                service: match namespace {
                    Some(namespace) => format!("{namespace}/{dependency}"),
                    None => dependency,
                },
                // In Compose, `depends_on` only orders the start. A container
                // that exits later does not stop the ones that depend on it.
                on_failure: DependencyFailurePolicy::Ignore,
            })
            .collect();

        let image = value.get("image").and_then(Value::as_str);
        let builds = |service: &Value| service.get("build").is_some_and(|b| !b.is_null());
        let image_pulled_elsewhere = services
            .values()
            .any(|other| !builds(other) && other.get("image").and_then(Value::as_str) == image);
        let healthcheck = value.get("healthcheck");
        // An entry with ports of its own needs no parameters for the file's.
        let ports_from_fed = existing
            .as_ref()
            .is_some_and(|entry| !entry.ports.is_empty() || entry.explicit_empty.contains("ports"));
        let (ports, declared_ports) = match ports_from_fed {
            true => Default::default(),
            false => manage_ports(config, &fed_name, value, &mut names.parameters),
        };

        let plan = ComposePlan {
            ports_from_fed,
            container_environment: existing
                .iter()
                .flat_map(|entry| entry.environment.keys().cloned())
                .collect(),
            user_override: user_override.clone(),
            declared_ports,
            has_healthcheck: expected_healthy.contains(compose_name)
                || healthcheck.is_some_and(|check| {
                    check.get("disable").and_then(Value::as_bool) != Some(true)
                        && check.pointer("/test/0").and_then(Value::as_str) != Some("NONE")
                }),
            one_shot,
            builds: builds(value),
            replicated: [value.get("scale"), value.pointer("/deploy/replicas")]
                .into_iter()
                .flatten()
                .any(|count| count.as_u64().is_some_and(|count| count != 1)),
            container: crate::service::sanitize_container_name_component(&fed_name),
            container_name: value
                .get("container_name")
                .and_then(Value::as_str)
                .map(str::to_string),
            // Absent with `network_mode`, which allows no networks.
            own_networks: value
                .get("networks")
                .and_then(Value::as_object)
                .into_iter()
                .flatten()
                .map(|(key, _)| key.clone())
                .filter(|key| {
                    own_resources(model, "networks").any(|(own, _)| own == key)
                        || sibling_networks.iter().any(|(sibling, _)| sibling == key)
                })
                .collect(),
            has_private_image_tag: image.is_some() && builds(value) && !image_pulled_elsewhere,
            project: project.to_string(),
            volumes: volumes.clone(),
            named_networks: named_networks.clone(),
            sibling_networks: sibling_networks.clone(),
        };
        let imported = Service {
            compose_file: Some(path.to_string_lossy().to_string()),
            compose_service: Some(compose_name.clone()),
            environment: options.environment.clone(),
            compose_profiles: options.profiles.clone(),
            compose_imported: true,
            compose_plan: Some(Arc::new(plan)),
            volumes: service_volumes(value, &volumes),
            ports,
            depends_on,
            ..Default::default()
        };
        let service = match existing {
            Some(entry) => combine(&fed_name, entry, imported, &options.file)?,
            None => imported,
        };
        config.services.insert(fed_name, service);
    }
    Ok(())
}

/// Combine a `services:` entry of fed.yaml with the Compose service of the same
/// name.
///
/// An entry that says how to run the service, such as `process:`, replaces the
/// container and keeps what the Compose file says it depends on. Any other entry
/// adds to the container.
fn combine(name: &str, mut entry: Service, imported: Service, file: &str) -> Result<Service> {
    let replaces = !entry.variants.is_empty()
        || !matches!(
            entry.service_type(),
            ServiceType::Oneshot | ServiceType::Undefined
        );
    if replaces {
        let dependencies = Service {
            depends_on: imported.depends_on,
            ..Default::default()
        };
        ServiceMerger::merge_service(&mut entry, &dependencies)?;
        return Ok(entry);
    }

    let not_for_compose = [
        ("build", entry.build.is_some()),
        ("command", entry.command.is_some()),
        ("cwd", entry.cwd.is_some()),
        ("platform", entry.platform.is_some()),
        ("resources", entry.resources.is_some()),
        ("tty", entry.tty),
        ("volumes", !entry.volumes.is_empty()),
    ];
    if let Some((key, _)) = not_for_compose.iter().find(|(_, used)| *used) {
        return Err(Error::Validation(format!(
            "Service '{name}' runs from '{file}', so fed.yaml cannot set its `{key}`. \
             Set it in the Compose file, or add `process:` or `image:` to run the service without Compose."
        )));
    }
    ServiceMerger::merge_service(&mut entry, &imported)?;
    Ok(entry)
}

/// The project's volumes or networks, without the external ones. Those are
/// declared as shared, so they stay shared.
fn own_resources<'a>(
    model: &'a Value,
    kind: &str,
) -> impl Iterator<Item = (&'a String, &'a Value)> {
    model
        .get(kind)
        .and_then(Value::as_object)
        .into_iter()
        .flatten()
        .filter(|(_, value)| value.get("external").and_then(Value::as_bool) != Some(true))
}

/// The service's named volumes in fed's `name:target` form.
fn service_volumes(service: &Value, own: &[OwnVolume]) -> Vec<String> {
    service
        .get("volumes")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|volume| {
            let key = volume.get("source")?.as_str()?;
            let name = &own.iter().find(|own| own.key == key)?.name;
            Some(format!("{name}:{}", volume.get("target")?.as_str()?))
        })
        .collect()
}

/// Declare a port parameter for each published port of the service. Returns the
/// ports with the parameter and as the file declares them.
///
/// The parameter is `<SERVICE>_PORT`, or `<SERVICE>_PORT_<container port>` when
/// the service publishes several. When that name is already taken, `_2` is added.
/// A port parameter of fed.yaml takes part when its default is the same port:
/// then it describes this one. With another default it is about something else.
fn manage_ports(
    config: &mut Config,
    name: &str,
    service: &Value,
    taken: &mut HashSet<String>,
) -> (Vec<String>, Vec<String>) {
    struct Published {
        host_ip: String,
        port: Option<u16>,
        target: u64,
        protocol: String,
    }
    let mut published = Vec::new();
    for port in service
        .get("ports")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
    {
        let host_port = match port.get("published").and_then(Value::as_str) {
            None | Some("" | "0") => None,
            Some(TEMPLATED_VALUE) => return Default::default(),
            // A range is Compose's own way to avoid a conflict.
            Some(value) => match value.parse::<u16>() {
                Ok(value) => Some(value),
                Err(_) => return Default::default(),
            },
        };
        let Some(target) = port.get("target").and_then(Value::as_u64) else {
            return Default::default();
        };
        let host_ip = port.get("host_ip").and_then(Value::as_str).unwrap_or("");
        published.push(Published {
            host_ip: match host_ip {
                "" => String::new(),
                ip if ip.contains(':') => format!("[{ip}]:"),
                ip => format!("{ip}:"),
            },
            port: host_port,
            target,
            protocol: port
                .get("protocol")
                .and_then(Value::as_str)
                .unwrap_or("tcp")
                .to_string(),
        });
    }

    let mut host_ports: Vec<u16> = published.iter().filter_map(|p| p.port).collect();
    host_ports.sort_unstable();
    host_ports.dedup();
    if host_ports.is_empty() {
        return Default::default();
    }
    let prefix: String = name
        .chars()
        .map(|c| match c.is_ascii_alphanumeric() {
            true => c.to_ascii_uppercase(),
            false => '_',
        })
        .collect();

    // The same number for TCP and UDP, or on two addresses, is one parameter.
    let mut parameters: HashMap<u16, String> = HashMap::new();
    published
        .iter()
        .map(|p| {
            let suffix = format!("{}/{}", p.target, p.protocol);
            let Some(port) = p.port else {
                // `host::container` keeps the address and lets Docker pick.
                let host = &p.host_ip;
                let entry = match host.is_empty() {
                    true => suffix,
                    false => format!("{host}:{suffix}"),
                };
                return (entry.clone(), entry);
            };
            let parameter = parameters
                .entry(port)
                .or_insert_with(|| {
                    let name = match host_ports.len() {
                        1 => format!("{prefix}_PORT"),
                        _ => format!("{prefix}_PORT_{}", p.target),
                    };
                    let numbered = (2..).map(|n| format!("{name}_{n}"));
                    std::iter::once(name.clone())
                        .chain(numbered)
                        .find(|name| {
                            let declared = config.parameters.get(name);
                            declared.is_none_or(|p| describes(p, port))
                                && taken.insert(name.clone())
                        })
                        .unwrap_or(name)
                })
                .clone();
            config
                .parameters
                .entry(parameter.clone())
                .or_insert_with(|| Parameter {
                    param_type: Some("port".to_string()),
                    default: Some(serde_yaml::Value::from(port)),
                    ..Default::default()
                });
            (
                format!("{}{{{{{parameter}}}}}:{suffix}", p.host_ip),
                format!("{}{port}:{suffix}", p.host_ip),
            )
        })
        .unzip()
}

/// Whether the parameter is a port parameter with this default.
fn describes(parameter: &Parameter, port: u16) -> bool {
    let default = match &parameter.default {
        Some(serde_yaml::Value::String(text)) => text.parse().ok(),
        Some(value) => value.as_u64(),
        None => None,
    };
    parameter.is_port_type() && default == Some(port.into())
}

fn absolute_path(work_dir: &Path, file: &str) -> Result<PathBuf> {
    work_dir.join(file).canonicalize().map_err(|e| {
        Error::Config(format!(
            "Could not resolve Compose import '{}': {}",
            file, e
        ))
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A model as `docker compose config --format json` prints it.
    fn model() -> Value {
        json!({
            "name": "shop",
            "services": {
                "db": {
                    "image": "postgres:16-alpine",
                    "container_name": "shop-db",
                    "healthcheck": { "test": ["CMD", "pg_isready"] },
                    "ports": [{ "target": 5432, "published": "5432", "protocol": "tcp", "host_ip": "127.0.0.1" }],
                    "volumes": [{ "type": "volume", "source": "data", "target": "/data" }]
                },
                "migrate": {
                    "image": "shop/api",
                    "build": { "context": "." },
                    "depends_on": { "db": { "condition": "service_healthy", "required": true } }
                },
                "mail": {
                    "image": "mailpit",
                    "ports": [
                        { "target": 1025, "published": "1025", "protocol": "tcp" },
                        { "target": 8025, "published": "8025", "protocol": "tcp" },
                        { "target": 9000, "protocol": "tcp" }
                    ],
                    "depends_on": {
                        "migrate": { "condition": "service_completed_successfully", "required": true },
                        "off": { "condition": "service_started", "required": false }
                    }
                }
            },
            "volumes": {
                "data": { "name": "shop-data" },
                "cache": { "name": "shop_cache" },
                "shared": { "name": "shared", "external": true }
            },
            "networks": { "default": { "name": "shop_default" }, "edge": { "name": "edge" } }
        })
    }

    fn import(config: &mut Config, options: ComposeImportOptions, model: &Value) {
        let path = Path::new("/repo/compose.yaml");
        add_services(
            config,
            &options,
            path,
            None,
            model,
            &HashMap::new(),
            &mut TakenNames::default(),
        )
        .unwrap();
    }

    #[test]
    fn the_override_is_the_one_docker_compose_would_read() {
        let dir = tempfile::tempdir().unwrap();
        let beside = |file: &str| {
            let found = override_beside(&dir.path().join(file))?;
            Some(found.file_name()?.to_str()?.to_string())
        };
        // Least preferred first, so that each new file takes over.
        for name in [
            "docker-compose.override.yaml",
            "docker-compose.override.yml",
            "compose.override.yaml",
            "compose.override.yml",
        ] {
            std::fs::write(dir.path().join(name), "").unwrap();
            assert_eq!(beside("compose.yaml").as_deref(), Some(name));
            assert_eq!(beside("docker-compose.yml").as_deref(), Some(name));
        }
        // Compose reads no override for a file it has to be told about.
        assert_eq!(beside("stack.yaml"), None);
    }

    fn options() -> ComposeImportOptions {
        ComposeImport::File("compose.yaml".to_string()).options()
    }

    fn imported() -> Config {
        let mut config = Config::default();
        import(&mut config, options(), &model());
        config
    }

    fn override_for(config: &Config, name: &str, ports: &[&str], scope: ComposeScope) -> Value {
        let service = &config.services[name];
        let ports: Vec<String> = ports.iter().map(|port| port.to_string()).collect();
        let yaml = service
            .compose_plan
            .as_ref()
            .unwrap()
            .override_yaml(
                service.compose_service.as_ref().unwrap(),
                &ports,
                &service.environment,
                "fed-1",
                &scope,
                &[],
            )
            .unwrap_or_else(|| "null".to_string());
        // `!override` and `!reset` are Compose's own tags.
        serde_yaml::from_str(&yaml.replace("!override ", "").replace("!reset ", "")).unwrap()
    }

    #[test]
    fn published_ports_become_parameters_with_the_file_s_port_as_default() {
        let config = imported();
        assert_eq!(
            config.services["db"].ports,
            ["127.0.0.1:{{DB_PORT}}:5432/tcp"]
        );
        assert_eq!(
            config.services["mail"].ports,
            [
                "{{MAIL_PORT_1025}}:1025/tcp",
                "{{MAIL_PORT_8025}}:8025/tcp",
                "9000/tcp"
            ]
        );
        assert_eq!(
            config.parameters["DB_PORT"].default,
            Some(serde_yaml::Value::from(5432))
        );
        assert!(config.parameters["DB_PORT"].is_port_type());
    }

    #[test]
    fn a_parameter_the_config_declares_is_used_as_it_is() {
        let mut config = Config::default();
        config.parameters.insert(
            "DB_PORT".to_string(),
            Parameter {
                param_type: Some("port".to_string()),
                default: Some(serde_yaml::Value::from(15432)),
                ..Default::default()
            },
        );
        import(&mut config, options(), &model());
        assert_eq!(
            config.parameters["DB_PORT"].default,
            Some(serde_yaml::Value::from(15432))
        );
    }

    #[test]
    fn every_host_port_gets_a_parameter_of_its_own() {
        let port = |target: u16, published: &str, protocol: &str| json!({ "target": target, "published": published, "protocol": protocol });
        let model = json!({ "name": "p", "services": {
            "web": { "ports": [port(80, "8080", "tcp"), port(80, "8081", "tcp")] },
            "dns": { "ports": [port(53, "5300", "tcp"), port(53, "5300", "udp")] },
            "my-db": { "ports": [port(5432, "5432", "tcp")] },
            "my_db": { "ports": [port(5432, "5433", "tcp")] }
        } });
        let mut config = Config::default();
        import(&mut config, options(), &model);
        assert_eq!(
            config.services["web"].ports,
            ["{{WEB_PORT_80}}:80/tcp", "{{WEB_PORT_80_2}}:80/tcp"]
        );
        assert_eq!(
            config.services["dns"].ports,
            ["{{DNS_PORT}}:53/tcp", "{{DNS_PORT}}:53/udp"]
        );
        assert_eq!(config.services["my-db"].ports, ["{{MY_DB_PORT}}:5432/tcp"]);
        assert_eq!(
            config.services["my_db"].ports,
            ["{{MY_DB_PORT_2}}:5432/tcp"]
        );
    }

    #[test]
    fn a_port_the_user_passes_in_is_left_alone() {
        let mut model = model();
        model["services"]["db"]["ports"][0]["published"] = json!(TEMPLATED_VALUE);
        let mut config = Config::default();
        import(&mut config, options(), &model);
        assert!(config.services["db"].ports.is_empty());
        assert!(!config.parameters.contains_key("DB_PORT"));
    }

    #[test]
    fn a_port_parameter_with_another_default_is_left_to_the_user() {
        let port = |default: u16| Parameter {
            param_type: Some("port".to_string()),
            default: Some(serde_yaml::Value::from(default)),
            ..Default::default()
        };
        let mut config = Config::default();
        config.parameters.insert("DB_PORT".to_string(), port(8080));
        import(&mut config, options(), &model());
        assert_eq!(
            config.services["db"].ports,
            ["127.0.0.1:{{DB_PORT_2}}:5432/tcp"]
        );
        assert_eq!(config.parameters["DB_PORT"].default, port(8080).default);

        let mut config = Config::default();
        config.parameters.insert("DB_PORT".to_string(), port(5432));
        import(&mut config, options(), &model());
        assert_eq!(
            config.services["db"].ports,
            ["127.0.0.1:{{DB_PORT}}:5432/tcp"]
        );
    }

    #[test]
    fn a_text_parameter_counts_as_its_default_while_the_file_is_inspected() {
        let mut config = Config::default();
        for (name, default) in [
            ("DIR", "./data"),
            ("NUMBER", "5433"),
            ("NESTED", "{{DIR}}/x"),
        ] {
            let parameter = Parameter {
                default: Some(default.into()),
                ..Default::default()
            };
            config.parameters.insert(name.to_string(), parameter);
        }
        let known = |value: &str| {
            let mut options = options();
            options.environment = HashMap::from([("X".to_string(), value.to_string())]);
            environment_at_load(&options, &config.parameters)["X"].clone()
        };
        assert_eq!(known("plain"), "plain");
        assert_eq!(known("{{ DIR }}"), "./data");
        assert_eq!(known("{{NUMBER}}"), TEMPLATED_VALUE);
        assert_eq!(known("{{NESTED}}"), TEMPLATED_VALUE);
        assert_eq!(known("{{DIR}}/sub"), TEMPLATED_VALUE);
    }

    #[test]
    fn dependency_conditions_are_kept() {
        let config = imported();
        let db = config.services["db"].compose_plan.as_ref().unwrap();
        let migrate = config.services["migrate"].compose_plan.as_ref().unwrap();
        assert!(db.has_healthcheck && !db.one_shot);
        assert!(migrate.one_shot);

        let dependencies = &config.services["mail"].depends_on;
        assert_eq!(
            dependencies.len(),
            1,
            "a service whose profile is off is no dependency"
        );
        assert_eq!(dependencies[0].service_name(), "migrate");
        assert_eq!(
            dependencies[0].failure_policy(),
            DependencyFailurePolicy::Ignore,
            "in Compose, an exit does not stop the services that depend on it"
        );
    }

    #[test]
    fn the_main_checkout_runs_the_file_as_written() {
        let config = imported();
        let same = override_for(
            &config,
            "db",
            &["127.0.0.1:5432:5432/tcp"],
            ComposeScope::Checkout,
        );
        assert_eq!(same, Value::Null);
        let unresolved = override_for(
            &config,
            "db",
            &["127.0.0.1:{{DB_PORT}}:5432/tcp"],
            ComposeScope::Checkout,
        );
        assert_eq!(unresolved, Value::Null);
        let moved = override_for(
            &config,
            "db",
            &["127.0.0.1:40000:5432/tcp"],
            ComposeScope::Checkout,
        );
        assert_eq!(
            moved,
            json!({ "services": { "db": { "ports": ["127.0.0.1:40000:5432/tcp"] } } })
        );
    }

    #[test]
    fn isolation_separates_every_name_except_external_ones() {
        let config = imported();
        let isolated = override_for(&config, "db", &[], ComposeScope::Isolated("iso-1".into()));
        assert_eq!(isolated["services"]["db"]["container_name"], "fed-iso-1-db");
        assert_eq!(isolated["volumes"]["data"]["name"], "fed-iso-1-data");
        assert_eq!(isolated["volumes"]["cache"]["name"], "fed-iso-1-cache");
        assert_eq!(isolated["volumes"].get("shared"), None);
        assert_eq!(
            isolated["networks"],
            json!({ "edge": { "name": "fed-1_edge" } })
        );

        let throwaway = override_for(&config, "db", &[], ComposeScope::Throwaway("iso-2".into()));
        assert_eq!(
            throwaway["services"]["db"]["container_name"],
            Value::Null,
            "a throwaway stack has a project of its own, which names its containers"
        );
    }

    #[test]
    fn a_container_name_stays_resolvable_in_isolation() {
        let mut model = model();
        model["services"]["db"]["networks"] = json!({ "default": null, "shared": null });
        model["networks"]["shared"] = json!({ "name": "shared", "external": true });
        model["services"]["mail"]["network_mode"] = json!("host");
        model["services"]["mail"]["container_name"] = json!("shop-mail");
        let mut config = Config::default();
        import(&mut config, options(), &model);

        for scope in [
            ComposeScope::Isolated("iso-1".into()),
            ComposeScope::Throwaway("iso-2".into()),
        ] {
            let db = override_for(&config, "db", &[], scope.clone());
            assert_eq!(
                db["services"]["db"]["networks"],
                json!({ "default": { "aliases": ["shop-db"] } })
            );
            // `network_mode` and `networks` exclude each other.
            let mail = override_for(&config, "mail", &[], scope);
            assert_eq!(mail["services"]["mail"].get("networks"), None);
        }
        let declared = ["127.0.0.1:5432:5432/tcp"];
        let own = override_for(&config, "db", &declared, ComposeScope::Checkout);
        assert_eq!(own, Value::Null);
    }

    #[test]
    fn the_containers_of_a_replicated_service_name_their_stack() {
        let mut model = model();
        model["services"]["db"]["deploy"] = json!({ "replicas": 2 });
        let mut config = Config::default();
        import(&mut config, options(), &model);
        let scope = ComposeScope::Isolated("iso-1".into());
        let db = override_for(&config, "db", &[], scope);
        assert_eq!(
            db["services"]["db"]["labels"],
            json!([
                "com.service-federation.managed=true",
                "com.service-federation.scope=iso-1"
            ])
        );
    }

    #[test]
    fn a_network_another_file_creates_is_followed_in_isolation() {
        let data = json!({
            "name": "data",
            "services": { "db": {} },
            "networks": { "shared": { "name": "shop-net" } }
        });
        let app = json!({
            "name": "app",
            "services": { "client": { "networks": { "joined": null }, "container_name": "c" } },
            "networks": { "joined": { "name": "shop-net", "external": true } }
        });
        let created = created_networks(Path::new("/repo/data.yaml"), &data).collect();
        let mut config = Config::default();
        add_services(
            &mut config,
            &options(),
            Path::new("/repo/app.yaml"),
            None,
            &app,
            &created,
            &mut TakenNames::default(),
        )
        .unwrap();

        for scope in [
            ComposeScope::Isolated("iso-1".into()),
            ComposeScope::Throwaway("iso-2".into()),
        ] {
            let client = override_for(&config, "client", &[], scope.clone());
            let project = scope.project_name(Path::new("/repo/data.yaml"));
            assert_eq!(
                client["networks"]["joined"]["name"],
                format!("{project}_shared")
            );
            assert_eq!(
                client["services"]["client"]["networks"]["joined"]["aliases"],
                json!(["c"])
            );
        }
        let own = override_for(&config, "client", &[], ComposeScope::Checkout);
        assert_eq!(own, Value::Null);
    }

    #[test]
    fn a_volume_an_older_fed_created_stays_in_use() {
        let config = imported();
        let plan = config.services["db"].compose_plan.as_ref().unwrap();
        assert_eq!(
            plan.compose_volumes("fed-1", &["data:/data".to_string()]),
            [
                ComposeVolume {
                    key: "cache".to_string(),
                    name: "fed-1_cache".to_string(),
                    shared: false,
                },
                ComposeVolume {
                    key: "data".to_string(),
                    name: "shop-data".to_string(),
                    shared: true,
                },
            ]
        );
        let yaml = plan
            .override_yaml(
                "db",
                &[],
                &HashMap::new(),
                "fed-1",
                &ComposeScope::Isolated("iso-1".into()),
                &["cache".to_string()],
            )
            .unwrap();
        assert!(!yaml.contains("fed-iso-1-cache"), "{yaml}");
        assert!(yaml.contains("fed-iso-1-data"), "{yaml}");
    }

    #[test]
    fn a_shared_image_tag_is_only_dropped_when_no_other_service_uses_it() {
        let scope = || ComposeScope::Isolated("iso-1".into());
        let config = imported();
        let own = override_for(&config, "migrate", &[], scope());
        assert!(own["services"]["migrate"].get("image").is_some());

        let mut model = model();
        model["services"]["db"]["image"] = json!("shop/api");
        let mut config = Config::default();
        import(&mut config, options(), &model);
        let shared = override_for(&config, "migrate", &[], scope());
        assert_eq!(shared["services"]["migrate"].get("image"), None);
    }

    fn imported_with(fed_yaml: &str) -> Result<Config> {
        let mut config = crate::config::Parser::new().parse_config(fed_yaml)?;
        let path = Path::new("/repo/compose.yaml");
        add_services(
            &mut config,
            &options(),
            path,
            None,
            &model(),
            &HashMap::new(),
            &mut TakenNames::default(),
        )?;
        Ok(config)
    }

    #[test]
    fn an_entry_that_runs_the_service_replaces_the_container() {
        let config = imported_with("services: { mail: { process: 'run {{MAIL_PORT_1025}}' } }");
        let config = config.unwrap();
        let mail = &config.services["mail"];
        assert_eq!(mail.service_type(), ServiceType::Process);
        assert_eq!(mail.depends_on[0].service_name(), "migrate");
        assert!(mail.ports.is_empty());
        assert!(config.parameters["MAIL_PORT_1025"].is_port_type());

        let alone = imported_with("services: { mail: { process: run, depends_on: [] } }");
        assert!(alone.unwrap().services["mail"].depends_on.is_empty());
    }

    #[test]
    fn any_other_entry_adds_to_the_container() {
        let config = imported_with(
            "services: { db: { ports: ['7000:5432'], environment: { MODE: 'a$b' }, startup_message: hi } }",
        )
        .unwrap();
        let db = &config.services["db"];
        assert_eq!(db.service_type(), ServiceType::DockerCompose);
        assert_eq!(db.startup_message.as_deref(), Some("hi"));
        assert!(!config.parameters.contains_key("DB_PORT"));
        assert_eq!(
            override_for(&config, "db", &["7000:5432"], ComposeScope::Checkout),
            json!({ "services": { "db": {
                "ports": ["7000:5432"], "environment": { "MODE": "a$$b" }
            } } })
        );
    }

    #[test]
    fn a_key_only_the_compose_file_can_set_is_an_error() {
        let error = imported_with("services: { db: { volumes: ['x:/x'] } }").unwrap_err();
        assert!(error.to_string().contains("`volumes`"), "{error}");
    }

    #[test]
    fn a_namespace_goes_into_every_generated_name() {
        let mut config = Config::default();
        let namespaced = ComposeImportOptions {
            namespace: Some("infra".to_string()),
            ..options()
        };
        import(&mut config, namespaced, &model());
        assert_eq!(
            config.services["infra/db"].ports,
            ["127.0.0.1:{{INFRA_DB_PORT}}:5432/tcp"]
        );
        assert_eq!(config.services["infra/db"].volumes, ["infra_data:/data"]);
        assert_eq!(
            config.services["infra/migrate"].depends_on[0].service_name(),
            "infra/db"
        );
    }
}
