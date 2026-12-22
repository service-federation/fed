//! External service expansion for legacy dependency-based external services.
//!
//! This module handles the expansion of services with `type: external` that reference
//! a `dependency` field pointing to an external git repository.
//!
//! # Architecture
//!
//! The expansion process:
//! 1. Find all services with `type: external`
//! 2. Clone/update the external repository
//! 3. Load the external config (`fed.yaml` or `service-federation.yaml`)
//! 4. Resolve parameter templates from parent to external
//! 5. Import the target service and its dependencies with namespacing
//! 6. Adjust paths and dependencies for the imported services

use crate::config::{Config, Dependency, DependsOn, HealthCheck, Parser, Service, ServiceType};
use crate::dependency::GitOperations;
use crate::error::{Error, Result};
use crate::package::ServiceMerger;
use crate::parameter::Resolver;
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};

/// The config that declares an import, which is what its names refer to.
#[derive(Clone, Copy)]
struct Declaring<'a> {
    dependencies: &'a HashMap<String, Dependency>,
    /// Relative `file://` repositories are found from here.
    dir: &'a Path,
    /// What the import's `parameters:` templates may refer to. `None` when
    /// only the services are wanted, not their values: then nothing is
    /// resolved or cloned.
    parameters: Option<&'a HashMap<String, String>>,
}

/// Expands external services into the parent configuration.
///
/// This handles the legacy expansion of services that use `type: external`
/// with a `dependency` field referencing an external repository.
pub struct ExternalServiceExpander<'a> {
    config: &'a Config,
    resolver: &'a Resolver,
    work_dir: PathBuf,
}

impl<'a> ExternalServiceExpander<'a> {
    /// Create a new expander with references to config and resolver.
    pub fn new(config: &'a Config, resolver: &'a Resolver, work_dir: PathBuf) -> Self {
        Self {
            config,
            resolver,
            work_dir,
        }
    }

    /// Expand all external services, returning a new config with expanded services.
    ///
    /// This is the main entry point for external service expansion.
    pub async fn expand(&self) -> Result<Config> {
        let mut config = self.config.clone();

        // Find all external services
        let external_services = self.find_external_services();

        // Expand each external service
        for (service_name, service_config) in external_services {
            // In a scoped run, an external service whose parameter mapping
            // references a deferred parameter (an out-of-scope missing manual
            // secret, or a value derived from one) is outside the scanned
            // closure and will never be spawned. Skip expansion — otherwise
            // `build_parameter_mapping` resolves its templates eagerly and
            // hard-fails on a value this run never fetches. The unexpanded
            // placeholder stays in the config and is dropped by the same
            // deferral check in `resolve_config`. Unscoped runs defer nothing.
            if self.resolver.service_should_defer(&service_config) {
                tracing::debug!(
                    "deferring out-of-scope external service '{}': its parameter mapping references a deferred parameter",
                    service_name
                );
                continue;
            }
            self.expand_single_service(
                &mut config,
                &service_name,
                &service_config,
                Declaring {
                    dependencies: &self.config.dependencies,
                    dir: &self.work_dir,
                    parameters: Some(self.resolver.get_resolved_parameters()),
                },
                &mut Vec::new(),
            )?;
        }

        Ok(config)
    }

    /// The imports that are already on disk, without resolving any values.
    ///
    /// For commands that only report what is running: it needs no parameters,
    /// runs nothing and never clones or updates a repository. An import that
    /// cannot be read is left as written.
    pub(crate) fn expand_present(&self) -> Config {
        let mut config = self.config.clone();
        for (name, service) in self.find_external_services() {
            let mut attempt = config.clone();
            let declaring = Declaring {
                dependencies: &self.config.dependencies,
                dir: &self.work_dir,
                parameters: None,
            };
            match self.expand_single_service(
                &mut attempt,
                &name,
                &service,
                declaring,
                &mut Vec::new(),
            ) {
                Ok(()) => config = attempt,
                Err(e) => tracing::debug!("not showing the import '{}': {}", name, e),
            }
        }
        config
    }

    /// Find all services with type: external
    fn find_external_services(&self) -> Vec<(String, Service)> {
        self.config
            .services
            .iter()
            .filter(|(_, service)| service.service_type() == ServiceType::External)
            .map(|(name, service)| (name.clone(), service.clone()))
            .collect()
    }

    /// Expand a single external service into the config.
    ///
    /// An imported service may itself be an import, declared by the library
    /// it came from. `chain` holds the imports that led here, so that two
    /// libraries importing each other end in an error.
    fn expand_single_service(
        &self,
        config: &mut Config,
        service_name: &str,
        service_config: &Service,
        declaring: Declaring<'_>,
        chain: &mut Vec<(PathBuf, String)>,
    ) -> Result<()> {
        // Get dependency info
        let dep_name = service_config.dependency.as_ref().ok_or_else(|| {
            Error::Config(format!(
                "External service '{}' missing dependency",
                service_name
            ))
        })?;

        let dependency = declaring.dependencies.get(dep_name).ok_or_else(|| {
            Error::Config(format!(
                "Dependency '{}' not found for service '{}'",
                dep_name, service_name
            ))
        })?;

        // Clone/update the external repo
        let target_path = self.resolve_dependency_path(
            dep_name,
            dependency,
            declaring.dir,
            declaring.parameters.is_some(),
        )?;

        // Load external config
        let external_config = self.load_external_config(&target_path)?;

        // Build parameter mapping from parent to external
        let parameter_mapping = match declaring.parameters {
            Some(parameters) => Some(self.build_parameter_mapping(service_config, parameters)?),
            None => None,
        };

        // Get the target service name in external config
        let target_service_name = service_config.service.as_ref().ok_or_else(|| {
            Error::Config(format!(
                "External service '{}' missing 'service' field",
                service_name
            ))
        })?;

        // Check if target service exists in external config
        if !external_config.services.contains_key(target_service_name) {
            return Err(Error::Config(format!(
                "Service '{}' not found in external config in {:?}",
                target_service_name, target_path
            )));
        }

        // Only the directly-named target service must be exposed; services
        // pulled in transitively through its own dependency tree (collected
        // below) are exempt. This mirrors subsystem B's (dormant)
        // `merge_external_services` policy in `dependency/external.rs`.
        let target_service = &external_config.services[target_service_name];
        if !target_service.expose {
            return Err(Error::Config(format!(
                "External service '{}' (dependency '{}') is not marked expose: true in its own config. Mark it exposed before importing it as '{}'",
                target_service_name, dep_name, service_name
            )));
        }

        let identity = (
            target_path
                .canonicalize()
                .unwrap_or_else(|_| target_path.clone()),
            target_service_name.clone(),
        );
        if chain.contains(&identity) {
            return Err(Error::Config(format!(
                "Service '{}' imports '{}' from dependency '{}', which imports it again. Remove one of the two imports",
                service_name, target_service_name, dep_name
            )));
        }
        chain.push(identity);

        // Collect all services to import (target + dependencies)
        let services_to_import =
            collect_service_dependencies(&external_config, target_service_name);

        // Import each service with adjustments
        for import_name in services_to_import {
            if let Some(import_service) = external_config.services.get(&import_name) {
                let namespaced_name = if import_name == *target_service_name {
                    service_name.to_string() // Main service keeps original name
                } else {
                    format!("{}:{}", service_name, import_name)
                };

                let mut adjusted_service = self.adjust_imported_service(
                    import_service,
                    service_name,
                    &target_path,
                    parameter_mapping.as_ref(),
                )?;
                if import_name == *target_service_name {
                    adjusted_service = with_importer_settings(service_config, &adjusted_service)?;
                }

                let is_import = adjusted_service.service_type() == ServiceType::External;
                config
                    .services
                    .insert(namespaced_name.clone(), adjusted_service.clone());

                // The library's own imports are read relative to the library.
                if is_import {
                    self.expand_single_service(
                        config,
                        &namespaced_name,
                        &adjusted_service,
                        Declaring {
                            dependencies: &external_config.dependencies,
                            dir: &target_path,
                            parameters: parameter_mapping.as_ref(),
                        },
                        chain,
                    )?;
                }
            }
        }

        chain.pop();
        Ok(())
    }

    /// Resolve the path for an external dependency (clone if needed)
    fn resolve_dependency_path(
        &self,
        dep_name: &str,
        dependency: &Dependency,
        declaring_dir: &Path,
        fetch: bool,
    ) -> Result<PathBuf> {
        if dependency.repo.starts_with("file://") {
            let relative_path = dependency.repo.trim_start_matches("file://");
            Ok(declaring_dir.join(relative_path))
        } else {
            let cache_dir = self.work_dir.join(".service-federation/dependencies");

            let repo_name = dependency
                .repo
                .split('/')
                .next_back()
                .unwrap_or(dep_name)
                .trim_end_matches(".git");

            let target = cache_dir.join(repo_name);
            if !fetch {
                return Ok(target);
            }

            std::fs::create_dir_all(&cache_dir)?;
            GitOperations::clone_or_update(
                &dependency.repo,
                dependency.branch.as_deref(),
                &target,
            )?;

            Ok(target)
        }
    }

    /// Load external config from a repository path
    fn load_external_config(&self, repo_path: &Path) -> Result<Config> {
        let parser = Parser::new();
        let config_path =
            crate::config::discovery::config_file_in_dir(repo_path).ok_or_else(|| {
                Error::Config(format!(
                    "External config not found at {:?}",
                    repo_path.join(crate::config::discovery::DEFAULT_CONFIG_FILENAME)
                ))
            })?;

        parser.load_config(&config_path)
    }

    /// Build parameter mapping from parent templates to resolved values
    fn build_parameter_mapping(
        &self,
        service_config: &Service,
        parameters: &HashMap<String, String>,
    ) -> Result<HashMap<String, String>> {
        let mut parameter_mapping = HashMap::new();

        for (external_param, parent_template) in &service_config.parameters {
            let resolved_value = self
                .resolver
                .resolve_template(parent_template, parameters)?;
            parameter_mapping.insert(external_param.clone(), resolved_value);
        }

        Ok(parameter_mapping)
    }

    /// Adjust an imported service for the parent context
    fn adjust_imported_service(
        &self,
        import_service: &Service,
        parent_service_name: &str,
        target_path: &Path,
        parameter_mapping: Option<&HashMap<String, String>>,
    ) -> Result<Service> {
        let mut adjusted = import_service.clone();

        // Adjust CWD to be relative to external repo. A library's own import
        // without one must not get it, or it would override the directory of
        // the service that import brings in.
        if adjusted.cwd.is_some() || adjusted.service_type() != ServiceType::External {
            adjusted.cwd = Some(match adjusted.cwd {
                Some(ref cwd) => target_path.join(cwd).to_string_lossy().to_string(),
                None => target_path.to_string_lossy().to_string(),
            });
        }

        // Adjust dependencies to use namespaced names
        adjusted.depends_on = adjusted
            .depends_on
            .iter()
            .map(|dep| DependsOn::Simple(format!("{}:{}", parent_service_name, dep.service_name())))
            .collect();

        let Some(parameter_mapping) = parameter_mapping else {
            return Ok(adjusted);
        };

        // Resolve templates in various fields
        Resolver::substitute_plain_fields(&mut adjusted, parameter_mapping);

        if let Some(ref process) = adjusted.process {
            adjusted.process = Some(self.resolver.resolve_template(process, parameter_mapping)?);
        }

        if let Some(ref install) = adjusted.install {
            adjusted.install = Some(self.resolver.resolve_template(install, parameter_mapping)?);
        }

        // Resolve environment variables
        let mut resolved_env = HashMap::new();
        for (key, value) in &adjusted.environment {
            resolved_env.insert(
                key.clone(),
                self.resolver.resolve_template(value, parameter_mapping)?,
            );
        }
        adjusted.environment = resolved_env;

        // Resolve ports
        let mut resolved_ports = Vec::new();
        for port in &adjusted.ports {
            resolved_ports.push(self.resolver.resolve_template(port, parameter_mapping)?);
        }
        adjusted.ports = resolved_ports;

        // Resolve healthcheck
        if let Some(ref healthcheck) = adjusted.healthcheck {
            adjusted.healthcheck = Some(self.resolve_healthcheck(healthcheck, parameter_mapping)?);
        }

        Ok(adjusted)
    }

    /// Resolve templates in a healthcheck
    fn resolve_healthcheck(
        &self,
        healthcheck: &HealthCheck,
        parameter_mapping: &HashMap<String, String>,
    ) -> Result<HealthCheck> {
        Ok(match healthcheck {
            HealthCheck::HttpGet { http_get, timing } => HealthCheck::HttpGet {
                http_get: self
                    .resolver
                    .resolve_template(http_get, parameter_mapping)?,
                timing: timing.clone(),
            },
            HealthCheck::CommandMap { command, timing } => HealthCheck::CommandMap {
                command: self.resolver.resolve_template(command, parameter_mapping)?,
                timing: timing.clone(),
            },
            HealthCheck::Command(cmd) => {
                HealthCheck::Command(self.resolver.resolve_template(cmd, parameter_mapping)?)
            }
        })
    }
}

/// Apply what the importing config says about a `dependency:` service on top of
/// the service it imports, the same way `extends:` does: the importer wins, and
/// lists are combined. Its `depends_on` names the importer's own services.
fn with_importer_settings(importer: &Service, imported: &Service) -> Result<Service> {
    let mut service = importer.clone();
    // These describe the import itself and are used up by it.
    service.dependency = None;
    service.service = None;
    service.parameters.clear();
    // Writing `depends_on: []` here never removed anything from a library.
    service.explicit_empty.clear();
    ServiceMerger::merge_service(&mut service, imported)?;
    Ok(service)
}

/// Collect all services that need to be imported (target + dependencies).
///
/// Uses depth-first traversal to collect dependencies before dependents,
/// ensuring proper ordering for import.
pub fn collect_service_dependencies(config: &Config, target_service: &str) -> Vec<String> {
    let mut result = Vec::new();
    let mut visited = HashSet::new();

    collect_deps_recursive(config, target_service, &mut visited, &mut result);

    result
}

/// Recursively collect service dependencies in dependency-first order.
fn collect_deps_recursive(
    config: &Config,
    service_name: &str,
    visited: &mut HashSet<String>,
    result: &mut Vec<String>,
) {
    if visited.contains(service_name) {
        return;
    }
    visited.insert(service_name.to_string());

    if let Some(service) = config.services.get(service_name) {
        // First collect dependencies
        for dep in &service.depends_on {
            collect_deps_recursive(config, dep.service_name(), visited, result);
        }

        // Then add this service
        result.push(service_name.to_string());
    }
}

#[cfg(test)]
#[allow(clippy::field_reassign_with_default)]
mod tests {
    use super::*;

    fn create_test_config() -> Config {
        let mut config = Config::default();

        // Service A depends on B
        let mut service_a = Service::default();
        service_a.depends_on = vec![DependsOn::Simple("service_b".to_string())];
        config.services.insert("service_a".to_string(), service_a);

        // Service B depends on C
        let mut service_b = Service::default();
        service_b.depends_on = vec![DependsOn::Simple("service_c".to_string())];
        config.services.insert("service_b".to_string(), service_b);

        // Service C has no dependencies
        config
            .services
            .insert("service_c".to_string(), Service::default());

        config
    }

    #[test]
    fn test_collect_service_dependencies_simple() {
        let config = create_test_config();

        let deps = collect_service_dependencies(&config, "service_c");
        assert_eq!(deps, vec!["service_c"]);
    }

    #[test]
    fn test_collect_service_dependencies_with_chain() {
        let config = create_test_config();

        let deps = collect_service_dependencies(&config, "service_a");
        // Should be: C first, then B, then A
        assert_eq!(deps, vec!["service_c", "service_b", "service_a"]);
    }

    #[test]
    fn test_collect_service_dependencies_nonexistent() {
        let config = create_test_config();

        let deps = collect_service_dependencies(&config, "nonexistent");
        assert!(deps.is_empty());
    }

    #[test]
    fn test_collect_service_dependencies_partial_chain() {
        let config = create_test_config();

        let deps = collect_service_dependencies(&config, "service_b");
        assert_eq!(deps, vec!["service_c", "service_b"]);
    }

    // ── `expose: true` enforcement (D1 Option A, subsystem A) ───────────
    //
    // These build a real tempdir fixture — a parent config plus an external
    // `file://`-referenced repo with its own fed.yaml — and drive
    // `expand_single_service` end-to-end, since nothing else in the crate
    // exercises `ExternalServiceExpander::expand()` against a real fixture.

    /// Write an external repo at `<tempdir>/<dir_name>/fed.yaml` containing a
    /// `target` service (optionally exposed) that depends on a `helper`
    /// service (never exposed, to prove the transitive exemption).
    fn write_external_repo(root: &Path, dir_name: &str, target_expose: bool) -> PathBuf {
        let repo_dir = root.join(dir_name);
        std::fs::create_dir_all(&repo_dir).unwrap();

        let expose_line = if target_expose {
            "    expose: true\n"
        } else {
            ""
        };
        let yaml = format!(
            "services:\n\
             \x20\x20target:\n\
             \x20\x20\x20\x20process: \"echo target\"\n\
             {expose_line}\
             \x20\x20\x20\x20depends_on:\n\
             \x20\x20\x20\x20\x20\x20- helper\n\
             \x20\x20helper:\n\
             \x20\x20\x20\x20process: \"echo helper\"\n\
             entrypoint: target\n"
        );

        std::fs::write(repo_dir.join("fed.yaml"), yaml).unwrap();
        repo_dir
    }

    fn make_importer_config(dep_dir_name: &str) -> Config {
        let mut config = Config::default();

        let mut dependency_service = Service::default();
        dependency_service.dependency = Some("ext".to_string());
        dependency_service.service = Some("target".to_string());
        config
            .services
            .insert("imported".to_string(), dependency_service);

        config.dependencies.insert(
            "ext".to_string(),
            crate::config::Dependency {
                repo: format!("file://{}", dep_dir_name),
                branch: None,
            },
        );

        config
    }

    #[tokio::test]
    async fn test_expand_unexposed_target_fails() {
        let temp_dir = tempfile::tempdir().unwrap();
        write_external_repo(temp_dir.path(), "ext-repo", false);

        let config = make_importer_config("ext-repo");
        let resolver = Resolver::new();
        let expander =
            ExternalServiceExpander::new(&config, &resolver, temp_dir.path().to_path_buf());

        let result = expander.expand().await;

        assert!(
            result.is_err(),
            "importing an unexposed target service should fail"
        );
        let err = result.unwrap_err().to_string();
        assert!(
            err.contains("expose: true"),
            "error should mention expose: true, got: {}",
            err
        );
        assert!(
            err.contains("target") && err.contains("ext") && err.contains("imported"),
            "error should name the target service, dependency, and importing service, got: {}",
            err
        );
    }

    #[tokio::test]
    async fn test_expand_exposed_target_succeeds_and_imports_unexposed_transitive_dependency() {
        let temp_dir = tempfile::tempdir().unwrap();
        write_external_repo(temp_dir.path(), "ext-repo", true);

        let config = make_importer_config("ext-repo");
        let resolver = Resolver::new();
        let expander =
            ExternalServiceExpander::new(&config, &resolver, temp_dir.path().to_path_buf());

        let result = expander.expand().await;

        assert!(
            result.is_ok(),
            "importing an exposed target service should succeed: {:?}",
            result.err()
        );
        let expanded = result.unwrap();

        // Target is imported under the parent service's own name.
        assert!(
            expanded.services.contains_key("imported"),
            "expected the exposed target service to be imported as 'imported'"
        );

        // Its transitive dependency ("helper", never exposed) still comes
        // along, namespaced — the exemption applies to everything except the
        // directly-named target.
        assert!(
            expanded.services.contains_key("imported:helper"),
            "expected the unexposed transitive dependency 'helper' to be imported alongside the exposed target"
        );
    }

    fn write_repo(root: &Path, dir_name: &str, yaml: &str) {
        let repo_dir = root.join(dir_name);
        std::fs::create_dir_all(&repo_dir).unwrap();
        std::fs::write(repo_dir.join("fed.yaml"), yaml).unwrap();
    }

    #[tokio::test]
    async fn imports_declared_by_a_library_are_followed_from_the_library() {
        let temp_dir = tempfile::tempdir().unwrap();
        write_repo(
            temp_dir.path(),
            "libs/web",
            r#"
dependencies: { logs: { repo: "file://../logs" } }
services:
  web:
    expose: true
    process: echo web
    depends_on: [log]
  log:
    dependency: logs
    service: collector
    parameters: { LEVEL: "{{LEVEL}}" }
"#,
        );
        write_repo(
            temp_dir.path(),
            "libs/logs",
            r#"
services:
  store: { process: echo store }
  collector:
    expose: true
    process: echo {{LEVEL}}
    clean: rm {{LEVEL}}.log
    depends_on: [store]
"#,
        );

        let mut config = make_importer_config("libs/web");
        let imported = config.services.get_mut("imported").unwrap();
        imported.service = Some("web".to_string());
        imported
            .parameters
            .insert("LEVEL".to_string(), "debug".to_string());

        let resolver = Resolver::new();
        let expanded =
            ExternalServiceExpander::new(&config, &resolver, temp_dir.path().to_path_buf())
                .expand()
                .await
                .unwrap();

        let log = &expanded.services["imported:log"];
        assert_eq!(log.process.as_deref(), Some("echo debug"));
        assert_eq!(log.clean.as_deref(), Some("rm debug.log"));
        assert_eq!(log.depends_on[0].service_name(), "imported:log:store");
        assert!(expanded.services.contains_key("imported:log:store"));
    }

    #[tokio::test]
    async fn libraries_importing_each_other_are_an_error() {
        let temp_dir = tempfile::tempdir().unwrap();
        for (name, other) in [("one", "two"), ("two", "one")] {
            write_repo(
                temp_dir.path(),
                name,
                &format!(
                    r#"
dependencies: {{ other: {{ repo: "file://../{other}" }} }}
services:
  target:
    expose: true
    process: echo target
    depends_on: [back]
  back: {{ dependency: other, service: target }}
"#
                ),
            );
        }

        let config = make_importer_config("one");
        let resolver = Resolver::new();
        let error = ExternalServiceExpander::new(&config, &resolver, temp_dir.path().to_path_buf())
            .expand()
            .await
            .unwrap_err()
            .to_string();

        assert!(error.contains("imports it again"), "{error}");
    }

    #[tokio::test]
    async fn the_importers_settings_apply_to_the_imported_service() {
        let temp_dir = tempfile::tempdir().unwrap();
        write_repo(
            temp_dir.path(),
            "lib",
            r#"
services:
  helper: { process: echo helper }
  web:
    expose: true
    process: echo web
    environment: { MODE: lib, KEPT: lib }
    depends_on: [helper]
"#,
        );
        let parser = Parser::new();
        std::fs::write(
            temp_dir.path().join("fed.yaml"),
            r#"
dependencies: { ext: { repo: "file://lib" } }
defaults:
  environment: { MODE: default, FROM_DEFAULTS: "yes" }
services:
  db: { process: echo db }
  imported:
    dependency: ext
    service: web
    depends_on: [db]
    environment: { MODE: app }
"#,
        )
        .unwrap();
        let config = parser
            .load_config(temp_dir.path().join("fed.yaml"))
            .unwrap();

        let resolver = Resolver::new();
        let expanded =
            ExternalServiceExpander::new(&config, &resolver, temp_dir.path().to_path_buf())
                .expand()
                .await
                .unwrap();

        let imported = &expanded.services["imported"];
        assert_eq!(imported.service_type(), ServiceType::Process);
        assert_eq!(imported.environment["MODE"], "app");
        assert_eq!(imported.environment["KEPT"], "lib");
        // `defaults:` describes the project's own services, not a library's.
        assert!(!imported.environment.contains_key("FROM_DEFAULTS"));
        let mut depends_on: Vec<&str> = imported
            .depends_on
            .iter()
            .map(|dep| dep.service_name())
            .collect();
        depends_on.sort();
        assert_eq!(depends_on, ["db", "imported:helper"]);
        assert_eq!(
            imported.cwd.as_deref(),
            temp_dir.path().join("lib").to_str()
        );
    }

    #[test]
    fn expanding_what_is_present_clones_nothing_and_needs_no_values() {
        let temp_dir = tempfile::tempdir().unwrap();
        write_repo(
            temp_dir.path(),
            "lib",
            r#"
services:
  target: { expose: true, process: "echo {{UNKNOWN}}", depends_on: [helper] }
  helper: { process: echo helper }
"#,
        );
        let mut config = make_importer_config("lib");
        config
            .services
            .get_mut("imported")
            .unwrap()
            .parameters
            .insert("UNKNOWN".to_string(), "{{NOT_RESOLVED}}".to_string());
        config.dependencies.insert(
            "remote".to_string(),
            Dependency {
                repo: "https://example.invalid/orders.git".to_string(),
                branch: None,
            },
        );
        config.services.insert(
            "orders".to_string(),
            Service {
                dependency: Some("remote".to_string()),
                service: Some("target".to_string()),
                ..Default::default()
            },
        );

        let resolver = Resolver::new();
        let expanded =
            ExternalServiceExpander::new(&config, &resolver, temp_dir.path().to_path_buf())
                .expand_present();

        assert_eq!(
            expanded.services["imported"].process.as_deref(),
            Some("echo {{UNKNOWN}}")
        );
        assert!(expanded.services.contains_key("imported:helper"));
        assert_eq!(
            expanded.services["orders"].service_type(),
            ServiceType::External
        );
        assert!(!temp_dir.path().join(".service-federation").exists());
    }
}
