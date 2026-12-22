//! Core configuration types.
//!
//! This module contains the root [`Config`] struct and related types
//! for the service federation configuration file.

// Allow deprecated PackageAuth - we define it here for backward compatibility
#![allow(deprecated)]

use super::{Dependency, LoggingConfig, Metadata, Parameter, Script, Service};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap};

/// A Compose file imported as first-class Fed services.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(untagged)]
pub enum ComposeImport {
    File(String),
    Options(ComposeImportOptions),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ComposeImportOptions {
    pub file: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub namespace: Option<String>,
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    pub environment: HashMap<String, String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub profiles: Vec<String>,
}

impl ComposeImport {
    pub fn options(&self) -> ComposeImportOptions {
        match self {
            Self::File(file) => ComposeImportOptions {
                file: file.clone(),
                namespace: None,
                environment: HashMap::new(),
                profiles: vec![],
            },
            Self::Options(options) => options.clone(),
        }
    }
}

/// Root configuration structure for fed.yaml (or service-federation.yaml)
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct Config {
    /// Rotation limits for service logs, after global and project overrides.
    #[serde(default)]
    #[serde(rename = "logs")]
    pub logging: LoggingConfig,

    /// Variables/parameters declared for this config.
    #[serde(default)]
    pub parameters: HashMap<String, Parameter>,

    #[serde(default)]
    pub services: HashMap<String, Service>,

    /// Compose projects whose services are expanded into the Fed graph.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub compose: Vec<ComposeImport>,

    /// Fallback service fields applied after extension resolution and before
    /// variant selection. Services named in defaults.depends_on are excluded;
    /// explicit empty dependencies opt out of inheritance.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub defaults: Option<Box<Service>>,

    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    pub templates: HashMap<String, Service>,

    #[serde(default)]
    pub dependencies: HashMap<String, Dependency>,

    #[serde(skip_serializing_if = "Option::is_none")]
    pub entrypoint: Option<String>,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub entrypoints: Vec<String>,

    #[serde(default)]
    pub scripts: HashMap<String, Script>,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub packages: Vec<PackageReference>,

    #[serde(skip_serializing_if = "Option::is_none")]
    pub metadata: Option<Metadata>,

    /// Environment files for setting parameter values.
    /// Variables in these files MUST be declared as parameters in this config.
    /// This provides a way to override parameter defaults without modifying
    /// the config file — the recommended mechanism for local secrets or
    /// deployment-context-specific values (e.g. point a different `env_file`
    /// path at each CI job or checkout).
    ///
    /// Paths are relative to the config file directory.
    ///
    /// NOTE: Paths do NOT support template substitution (no `{{VAR}}`) to avoid
    /// circular dependencies.
    ///
    /// Missing files are non-fatal: fed logs a warning and continues without
    /// them. Parse errors and other I/O failures (e.g. permission denied) still
    /// abort startup.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub env_file: Vec<String>,

    /// Credentials for pulling `image:` services from private registries,
    /// keyed by registry host (`ghcr.io`, `docker.io`, `registry.local:5000`).
    ///
    /// These stay unresolved templates in the config. The password is always
    /// a `{{PARAM}}` reference to a `type: secret` parameter (see validation),
    /// so the config never holds the secret value itself.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub registry_auth: BTreeMap<String, RegistryAuth>,

    /// Unknown top-level keys captured for a non-breaking typo warning (e.g. `service:`
    /// where `services:` was meant). serde routes only genuinely-unknown keys here, so
    /// recognized fields are unaffected.
    #[serde(flatten)]
    pub unknown_fields: std::collections::BTreeMap<String, serde_yaml::Value>,

    /// Legacy-cased keys (`httpGet`, `gradleTask`, `composeFile`, `composeService`,
    /// `!onfailure`) found in the source YAML. serde aliases consume these silently,
    /// so the parser records them here from a raw scan of the document; surfaced as
    /// soft deprecation notices at validate/start time, never an error.
    #[serde(skip)]
    pub legacy_key_usages: Vec<LegacyKeyUsage>,
}

/// One `registry_auth` entry: the login fed uses to pull images from a registry.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct RegistryAuth {
    /// The registry user. A literal or a `{{PARAM}}` template.
    pub username: String,
    /// A `{{PARAM}}` template that references a `type: secret` parameter.
    pub password: String,
}

/// A single unrecognized config key, with the candidate names to suggest. Non-fatal:
/// surfaced as a warning at validate/start time (fed keeps parsing permissive).
pub struct UnknownKey {
    pub location: String,
    pub key: String,
    pub candidates: &'static [&'static str],
}

/// A legacy-cased key found in the source YAML (e.g. `httpGet` where `http_get`
/// is canonical). Both spellings parse; this exists only to nudge configs toward
/// the canonical snake_case form.
#[derive(Debug, Clone)]
pub struct LegacyKeyUsage {
    pub location: String,
    pub legacy: &'static str,
    pub canonical: &'static str,
}

impl Config {
    pub fn legacy_compose_service_names(&self) -> Vec<String> {
        let mut names: Vec<_> = self
            .services
            .iter()
            .filter(|(_, service)| {
                service.compose_file.is_some()
                    && service.compose_service.is_some()
                    && !service.compose_imported
            })
            .map(|(name, _)| name.clone())
            .collect();
        names.sort();
        names
    }

    /// The parameters declared for this config.
    pub fn get_effective_parameters(&self) -> &HashMap<String, Parameter> {
        &self.parameters
    }

    /// Mutable access to the parameters declared for this config.
    pub fn get_effective_parameters_mut(&mut self) -> &mut HashMap<String, Parameter> {
        &mut self.parameters
    }

    /// Recognized top-level YAML keys, used only for "did you mean?" suggestions.
    pub const fn known_top_level_keys() -> &'static [&'static str] {
        &[
            "parameters",
            "services",
            "compose",
            "defaults",
            "templates",
            "dependencies",
            "entrypoint",
            "entrypoints",
            "scripts",
            "packages",
            "metadata",
            "env_file",
            "registry_auth",
            "logs",
        ]
    }

    /// Non-fatal warnings for unknown keys (typos) at the top level and in each service.
    /// fed keeps parsing permissive — these are captured, not rejected — so callers surface
    /// them as warnings at validate/start time. Deterministically ordered.
    pub fn unknown_key_warnings(&self) -> Vec<UnknownKey> {
        let mut out = Vec::new();
        for key in self.unknown_fields.keys() {
            out.push(UnknownKey {
                location: "top level".to_string(),
                key: key.clone(),
                candidates: Self::known_top_level_keys(),
            });
        }
        if let Some(defaults) = &self.defaults {
            collect_service_warnings("defaults", defaults, &mut out);
        }
        let mut services: Vec<_> = self.services.iter().collect();
        services.sort_by(|a, b| a.0.cmp(b.0));
        for (name, service) in services {
            collect_service_warnings(&format!("service '{name}'"), service, &mut out);
        }
        let mut templates: Vec<_> = self.templates.iter().collect();
        templates.sort_by(|a, b| a.0.cmp(b.0));
        for (name, template) in templates {
            collect_service_warnings(&format!("template '{name}'"), template, &mut out);
        }
        out
    }

    /// Expand service names and tag references to a list of services.
    ///
    /// Supports both direct service names and tag references:
    /// - `"api"` -> `["api"]`
    /// - `"@backend"` -> all services with "backend" tag
    /// - `["api", "@async"]` -> `["api"]` + all services with "async" tag
    ///
    /// Returns a deduplicated list of service names.
    pub fn expand_service_selection(&self, selection: &[String]) -> Vec<String> {
        let mut result = std::collections::HashSet::new();

        for item in selection {
            if let Some(tag) = item.strip_prefix('@') {
                // Tag reference - find all services with this tag
                for (name, service) in &self.services {
                    if service.tags.contains(&tag.to_string()) {
                        result.insert(name.clone());
                    }
                }
            } else {
                // Direct service name
                result.insert(item.clone());
            }
        }

        let mut services: Vec<String> = result.into_iter().collect();
        services.sort();
        services
    }

    /// Get all services that have a specific tag.
    pub fn services_with_tag(&self, tag: &str) -> Vec<String> {
        let mut services: Vec<String> = self
            .services
            .iter()
            .filter(|(_, service)| service.tags.contains(&tag.to_string()))
            .map(|(name, _)| name.clone())
            .collect();
        services.sort();
        services
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Helper to build a Config with the given services (name -> tags).
    fn config_with_services(services: &[(&str, &[&str])]) -> Config {
        let mut config = Config::default();
        for &(name, tags) in services {
            let svc = Service {
                tags: tags.iter().map(|t| t.to_string()).collect(),
                ..Default::default()
            };
            config.services.insert(name.to_string(), svc);
        }
        config
    }

    // ========================================================================
    // expand_service_selection tests
    // ========================================================================

    #[test]
    fn expand_single_service_name_passthrough() {
        let config = config_with_services(&[("api", &[])]);
        let result = config.expand_service_selection(&["api".to_string()]);
        assert_eq!(result, vec!["api"]);
    }

    #[test]
    fn expand_tag_to_matching_services() {
        let config = config_with_services(&[
            ("api", &["backend"]),
            ("worker", &["backend"]),
            ("web", &["frontend"]),
        ]);
        let result = config.expand_service_selection(&["@backend".to_string()]);
        assert_eq!(result, vec!["api", "worker"]);
    }

    #[test]
    fn expand_tag_no_matches_returns_empty() {
        let config = config_with_services(&[("api", &["backend"])]);
        let result = config.expand_service_selection(&["@nonexistent".to_string()]);
        assert!(result.is_empty());
    }

    #[test]
    fn expand_mix_of_names_and_tags() {
        let config = config_with_services(&[
            ("api", &["backend"]),
            ("worker", &["backend"]),
            ("web", &["frontend"]),
            ("db", &[]),
        ]);
        let result = config.expand_service_selection(&["db".to_string(), "@frontend".to_string()]);
        assert_eq!(result, vec!["db", "web"]);
    }

    #[test]
    fn expand_deduplicates_when_name_matches_tag() {
        let config = config_with_services(&[("api", &["backend"]), ("worker", &["backend"])]);
        // "api" appears both explicitly and via @backend
        let result = config.expand_service_selection(&["api".to_string(), "@backend".to_string()]);
        assert_eq!(result, vec!["api", "worker"]);
    }

    #[test]
    fn expand_empty_input() {
        let config = config_with_services(&[("api", &["backend"])]);
        let result = config.expand_service_selection(&[]);
        assert!(result.is_empty());
    }

    #[test]
    fn expand_result_is_sorted() {
        let config = config_with_services(&[
            ("zebra", &["animals"]),
            ("alpha", &["animals"]),
            ("middle", &["animals"]),
        ]);
        let result = config.expand_service_selection(&["@animals".to_string()]);
        assert_eq!(result, vec!["alpha", "middle", "zebra"]);
    }

    #[test]
    fn expand_unknown_service_name_passes_through() {
        // Direct names are inserted even if they don't exist in config.services
        let config = config_with_services(&[]);
        let result = config.expand_service_selection(&["ghost".to_string()]);
        assert_eq!(result, vec!["ghost"]);
    }

    #[test]
    fn expand_multiple_tags() {
        let config = config_with_services(&[
            ("api", &["backend", "critical"]),
            ("worker", &["backend"]),
            ("cache", &["critical"]),
            ("web", &["frontend"]),
        ]);
        let result =
            config.expand_service_selection(&["@backend".to_string(), "@critical".to_string()]);
        // api, worker from @backend; api, cache from @critical — deduplicated
        assert_eq!(result, vec!["api", "cache", "worker"]);
    }
}

/// Package reference for importing external packages.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PackageReference {
    /// Package source (local path, github, registry, git+ssh)
    pub source: String,

    /// Alias for this package (used in extends)
    #[serde(rename = "as")]
    pub r#as: String,

    /// Optional authentication (deprecated - configure git credentials using system tools instead)
    #[serde(skip_serializing_if = "Option::is_none")]
    #[allow(deprecated)]
    pub auth: Option<PackageAuth>,
}

/// Authentication configuration for packages.
///
/// **DEPRECATED**: Package auth configuration is deprecated and will be removed in a future version.
/// Configure git credentials using standard git mechanisms instead:
/// - For SSH: Use ssh-agent to manage your SSH keys
/// - For HTTPS: Use git credential helpers or environment variables (GH_TOKEN, GITHUB_TOKEN)
///
/// This type is kept for backward compatibility but auth credentials are no longer used.
#[deprecated(
    since = "0.1.0",
    note = "Configure git credentials using ssh-agent or git credential helpers instead"
)]
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum PackageAuth {
    Token {
        token: String,
    },
    SshKey {
        key_path: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        passphrase: Option<String>,
    },
    Basic {
        username: String,
        password: String,
    },
}

/// Collect unknown-key warnings for one service definition and each of its
/// variants. A variant is a partial `Service`, so a typo inside one needs the
/// same "did you mean?" treatment — and reporting it as `service 'x' variant
/// 'y'` says where to look.
fn collect_service_warnings(location: &str, service: &Service, out: &mut Vec<UnknownKey>) {
    for key in service.unknown_fields.keys() {
        out.push(UnknownKey {
            location: location.to_string(),
            key: key.clone(),
            candidates: Service::known_field_names(),
        });
    }
    let mut variants: Vec<_> = service.variants.iter().collect();
    variants.sort_by(|a, b| a.0.cmp(b.0));
    for (variant_name, variant) in variants {
        for key in variant.unknown_fields.keys() {
            out.push(UnknownKey {
                location: format!("{location} variant '{variant_name}'"),
                key: key.clone(),
                candidates: Service::known_field_names(),
            });
        }
    }
}
