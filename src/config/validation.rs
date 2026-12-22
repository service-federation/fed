use super::{Config, HealthCheck, RestartPolicy, ServiceType, parse_duration_string};
use crate::error::{Error, Result};
use std::collections::HashSet;

/// Whether `entrypoint` has not been warned about yet. One command can load and
/// validate the config several times, and the warning is only useful once.
fn first_time_warned(entrypoint: &str) -> bool {
    static WARNED: std::sync::Mutex<std::collections::BTreeSet<String>> =
        std::sync::Mutex::new(std::collections::BTreeSet::new());
    WARNED
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .insert(entrypoint.to_string())
}

impl Config {
    /// Validate a service that declares `variants:`.
    ///
    /// The outer service is the shared contract — ports, healthcheck,
    /// `depends_on`, everything a dependant relies on — so it must carry no
    /// type-defining field of its own. Each variant supplies exactly one,
    /// checked against the *merged* service so a contradiction between the
    /// two halves surfaces here rather than at start time.
    fn validate_variants(name: &str, service: &super::Service) -> Result<()> {
        let outer_type_fields = type_defining_fields(service);
        if !outer_type_fields.is_empty() {
            return Err(Error::Validation(format!(
                "Service '{}' has both `variants` and its own type-defining field(s): {}. \
                 Move them into a variant — the outer service holds only the shared contract \
                 (ports, healthcheck, depends_on).",
                name,
                outer_type_fields.join(", ")
            )));
        }

        let mut variant_names: Vec<&String> = service.variants.keys().collect();
        variant_names.sort();

        for variant_name in &variant_names {
            if variant_name.is_empty() {
                return Err(Error::Validation(format!(
                    "Service '{name}' has a variant with an empty name."
                )));
            }
            // `service:variant` is the pin syntax for `--variant` and
            // `fed variant set`, so a colon in a variant name would make
            // that pin unparseable.
            if variant_name.contains([':', ',']) || variant_name.trim() != variant_name.as_str() {
                return Err(Error::Validation(format!(
                    "Service '{name}' has variant '{variant_name}': a variant name cannot contain ':' or ',' or surrounding whitespace \
                     — that character separates service from variant in `--variant {name}:<variant>`."
                )));
            }

            let variant = &service.variants[*variant_name];
            if !variant.variants.is_empty() {
                return Err(Error::Validation(format!(
                    "Variant '{variant_name}' of service '{name}' declares its own `variants`. \
                     Variants cannot nest."
                )));
            }

            // Check the *merged* service, not the variant alone: an outer
            // `image:` plus a variant `process:` is a contradiction that only
            // shows up once the two are combined. `merge_service` copies the
            // outer `variants`/`default_variant` across, which would make the
            // merged service look like a variant service itself — clear them.
            let mut merged = variant.clone();
            crate::package::ServiceMerger::merge_service(&mut merged, service)?;
            merged.variants.clear();
            merged.default_variant = None;
            if type_defining_fields(&merged).is_empty() && variant.extends.is_none() {
                return Err(Error::Validation(format!(
                    "Variant '{variant_name}' of service '{name}' has no type defined. A variant must define exactly one service type"
                )));
            }
            check_service_fields(&format!("{name}:{variant_name}"), &merged)?;
            check_single_type(
                &format!("Variant '{variant_name}' of service '{name}'"),
                &merged,
                variant.extends.as_deref().or(service.extends.as_deref()),
            )?;
        }

        match &service.default_variant {
            Some(default) if !service.variants.contains_key(default) => {
                return Err(Error::Validation(format!(
                    "Service '{}' sets default_variant: '{}', which is not one of its variants. Available: {}",
                    name,
                    default,
                    variant_names
                        .iter()
                        .map(|v| v.as_str())
                        .collect::<Vec<_>>()
                        .join(", ")
                )));
            }
            Some(_) => {}
            None if service.variants.len() > 1 => {
                return Err(Error::Validation(format!(
                    "Service '{}' has {} variants ({}) but no `default_variant`. Name the one to use when nothing selects a variant.",
                    name,
                    service.variants.len(),
                    variant_names
                        .iter()
                        .map(|v| v.as_str())
                        .collect::<Vec<_>>()
                        .join(", ")
                )));
            }
            // Exactly one variant (or none): the single variant is implied.
            None => {}
        }

        Ok(())
    }

    /// Validate the configuration
    pub fn validate(&self) -> Result<()> {
        self.logging.validate()?;

        // `FED_PROJECT_ID` is a built-in template variable (a stable, cookie-safe
        // per-project identifier). It is injected automatically and must not be
        // declared as a user parameter.
        if self
            .get_effective_parameters()
            .contains_key("FED_PROJECT_ID")
        {
            return Err(Error::Validation(
                "`FED_PROJECT_ID` is a reserved built-in parameter and cannot be declared under `parameters:`. \
                 It is provided automatically for template resolution — just reference it as `{{FED_PROJECT_ID}}`."
                    .to_string(),
            ));
        }

        // Check entrypoint/entrypoints exclusivity
        if self.entrypoint.is_some() && !self.entrypoints.is_empty() {
            return Err(Error::Validation(
                "Cannot specify both 'entrypoint' and 'entrypoints'".to_string(),
            ));
        }

        // Validate entrypoint references
        if let Some(ref ep) = self.entrypoint
            && ep != "*"
            && !self.services.contains_key(ep)
        {
            return Err(Error::Validation(format!(
                "Entrypoint '{}' references non-existent service",
                ep
            )));
        }

        for ep in &self.entrypoints {
            if !self.services.contains_key(ep) {
                return Err(Error::Validation(format!(
                    "Entrypoint '{}' references non-existent service",
                    ep
                )));
            }
        }

        // Warn if entrypoint services lack startup_message
        let mut entrypoint_names: Vec<&str> = Vec::new();
        if let Some(ref ep) = self.entrypoint {
            entrypoint_names.push(ep);
        }
        for ep in &self.entrypoints {
            entrypoint_names.push(ep);
        }
        for ep_name in &entrypoint_names {
            if let Some(service) = self.services.get(*ep_name)
                && service.startup_message.is_none()
                && !service.compose_imported
                && first_time_warned(ep_name)
            {
                eprintln!(
                    "Warning: Entrypoint service '{}' has no startup_message.\n\
                                  Without this, isolated mode won't show where to access the application.\n\
                                  Add: startup_message: \"http://localhost:{{{{PORT}}}}\"",
                    ep_name
                );
            }
        }

        self.validate_registry_auth()?;

        self.warn_on_literal_local_ports();
        self.warn_on_compose_restart();

        // Validate each service has exactly one type
        for (name, service) in &self.services {
            if service.explicit_empty.contains("variants") {
                return Err(Error::Validation(format!(
                    "Service '{name}' declares an empty variants map"
                )));
            }
            if service.variants.is_empty() && service.default_variant.is_some() {
                return Err(Error::Validation(format!(
                    "Service '{name}' declares default_variant but has no variants"
                )));
            }
            if service.variants.is_empty() {
                check_single_type(
                    &format!("Service '{name}'"),
                    service,
                    service.extends.as_deref(),
                )?;
            } else {
                Self::validate_variants(name, service)?;
            }

            // A hook-only node completes to signal readiness, so a healthcheck
            // or restart policy is contradictory — reject both. (A process/image
            // service with install/migrate is a normal service, not hook-only,
            // and may have either.)
            if service.service_type().is_hook_only() {
                if service.healthcheck.is_some() {
                    return Err(Error::Validation(format!(
                        "Hook-only service '{}' cannot have a `healthcheck` — completion of its install/migrate hooks IS its readiness signal. Remove the healthcheck.",
                        name
                    )));
                }
                if service.restart.is_some() {
                    return Err(Error::Validation(format!(
                        "Hook-only service '{}' cannot have a `restart` policy — its hooks run once to completion, they are never restarted. Remove the restart policy.",
                        name
                    )));
                }
            }
        }

        for (name, service) in &self.services {
            check_service_fields(name, service)?;
        }

        for (name, script) in &self.scripts {
            if let Some(ref t) = script.timeout
                && parse_duration_string(t).is_none()
            {
                return Err(Error::Validation(format!(
                    "Script '{}' has invalid timeout '{}'. Use formats like '5s', '30s', '1m', '500ms'",
                    name, t
                )));
            }

            // `keep_services` keeps the started stack up for later use, but an
            // isolated script runs in a throwaway context that is always torn
            // down on exit — the two requests directly contradict each other.
            if script.keep_services && script.isolated {
                return Err(Error::Validation(format!(
                    "Script '{name}' can't set both `keep_services: true` and `isolated: true` — they contradict each other.\n\n\
                    scripts:\n  \
                      {name}:\n    \
                        isolated: true        # throwaway stack, always cleaned up on exit\n    \
                        keep_services: true   # ← keep the stack running — but there's nothing left to keep\n\n\
                    Pick one:\n  \
                      • drop `keep_services: true` to run in throwaway isolation, or\n  \
                      • drop `isolated: true` to leave the started stack running after the script.",
                    name = name
                )));
            }
        }

        // Validate parameter defaults against either constraints
        for (name, param) in self.get_effective_parameters() {
            if param.either.is_empty() {
                continue;
            }
            if let Some(ref default_value) = param.default {
                let default_str = match default_value {
                    serde_yaml::Value::String(s) => s.clone(),
                    serde_yaml::Value::Number(n) => n.to_string(),
                    serde_yaml::Value::Bool(b) => b.to_string(),
                    _ => continue, // Skip complex values
                };
                if !param.either.contains(&default_str) {
                    return Err(Error::Validation(format!(
                        "Parameter '{}' has default '{}' which is not in allowed values: {:?}",
                        name, default_str, param.either
                    )));
                }
            }
        }

        // Parameters must not use environment-specific values — the
        // development/staging/production axis was removed in fed 8.0. Unlike
        // the `unknown_fields` warning path used for structural typos
        // (`Config`/`Service`'s `#[serde(flatten)]` catch-all), this is a
        // values-correctness issue — a parameter silently resolving to the
        // wrong thing — so it stays a hard `validate()` error, not a
        // warning. This check covers every parameter, not just secrets:
        // secret parameters get it "for free" here, so the old
        // secret-specific env check is folded into this one rather than
        // kept as a near-duplicate.
        for (name, param) in self.get_effective_parameters() {
            if param.development.is_some()
                || param.develop.is_some()
                || param.staging.is_some()
                || param.production.is_some()
            {
                return Err(Error::Validation(format!(
                    "Parameter '{}' uses environment-specific values ('development'/'staging'/'production'), removed in fed 8.0. Move the varying value into an env_file instead (see the 'env_file:' config key) and select the right file per deployment context.",
                    name
                )));
            }
        }

        // Validate secret parameter constraints
        for (name, param) in self.get_effective_parameters() {
            if !param.is_secret_type() {
                continue;
            }

            // Secrets must not have a default value (they are generated or manually provided)
            if param.default.is_some() {
                return Err(Error::Validation(format!(
                    "Secret parameter '{}' must not have a default value — secrets are generated or provided via .env",
                    name
                )));
            }

            // Secrets must not have either constraints
            if !param.either.is_empty() {
                return Err(Error::Validation(format!(
                    "Secret parameter '{}' must not have 'either' constraints — secret values are generated or provided externally",
                    name
                )));
            }

            // Only known source values are allowed
            if let Some(ref source) = param.source
                && source != "manual"
            {
                return Err(Error::Validation(format!(
                    "Secret parameter '{}' has unknown source '{}' — only 'manual' is currently supported",
                    name, source
                )));
            }

            // Auto-generated secrets need no extra configuration: they
            // default to .fed/secrets.generated.env.
        }

        // Validate external service dependencies
        for (name, service) in &self.services {
            if service.service_type() == ServiceType::External
                && let Some(ref dep_name) = service.dependency
                && !self.dependencies.contains_key(dep_name)
            {
                return Err(Error::Validation(format!(
                    "External service '{}' references undefined dependency '{}'",
                    name, dep_name
                )));
            }

            // Check service dependencies exist
            for dep in &service.depends_on {
                let dep_name = dep.service_name();
                // For external dependencies, we can't validate at config load time
                // They will be validated when external configs are loaded.
                // Simple and structured (service: + on_failure:) deps must exist locally.
                if !dep.is_external() && !self.services.contains_key(dep_name) {
                    // Build a dynamically-sized hint box
                    let hint_text =
                        format!("Did you remove '{}'? Update the depends_on list:", dep_name);
                    let box_width = hint_text.len() + 2; // +2 for padding
                    let border = "─".repeat(box_width);

                    return Err(Error::Validation(format!(
                        "Service '{}' depends on non-existent service '{}'\n\n\
                        ╭{}╮\n\
                        │ {} │\n\
                        ╰{}╯\n\n\
                        services:\n  \
                          {}:\n    \
                            depends_on:\n      \
                              - {}  # ← remove this line",
                        name, dep_name, border, hint_text, border, name, dep_name
                    )));
                }
            }
        }

        // Check for circular dependencies
        self.check_circular_dependencies()?;

        // Check for script circular dependencies
        self.check_script_circular_dependencies()?;

        // Check for service/script name conflicts
        for script_name in self.scripts.keys() {
            if self.services.contains_key(script_name) {
                return Err(Error::Validation(format!(
                    "Script '{}' has the same name as a service. Service and script names must be unique.",
                    script_name
                )));
            }
        }

        // Validate script dependencies exist
        for (script_name, script) in &self.scripts {
            for dep in &script.depends_on {
                if !self.services.contains_key(dep) && !self.scripts.contains_key(dep) {
                    let hint_text =
                        format!("Did you remove '{}'? Update the depends_on list:", dep);
                    let box_width = hint_text.len() + 2;
                    let border = "─".repeat(box_width);

                    return Err(Error::Validation(format!(
                        "Script '{}' depends on non-existent service or script '{}'\n\n\
                        ╭{}╮\n\
                        │ {} │\n\
                        ╰{}╯\n\n\
                        scripts:\n  \
                          {}:\n    \
                            depends_on:\n      \
                              - {}  # ← remove this line",
                        script_name, dep, border, hint_text, border, script_name, dep
                    )));
                }
            }
        }

        // Validate environment variables for all scripts
        for (script_name, script) in &self.scripts {
            if !script.environment.is_empty() {
                crate::config::env_loader::validate_and_sanitize_env(&script.environment).map_err(
                    |e| {
                        Error::Config(format!(
                            "Script '{}' has invalid environment variable: {}",
                            script_name, e
                        ))
                    },
                )?;
            }
        }

        Ok(())
    }

    /// Check each `registry_auth` entry: the key is a registry host, and the
    /// password is a `{{PARAM}}` reference to a `type: secret` parameter.
    ///
    /// Errors never quote the password field. When it is a literal, quoting it
    /// would print the secret.
    fn validate_registry_auth(&self) -> Result<()> {
        use crate::docker::registry_auth::{looks_like_registry_host, password_parameter};
        let params = self.get_effective_parameters();
        for (registry, auth) in &self.registry_auth {
            if !looks_like_registry_host(registry) {
                return Err(Error::Validation(format!(
                    "registry_auth key '{registry}' is not a registry host. \
                     Use the host from the image name, for example 'ghcr.io', \
                     'registry.example.com:5000' or 'docker.io' for Docker Hub."
                )));
            }
            let declare_hint = |name: &str| {
                format!(
                    "Declare the secret and reference it:\n\n  \
                     parameters:\n    {name}:\n      type: secret\n      source: manual\n      optional: true\n  \
                     registry_auth:\n    {registry}:\n      username: {username}\n      password: '{{{{{name}}}}}'",
                    username = auth.username,
                )
            };
            let Some(param_name) = password_parameter(&auth.password) else {
                return Err(Error::Validation(format!(
                    "registry_auth for '{registry}': the password must be a reference to a secret \
                     parameter, such as '{{{{REGISTRY_TOKEN}}}}'. A literal password would be \
                     committed with fed.yaml. {}",
                    declare_hint("REGISTRY_TOKEN")
                )));
            };
            match params.get(param_name) {
                Some(p) if p.is_secret_type() => {}
                Some(_) => {
                    return Err(Error::Validation(format!(
                        "registry_auth for '{registry}': the password parameter '{param_name}' \
                         must have 'type: secret', so its value stays out of fed.yaml and is redacted. {}",
                        declare_hint(param_name)
                    )));
                }
                None => {
                    return Err(Error::Validation(format!(
                        "registry_auth for '{registry}': the password references '{param_name}', \
                         which is not declared under parameters. {}",
                        declare_hint(param_name)
                    )));
                }
            }
            for cap in crate::parameter::get_template_regex().captures_iter(&auth.username) {
                let name = cap[1].trim();
                if name != "FED_PROJECT_ID" && !params.contains_key(name) {
                    return Err(Error::Validation(format!(
                        "registry_auth for '{registry}': the username references '{name}', \
                         which is not declared under parameters."
                    )));
                }
            }
        }
        Ok(())
    }

    fn check_circular_dependencies(&self) -> Result<()> {
        let mut visited = HashSet::new();
        let mut rec_stack = HashSet::new();
        let mut path = Vec::new();

        for service_name in self.services.keys() {
            if !visited.contains(service_name)
                && let Some(cycle) =
                    self.find_cycle(service_name, &mut visited, &mut rec_stack, &mut path)
            {
                return Err(Error::CircularDependency(cycle));
            }
        }

        Ok(())
    }

    fn find_cycle(
        &self,
        service: &str,
        visited: &mut HashSet<String>,
        rec_stack: &mut HashSet<String>,
        path: &mut Vec<String>,
    ) -> Option<Vec<String>> {
        visited.insert(service.to_string());
        rec_stack.insert(service.to_string());
        path.push(service.to_string());

        if let Some(svc) = self.services.get(service) {
            for dep in &svc.depends_on {
                let dep_name = dep.service_name();
                if !visited.contains(dep_name) {
                    if let Some(cycle) = self.find_cycle(dep_name, visited, rec_stack, path) {
                        return Some(cycle);
                    }
                } else if rec_stack.contains(dep_name) {
                    // Found cycle - extract it from path
                    let cycle_start = path.iter().position(|n| n == dep_name).unwrap_or(0);
                    let mut cycle: Vec<String> = path[cycle_start..].to_vec();
                    cycle.push(dep_name.to_string()); // Complete the cycle
                    return Some(cycle);
                }
            }
        }

        rec_stack.remove(service);
        path.pop();
        None
    }

    fn check_script_circular_dependencies(&self) -> Result<()> {
        let mut visited = HashSet::new();
        let mut rec_stack = HashSet::new();
        let mut path = Vec::new();

        for script_name in self.scripts.keys() {
            if !visited.contains(script_name)
                && let Some(cycle) =
                    self.find_script_cycle(script_name, &mut visited, &mut rec_stack, &mut path)
            {
                return Err(Error::CircularDependency(cycle));
            }
        }

        Ok(())
    }

    fn find_script_cycle(
        &self,
        script: &str,
        visited: &mut HashSet<String>,
        rec_stack: &mut HashSet<String>,
        path: &mut Vec<String>,
    ) -> Option<Vec<String>> {
        visited.insert(script.to_string());
        rec_stack.insert(script.to_string());
        path.push(script.to_string());

        if let Some(scr) = self.scripts.get(script) {
            for dep in &scr.depends_on {
                // Only follow script→script edges
                // Script→service edges are valid and don't create script cycles
                if self.scripts.contains_key(dep) {
                    if !visited.contains(dep) {
                        if let Some(cycle) = self.find_script_cycle(dep, visited, rec_stack, path) {
                            return Some(cycle);
                        }
                    } else if rec_stack.contains(dep) {
                        // Found cycle - extract it from path
                        let cycle_start = path.iter().position(|n| n == dep).unwrap_or(0);
                        let mut cycle: Vec<String> = path[cycle_start..].to_vec();
                        cycle.push(dep.to_string()); // Complete the cycle
                        return Some(cycle);
                    }
                }
            }
        }

        rec_stack.remove(script);
        path.pop();
        None
    }

    /// Warn (once, aggregated) when the config references literal local ports
    /// instead of `type: port` parameters. Literal ports work in normal mode
    /// but silently break isolation: every isolated workspace needs its own
    /// ports, and only `{{PARAM}}` interpolation gets remapped.
    fn warn_on_literal_local_ports(&self) {
        use std::fmt::Write as _;
        let findings = self.literal_local_port_findings();
        if !findings.is_empty() {
            let mut msg = String::new();
            let _ = write!(
                msg,
                "Warning: literal local ports in config — service {}.\n\
                 Literal ports work in normal mode but break isolated mode, where every\n\
                 workspace gets its own ports. Declare a port parameter and interpolate it:\n\
                 \x20 parameters:\n\
                 \x20   APP_PORT:\n\
                 \x20     type: port\n\
                 \x20     default: 4321\n\
                 \x20 healthcheck:\n\
                 \x20   http_get: \"http://localhost:{{{{APP_PORT}}}}/health\"",
                findings.join(", service ")
            );
            eprintln!("{}", msg);
        }
    }

    /// Warn (once, aggregated) when a docker-compose-backed service
    /// (`compose_file` + `compose_service`) also sets `restart:`. fed does
    /// not rewrite a user-owned `docker-compose.yml`, so this `restart:`
    /// has no native-mapping effect the way it does for `image`-backed
    /// services (which get `--restart unless-stopped` on `docker run`,
    /// `Always` only — `DockerService::start()`). fed's own
    /// healthcheck/circuit-breaker supervision still applies as configured
    /// either way; this is only flagging that the *native* Docker-level
    /// safety net a user may be expecting isn't there unless they set
    /// `restart:` inside the compose file itself. A config is validated
    /// several times per command, so the warning is printed once.
    fn warn_on_compose_restart(&self) {
        static WARNED: std::sync::Once = std::sync::Once::new();
        let findings = self.compose_restart_findings();
        if !findings.is_empty() {
            WARNED.call_once(|| {
                eprintln!(
                    "Warning: `restart:` on docker-compose-backed service {} has no effect on \
                 Docker's own native restart policy — fed does not rewrite `docker-compose.yml`. \
                 Set `restart:` directly in the compose file for Docker-native restart behavior. \
                 fed's own healthcheck-driven restart/circuit-breaker supervision still applies \
                 as configured.",
                    findings.join(", service ")
                );
            });
        }
    }

    /// Names of docker-compose-backed services that also set `restart:`.
    /// Services from a `compose:` import are left out: there, a `restart:` in
    /// fed.yaml is a deliberate choice of fed's supervision over the one in
    /// the Compose file.
    fn compose_restart_findings(&self) -> Vec<String> {
        self.services
            .iter()
            .filter(|(_, service)| {
                service.service_type() == ServiceType::DockerCompose
                    && service.restart.is_some()
                    && !service.compose_imported
            })
            .map(|(name, _)| format!("'{}'", name))
            .collect()
    }

    /// One entry per offending service: `'name' (place, place)`.
    fn literal_local_port_findings(&self) -> Vec<String> {
        use std::sync::OnceLock;
        static LOCAL_PORT: OnceLock<regex::Regex> = OnceLock::new();
        let local_port = LOCAL_PORT.get_or_init(|| {
            regex::Regex::new(r"(?:localhost|127\.0\.0\.1|0\.0\.0\.0):\d{2,5}").unwrap()
        });

        let mut findings: Vec<String> = Vec::new();
        for (name, service) in &self.services {
            let mut places: Vec<&str> = Vec::new();
            if let Some(hc) = &service.healthcheck
                && hc.get_http_url().is_some_and(|u| local_port.is_match(u))
            {
                places.push("healthcheck");
            }
            if service
                .startup_message
                .as_deref()
                .is_some_and(|m| local_port.is_match(m))
            {
                places.push("startup_message");
            }
            if service
                .process
                .as_deref()
                .is_some_and(|p| local_port.is_match(p))
            {
                places.push("process");
            }
            if service.environment.values().any(|v| local_port.is_match(v)) {
                places.push("environment");
            }
            // Docker port mappings: a literal host port ("5433:5432") is the
            // same antipattern; the fed way is "{{DB_PORT}}:5432".
            if service.ports.iter().any(|p| {
                p.split(':').next().is_some_and(|host| {
                    !host.is_empty() && host.chars().all(|c| c.is_ascii_digit())
                })
            }) {
                places.push("ports");
            }
            if !places.is_empty() {
                findings.push(format!("'{}' ({})", name, places.join(", ")));
            }
        }
        // services is a HashMap — sort for deterministic warning output
        findings.sort();
        findings
    }
}

/// Validate fields shared by ordinary services and merged variants.
fn check_service_fields(name: &str, service: &super::Service) -> Result<()> {
    if service.tty && service.variants.is_empty() {
        if service.service_type() != ServiceType::Process {
            return Err(Error::Validation(format!(
                "Service '{name}': tty: true needs a process: command. Only process services can run under a terminal."
            )));
        }
        if service
            .restart
            .as_ref()
            .is_some_and(|policy| !matches!(policy, RestartPolicy::No))
        {
            return Err(Error::Validation(format!(
                "Service '{name}': tty: true cannot be combined with restart:. A restarted tty service would lose its terminal."
            )));
        }
        #[cfg(not(unix))]
        return Err(Error::Validation(format!(
            "Service '{name}': tty: true is not supported on this platform."
        )));
    }

    // A service with variants is checked per variant, merged, so an outer
    // `platform:` meets the variant's `image:` there. An unresolved `extends:`
    // may still bring the image.
    if let Some(ref platform) = service.platform
        && service.variants.is_empty()
        && service.extends.is_none()
    {
        if service.image.is_none() {
            return Err(Error::Validation(format!(
                "Service '{name}' sets platform: {platform} but has no image:. Only image services are pulled and run for a platform. Remove platform:, or move it next to the image:."
            )));
        }
        if !is_platform_string(platform) {
            return Err(Error::Validation(format!(
                "Service '{name}' has invalid platform '{platform}'. Use os/architecture, for example 'linux/amd64' or 'linux/arm64'."
            )));
        }
    }
    if let Some(ref gp) = service.grace_period
        && parse_duration_string(gp).is_none()
    {
        return Err(Error::Validation(format!(
            "Service '{}' has invalid grace_period '{}'. Use formats like '5s', '30s', '1m', '500ms'",
            name, gp
        )));
    }
    if let Some(ref st) = service.startup_timeout
        && parse_duration_string(st).is_none()
    {
        return Err(Error::Validation(format!(
            "Service '{}' has invalid startup_timeout '{}'. Use formats like '60s', '5m', '500ms'",
            name, st
        )));
    }
    if let Some(ref hc) = service.healthcheck {
        check_healthcheck_timing(name, hc)?;
    }
    if let Some(ref sp) = service.healthcheck_start_period
        && parse_duration_string(sp).is_none()
    {
        return Err(Error::Validation(format!(
            "Service '{}' has invalid healthcheck_start_period '{}'. Use formats like '30s', '5m', '10m'",
            name, sp
        )));
    }
    warn_on_start_period_over_startup_timeout(name, service);
    if let Some(resources) = &service.resources {
        validate_resource_limits(name, resources)?;
    }
    crate::config::env_loader::validate_and_sanitize_env(&service.environment).map_err(|e| {
        Error::Config(format!(
            "Service '{name}' has invalid environment variable: {e}"
        ))
    })?;
    Ok(())
}

/// Whether `platform` has Docker's `os/arch[/variant]` shape, such as
/// `linux/amd64` or `linux/arm/v7`.
fn is_platform_string(platform: &str) -> bool {
    let parts: Vec<&str> = platform.split('/').collect();
    (2..=3).contains(&parts.len())
        && parts.iter().all(|part| {
            !part.is_empty()
                && part
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '-' | '.'))
        })
}

fn check_healthcheck_timing(name: &str, hc: &HealthCheck) -> Result<()> {
    if let Some((start_period, timeout)) = hc.both_start_period_spellings() {
        return Err(Error::Validation(format!(
            "Service '{name}' sets both `start_period: {start_period}` and `timeout: {timeout}` on its healthcheck. \
             They are the same setting — `timeout` is the older name for `start_period`. Keep one."
        )));
    }

    let timing = hc.timing();
    if timing.retries == Some(0) {
        return Err(Error::Validation(format!(
            "Service '{name}' healthcheck retries must be at least 1"
        )));
    }
    for (field, value) in [
        ("start_period", timing.start_period.as_deref()),
        ("timeout", timing.timeout.as_deref()),
        ("interval", timing.interval.as_deref()),
        ("probe_timeout", timing.probe_timeout.as_deref()),
    ] {
        if let Some(value) = value
            && parse_duration_string(value).is_none_or(|d| field == "interval" && d.is_zero())
        {
            return Err(Error::Validation(format!(
                "Service '{name}' has invalid healthcheck {field} '{value}'. Use formats like '5s', '30s', '1m', '500ms'"
            )));
        }
    }

    Ok(())
}

/// Warn when a service would give up on the whole start attempt before its
/// healthcheck has been given its full start period.
///
/// Not an error: the start attempt still does something useful, and a hard
/// failure here would reject configs that work. But the start period is then
/// a number that can never be reached, which is worth saying out loud.
fn warn_on_start_period_over_startup_timeout(name: &str, service: &super::Service) {
    let (Some(start_period), Some(startup_timeout)) = (
        service.effective_start_period(),
        service.get_startup_timeout(),
    ) else {
        return;
    };
    if start_period > startup_timeout {
        eprintln!(
            "Warning: service '{name}' has a healthcheck start_period of {start_period:?} but a \
             startup_timeout of {startup_timeout:?}. The start attempt gives up first, so the \
             last {:?} of the start period can never be reached.",
            start_period - startup_timeout
        );
    }
}

/// The type-defining fields a service declares, in canonical spelling.
///
/// Exactly one must be present for a service to be startable. A service with
/// `variants:` declares none here — its variants each declare their own.
fn type_defining_fields(service: &super::Service) -> Vec<&'static str> {
    [
        service.process.as_ref().map(|_| "process"),
        service.image.as_ref().map(|_| "image"),
        service.gradle_task.as_ref().map(|_| "gradle_task"),
        service
            .compose_file
            .as_ref()
            .and(service.compose_service.as_ref())
            .map(|_| "compose_file + compose_service"),
    ]
    .into_iter()
    .flatten()
    .collect()
}

/// A service must resolve to exactly one type. `label` names it the way the
/// user wrote it — `"Service 'api'"` for a top-level service, `"Variant 'rust'
/// of service 'api'"` for a variant, which is checked *after* being merged
/// over its outer service so that an outer `image:` plus a variant `process:`
/// is caught here rather than surfacing as a mystery at start time.
fn check_single_type(
    label: &str,
    service: &super::Service,
    unresolved_extends: Option<&str>,
) -> Result<()> {
    if service.service_type() == ServiceType::Undefined {
        // An unresolved `extends:` is the one cause worth naming: the type is
        // presumably in the template, and "has no type defined" would send the
        // reader looking in the wrong file. Passed in rather than read off
        // `service`, because a variant is checked *after* being merged over
        // its outer service and `merge_service` clears `extends` as it goes.
        if let Some(extends) = unresolved_extends {
            return Err(Error::Validation(format!(
                "{label} has no type defined, and its `extends: {extends}` was never resolved. \
                 A dotted reference needs the package declared under `packages:`; an undotted one \
                 needs a matching entry under `templates:`."
            )));
        }
        return Err(Error::Validation(format!(
            "{label} has no type defined. Add one of: process, image, gradle_task, compose_file + compose_service, or make it a hook-only node with install and/or migrate."
        )));
    }

    let type_fields = type_defining_fields(service);
    if type_fields.len() > 1 {
        return Err(Error::Validation(format!(
            "{label} has multiple type-defining fields: {}. Remove all but one.",
            type_fields.join(", ")
        )));
    }

    Ok(())
}

pub fn validate_parameter_value(
    param_name: &str,
    value: &str,
    param_type: Option<&str>,
    either: &[String],
) -> Result<()> {
    // Type validation
    if param_type == Some("port") {
        let port: u16 = value.parse().map_err(|_| Error::InvalidParameter {
            name: param_name.to_string(),
            reason: format!("Invalid port value: {}", value),
        })?;

        if port == 0 {
            return Err(Error::InvalidParameter {
                name: param_name.to_string(),
                reason: "Port must be between 1 and 65535".to_string(),
            });
        }
    }

    // Either constraint validation
    if !either.is_empty() && !either.contains(&value.to_string()) {
        return Err(Error::InvalidParameter {
            name: param_name.to_string(),
            reason: format!("Value '{}' not in allowed values: {:?}", value, either),
        });
    }

    Ok(())
}

/// Validate resource limits for a service
fn validate_resource_limits(service_name: &str, resources: &super::ResourceLimits) -> Result<()> {
    // Validate memory limit
    if let Some(ref memory) = resources.memory {
        validate_memory_string(memory).map_err(|e| {
            Error::Validation(format!(
                "Service '{}': invalid memory limit '{}': {}",
                service_name, memory, e
            ))
        })?;
    }

    // Validate memory reservation
    if let Some(ref memory_reservation) = resources.memory_reservation {
        validate_memory_string(memory_reservation).map_err(|e| {
            Error::Validation(format!(
                "Service '{}': invalid memory_reservation '{}': {}",
                service_name, memory_reservation, e
            ))
        })?;
    }

    // Validate memory swap
    if let Some(ref memory_swap) = resources.memory_swap {
        // memory_swap can be "0" to disable swap, or a memory string
        if memory_swap != "0" && memory_swap != "-1" {
            validate_memory_string(memory_swap).map_err(|e| {
                Error::Validation(format!(
                    "Service '{}': invalid memory_swap '{}': {}",
                    service_name, memory_swap, e
                ))
            })?;
        }
    }

    // Validate CPUs
    if let Some(ref cpus) = resources.cpus {
        validate_cpus_string(cpus).map_err(|e| {
            Error::Validation(format!(
                "Service '{}': invalid cpus '{}': {}",
                service_name, cpus, e
            ))
        })?;
    }

    // Validate CPU shares (must be > 0, typically 2-262144)
    if let Some(cpu_shares) = resources.cpu_shares {
        if cpu_shares == 0 {
            return Err(Error::Validation(format!(
                "Service '{}': cpu_shares must be greater than 0",
                service_name
            )));
        }
        if cpu_shares > 262144 {
            return Err(Error::Validation(format!(
                "Service '{}': cpu_shares {} exceeds maximum of 262144",
                service_name, cpu_shares
            )));
        }
    }

    // Validate PIDs limit (must be > 0 or -1 for unlimited)
    if let Some(pids) = resources.pids
        && pids == 0
    {
        return Err(Error::Validation(format!(
            "Service '{}': pids limit must be greater than 0",
            service_name
        )));
    }

    // Validate nofile limit (must be > 0)
    if let Some(nofile) = resources.nofile {
        if nofile == 0 {
            return Err(Error::Validation(format!(
                "Service '{}': nofile limit must be greater than 0",
                service_name
            )));
        }
        // Typical max on Linux is 1048576 (2^20), but we'll be lenient
        if nofile > 1048576 {
            return Err(Error::Validation(format!(
                "Service '{}': nofile limit {} exceeds typical maximum of 1048576",
                service_name, nofile
            )));
        }
    }

    Ok(())
}

/// Validate memory string format (e.g., "512m", "2g", "1024mb")
fn validate_memory_string(memory: &str) -> std::result::Result<(), String> {
    if memory.is_empty() {
        return Err("memory string cannot be empty".to_string());
    }

    // Must start with a digit
    if !memory.chars().next().is_some_and(|c| c.is_ascii_digit()) {
        return Err("memory string must start with a number".to_string());
    }

    // Find where the suffix starts (first non-digit, non-dot character)
    let suffix_start = memory
        .chars()
        .position(|c| !c.is_ascii_digit() && c != '.')
        .unwrap_or(memory.len());

    let num_part = &memory[..suffix_start];
    let suffix = &memory[suffix_start..];

    if num_part.is_empty() {
        return Err("memory string must start with a number".to_string());
    }

    // Parse numeric part
    let value: f64 = num_part
        .parse()
        .map_err(|_| format!("invalid numeric value '{}'", num_part))?;

    if value <= 0.0 {
        return Err("memory value must be positive".to_string());
    }

    // Validate suffix
    let suffix_lower = suffix.to_lowercase();
    match suffix_lower.as_str() {
        "" | "b" => {
            // Plain bytes, ensure it's a reasonable value (at least 4KB)
            if value < 4096.0 {
                return Err(
                    "memory must be at least 4KB (4096 bytes or use k/m/g suffix)".to_string(),
                );
            }
        }
        "k" | "kb" => {
            if value < 4.0 {
                return Err("memory must be at least 4KB".to_string());
            }
        }
        "m" | "mb" => {
            // Common case, no minimum check needed
        }
        "g" | "gb" => {
            // Common case, no minimum check needed
        }
        "t" | "tb" => {
            // Terabytes - warn if excessive
            if value > 100.0 {
                return Err("memory limit exceeds 100TB, likely a typo".to_string());
            }
        }
        _ => {
            return Err(format!(
                "invalid memory suffix '{}' (valid: b, k, kb, m, mb, g, gb, t, tb)",
                suffix
            ));
        }
    }

    Ok(())
}

/// Validate CPUs string (e.g., "0.5", "2.0", "4")
fn validate_cpus_string(cpus: &str) -> std::result::Result<(), String> {
    if cpus.is_empty() {
        return Err("cpus string cannot be empty".to_string());
    }

    let value: f64 = cpus
        .parse()
        .map_err(|_| format!("invalid cpus value '{}', must be a decimal number", cpus))?;

    if value <= 0.0 {
        return Err("cpus value must be positive".to_string());
    }

    if value > 1024.0 {
        return Err(format!(
            "cpus value {} exceeds reasonable maximum of 1024",
            value
        ));
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::HealthCheckTiming;
    use crate::config::{Parameter, Service};

    #[test]
    fn literal_local_ports_detected_once_per_service() {
        let mut config = Config::default();
        config.services.insert(
            "app".to_string(),
            Service {
                process: Some("npm run dev".to_string()),
                startup_message: Some("http://localhost:4321".to_string()),
                healthcheck: Some(HealthCheck::HttpGet {
                    http_get: "http://localhost:4321/login".to_string(),
                    timing: HealthCheckTiming::default(),
                }),
                ..Default::default()
            },
        );
        config.services.insert(
            "db".to_string(),
            Service {
                image: Some("postgres:16".to_string()),
                ports: vec!["5433:5432".to_string()],
                ..Default::default()
            },
        );

        let findings = config.literal_local_port_findings();
        assert_eq!(
            findings,
            vec![
                "'app' (healthcheck, startup_message)".to_string(),
                "'db' (ports)".to_string(),
            ]
        );
    }

    #[test]
    fn compose_restart_findings_flags_restart_on_compose_service_only() {
        use crate::config::RestartPolicy;

        let mut config = Config::default();
        config.services.insert(
            "compose-with-restart".to_string(),
            Service {
                compose_file: Some("docker-compose.yml".to_string()),
                compose_service: Some("web".to_string()),
                restart: Some(RestartPolicy::Always),
                ..Default::default()
            },
        );
        config.services.insert(
            "compose-without-restart".to_string(),
            Service {
                compose_file: Some("docker-compose.yml".to_string()),
                compose_service: Some("db".to_string()),
                ..Default::default()
            },
        );
        config.services.insert(
            "image-with-restart".to_string(),
            Service {
                image: Some("postgres:16".to_string()),
                restart: Some(RestartPolicy::Always),
                ..Default::default()
            },
        );

        assert_eq!(
            config.compose_restart_findings(),
            vec!["'compose-with-restart'".to_string()],
            "only the compose-backed service with a restart policy should be flagged — \
             image-backed services get native mapping instead (DockerService::start()), \
             and compose services without restart: have nothing to warn about"
        );
    }

    #[test]
    fn interpolated_ports_produce_no_findings() {
        let mut config = Config::default();
        config.services.insert(
            "app".to_string(),
            Service {
                process: Some("npm run dev -- --port {{APP_PORT}}".to_string()),
                startup_message: Some("http://localhost:{{APP_PORT}}".to_string()),
                healthcheck: Some(HealthCheck::HttpGet {
                    http_get: "http://localhost:{{APP_PORT}}/login".to_string(),
                    timing: HealthCheckTiming::default(),
                }),
                environment: [(
                    "DATABASE_URL".to_string(),
                    "postgres://localhost:{{DB_PORT}}/x".to_string(),
                )]
                .into(),
                ..Default::default()
            },
        );
        config.services.insert(
            "db".to_string(),
            Service {
                image: Some("postgres:16".to_string()),
                ports: vec!["{{DB_PORT}}:5432".to_string()],
                ..Default::default()
            },
        );

        assert!(config.literal_local_port_findings().is_empty());
    }

    #[test]
    fn test_validate_circular_dependency() {
        use crate::config::DependsOn;
        let mut config = Config::default();

        let service_a = Service {
            process: Some("echo a".to_string()),
            depends_on: vec![DependsOn::Simple("b".to_string())],
            ..Default::default()
        };

        let service_b = Service {
            process: Some("echo b".to_string()),
            depends_on: vec![DependsOn::Simple("a".to_string())],
            ..Default::default()
        };

        config.services.insert("a".to_string(), service_a);
        config.services.insert("b".to_string(), service_b);

        assert!(matches!(
            config.validate(),
            Err(Error::CircularDependency(_))
        ));
    }

    #[test]
    fn test_circular_dependency_error_shows_cycle_path() {
        use crate::config::DependsOn;
        let mut config = Config::default();

        // Create a 3-service cycle: x -> y -> z -> x
        let service_x = Service {
            process: Some("echo x".to_string()),
            depends_on: vec![DependsOn::Simple("y".to_string())],
            ..Default::default()
        };

        let service_y = Service {
            process: Some("echo y".to_string()),
            depends_on: vec![DependsOn::Simple("z".to_string())],
            ..Default::default()
        };

        let service_z = Service {
            process: Some("echo z".to_string()),
            depends_on: vec![DependsOn::Simple("x".to_string())],
            ..Default::default()
        };

        config.services.insert("x".to_string(), service_x);
        config.services.insert("y".to_string(), service_y);
        config.services.insert("z".to_string(), service_z);

        let result = config.validate();
        assert!(result.is_err());

        // Verify the error message contains the cycle path
        let error = result.unwrap_err();
        let error_msg = error.to_string();

        // The cycle should show something like "x -> y -> z -> x"
        assert!(
            error_msg.contains("->"),
            "Error should show cycle path with arrows, got: {}",
            error_msg
        );

        // At least some of the services should appear in the message
        let contains_services =
            error_msg.contains("x") || error_msg.contains("y") || error_msg.contains("z");
        assert!(
            contains_services,
            "Error should mention services in the cycle, got: {}",
            error_msg
        );
    }

    #[test]
    fn test_structured_dependency_on_missing_service_rejected() {
        use crate::config::{DependencyFailurePolicy, DependsOn};
        let mut config = Config::default();

        let service = Service {
            process: Some("echo app".to_string()),
            depends_on: vec![DependsOn::Structured {
                service: "databse".to_string(), // typo of "database"
                on_failure: DependencyFailurePolicy::default(),
            }],
            ..Default::default()
        };

        config.services.insert("app".to_string(), service);
        config.services.insert(
            "database".to_string(),
            Service {
                process: Some("echo db".to_string()),
                ..Default::default()
            },
        );

        let result = config.validate();
        assert!(
            result.is_err(),
            "structured dependency on a missing service must fail validation"
        );
        let err = result.unwrap_err().to_string();
        assert!(err.contains("depends on non-existent service 'databse'"));
    }

    #[test]
    fn test_validate_missing_entrypoint() {
        let config = Config {
            entrypoint: Some("nonexistent".to_string()),
            ..Default::default()
        };

        assert!(config.validate().is_err());
    }

    #[test]
    fn test_service_script_name_conflict() {
        use crate::config::Script;

        let mut config = Config::default();

        let service = Service {
            process: Some("echo service".to_string()),
            ..Default::default()
        };

        let script = Script {
            script: "echo script".to_string(),
            cwd: None,
            depends_on: vec![],
            ..Default::default()
        };

        config.services.insert("app".to_string(), service);
        config.scripts.insert("app".to_string(), script);

        let result = config.validate();
        assert!(result.is_err());
        let err = result.unwrap_err().to_string();
        assert!(err.contains("same name as a service"));
    }

    #[test]
    fn test_script_missing_dependency() {
        use crate::config::Script;

        let mut config = Config::default();

        let script = Script {
            script: "echo test".to_string(),
            cwd: None,
            depends_on: vec!["nonexistent".to_string()],
            ..Default::default()
        };

        config.scripts.insert("test".to_string(), script);

        let result = config.validate();
        assert!(result.is_err());
        let err = result.unwrap_err().to_string();
        assert!(err.contains("depends on non-existent service or script"));
    }

    #[test]
    fn test_script_valid_service_dependency() {
        use crate::config::Script;

        let mut config = Config::default();

        let service = Service {
            process: Some("echo service".to_string()),
            ..Default::default()
        };

        let script = Script {
            script: "echo script".to_string(),
            cwd: None,
            depends_on: vec!["database".to_string()],
            ..Default::default()
        };

        config.services.insert("database".to_string(), service);
        config.scripts.insert("migrate".to_string(), script);

        assert!(config.validate().is_ok());
    }

    #[test]
    fn test_keep_services_with_isolated_is_rejected() {
        use crate::config::Script;

        let mut config = Config::default();
        config.scripts.insert(
            "scenario".to_string(),
            Script {
                script: "echo hi".to_string(),
                isolated: true,
                keep_services: true,
                ..Default::default()
            },
        );

        let err = config
            .validate()
            .expect_err("keep_services + isolated must be rejected")
            .to_string();
        // Names the script and both conflicting keys so the message is actionable.
        assert!(err.contains("scenario"));
        assert!(err.contains("keep_services"));
        assert!(err.contains("isolated"));
    }

    #[test]
    fn test_keep_services_without_isolated_is_allowed() {
        use crate::config::Script;

        let mut config = Config::default();
        config.scripts.insert(
            "scenario".to_string(),
            Script {
                script: "echo hi".to_string(),
                keep_services: true,
                ..Default::default()
            },
        );

        assert!(config.validate().is_ok());
    }

    #[test]
    fn test_script_valid_script_dependency() {
        use crate::config::Script;

        let mut config = Config::default();

        let script1 = Script {
            script: "echo script1".to_string(),
            cwd: None,
            depends_on: vec![],
            ..Default::default()
        };

        let script2 = Script {
            script: "echo script2".to_string(),
            cwd: None,
            depends_on: vec!["script1".to_string()],
            ..Default::default()
        };

        config.scripts.insert("script1".to_string(), script1);
        config.scripts.insert("script2".to_string(), script2);

        assert!(config.validate().is_ok());
    }

    #[test]
    fn test_validate_memory_string_valid() {
        assert!(validate_memory_string("512m").is_ok());
        assert!(validate_memory_string("2g").is_ok());
        assert!(validate_memory_string("1024mb").is_ok());
        assert!(validate_memory_string("1.5g").is_ok());
        assert!(validate_memory_string("4096").is_ok()); // bytes
        assert!(validate_memory_string("100000k").is_ok());
    }

    #[test]
    fn test_validate_memory_string_invalid() {
        assert!(validate_memory_string("").is_err()); // empty
        assert!(validate_memory_string("m512").is_err()); // no number
        assert!(validate_memory_string("0m").is_err()); // zero
        assert!(validate_memory_string("-512m").is_err()); // negative
        assert!(validate_memory_string("512x").is_err()); // invalid suffix
        assert!(validate_memory_string("100").is_err()); // too small for bytes
        assert!(validate_memory_string("200t").is_err()); // excessive terabytes
    }

    #[test]
    fn test_validate_cpus_string_valid() {
        assert!(validate_cpus_string("0.5").is_ok());
        assert!(validate_cpus_string("1").is_ok());
        assert!(validate_cpus_string("2.0").is_ok());
        assert!(validate_cpus_string("4").is_ok());
        assert!(validate_cpus_string("16.5").is_ok());
    }

    #[test]
    fn test_validate_cpus_string_invalid() {
        assert!(validate_cpus_string("").is_err()); // empty
        assert!(validate_cpus_string("0").is_err()); // zero
        assert!(validate_cpus_string("-1").is_err()); // negative
        assert!(validate_cpus_string("abc").is_err()); // not a number
        assert!(validate_cpus_string("2000").is_err()); // excessive
    }

    #[test]
    fn test_validate_resource_limits_valid() {
        use crate::config::ResourceLimits;

        let resources = ResourceLimits {
            memory: Some("512m".to_string()),
            memory_reservation: Some("256m".to_string()),
            memory_swap: Some("1g".to_string()),
            cpus: Some("2.0".to_string()),
            cpu_shares: Some(1024),
            pids: Some(100),
            nofile: Some(1024),
            strict_limits: false,
        };

        assert!(validate_resource_limits("test-service", &resources).is_ok());
    }

    #[test]
    fn test_validate_resource_limits_invalid_memory() {
        use crate::config::ResourceLimits;

        let resources = ResourceLimits {
            memory: Some("invalid".to_string()),
            memory_reservation: None,
            memory_swap: None,
            cpus: None,
            cpu_shares: None,
            pids: None,
            nofile: None,
            strict_limits: false,
        };

        let result = validate_resource_limits("test-service", &resources);
        assert!(result.is_err());
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("invalid memory limit")
        );
    }

    #[test]
    fn test_validate_resource_limits_invalid_cpus() {
        use crate::config::ResourceLimits;

        let resources = ResourceLimits {
            memory: None,
            memory_reservation: None,
            memory_swap: None,
            cpus: Some("0".to_string()),
            cpu_shares: None,
            pids: None,
            nofile: None,
            strict_limits: false,
        };

        let result = validate_resource_limits("test-service", &resources);
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("invalid cpus"));
    }

    #[test]
    fn test_validate_resource_limits_zero_cpu_shares() {
        use crate::config::ResourceLimits;

        let resources = ResourceLimits {
            memory: None,
            memory_reservation: None,
            memory_swap: None,
            cpus: None,
            cpu_shares: Some(0),
            pids: None,
            nofile: None,
            strict_limits: false,
        };

        let result = validate_resource_limits("test-service", &resources);
        assert!(result.is_err());
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("cpu_shares must be greater than 0")
        );
    }

    #[test]
    fn test_validate_resource_limits_zero_pids() {
        use crate::config::ResourceLimits;

        let resources = ResourceLimits {
            memory: None,
            memory_reservation: None,
            memory_swap: None,
            cpus: None,
            cpu_shares: None,
            pids: Some(0),
            nofile: None,
            strict_limits: false,
        };

        let result = validate_resource_limits("test-service", &resources);
        assert!(result.is_err());
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("pids limit must be greater than 0")
        );
    }

    #[test]
    fn test_script_circular_dependency_simple() {
        use crate::config::Script;

        let mut config = Config::default();

        // Create a 2-script cycle: script_a -> script_b -> script_a
        let script_a = Script {
            script: "echo a".to_string(),
            cwd: None,
            depends_on: vec!["script_b".to_string()],
            ..Default::default()
        };

        let script_b = Script {
            script: "echo b".to_string(),
            cwd: None,
            depends_on: vec!["script_a".to_string()],
            ..Default::default()
        };

        config.scripts.insert("script_a".to_string(), script_a);
        config.scripts.insert("script_b".to_string(), script_b);

        let result = config.validate();
        assert!(result.is_err());
        assert!(matches!(result.unwrap_err(), Error::CircularDependency(_)));
    }

    #[test]
    fn test_script_circular_dependency_three_way() {
        use crate::config::Script;

        let mut config = Config::default();

        // Create a 3-script cycle: x -> y -> z -> x
        let script_x = Script {
            script: "echo x".to_string(),
            cwd: None,
            depends_on: vec!["y".to_string()],
            ..Default::default()
        };

        let script_y = Script {
            script: "echo y".to_string(),
            cwd: None,
            depends_on: vec!["z".to_string()],
            ..Default::default()
        };

        let script_z = Script {
            script: "echo z".to_string(),
            cwd: None,
            depends_on: vec!["x".to_string()],
            ..Default::default()
        };

        config.scripts.insert("x".to_string(), script_x);
        config.scripts.insert("y".to_string(), script_y);
        config.scripts.insert("z".to_string(), script_z);

        let result = config.validate();
        assert!(result.is_err());

        // Verify the error message contains the cycle path
        let error = result.unwrap_err();
        let error_msg = error.to_string();

        // The cycle should show something like "x -> y -> z -> x"
        assert!(
            error_msg.contains("->"),
            "Error should show cycle path with arrows, got: {}",
            error_msg
        );
    }

    #[test]
    fn test_script_depending_on_service_is_valid() {
        use crate::config::Script;

        let mut config = Config::default();

        let service = Service {
            process: Some("echo service".to_string()),
            ..Default::default()
        };

        let script = Script {
            script: "echo script".to_string(),
            cwd: None,
            depends_on: vec!["database".to_string()],
            ..Default::default()
        };

        config.services.insert("database".to_string(), service);
        config.scripts.insert("migrate".to_string(), script);

        // This should be valid - script→service dependencies are allowed
        assert!(config.validate().is_ok());
    }

    #[test]
    fn test_script_chain_with_service_no_cycle() {
        use crate::config::Script;

        let mut config = Config::default();

        // Create a chain: script_a -> script_b -> service
        // This is valid - no cycle
        let service = Service {
            process: Some("echo db".to_string()),
            ..Default::default()
        };

        let script_b = Script {
            script: "echo b".to_string(),
            cwd: None,
            depends_on: vec!["db".to_string()],
            ..Default::default()
        };

        let script_a = Script {
            script: "echo a".to_string(),
            cwd: None,
            depends_on: vec!["script_b".to_string()],
            ..Default::default()
        };

        config.services.insert("db".to_string(), service);
        config.scripts.insert("script_b".to_string(), script_b);
        config.scripts.insert("script_a".to_string(), script_a);

        // This should be valid - no script→script cycle
        assert!(config.validate().is_ok());
    }

    // ==================== Service Type Validation (SF-00115) ====================

    #[test]
    fn test_undefined_service_type_rejected() {
        let mut config = Config::default();
        config
            .services
            .insert("empty".to_string(), Service::default());

        let result = config.validate();
        assert!(result.is_err());
        let err = result.unwrap_err().to_string();
        assert!(err.contains("has no type defined"));
        assert!(err.contains("empty"));
    }

    #[test]
    fn test_process_service_accepted() {
        let mut config = Config::default();
        config.services.insert(
            "app".to_string(),
            Service {
                process: Some("echo hello".to_string()),
                ..Default::default()
            },
        );

        assert!(config.validate().is_ok());
    }

    #[test]
    fn test_docker_service_accepted() {
        let mut config = Config::default();
        config.services.insert(
            "db".to_string(),
            Service {
                image: Some("postgres:15".to_string()),
                ..Default::default()
            },
        );

        assert!(config.validate().is_ok());
    }

    #[test]
    fn test_gradle_service_accepted() {
        let mut config = Config::default();
        config.services.insert(
            "api".to_string(),
            Service {
                gradle_task: Some(":api:run".to_string()),
                ..Default::default()
            },
        );

        assert!(config.validate().is_ok());
    }

    #[test]
    fn test_compose_service_accepted() {
        let mut config = Config::default();
        config.services.insert(
            "web".to_string(),
            Service {
                compose_file: Some("docker-compose.yml".to_string()),
                compose_service: Some("web".to_string()),
                ..Default::default()
            },
        );

        assert!(config.validate().is_ok());
    }

    // ==================== Duration Validation (SF-00116) ====================

    #[test]
    fn test_invalid_grace_period_rejected() {
        let mut config = Config::default();
        config.services.insert(
            "app".to_string(),
            Service {
                process: Some("echo hello".to_string()),
                grace_period: Some("invalid".to_string()),
                ..Default::default()
            },
        );

        let result = config.validate();
        assert!(result.is_err());
        let err = result.unwrap_err().to_string();
        assert!(err.contains("invalid grace_period"));
        assert!(err.contains("invalid"));
    }

    #[test]
    fn test_valid_grace_period_accepted() {
        let mut config = Config::default();
        config.services.insert(
            "app".to_string(),
            Service {
                process: Some("echo hello".to_string()),
                grace_period: Some("30s".to_string()),
                ..Default::default()
            },
        );

        assert!(config.validate().is_ok());
    }

    #[test]
    fn test_invalid_startup_timeout_rejected() {
        let mut config = Config::default();
        config.services.insert(
            "app".to_string(),
            Service {
                process: Some("echo hello".to_string()),
                startup_timeout: Some("not-a-duration".to_string()),
                ..Default::default()
            },
        );

        let err = config.validate().unwrap_err().to_string();
        assert!(err.contains("invalid startup_timeout"));
        assert!(err.contains("not-a-duration"));
    }

    #[test]
    fn test_valid_startup_timeout_accepted() {
        let mut config = Config::default();
        config.services.insert(
            "app".to_string(),
            Service {
                process: Some("echo hello".to_string()),
                startup_timeout: Some("5m".to_string()),
                ..Default::default()
            },
        );

        assert!(config.validate().is_ok());
    }

    #[test]
    fn test_invalid_healthcheck_timeout_rejected() {
        use crate::config::HealthCheck;

        let mut config = Config::default();
        config.services.insert(
            "app".to_string(),
            Service {
                process: Some("echo hello".to_string()),
                healthcheck: Some(HealthCheck::HttpGet {
                    http_get: "http://localhost:8080/health".to_string(),
                    timing: HealthCheckTiming {
                        timeout: Some("not-a-duration".to_string()),
                        ..Default::default()
                    },
                }),
                ..Default::default()
            },
        );

        let result = config.validate();
        assert!(result.is_err());
        let err = result.unwrap_err().to_string();
        assert!(err.contains("invalid healthcheck timeout"));
    }

    #[test]
    fn test_valid_healthcheck_timeout_accepted() {
        use crate::config::HealthCheck;

        let mut config = Config::default();
        config.services.insert(
            "app".to_string(),
            Service {
                process: Some("echo hello".to_string()),
                healthcheck: Some(HealthCheck::HttpGet {
                    http_get: "http://localhost:8080/health".to_string(),
                    timing: HealthCheckTiming {
                        timeout: Some("5s".to_string()),
                        ..Default::default()
                    },
                }),
                ..Default::default()
            },
        );

        assert!(config.validate().is_ok());
    }

    #[test]
    fn test_healthcheck_no_timeout_accepted() {
        use crate::config::HealthCheck;

        let mut config = Config::default();
        config.services.insert(
            "app".to_string(),
            Service {
                process: Some("echo hello".to_string()),
                healthcheck: Some(HealthCheck::Command("curl localhost".to_string())),
                ..Default::default()
            },
        );

        assert!(config.validate().is_ok());
    }

    #[test]
    fn test_invalid_command_healthcheck_timeout_rejected() {
        use crate::config::HealthCheck;

        let mut config = Config::default();
        config.services.insert(
            "app".to_string(),
            Service {
                process: Some("echo hello".to_string()),
                healthcheck: Some(HealthCheck::CommandMap {
                    command: "curl localhost".to_string(),
                    timing: HealthCheckTiming {
                        timeout: Some("bogus".to_string()),
                        ..Default::default()
                    },
                }),
                ..Default::default()
            },
        );

        let result = config.validate();
        assert!(result.is_err());
        let err = result.unwrap_err().to_string();
        assert!(err.contains("invalid healthcheck timeout"));
    }

    #[test]
    fn test_invalid_script_timeout_rejected() {
        use crate::config::Script;

        let mut config = Config::default();
        config.scripts.insert(
            "migrate".to_string(),
            Script {
                script: "echo migrate".to_string(),
                cwd: None,
                depends_on: vec![],
                timeout: Some("nope".to_string()),
                ..Default::default()
            },
        );

        let result = config.validate();
        assert!(result.is_err());
        let err = result.unwrap_err().to_string();
        assert!(err.contains("invalid timeout"));
        assert!(err.contains("migrate"));
    }

    #[test]
    fn test_valid_script_timeout_accepted() {
        use crate::config::Script;

        let mut config = Config::default();
        config.scripts.insert(
            "migrate".to_string(),
            Script {
                script: "echo migrate".to_string(),
                cwd: None,
                depends_on: vec![],
                timeout: Some("5m".to_string()),
                ..Default::default()
            },
        );

        assert!(config.validate().is_ok());
    }

    // ==================== Multi-Type Rejection (SF-00152) ====================

    #[test]
    fn test_multiple_service_types_rejected() {
        let mut config = Config::default();
        config.services.insert(
            "confused".to_string(),
            Service {
                process: Some("npm run".to_string()),
                image: Some("postgres:15".to_string()),
                ..Default::default()
            },
        );

        let result = config.validate();
        assert!(result.is_err());
        let err = result.unwrap_err().to_string();
        assert!(err.contains("multiple type-defining fields"));
        assert!(err.contains("process"));
        assert!(err.contains("image"));
    }

    #[test]
    fn test_single_service_type_accepted() {
        let mut config = Config::default();
        config.services.insert(
            "app".to_string(),
            Service {
                process: Some("npm run".to_string()),
                ..Default::default()
            },
        );

        assert!(config.validate().is_ok());
    }

    // ==================== Parameter Default Validation (SF-00153) ====================

    #[test]
    fn test_parameter_default_violating_either_rejected() {
        use crate::config::Parameter;

        let mut config = Config::default();
        config.parameters.insert(
            "ENV".to_string(),
            Parameter {
                either: vec![
                    "development".to_string(),
                    "staging".to_string(),
                    "production".to_string(),
                ],
                default: Some(serde_yaml::Value::String("invalid".to_string())),
                ..Default::default()
            },
        );

        let result = config.validate();
        assert!(result.is_err());
        let err = result.unwrap_err().to_string();
        assert!(err.contains("not in allowed values"));
        assert!(err.contains("ENV"));
    }

    #[test]
    fn test_parameter_default_satisfying_either_accepted() {
        use crate::config::Parameter;

        let mut config = Config::default();
        config.parameters.insert(
            "ENV".to_string(),
            Parameter {
                either: vec![
                    "development".to_string(),
                    "staging".to_string(),
                    "production".to_string(),
                ],
                default: Some(serde_yaml::Value::String("development".to_string())),
                ..Default::default()
            },
        );

        assert!(config.validate().is_ok());
    }

    #[test]
    fn test_parameter_no_either_no_validation() {
        use crate::config::Parameter;

        let mut config = Config::default();
        config.parameters.insert(
            "PORT".to_string(),
            Parameter {
                default: Some(serde_yaml::Value::String("8080".to_string())),
                ..Default::default()
            },
        );

        assert!(config.validate().is_ok());
    }

    // ========================================================================
    // Secret parameter validation
    // ========================================================================

    // ========================================================================
    // registry_auth validation
    // ========================================================================

    fn registry_auth_config(password: &str, param_type: Option<&str>) -> Config {
        let mut config = Config::default();
        if let Some(t) = param_type {
            config.parameters.insert(
                "REGISTRY_TOKEN".to_string(),
                Parameter {
                    param_type: Some(t.to_string()),
                    source: (t == "secret").then(|| "manual".to_string()),
                    optional: Some(true),
                    ..Default::default()
                },
            );
        }
        config.registry_auth.insert(
            "ghcr.io".to_string(),
            crate::config::RegistryAuth {
                username: "acme-bot".to_string(),
                password: password.to_string(),
            },
        );
        config
    }

    #[test]
    fn registry_auth_with_secret_reference_is_valid() {
        let config = registry_auth_config("{{REGISTRY_TOKEN}}", Some("secret"));
        assert!(config.validate().is_ok());
    }

    #[test]
    fn registry_auth_literal_password_is_rejected_without_echoing_it() {
        let config = registry_auth_config("hunter2-literal", Some("secret"));
        let msg = config.validate().unwrap_err().to_string();
        assert!(msg.contains("ghcr.io"), "{msg}");
        assert!(msg.contains("literal password"), "{msg}");
        assert!(msg.contains("type: secret"), "{msg}");
        assert!(
            !msg.contains("hunter2-literal"),
            "error leaked the password: {msg}"
        );
    }

    #[test]
    fn registry_auth_non_secret_parameter_is_rejected() {
        let config = registry_auth_config("{{REGISTRY_TOKEN}}", Some("string"));
        let msg = config.validate().unwrap_err().to_string();
        assert!(msg.contains("must have 'type: secret'"), "{msg}");
    }

    #[test]
    fn registry_auth_undeclared_parameter_is_rejected() {
        let config = registry_auth_config("{{REGISTRY_TOKEN}}", None);
        let msg = config.validate().unwrap_err().to_string();
        assert!(msg.contains("not declared"), "{msg}");
        assert!(msg.contains("REGISTRY_TOKEN:"), "{msg}");
    }

    #[test]
    fn registry_auth_key_must_be_a_host() {
        let mut config = registry_auth_config("{{REGISTRY_TOKEN}}", Some("secret"));
        let auth = config.registry_auth.remove("ghcr.io").unwrap();
        config.registry_auth.insert("ghcr".to_string(), auth);
        let msg = config.validate().unwrap_err().to_string();
        assert!(msg.contains("not a registry host"), "{msg}");
    }

    #[test]
    fn secret_with_default_is_rejected() {
        let mut config = Config::default();
        config.parameters.insert(
            "DB_SECRET".to_string(),
            Parameter {
                param_type: Some("secret".to_string()),
                default: Some(serde_yaml::Value::String("oops".to_string())),
                ..Default::default()
            },
        );
        let err = config.validate().unwrap_err();
        assert!(err.to_string().contains("must not have a default"));
    }

    #[test]
    fn secret_with_env_specific_value_is_rejected() {
        let mut config = Config::default();
        config.parameters.insert(
            "DB_SECRET".to_string(),
            Parameter {
                param_type: Some("secret".to_string()),
                production: Some(serde_yaml::Value::String("prod-secret".to_string())),
                ..Default::default()
            },
        );
        let err = config.validate().unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("removed in fed 8.0"));
        assert!(msg.contains("env_file"));
    }

    #[test]
    fn non_secret_with_env_specific_value_is_rejected() {
        // The removal check isn't secret-only — any parameter (e.g. a plain
        // string/port parameter) that still sets one of the four legacy
        // environment fields must fail validate() with the same migration
        // guidance, since `Parameter` has no unknown-field catch-all to fall
        // back on.
        let mut config = Config::default();
        config.parameters.insert(
            "API_URL".to_string(),
            Parameter {
                staging: Some(serde_yaml::Value::String("https://staging".to_string())),
                ..Default::default()
            },
        );
        let err = config.validate().unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("API_URL"));
        assert!(msg.contains("removed in fed 8.0"));
        assert!(msg.contains("env_file"));
    }

    #[test]
    fn secret_with_unknown_source_is_rejected() {
        let mut config = Config::default();
        config.parameters.insert(
            "DB_SECRET".to_string(),
            Parameter {
                param_type: Some("secret".to_string()),
                source: Some("1password".to_string()),
                ..Default::default()
            },
        );
        let err = config.validate().unwrap_err();
        assert!(err.to_string().contains("unknown source '1password'"));
    }

    #[test]
    fn secret_with_manual_source_is_valid() {
        let mut config = Config::default();
        config.parameters.insert(
            "GITHUB_SECRET".to_string(),
            Parameter {
                param_type: Some("secret".to_string()),
                source: Some("manual".to_string()),
                description: Some("GitHub OAuth secret".to_string()),
                ..Default::default()
            },
        );
        assert!(config.validate().is_ok());
    }

    #[test]
    fn generated_secret_is_valid() {
        // No extra configuration needed — fed defaults generated secrets to
        // .fed/secrets.generated.env.
        let mut config = Config::default();
        config.parameters.insert(
            "SESSION_KEY".to_string(),
            Parameter {
                param_type: Some("secret".to_string()),
                ..Default::default()
            },
        );
        assert!(config.validate().is_ok());
    }

    #[test]
    fn manual_secret_is_valid() {
        let mut config = Config::default();
        config.parameters.insert(
            "API_KEY".to_string(),
            Parameter {
                param_type: Some("secret".to_string()),
                source: Some("manual".to_string()),
                ..Default::default()
            },
        );
        assert!(config.validate().is_ok());
    }

    #[test]
    fn secret_with_either_is_rejected() {
        let mut config = Config::default();
        config.parameters.insert(
            "DB_SECRET".to_string(),
            Parameter {
                param_type: Some("secret".to_string()),
                either: vec!["a".to_string(), "b".to_string()],
                ..Default::default()
            },
        );
        let err = config.validate().unwrap_err();
        let msg = err.to_string();
        assert!(
            msg.contains("either"),
            "Error should mention 'either': {}",
            msg
        );
    }
}
