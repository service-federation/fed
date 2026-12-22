//! The reference errors of a config that can be found without running it.

use super::*;
use crate::config::Parameter;

impl Resolver {
    /// Find placeholders that name no parameter, and parameters that refer to
    /// each other in a circle, so that `fed validate` reports what `fed start`
    /// or a script would fail on. It allocates no port, runs no command and
    /// writes nothing.
    pub fn check_references(config: &Config, work_dir: &Path) -> Result<()> {
        let parameters = config.get_effective_parameters();

        // Stand-in values, so that the only way to fail is an unknown name.
        let mut resolver = Resolver::new();
        resolver.resolved_parameters = parameters
            .keys()
            .map(String::as_str)
            .chain([FED_PROJECT_ID])
            .map(|name| (name.to_string(), "0".to_string()))
            .collect();
        resolver.resolve_config(config)?;

        let values = &resolver.resolved_parameters;
        for (name, script) in &config.scripts {
            resolver
                .resolve_environment(&script.environment, values)
                .and_then(|_| resolver.resolve_template(&script.script, values))
                .map_err(|e| {
                    Error::TemplateResolution(format!("Failed to resolve script '{name}': {e}"))
                })?;
        }

        // A value from an env_file replaces a default.
        let from_env_files: HashSet<String> = config
            .env_file
            .iter()
            .filter_map(|file| {
                let path = work_dir.join(crate::parameter::expand_tilde(Path::new(file)));
                crate::config::env_loader::load_env_file_optional(&path)
                    .ok()
                    .flatten()
            })
            .flat_map(|variables| variables.into_keys())
            .collect();

        let mut references: HashMap<&str, Vec<String>> = HashMap::new();
        for (name, param) in parameters {
            let names = references_of(param, from_env_files.contains(name));
            if let Some(unknown) = names
                .iter()
                .find(|used| *used != FED_PROJECT_ID && !parameters.contains_key(*used))
            {
                return Err(Error::TemplateResolution(format!(
                    "Parameter '{name}' refers to '{unknown}', which is not declared under parameters"
                )));
            }
            // A secret is generated once and kept, so it ends no circle here.
            if !param.is_secret_type() {
                references.insert(name, names);
            }
        }

        // Generators are put in order before any of them runs, also the ones whose
        // secret is already there.
        crate::parameter::generate::topological_sort(parameters)?;

        let mut names: Vec<&str> = references.keys().copied().collect();
        names.sort_unstable();
        let mut finished = HashSet::new();
        for name in names {
            find_circle(name, &references, &mut Vec::new(), &mut finished)?;
        }
        Ok(())
    }
}

/// The parameters whose values `param` needs before it has its own.
fn references_of(param: &Parameter, set_by_env_file: bool) -> Vec<String> {
    let mut names = param.generate_dependencies();
    if !set_by_env_file
        && !param.is_port_type()
        && let Some(default) = &param.default
    {
        let default = Resolver::value_to_string(default);
        names.extend(
            get_template_regex()
                .captures_iter(&default)
                .map(|cap| cap[1].trim().to_string()),
        );
    }
    names
}

fn find_circle<'a>(
    name: &'a str,
    references: &'a HashMap<&str, Vec<String>>,
    path: &mut Vec<&'a str>,
    finished: &mut HashSet<&'a str>,
) -> Result<()> {
    if finished.contains(name) {
        return Ok(());
    }
    if let Some(start) = path.iter().position(|seen| *seen == name) {
        return Err(Error::TemplateResolution(format!(
            "Circular parameter reference: {} -> {name}",
            path[start..].join(" -> ")
        )));
    }
    path.push(name);
    for used in references.get(name).into_iter().flatten() {
        find_circle(used, references, path, finished)?;
    }
    path.pop();
    finished.insert(name);
    Ok(())
}
