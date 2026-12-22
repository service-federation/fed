//! DAG-based parameter generation.
//!
//! Resolves `generate` commands in dependency order. Parameters that
//! reference other parameters via `{{PARAM}}` form a DAG. The DAG is
//! topologically sorted and resolved from roots to leaves.
//!
//! For `type: secret` parameters: generated values are persisted.
//! If a root secret is regenerated (was missing), its dependents are
//! invalidated and regenerated regardless of whether they have existing
//! values.

use crate::config::Parameter;
use crate::error::{Error, Result};
use regex::Regex;
use std::collections::{HashMap, HashSet, VecDeque};
use std::path::Path;
use std::sync::LazyLock;

/// Result of resolving a single parameter's generate command.
#[derive(Debug)]
pub struct GenerateResult {
    pub name: String,
    pub value: String,
    pub was_generated: bool, // true if command was run (vs existing value kept)
}

/// Build a topological ordering of parameters with `generate` commands.
///
/// Returns parameter names in dependency order (roots first).
/// Errors on cycles.
pub fn topological_sort(params: &HashMap<String, Parameter>) -> Result<Vec<String>> {
    // Only consider params with generate commands.
    let generate_params: HashMap<&str, Vec<String>> = params
        .iter()
        .filter(|(_, p)| p.has_generate())
        .map(|(name, p)| (name.as_str(), p.generate_dependencies()))
        .collect();

    if generate_params.is_empty() {
        return Ok(Vec::new());
    }

    // Build in-degree map.
    let mut in_degree: HashMap<&str, usize> = HashMap::new();
    let mut dependents: HashMap<&str, Vec<&str>> = HashMap::new();

    for (name, deps) in &generate_params {
        in_degree.entry(name).or_insert(0);
        for dep in deps {
            // Only count dependencies that are themselves generate params.
            // Dependencies on non-generate params (ports, defaults) are resolved first.
            if generate_params.contains_key(dep.as_str()) {
                *in_degree.entry(name).or_insert(0) += 1;
                dependents.entry(dep.as_str()).or_default().push(name);
            }
        }
    }

    // Kahn's algorithm.
    let mut queue: VecDeque<&str> = in_degree
        .iter()
        .filter(|&(_, &deg)| deg == 0)
        .map(|(&name, _)| name)
        .collect();

    let mut sorted = Vec::new();

    while let Some(name) = queue.pop_front() {
        sorted.push(name.to_string());
        if let Some(deps) = dependents.get(name) {
            for dep in deps {
                if let Some(deg) = in_degree.get_mut(dep) {
                    *deg -= 1;
                    if *deg == 0 {
                        queue.push_back(dep);
                    }
                }
            }
        }
    }

    if sorted.len() != generate_params.len() {
        let unresolved: Vec<&str> = generate_params
            .keys()
            .filter(|name| !sorted.iter().any(|s| s == **name))
            .copied()
            .collect();
        return Err(Error::TemplateResolution(format!(
            "Circular dependency in generate commands: {:?}",
            unresolved
        )));
    }

    Ok(sorted)
}

/// Execute a generate command, interpolating `{{PARAM}}` references
/// from already-resolved values.
///
/// The command runs in `work_dir`, like a service of the project, so that it
/// reads the project's files wherever fed was called from.
pub fn run_generate_command(
    command: &str,
    resolved: &HashMap<String, String>,
    work_dir: Option<&Path>,
) -> Result<String> {
    run_command(command, resolved, &HashSet::new(), work_dir)
}

/// [`run_generate_command`] where the values of the names in `as_data` are
/// handed to the shell in variables rather than pasted into the command.
fn run_command(
    command: &str,
    resolved: &HashMap<String, String>,
    as_data: &HashSet<String>,
    work_dir: Option<&Path>,
) -> Result<String> {
    // Interpolate {{PARAM}} references.
    let (template, variables) = use_variables(command, resolved, as_data);
    let interpolated = crate::parameter::Resolver::resolve_template_static(&template, resolved)?;

    // Run via sh -c, capture stdout.
    let mut shell = std::process::Command::new("sh");
    shell.arg("-c").arg(&interpolated).envs(variables);
    if let Some(dir) = work_dir.filter(|dir| !dir.as_os_str().is_empty()) {
        shell.current_dir(dir);
    }
    let output = shell
        .output()
        .map_err(|e| Error::TemplateResolution(format!("Failed to run generate command: {e}")))?;

    if !output.status.success() {
        // A generator that interpolates a `{{PARAM}}` may have a resolved secret
        // value on its stderr (a `set -x` trace, an `echo {{SEED}} >&2`) or in
        // the interpolated command text. Never surface either for such a command:
        // report the pre-interpolation template and drop child stderr. Commands
        // with no interpolation can't carry a value supplied through fed's
        // parameter interpolation, so keep their stderr — it's useful for
        // debugging and can't leak a resolved secret this way. (A child could
        // still print inherited env like FED_TOKEN of its own accord; that's
        // not something this substitution path introduces.)
        let interpolates = command.contains("{{");
        let stderr_part = if interpolates {
            "<suppressed: this command interpolates a value>".to_string()
        } else {
            String::from_utf8_lossy(&output.stderr).trim().to_string()
        };
        return Err(Error::TemplateResolution(format!(
            "Generate command failed (exit {}): {}\nCommand: {}",
            output.status.code().unwrap_or(-1),
            stderr_part,
            command,
        )));
    }

    let value = String::from_utf8_lossy(&output.stdout).trim().to_string();
    Ok(value)
}

/// Replace the placeholders named in `as_data` with shell variables, and return
/// the values to set for them. A value then reaches the command as it is,
/// quotes and `$` included, and the shell never runs any of it.
///
/// It is pasted where that is safe and a variable could change what the command
/// does: a value that means nothing to the shell, and the text below a quoted
/// heredoc (`<<'EOF'`), where the shell expands nothing.
fn use_variables(
    command: &str,
    resolved: &HashMap<String, String>,
    as_data: &HashSet<String>,
) -> (String, Vec<(String, String)>) {
    let mut template = String::new();
    let mut variables = Vec::new();
    let mut copied = 0;
    for captures in crate::parameter::resolver::get_template_regex().captures_iter(command) {
        let name = captures[1].trim();
        let (Some(placeholder), Some(value)) = (
            captures.get(0),
            resolved
                .get(name)
                .filter(|value| as_data.contains(name) && !is_plain_text(value)),
        ) else {
            continue;
        };
        let (shell, heredoc) = split_heredocs(&command[..placeholder.start()]);
        if heredoc == Some(Heredoc::Literal) {
            continue;
        }
        let variable = format!("FED_REF_{}", variables.len());
        template.push_str(&command[copied..placeholder.start()]);
        template.push_str(&match open_quote(&shell) {
            _ if heredoc.is_some() => format!("${{{variable}}}"),
            None => format!("\"${{{variable}}}\""),
            Some('"') => format!("${{{variable}}}"),
            Some(_) => format!("'\"${{{variable}}}\"'"),
        });
        copied = placeholder.end();
        variables.push((variable, value.clone()));
    }
    template.push_str(&command[copied..]);
    (template, variables)
}

/// Whether a value reads the same to the shell in any position. Fed's own random
/// secrets always do.
fn is_plain_text(value: &str) -> bool {
    !value.is_empty()
        && value
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || "_-./:@%+,".contains(c))
}

#[derive(Clone, Copy, PartialEq)]
enum Heredoc {
    /// `<<EOF`: the shell expands variables in the text.
    Expanded,
    /// `<<'EOF'`: the shell leaves the text alone.
    Literal,
}

/// A piece of shell text without the text of its heredocs, and the kind of
/// heredoc that is open at its end, if any.
fn split_heredocs(command: &str) -> (String, Option<Heredoc>) {
    static START: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r#"<<-?[ \t]*(['"\\]?)([A-Za-z_]\w*)"#).expect("valid regex"));
    let mut shell = String::new();
    let mut open: Option<(String, Heredoc)> = None;
    for line in command.split_inclusive('\n') {
        match &open {
            Some((end, _)) if line.ends_with('\n') && line.trim() == end => open = None,
            Some(_) => {}
            None => {
                shell.push_str(line);
                // The text starts on the line after this one.
                if line.ends_with('\n') {
                    open = START.captures(line).map(|start| {
                        let kind = if start[1].is_empty() {
                            Heredoc::Expanded
                        } else {
                            Heredoc::Literal
                        };
                        (start[2].to_string(), kind)
                    });
                }
            }
        }
    }
    (shell, open.map(|(_, kind)| kind))
}

/// The quote that is open at the end of a piece of shell text, if any. `$( )`
/// starts afresh, also inside double quotes.
fn open_quote(shell: &str) -> Option<char> {
    let mut outer = Vec::new();
    let mut open = None;
    let mut chars = shell.chars().peekable();
    let mut previous = ' ';
    while let Some(c) = chars.next() {
        match (open, c) {
            (Some('\''), '\'') | (Some('"'), '"') => open = None,
            (Some('\''), _) => {}
            (_, '\\') => {
                chars.next();
            }
            (_, '$') if chars.peek() == Some(&'(') => {
                chars.next();
                outer.push(open.take());
            }
            (None, '(') => outer.push(None),
            (None, ')') => open = outer.pop().flatten(),
            (None, '\'' | '"') => open = Some(c),
            // A comment, in which an apostrophe opens nothing.
            (None, '#') if previous.is_whitespace() => {
                while chars.next_if(|&next| next != '\n').is_some() {}
            }
            _ => {}
        }
        previous = c;
    }
    open
}

/// Resolve all `generate` parameters in DAG order with invalidation.
///
/// `existing_values`: values already persisted (from .fed/secrets.generated.env).
/// Returns: list of (name, value, was_generated) for all generate params.
pub fn resolve_generate_params(
    params: &HashMap<String, Parameter>,
    existing_values: &HashMap<String, String>,
    resolved_so_far: &HashMap<String, String>,
    work_dir: Option<&Path>,
) -> Result<Vec<GenerateResult>> {
    resolve_with_data(
        params,
        existing_values,
        resolved_so_far,
        &HashSet::new(),
        work_dir,
    )
}

/// [`resolve_generate_params`] where the values of the names in `as_data`, such
/// as values from the vault, are never read by the shell as part of a command.
pub(crate) fn resolve_with_data(
    params: &HashMap<String, Parameter>,
    existing_values: &HashMap<String, String>,
    resolved_so_far: &HashMap<String, String>,
    as_data: &HashSet<String>,
    work_dir: Option<&Path>,
) -> Result<Vec<GenerateResult>> {
    let order = topological_sort(params)?;

    let mut resolved = resolved_so_far.clone();
    let mut invalidated: HashSet<String> = HashSet::new();
    let mut results = Vec::new();

    for name in &order {
        let param = match params.get(name) {
            Some(p) => p,
            None => continue,
        };

        let cmd = match &param.generate {
            Some(c) => c,
            None => continue,
        };

        let deps = param.generate_dependencies();
        let is_secret = param.is_secret_type();

        // Check if any dependency was just generated (invalidated).
        let any_dep_invalidated = deps.iter().any(|d| invalidated.contains(d));

        // Decide whether to generate or keep existing.
        let should_generate = if !is_secret {
            // Non-secret: always recompute.
            true
        } else if any_dep_invalidated {
            // Secret with invalidated dependency: regenerate.
            true
        } else if existing_values.contains_key(name) {
            // Secret with existing value and no invalidated deps: keep.
            false
        } else {
            // Secret with no existing value: generate.
            true
        };

        if should_generate {
            let value = run_command(cmd, &resolved, as_data, work_dir)?;
            resolved.insert(name.clone(), value.clone());
            invalidated.insert(name.clone());
            results.push(GenerateResult {
                name: name.clone(),
                value,
                was_generated: true,
            });
        } else {
            let value = existing_values[name].clone();
            resolved.insert(name.clone(), value.clone());
            results.push(GenerateResult {
                name: name.clone(),
                value,
                was_generated: false,
            });
        }
    }

    Ok(results)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn param_with_generate(cmd: &str) -> Parameter {
        Parameter {
            generate: Some(cmd.to_string()),
            ..Default::default()
        }
    }

    fn secret_with_generate(cmd: &str) -> Parameter {
        Parameter {
            param_type: Some("secret".to_string()),
            generate: Some(cmd.to_string()),
            ..Default::default()
        }
    }

    /// The shell expands nothing below `<<'EOF'`, so a variable would arrive as
    /// its own name there.
    #[test]
    fn a_plain_value_is_pasted_so_that_a_quoted_heredoc_gets_it() {
        let resolved = HashMap::from([("KEY".to_string(), "abc123".to_string())]);
        let as_data = HashSet::from(["KEY".to_string()]);

        let value =
            run_command("cat <<'EOF'\nkey={{KEY}}\nEOF\n", &resolved, &as_data, None).unwrap();

        assert_eq!(value, "key=abc123");
    }

    #[test]
    fn any_value_arrives_unchanged_inside_and_after_a_heredoc() {
        let secret = "p&ss $HOME'\"`x`";
        let resolved = HashMap::from([("KEY".to_string(), secret.to_string())]);
        let as_data = HashSet::from(["KEY".to_string()]);
        for start in ["<<EOF", "<<'EOF'", "<< \"EOF\"", "<<\\EOF", "<<-EOF"] {
            let command = format!("cat {start}\nit's {{{{KEY}}}}!\nEOF\nprintf '%s' {{{{KEY}}}}");
            let value = run_command(&command, &resolved, &as_data, None).unwrap();
            assert_eq!(value, format!("it's {secret}!\n{secret}"), "{start}");
        }
    }

    // ── Topological Sort ────────────────────────────────────

    #[test]
    fn topo_sort_no_deps() {
        let mut params = HashMap::new();
        params.insert("A".to_string(), param_with_generate("echo a"));
        params.insert("B".to_string(), param_with_generate("echo b"));

        let order = topological_sort(&params).unwrap();
        assert_eq!(order.len(), 2);
        // Both are roots — order doesn't matter, but both must appear.
        assert!(order.contains(&"A".to_string()));
        assert!(order.contains(&"B".to_string()));
    }

    #[test]
    fn topo_sort_linear_chain() {
        let mut params = HashMap::new();
        params.insert("A".to_string(), param_with_generate("echo a"));
        params.insert("B".to_string(), param_with_generate("echo {{A}} | tr a b"));
        params.insert("C".to_string(), param_with_generate("echo {{B}} | tr b c"));

        let order = topological_sort(&params).unwrap();
        assert_eq!(order, vec!["A", "B", "C"]);
    }

    #[test]
    fn topo_sort_detects_cycle() {
        let mut params = HashMap::new();
        params.insert("A".to_string(), param_with_generate("echo {{B}}"));
        params.insert("B".to_string(), param_with_generate("echo {{A}}"));

        let result = topological_sort(&params);
        assert!(result.is_err());
        let err = result.unwrap_err().to_string();
        assert!(err.contains("Circular dependency"), "got: {err}");
    }

    #[test]
    fn topo_sort_ignores_non_generate_deps() {
        let mut params = HashMap::new();
        // DB_PORT has no generate command — it's a port param.
        params.insert(
            "DB_PORT".to_string(),
            Parameter {
                param_type: Some("port".to_string()),
                ..Default::default()
            },
        );
        // DB_URL depends on DB_PORT but DB_PORT isn't a generate param.
        params.insert(
            "DB_URL".to_string(),
            param_with_generate("echo postgres://localhost:{{DB_PORT}}/db"),
        );

        let order = topological_sort(&params).unwrap();
        // Only DB_URL should appear (it's the only generate param).
        assert_eq!(order, vec!["DB_URL"]);
    }

    // ── Generate Command Execution ──────────────────────────

    #[test]
    fn run_simple_command() {
        let resolved = HashMap::new();
        let value = run_generate_command("echo hello", &resolved, None).unwrap();
        assert_eq!(value, "hello");
    }

    #[test]
    fn run_command_with_interpolation() {
        let mut resolved = HashMap::new();
        resolved.insert("NAME".to_string(), "world".to_string());
        let value = run_generate_command("echo hello-{{NAME}}", &resolved, None).unwrap();
        assert_eq!(value, "hello-world");
    }

    #[test]
    fn run_failing_command_returns_error() {
        let resolved = HashMap::new();
        let result = run_generate_command("false", &resolved, None);
        assert!(result.is_err());
    }

    #[test]
    fn run_command_captures_only_stdout() {
        let resolved = HashMap::new();
        let value = run_generate_command("echo stdout; echo stderr >&2", &resolved, None).unwrap();
        assert_eq!(value, "stdout");
    }

    #[test]
    fn failing_interpolating_command_never_leaks_resolved_value() {
        // A failing generator that interpolates a value must not surface that
        // value — not through the (interpolated) command echoed in the error,
        // nor through the child's stderr.
        let mut resolved = HashMap::new();
        resolved.insert("SEED".to_string(), "supersecret".to_string());
        let err = run_generate_command("echo {{SEED}} >&2; false {{SEED}}", &resolved, None)
            .unwrap_err()
            .to_string();
        assert!(
            !err.contains("supersecret"),
            "resolved value leaked into error: {err}"
        );
        // The pre-interpolation template is what gets reported instead.
        assert!(err.contains("{{SEED}}"), "template not reported: {err}");
    }

    #[test]
    fn failing_non_interpolating_command_keeps_stderr() {
        // No interpolation → stderr can't carry a resolved secret, so keep it.
        let resolved = HashMap::new();
        let err = run_generate_command("echo diagnostic >&2; false", &resolved, None)
            .unwrap_err()
            .to_string();
        assert!(err.contains("diagnostic"), "stderr wrongly dropped: {err}");
    }

    // ── DAG Resolution with Invalidation ────────────────────

    #[test]
    fn resolve_fresh_install_generates_all() {
        let mut params = HashMap::new();
        params.insert("A".to_string(), secret_with_generate("echo secret-a"));
        params.insert(
            "B".to_string(),
            secret_with_generate("echo derived-from-{{A}}"),
        );

        let existing = HashMap::new(); // Fresh install.
        let resolved = HashMap::new();

        let results = resolve_generate_params(&params, &existing, &resolved, None).unwrap();

        assert_eq!(results.len(), 2);
        assert!(results[0].was_generated);
        assert_eq!(results[0].value, "secret-a");
        assert!(results[1].was_generated);
        assert_eq!(results[1].value, "derived-from-secret-a");
    }

    #[test]
    fn resolve_existing_secrets_kept() {
        let mut params = HashMap::new();
        params.insert("A".to_string(), secret_with_generate("echo new-a"));
        params.insert(
            "B".to_string(),
            secret_with_generate("echo derived-from-{{A}}"),
        );

        let mut existing = HashMap::new();
        existing.insert("A".to_string(), "old-a".to_string());
        existing.insert("B".to_string(), "old-b".to_string());
        let resolved = HashMap::new();

        let results = resolve_generate_params(&params, &existing, &resolved, None).unwrap();

        assert!(!results[0].was_generated); // A kept.
        assert_eq!(results[0].value, "old-a");
        assert!(!results[1].was_generated); // B kept.
        assert_eq!(results[1].value, "old-b");
    }

    #[test]
    fn resolve_missing_root_invalidates_dependents() {
        let mut params = HashMap::new();
        params.insert("A".to_string(), secret_with_generate("echo new-a"));
        params.insert(
            "B".to_string(),
            secret_with_generate("echo derived-from-{{A}}"),
        );

        let mut existing = HashMap::new();
        // A is missing, B has a stale value.
        existing.insert("B".to_string(), "stale-b".to_string());
        let resolved = HashMap::new();

        let results = resolve_generate_params(&params, &existing, &resolved, None).unwrap();

        assert!(results[0].was_generated); // A generated.
        assert_eq!(results[0].value, "new-a");
        assert!(results[1].was_generated); // B invalidated and regenerated.
        assert_eq!(results[1].value, "derived-from-new-a");
    }

    #[test]
    fn resolve_non_secret_always_recomputes() {
        let mut params = HashMap::new();
        params.insert("HASH".to_string(), param_with_generate("echo abc123"));

        let mut existing = HashMap::new();
        existing.insert("HASH".to_string(), "old-hash".to_string());
        let resolved = HashMap::new();

        let results = resolve_generate_params(&params, &existing, &resolved, None).unwrap();

        assert!(results[0].was_generated); // Non-secret always recomputes.
        assert_eq!(results[0].value, "abc123");
    }

    #[test]
    fn resolve_uses_already_resolved_params() {
        // DB_PORT is resolved by the port allocator (not a generate param).
        // DB_URL uses {{DB_PORT}} in its generate command.
        let mut params = HashMap::new();
        params.insert(
            "DB_URL".to_string(),
            param_with_generate("echo postgres://localhost:{{DB_PORT}}/db"),
        );

        let existing = HashMap::new();
        let mut resolved = HashMap::new();
        resolved.insert("DB_PORT".to_string(), "5432".to_string());

        let results = resolve_generate_params(&params, &existing, &resolved, None).unwrap();

        assert_eq!(results[0].value, "postgres://localhost:5432/db");
    }

    #[test]
    fn a_generate_command_runs_in_the_work_dir() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("VERSION"), "1.2.3\n").unwrap();

        let value =
            run_generate_command("cat ./VERSION", &HashMap::new(), Some(dir.path())).unwrap();

        assert_eq!(value, "1.2.3");
    }
}
