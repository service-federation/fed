#[cfg(unix)]
mod attach;
#[cfg(unix)]
pub use attach::run_attach;
mod auth;
mod build;
mod clean;
mod debug;
mod docker;
mod doctor;
#[cfg(unix)]
mod host;
mod init;
mod install;
mod isolate;
mod lifecycle;
mod link;
mod logs;
mod package;
mod ports;
mod prune;
#[cfg(all(unix, feature = "remote-beta"))]
mod remote;
#[cfg(all(not(unix), feature = "remote-beta"))]
#[path = "remote_unsupported.rs"]
mod remote;
mod restart;
mod script;
mod secrets_cmd;
mod start;
mod status;
mod stop;
mod supervise;
mod top;
mod tui;
mod validate;
mod variant;
mod workspace;

pub(crate) use fed::suggest;

pub use auth::{run_login, run_logout, run_whoami};
pub use build::run_build;
pub use clean::{run_clean, run_clean_unresolved};
pub use debug::{DebugCommand, run_debug};
pub use docker::{run_docker_build, run_docker_push};
pub use doctor::run_doctor;
#[cfg(unix)]
pub use host::run_host;
pub use init::run_init;
pub use install::run_install;
pub use isolate::run_isolate;
pub use link::run_link;
pub use logs::run_logs;
pub use package::run_package;
pub use ports::run_ports;
pub use prune::{PruneOptions, run_prune};
#[cfg(feature = "remote-beta")]
pub use remote::run_remote;
pub use restart::run_restart;
pub use script::run_script;
pub use secrets_cmd::run_secrets;
pub use start::{StartOptions, resolve_foreground_target, run_start};
pub use status::run_status;
pub use stop::{reject_unknown_services, run_stop, run_stop_from_state};
pub use supervise::InheritedFlags;
pub use supervise::run_supervise;
pub(crate) use supervise::{any_needs_supervision, spawn_if_needed as spawn_supervisor_if_needed};
pub use top::run_top;
pub use tui::run_tui;
pub use validate::run_validate;
pub use variant::{
    forget_session_variants, registered_variants, remember_session_variants, run_variant,
};
pub use workspace::run_workspace;

/// Emit non-breaking warnings for unknown (typo'd) config keys — used by `fed validate`
/// and `fed start`. fed keeps parsing permissive: a mistyped key is a warning with a
/// "did you mean?" hint, not a hard error.
pub fn emit_config_warnings(config: &fed::Config, out: &dyn crate::output::UserOutput) {
    for w in config.unknown_key_warnings() {
        let msg = format!("{}: unknown field '{}'", w.location, w.key);
        out.warning(&suggest::with_did_you_mean(
            &msg,
            &w.key,
            w.candidates.iter().copied(),
        ));
    }
    const PARAMETER_TYPES: [&str; 3] = ["port", "secret", "string"];
    let mut parameters: Vec<_> = config.get_effective_parameters().iter().collect();
    parameters.sort_by_key(|(name, _)| *name);
    for (name, param) in parameters {
        if let Some(kind) = &param.param_type
            && !PARAMETER_TYPES.contains(&kind.as_str())
        {
            let msg = format!(
                "parameter '{name}': unknown type '{kind}', so it is treated as a string (the types are port, secret and string)"
            );
            out.warning(&suggest::with_did_you_mean(&msg, kind, PARAMETER_TYPES));
        }
    }
    for u in &config.legacy_key_usages {
        out.warning(&format!(
            "{}: '{}' is a legacy spelling — prefer '{}' (both are accepted)",
            u.location, u.legacy, u.canonical
        ));
    }
    let legacy_compose = config.legacy_compose_service_names();
    if !legacy_compose.is_empty() {
        out.warning(&format!(
            "services {} use deprecated per-service compose_file/compose_service configuration; prefer a top-level `compose:` import",
            legacy_compose.join(", ")
        ));
    }
}

/// An `@tag` that no service carries is a typo, which must not pass for
/// success.
pub fn reject_unknown_tags(
    config: &fed::config::Config,
    selection: &[String],
) -> anyhow::Result<()> {
    let Some(unknown) = selection
        .iter()
        .filter_map(|item| item.strip_prefix('@'))
        .find(|tag| config.services_with_tag(tag).is_empty())
    else {
        return Ok(());
    };
    let tags: std::collections::BTreeSet<&str> = config
        .services
        .values()
        .flat_map(|service| service.tags.iter().map(String::as_str))
        .collect();
    let mut message = suggest::with_did_you_mean(
        &format!("No service has the tag '@{unknown}'."),
        unknown,
        tags.iter().copied(),
    );
    if tags.is_empty() {
        message.push_str("\n\nNo service in this config has tags.");
    } else {
        let tags: Vec<_> = tags.iter().map(|tag| format!("@{tag}")).collect();
        message.push_str(&format!("\n\nTags in this config: {}", tags.join(", ")));
    }
    anyhow::bail!(message)
}
