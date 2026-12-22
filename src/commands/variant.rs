//! `fed variant` — read and write the persisted variant selection.
//!
//! The selection lives in `.fed/variants.yaml` so that every later command
//! (`fed restart catalog`, `fed status`, the TUI, the background supervisor)
//! resolves the same implementation without the user repeating `--variant`.
//! See [`fed::config::variants`] for the precedence rules these commands
//! feed into.

use crate::cli::VariantCommands;
use crate::commands::ports::resolve_work_dir;
use crate::output::UserOutput;
use fed::Parser as ConfigParser;
use fed::config::variants::{
    PersistedVariants, VariantSelection, session_variants_file_path, variants_file_path,
};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

pub async fn run_variant(
    cmd: &VariantCommands,
    workdir: Option<PathBuf>,
    config_path: Option<PathBuf>,
    cli_variants: &[String],
    offline: bool,
    out: &dyn UserOutput,
) -> anyhow::Result<()> {
    let work_dir = resolve_work_dir(workdir, config_path.as_deref())?;

    match cmd {
        VariantCommands::List { json } => {
            list(&work_dir, config_path, cli_variants, offline, *json, out).await
        }
        VariantCommands::Set { entries } => {
            let config = load_config(&work_dir, config_path, offline).await?;
            set(&work_dir, entries, config, out)
        }
        VariantCommands::Unset { services } => unset(&work_dir, services, out),
        VariantCommands::Clear => clear(&work_dir, out),
    }
}

/// `fed variant set go,ts,rust catalog:java`
///
/// Preference-list names replace the stored list outright (a preference list
/// is an ordering, and merging two orderings has no sensible meaning), while
/// pins are merged into the stored map so adding one doesn't drop the others.
fn set(
    work_dir: &Path,
    entries: &[String],
    mut config: fed::Config,
    out: &dyn UserOutput,
) -> anyhow::Result<()> {
    let (prefer, pin) = fed::config::variants::split_entries(entries)?;
    // Saved pins only warn when they go stale, so check the new entries as
    // `--variant` pins, which fail on a typo.
    fed::config::variants::resolve_variants(
        &mut config.clone(),
        &VariantSelection::from_cli(entries)?,
        &[],
    )?;
    let mut persisted = PersistedVariants::load(work_dir)?;
    let prefer_given = !prefer.is_empty();
    let pinned: Vec<String> = pin.keys().cloned().collect();

    if prefer_given {
        persisted.prefer = prefer;
    }
    for (service, variant) in pin {
        persisted.pin.insert(service, variant);
    }

    fed::config::variants::resolve_variants(
        &mut config,
        &VariantSelection::from_persisted(&persisted),
        &[],
    )?;
    persisted.save(work_dir)?;
    // Told otherwise: what an earlier `fed start --variant` remembered must not
    // outrank what was just set. A pin supersedes the remembered pin for that
    // service only; a preference list speaks for every service, so it
    // supersedes everything remembered.
    let mut session = PersistedVariants::load_session(work_dir)?;
    if prefer_given {
        session = PersistedVariants::default();
    } else {
        for service in &pinned {
            session.pin.remove(service);
        }
    }
    session.save_session(work_dir)?;
    report(&persisted, work_dir, out);
    Ok(())
}

/// Record `--variant` entries as the checkout's session selection, so later
/// invocations without the flag keep the choice. See
/// [`fed::config::variants`] for where that layer sits.
pub fn remember_session_variants(work_dir: &Path, entries: &[String]) -> anyhow::Result<()> {
    let mut session = PersistedVariants::load_session(work_dir)?;
    if session.merge_entries(entries)? {
        session.save_session(work_dir)?;
    }
    Ok(())
}

/// A whole-stack `fed stop` ends the stack, so the variants it was started with
/// are forgotten: the next `fed start` is a new start and resolves from the
/// flags, `fed variant set` and `default_variant` again.
pub fn forget_session_variants(work_dir: &Path) {
    let _ = PersistedVariants::default().save_session(work_dir);
}

fn unset(work_dir: &Path, services: &[String], out: &dyn UserOutput) -> anyhow::Result<()> {
    let mut persisted = PersistedVariants::load(work_dir)?;
    let mut session = PersistedVariants::load_session(work_dir)?;
    for service in services {
        let in_file = persisted.pin.remove(service).is_some();
        let in_session = session.pin.remove(service).is_some();
        if !in_file && !in_session {
            out.status(&format!("No variant pinned for '{service}'."));
        }
    }
    persisted.save(work_dir)?;
    session.save_session(work_dir)?;
    report(&persisted, work_dir, out);
    out.status(
        "A running service keeps the variant it runs as when restarted. \
         To switch it now: fed restart <service> --variant <service>:<variant>",
    );
    Ok(())
}

fn clear(work_dir: &Path, out: &dyn UserOutput) -> anyhow::Result<()> {
    PersistedVariants::default().save(work_dir)?;
    PersistedVariants::default().save_session(work_dir)?;
    out.success(&format!(
        "Cleared {} and {}",
        variants_file_path(work_dir).display(),
        session_variants_file_path(work_dir).display()
    ));
    Ok(())
}

fn report(persisted: &PersistedVariants, work_dir: &Path, out: &dyn UserOutput) {
    if persisted.prefer.is_empty() && persisted.pin.is_empty() {
        out.success(&format!(
            "Cleared {}",
            variants_file_path(work_dir).display()
        ));
        return;
    }
    out.success(&format!("Wrote {}", variants_file_path(work_dir).display()));
    if !persisted.prefer.is_empty() {
        out.status(&format!("  prefer: {}", persisted.prefer.join(", ")));
    }
    let pins: BTreeMap<_, _> = persisted.pin.iter().collect();
    for (service, variant) in pins {
        out.status(&format!("  pin: {service} -> {variant}"));
    }
}

#[derive(serde::Serialize)]
struct VariantListEntry {
    variant: String,
    source: String,
    available: Vec<String>,
}

/// `fed variant list` — the resolved variant for every service that has
/// any, and which precedence layer decided it.
///
/// Loads the config itself (rather than taking an orchestrator's, which is
/// already variant-resolved and so no longer knows the alternatives) and
/// applies the same [`VariantSelection`] a real start would.
async fn list(
    work_dir: &Path,
    config_path: Option<PathBuf>,
    cli_variants: &[String],
    offline: bool,
    json: bool,
    out: &dyn UserOutput,
) -> anyhow::Result<()> {
    let config = load_config(work_dir, config_path, offline).await?;

    // The same layers `fed start` and `fed restart` use, including the variant
    // each running service runs as.
    let selection = VariantSelection::load(cli_variants, work_dir)?
        .with_running(&registered_variants(&config, work_dir).await)?;
    fed::config::variants::resolve_variants(&mut config.clone(), &selection, &[])?;

    let mut rows: Vec<(String, VariantListEntry)> = Vec::new();
    for (name, service) in &config.services {
        if service.variants.is_empty() {
            continue;
        }
        let (chosen, source) = selection.pick_with_source(name, service)?;
        let mut available: Vec<String> = service.variants.keys().cloned().collect();
        available.sort();
        rows.push((
            name.clone(),
            VariantListEntry {
                variant: chosen.to_string(),
                source: source.to_string(),
                available,
            },
        ));
    }
    rows.sort_by(|a, b| a.0.cmp(&b.0));

    if json {
        let obj: BTreeMap<_, _> = rows.into_iter().collect();
        out.status(&serde_json::to_string_pretty(&obj)?);
        return Ok(());
    }

    if rows.is_empty() {
        out.status("No service in this config declares `variants:`.");
        return Ok(());
    }

    out.status("Service variants:");
    for (name, entry) in &rows {
        out.status(&format!(
            "  {:<24} {:<10} ({}; available: {})",
            name,
            entry.variant,
            entry.source,
            entry.available.join(", ")
        ));
    }
    Ok(())
}

async fn load_config(
    work_dir: &Path,
    config_path: Option<PathBuf>,
    offline: bool,
) -> anyhow::Result<fed::Config> {
    let parser = ConfigParser::with_work_dir(Some(work_dir.to_path_buf()));
    let path = match config_path {
        Some(p) => p,
        None => {
            ConfigParser::find_config_in_dir(work_dir).or_else(|_| parser.find_config_file())?
        }
    };
    let config = parser
        .load_config_with_packages_offline(&path, offline)
        .await?;
    config.validate()?;

    Ok(config)
}

/// `service:variant` pins for every service that is running, or meant to be
/// running, with a variant recorded in state.
///
/// Commands that look at or stop what is running use these, so a service
/// started with `--variant` resolves to what actually runs. Without them,
/// `fed status` checks the default variant's process or container and
/// reports a running service as stopped. A recorded variant that fed.yaml
/// no longer declares is skipped, so it cannot turn into an error.
pub async fn registered_variants(config: &fed::Config, work_dir: &Path) -> Vec<String> {
    if !fed::fed_dir::fed_dir(work_dir).join("lock.db").exists() {
        return Vec::new();
    }
    let Ok(tracker) = fed::state::StateTracker::new_for_supervisor(work_dir.to_path_buf()).await
    else {
        return Vec::new();
    };
    let mut pins = Vec::new();
    for (name, service) in &config.services {
        if let Some(state) = tracker.get_service(name).await
            && state.desired_state == fed::state::DesiredState::Running
            && let Some(variant) = state.variant
            && service.variants.contains_key(&variant)
        {
            pins.push(format!("{name}:{variant}"));
        }
    }
    pins
}
