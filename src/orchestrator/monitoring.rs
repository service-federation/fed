//! Health monitoring and automatic restart functionality for services.
//!
//! This module handles:
//! - Periodic health checks for running services
//! - Automatic restart with exponential backoff
//! - Panic-safe monitoring loop
//!
//! # Lock ordering (see `lock_order.rs`)
//!
//! This module acquires `services`, `state_tracker`, and individual service
//! mutexes. To prevent deadlocks, never hold a service mutex while acquiring
//! `state_tracker`. Instead: scope the mutex, release it, then acquire
//! `state_tracker` separately.
//!
//! # Architecture
//!
//! The monitoring system is decomposed into small, composable functions:
//! - [`check_all_services`]: Concurrently checks health of all running services
//! - [`classify_health_results`]: Separates healthy from unhealthy services
//! - [`should_restart_service`]: Pure function determining restart eligibility
//! - [`restart_single_service`]: Handles restart with backoff for one service
//! - [`execute_health_check_cycle`]: Orchestrates a complete health check cycle

use crate::config::{Config, DependencyFailurePolicy, RestartPolicy};
use crate::error::{Error, Result};
use crate::service::{ServiceManager, Status};
use crate::state::StateTracker;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;
use tokio::sync::{Mutex, RwLock};
use tokio_util::sync::CancellationToken;

use super::Orchestrator;
use super::health::{HealthCheckerEntry, SharedHealthCheckerRegistry};

/// Type alias for a single service manager entry
type ServiceEntry = Arc<Mutex<Box<dyn ServiceManager>>>;

/// Type alias for the services map
type ServicesMap = Arc<RwLock<HashMap<String, ServiceEntry>>>;

/// Type alias for the state tracker
type StateTrackerRef = Arc<RwLock<StateTracker>>;

/// What the service's *configured* healthcheck said this cycle.
///
/// Kept apart from liveness because the two failures mean different things
/// and get different tolerances: a dead process is dead now, while a live
/// process whose health endpoint returned 503 once may well be fine on the
/// next probe. Only the latter is subject to `retries`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ProbeOutcome {
    /// No healthcheck is configured, or its checker failed to construct.
    NotConfigured,
    /// The next scheduled probe is not due yet.
    NotDue,
    /// The configured healthcheck passed.
    Passed,
    /// The configured healthcheck failed or errored.
    Failed,
}

/// Result of a health check for a single service
struct HealthCheckResult {
    name: String,
    manager: Arc<Mutex<Box<dyn ServiceManager>>>,
    /// The manager's own liveness answer (process/container still there).
    alive: bool,
    /// The configured healthcheck's answer, if there is one.
    probe: ProbeOutcome,
    /// Liveness and probe folded together, after `retries` has been applied.
    /// Filled in by [`apply_probe_retries`]; never set by the concurrent
    /// probing pass, which has no access to the cross-cycle counters.
    is_healthy: Option<bool>,
}

/// Calculate backoff delay for restart attempts with jitter
/// Uses capped exponential backoff with jitter: 1s, 2s, 4s, 8s, 16s, 32s, 60s (max)
/// Jitter prevents thundering herd when multiple services fail simultaneously
///
/// # Backoff Sequence (base delay ± 50% jitter)
/// - Failure 1: 1s ± 0.5s
/// - Failure 2: 2s ± 1s
/// - Failure 3: 4s ± 2s
/// - Failure 4: 8s ± 4s
/// - Failure 5: 16s ± 8s
/// - Failure 6: 32s ± 16s
/// - Failure 7+: 60s ± 30s (capped)
///
/// # Arguments
/// * `consecutive_failures` - Number of consecutive health check failures (1-based)
///
/// # Returns
/// Duration to wait before next restart attempt with random jitter applied
pub(super) fn calculate_backoff_delay(consecutive_failures: u32) -> Duration {
    if consecutive_failures == 0 {
        return Duration::from_secs(0);
    }

    // Start at 1 second, double each time, cap at 60 seconds
    // 2^0 = 1, 2^1 = 2, 2^2 = 4, 2^3 = 8, 2^4 = 16, 2^5 = 32, 2^6 = 64 (capped at 60)
    let exponent = consecutive_failures.saturating_sub(1).min(6);
    let base_delay_secs = 2u64.pow(exponent).min(60);

    // Add jitter: ±50% of the delay to prevent thundering herd
    // Jitter range: [base_delay * 0.5, base_delay * 1.5]
    use rand::Rng;
    let mut rng = rand::thread_rng();
    let jitter_range = (base_delay_secs as f64 * 0.5) as u64;
    let min_delay = base_delay_secs.saturating_sub(jitter_range);
    let max_delay = base_delay_secs.saturating_add(jitter_range);

    let delay_with_jitter = if min_delay < max_delay {
        rng.gen_range(min_delay..=max_delay)
    } else {
        base_delay_secs
    };

    Duration::from_secs(delay_with_jitter)
}

/// Check all services concurrently and return health results.
///
/// Only checks services that are in Running, Healthy, or Failing state.
/// Uses concurrent futures to check all services in parallel.
///
/// # Scope
///
/// `scope`, if `Some`, restricts health-checking to services whose name is
/// in the set — everything else is skipped entirely (not even a liveness
/// check), matching the supervisor's filtered-monitoring policy (see
/// [`supervised_service_names`] for the scope formula). `None` preserves
/// today's behavior exactly: every Running/Healthy/Failing service is
/// checked, unfiltered — this is what
/// `--watch`/`fed tui` (via [`Orchestrator::start_monitoring`]) always pass,
/// so their behavior is bit-identical to before this parameter existed.
///
/// # Lock Optimization
///
/// Acquires the services read lock ONCE, collects all service Arcs, then
/// drops the lock before performing health checks. This minimizes lock
/// contention when many services are being monitored or when start/stop
/// operations are concurrent with health checking.
///
/// Previously: N lock acquisitions (one per service)
/// Now: 1 lock acquisition for all services
async fn check_all_services(
    services: &ServicesMap,
    scope: Option<&HashSet<String>>,
    health_checkers: &SharedHealthCheckerRegistry,
    next_probes: &mut HashMap<String, tokio::time::Instant>,
) -> Vec<HealthCheckResult> {
    // Acquire read lock once and collect all service entries
    #[allow(clippy::type_complexity)]
    let service_entries: Vec<(String, Arc<Mutex<Box<dyn ServiceManager>>>)> = {
        let svcs = services.read().await;
        svcs.iter()
            .map(|(name, manager)| (name.clone(), Arc::clone(manager)))
            .collect()
    }; // Read lock dropped here

    let mut health_check_tasks = Vec::new();
    let mut scheduled = Vec::new();
    let mut monitored = HashSet::new();

    for (service_name, manager_arc) in service_entries {
        // Out-of-scope services are skipped entirely — not even a liveness
        // check — so monitoring a large project costs nothing for services
        // nobody asked to have supervised.
        if let Some(scope) = scope
            && !scope.contains(&service_name)
        {
            continue;
        }

        // Check if we should monitor this service
        let should_check = {
            let manager = manager_arc.lock().await;
            let status = manager.status();
            matches!(status, Status::Running | Status::Healthy | Status::Failing)
        };

        if !should_check {
            continue;
        }

        monitored.insert(service_name.clone());
        let probe_due = next_probes
            .get(&service_name)
            .is_none_or(|due| *due <= tokio::time::Instant::now());

        // The configured probe, cloned out of the registry so the read lock
        // is not held across the await. `Invalid` entries (a checker that
        // could not be constructed, e.g. a malformed URL) deliberately
        // behave as "not configured": the start path already warned about
        // them, and flipping a live service to Failing over a config typo
        // would be a worse answer than leaving it on liveness alone.
        let probe = {
            let checkers = health_checkers.read().await;
            match checkers.get(&service_name) {
                Some(HealthCheckerEntry::Ready {
                    checker, interval, ..
                }) if probe_due => {
                    scheduled.push((service_name.clone(), *interval));
                    Some(Arc::clone(checker))
                }
                Some(HealthCheckerEntry::Ready { .. }) => None,
                Some(HealthCheckerEntry::Invalid { .. }) | None => None,
            }
        };

        // Create concurrent health check task
        let manager_arc_clone = Arc::clone(&manager_arc);
        health_check_tasks.push(async move {
            let liveness = manager_arc_clone.lock().await.liveness().await;
            let (alive, probe_due) = match liveness {
                Ok(alive) => (alive, probe_due),
                Err(error) => {
                    // A daemon outage must not count as a failed container
                    // probe or cause every container to be restarted.
                    tracing::debug!("Liveness unknown for '{}': {}", service_name, error);
                    (true, false)
                }
            };
            // A dead service is not probed: the probe could only confirm what
            // liveness already said, and running it would charge a probe
            // timeout per cycle against a service nobody can reach.
            let probe = match (alive, probe) {
                (false, _) => ProbeOutcome::NotConfigured,
                (true, _) if !probe_due => ProbeOutcome::NotDue,
                (_, None) => ProbeOutcome::NotConfigured,
                (true, Some(checker)) => match checker.check().await {
                    Ok(true) => ProbeOutcome::Passed,
                    Ok(false) | Err(_) => ProbeOutcome::Failed,
                },
            };
            HealthCheckResult {
                name: service_name,
                manager: manager_arc,
                alive,
                probe,
                // Decided in `apply_probe_retries`, which runs sequentially
                // and can therefore touch the cross-cycle failure counters.
                is_healthy: None,
            }
        });
    }

    // Run all health checks concurrently
    let results = futures::future::join_all(health_check_tasks).await;
    for (name, interval) in scheduled {
        next_probes.insert(name, tokio::time::Instant::now() + interval);
    }
    next_probes.retain(|name, _| monitored.contains(name));
    results
}

/// Record one probe result against `counters` and say whether the service
/// has now failed enough consecutive probes to be called unhealthy.
///
/// Pure apart from `counters`, so the retry arithmetic is unit-testable
/// without a running service. `retries` is clamped to at least 1: zero would
/// mean "never unhealthy", which is what deleting the healthcheck says.
pub(super) fn probe_failure_demotes(
    service: &str,
    passed: bool,
    retries: u32,
    counters: &mut HashMap<String, u32>,
) -> bool {
    if passed {
        counters.remove(service);
        return false;
    }
    let count = counters.entry(service.to_string()).or_insert(0);
    *count = count.saturating_add(1);
    *count >= retries.max(1)
}

/// Fold each service's liveness and configured-probe answers into the single
/// `is_healthy` verdict the rest of the cycle acts on, applying `retries`.
///
/// Runs sequentially, after the concurrent probing pass, because it is the
/// only part that needs the counters that persist across cycles.
///
/// The three cases, deliberately not symmetric:
///
/// - not alive → unhealthy immediately, counters cleared. A restart is about
///   to re-run the startup healthcheck anyway, so carrying a probe streak
///   across it would double-count.
/// - alive, no probe (or its checker was invalid) → healthy, exactly as
///   before configured probes were polled here at all.
/// - alive, probe failed → unhealthy only once `retries` consecutive probes
///   have failed. During a restarted service's start period (`start_grace`),
///   a failure does not count at all, as in Docker.
fn apply_probe_retries(
    results: &mut [HealthCheckResult],
    config: &Config,
    counters: &mut HashMap<String, u32>,
    start_grace: &mut HashMap<String, tokio::time::Instant>,
) {
    let now = tokio::time::Instant::now();
    start_grace.retain(|_, until| *until > now);
    for result in results.iter_mut() {
        if !result.alive {
            counters.remove(&result.name);
            start_grace.remove(&result.name);
            result.is_healthy = Some(false);
            continue;
        }
        result.is_healthy = match result.probe {
            ProbeOutcome::NotDue => None,
            ProbeOutcome::NotConfigured | ProbeOutcome::Passed => {
                counters.remove(&result.name);
                start_grace.remove(&result.name);
                Some(true)
            }
            ProbeOutcome::Failed if start_grace.contains_key(&result.name) => None,
            ProbeOutcome::Failed => {
                let retries = config
                    .services
                    .get(&result.name)
                    .and_then(|s| s.healthcheck.as_ref())
                    .map(|h| h.get_retries())
                    .unwrap_or(1);
                // An inconclusive failure must not promote an unverified
                // Running service to Healthy or erase restart accounting.
                probe_failure_demotes(&result.name, false, retries, counters).then_some(false)
            }
        };
    }

    // Services that vanished from this cycle (stopped, filtered out of
    // scope) must not keep a stale streak that would demote them one probe
    // after they come back.
    let seen: HashSet<&str> = results.iter().map(|r| r.name.as_str()).collect();
    counters.retain(|name, _| seen.contains(name.as_str()));
}

/// Compute the supervisor's health-check scope: the union of every service
/// with a restart policy plus every dependency target whose failure someone
/// has explicitly opted into caring about.
///
/// `restart:` and `depends_on: ...on_failure:` are two separate,
/// already-shipped, orthogonal features — a service can have `restart: no`
/// and still configure `on_failure: restart` against one of its
/// dependencies, wanting to come back specifically when that dependency
/// fails, with no general self-healing otherwise. Narrowing scope to "only
/// services with `restart != No`" would silently stop firing `on_failure`
/// handling for any dependency chain where the *failing* link has
/// `restart: no` — under plain `fed start`, since that link would no longer
/// be health-checked at all, its failure would never be detected, so
/// nothing downstream would ever be told about it.
///
/// ```text
/// scope = { s : s.restart != No or s.healthcheck is configured }
///       ∪ { d : d is a depends_on target of some s where either
///               s.restart != No, or
///               s's failure_policy for that dependency is not Ignore }
/// ```
///
/// In words: check the health of every service that either wants its *own*
/// crashes healed, or whose failure someone else has explicitly said they
/// care about via `on_failure`. This is less obvious than "just
/// restart-policy services" and is a case a future maintainer could
/// plausibly "simplify" back into the parity gap above — don't.
///
/// `handle_dependency_health_propagation` itself is unaffected by this
/// function and continues to act on the full dependent set regardless of a
/// dependent's own restart policy — narrowing *that* too would break the
/// existing, shipped `on_failure` feature for services with `restart: no`.
///
/// Recomputed once per supervisor tick (cheap; called fresh from `config`
/// each cycle) so a later `fed start <new-service>` in the same directory is
/// picked up without restarting the supervisor.
///
/// Re-exported as `crate::orchestrator::supervised_service_names` (see
/// `orchestrator/mod.rs`) so `fed status --json`'s per-service
/// `supervised_by` field can compute the same scope the supervisor itself
/// uses, without status.rs reimplementing the union formula.
pub fn supervised_service_names(config: &Config) -> HashSet<String> {
    let mut scope: HashSet<String> = HashSet::new();

    for (name, service) in &config.services {
        let restart_enabled = !matches!(
            service.restart.clone().unwrap_or(RestartPolicy::No),
            RestartPolicy::No
        );
        if restart_enabled || service.healthcheck.is_some() {
            scope.insert(name.clone());
        }

        for depends_on in &service.depends_on {
            let someone_cares = restart_enabled
                || !matches!(depends_on.failure_policy(), DependencyFailurePolicy::Ignore);
            if someone_cares {
                scope.insert(depends_on.service_name().to_string());
            }
        }
    }

    scope
}

/// Drop the services that no longer run because their work is done. A service
/// with a `restart:` is meant to keep running, so for that one an exit counts.
async fn ignore_finished_services(results: &mut Vec<HealthCheckResult>, config: &Config) {
    let mut finished = HashSet::new();
    for result in results.iter() {
        let restarts = config
            .services
            .get(&result.name)
            .and_then(|service| service.restart.clone())
            .is_some_and(|policy| !matches!(policy, RestartPolicy::No));
        if result.is_healthy == Some(false)
            && !result.alive
            && !restarts
            && result.manager.lock().await.finished().await
        {
            finished.insert(result.name.clone());
        }
    }
    results.retain(|result| !finished.contains(&result.name));
}

/// Classify health results into healthy and unhealthy services.
///
/// Returns:
/// - `healthy_names`: Vec of service names that passed health check
/// - `unhealthy`: Vec of (name, manager) for services that failed
fn classify_health_results(
    results: Vec<HealthCheckResult>,
) -> (Vec<String>, Vec<(String, ServiceEntry)>) {
    let mut healthy_names = Vec::new();
    let mut unhealthy = Vec::new();

    for result in results {
        if result.is_healthy == Some(true) {
            healthy_names.push(result.name);
        } else if result.is_healthy == Some(false) {
            // Say which kind of failure it was: a service that exited and one
            // whose probe is merely failing look identical otherwise, and the
            // first is final while the second often recovers by itself.
            if result.alive {
                tracing::warn!(
                    "Service '{}' failed health check: still running, but its probe failed",
                    result.name
                );
            } else {
                tracing::warn!(
                    "Service '{}' failed health check: its process or container is no longer running",
                    result.name
                );
            }
            unhealthy.push((result.name, result.manager));
        }
    }

    (healthy_names, unhealthy)
}

/// Determine if a service should be restarted based on restart policy.
///
/// This is a pure function for easy testing.
///
/// # Arguments
/// * `restart_policy` - The configured restart policy for the service
/// * `consecutive_failures` - Number of consecutive failures (1-indexed)
///
/// # Returns
/// `true` if the service should be restarted
pub(super) fn should_restart_service(
    restart_policy: &RestartPolicy,
    consecutive_failures: u32,
) -> bool {
    // Note on restart semantics:
    // - max_retries = number of restart attempts allowed
    // - consecutive_failures is 1-indexed (first failure = 1)
    // - Example: max_retries=3 allows failures 1,2,3 to restart
    //   but failure 4 will not restart (3 restart attempts made)
    match restart_policy {
        RestartPolicy::No => false,
        RestartPolicy::Always => true,
        RestartPolicy::OnFailure { max_retries } => {
            if let Some(max) = max_retries {
                consecutive_failures <= *max
            } else {
                true
            }
        }
    }
}

/// Record the new process or container of a restarted service, so that other
/// `fed` commands can find it and stop it.
pub(super) async fn record_restarted(
    name: &str,
    manager: &dyn ServiceManager,
    tracker: &mut StateTracker,
) {
    if let Err(e) = tracker.revive_stale_service(name).await {
        tracing::warn!("Failed to update status for restarted '{}': {}", name, e);
    }
    if let Some(pid) = manager.get_pid()
        && let Err(e) = tracker.update_service_pid(name, pid).await
    {
        tracing::warn!("Failed to update PID for restarted '{}': {}", name, e);
    }
    if let Some(container_id) = manager.get_container_id()
        && let Err(e) = tracker
            .update_service_container_id(name, container_id)
            .await
    {
        tracing::warn!(
            "Failed to update container ID for restarted '{}': {}",
            name,
            e
        );
    }
    if let (Some(host_pid), Some(attach_socket)) = (manager.get_host_pid(), manager.attach_socket())
        && let Err(e) = tracker
            .update_service_host(name, host_pid, attach_socket)
            .await
    {
        tracing::warn!("Failed to update host for restarted '{}': {}", name, e);
    }
}

/// Restart a single service with backoff delay.
///
/// `consecutive_failures` is 0 for a service that did not fail itself, but
/// depends on one that did.
///
/// # Returns
/// `true` if restart was successful
async fn restart_single_service(
    name: &str,
    manager_arc: &ServiceEntry,
    consecutive_failures: u32,
    state_tracker: &StateTrackerRef,
    cancel_token: &CancellationToken,
) -> bool {
    // Calculate and apply backoff delay. The backoff can be up to ~90s, so it
    // must be cancellable: cleanup() only waits a few seconds for this task,
    // and restarting after shutdown would spawn a process nothing tracks.
    let delay = calculate_backoff_delay(consecutive_failures);
    if delay.as_secs() > 0 {
        tracing::info!(
            "Waiting {}s before restarting '{}' (attempt {})",
            delay.as_secs(),
            name,
            consecutive_failures
        );
        tokio::select! {
            _ = cancel_token.cancelled() => {
                tracing::info!("Restart of '{}' cancelled during backoff", name);
                return false;
            }
            _ = tokio::time::sleep(delay) => {}
        }
    }

    // Lock and restart the service
    let start_result = {
        // LOCK ORDER: state_tracker before the service mutex. A separate
        // `fed stop` changes persisted intent without changing this manager.
        let tracker = state_tracker.read().await;
        let mut manager = manager_arc.lock().await;

        if cancel_token.is_cancelled() {
            tracing::info!("Restart of '{}' cancelled", name);
            return false;
        }

        if !tracker.is_desired_running(name).await {
            tracing::info!("Skipping restart of '{}': no longer desired running", name);
            return false;
        }
        drop(tracker);

        // The user may have stopped the service while we were backing off —
        // resurrecting it here would leave a running process with no state
        // entry (it was unregistered by the stop).
        if matches!(manager.status(), Status::Stopped | Status::Stopping) {
            tracing::info!(
                "Skipping restart of '{}': service was stopped during backoff",
                name
            );
            return false;
        }

        tracing::info!("Restarting service '{}'", name);

        // Stop
        if let Err(e) = manager.stop().await {
            tracing::error!("Failed to stop service '{}': {}", name, e);
            // Starting would replace the container by force. That is right for
            // one that failed, not for a dependent that still runs.
            if consecutive_failures == 0 {
                return false;
            }
        }

        // Brief delay to ensure clean shutdown
        tokio::time::sleep(Duration::from_millis(500)).await;

        // Stopping and the shutdown delay both yield. Recheck intent before
        // spawning, releasing the manager first to preserve lock ordering.
        drop(manager);
        let tracker = state_tracker.read().await;
        let mut manager = manager_arc.lock().await;
        if cancel_token.is_cancelled() || !tracker.is_desired_running(name).await {
            tracing::info!("Skipping restart of '{}': stopped during shutdown", name);
            return false;
        }
        drop(tracker);

        // Start
        manager.start().await
    }; // manager lock released

    match start_result {
        Ok(_) => {
            // Record the new PID/container ID — the old ones are dead, and a
            // future fed process restoring from the DB would otherwise treat
            // the restarted service as stale (or adopt a reused PID).
            // LOCK ORDER: state_tracker before service mutex (see lock_order.rs).
            let mut tracker = state_tracker.write().await;
            {
                let mut manager = manager_arc.lock().await;
                // Startup itself yields too. If a stop removed the row while
                // we were spawning, reap the new process instead of leaving
                // it running without a registration for later cleanup.
                // Monitoring cancellation can hand off a still-wanted service;
                // keep its new identity so the next supervisor can adopt it.
                if !tracker.is_desired_running(name).await {
                    drop(tracker);
                    if let Err(error) = manager.stop().await {
                        tracing::error!(
                            "Failed to stop cancelled restart of '{}': {}",
                            name,
                            error
                        );
                    }
                    return false;
                }
                record_restarted(name, manager.as_ref(), &mut tracker).await;
            }
            if let Err(e) = tracker.save().await {
                tracing::warn!("Failed to save state after restarting '{}': {}", name, e);
            }
            tracing::info!("Successfully restarted service '{}'", name);
            true
        }
        Err(e) => {
            tracing::error!("Failed to restart service '{}': {}", name, e);
            false
        }
    }
}

/// What the monitoring loop remembers between health check cycles.
#[derive(Default)]
struct RestartMemory {
    /// Since when each service has been healthy without a break.
    healthy_since: HashMap<String, tokio::time::Instant>,
    /// Dependencies whose current failure was already passed on to dependents.
    handled_failures: HashSet<String>,
}

/// Note which services are healthy now, and return those that have been so
/// long enough to get their `max_retries` back: the circuit breaker's window.
/// One healthy check is not enough, or a service that crashes after a few
/// seconds would be restarted without limit.
fn recovered_services(
    healthy: &[String],
    unhealthy: &[String],
    healthy_since: &mut HashMap<String, tokio::time::Instant>,
    config: &Config,
) -> Vec<String> {
    let now = tokio::time::Instant::now();
    for name in unhealthy {
        healthy_since.remove(name);
    }
    healthy
        .iter()
        .filter(|name| {
            let window = config
                .services
                .get(*name)
                .and_then(|s| s.circuit_breaker.clone())
                .unwrap_or_default()
                .window_secs;
            let since = *healthy_since.entry((*name).clone()).or_insert(now);
            now.duration_since(since) >= Duration::from_secs(window)
        })
        .cloned()
        .collect()
}

/// Execute a complete health check cycle.
///
/// This function orchestrates:
/// 1. Concurrent health checks for all services
/// 2. Classification of results
/// 3. State tracker updates
/// 4. Circuit breaker checks and updates
/// 5. Restart handling for unhealthy services
/// 6. Dependency health propagation (if configured)
///
/// Note: Dead service cleanup is NOT done here - it runs on startup only.
/// This keeps the hot loop fast and predictable.
///
/// `scope` is forwarded verbatim to [`check_all_services`] — see that
/// function's doc comment for the `None`-means-unfiltered contract.
#[allow(clippy::too_many_arguments)]
async fn execute_health_check_cycle(
    services: &ServicesMap,
    state_tracker: &StateTrackerRef,
    config: &Config,
    cancel_token: &CancellationToken,
    scope: Option<&HashSet<String>>,
    health_checkers: &SharedHealthCheckerRegistry,
    probe_failures: &mut HashMap<String, u32>,
    next_probes: &mut HashMap<String, tokio::time::Instant>,
    start_grace: &mut HashMap<String, tokio::time::Instant>,
    memory: &mut RestartMemory,
) {
    // Check all services concurrently
    let mut health_results =
        check_all_services(services, scope, health_checkers, next_probes).await;

    // Fold in the configured probes, applying `retries`
    apply_probe_retries(&mut health_results, config, probe_failures, start_grace);

    // Persist configured-probe verdicts independently of manager liveness.
    // Status readers overlay these only while the manager is still alive.
    for result in &health_results {
        if matches!(result.probe, ProbeOutcome::Passed | ProbeOutcome::Failed)
            && let Some(healthy) = result.is_healthy
        {
            let mut tracker = state_tracker.write().await;
            if tracker.is_desired_running(&result.name).await {
                let status = if healthy {
                    Status::Healthy
                } else {
                    Status::Failing
                };
                if let Err(error) = tracker
                    .try_transition_service_status(
                        &result.name,
                        &[Status::Running, Status::Healthy, Status::Failing],
                        crate::state::DesiredState::Running,
                        status,
                    )
                    .await
                {
                    tracing::warn!("Could not persist health for '{}': {}", result.name, error);
                }
            }
        }
    }

    ignore_finished_services(&mut health_results, config).await;

    // Classify results
    let (healthy_names, unhealthy) = classify_health_results(health_results);

    // Extract unhealthy names for batch update and dependency propagation
    let unhealthy_names: Vec<String> = unhealthy.iter().map(|(n, _)| n.clone()).collect();

    let recovered = recovered_services(
        &healthy_names,
        &unhealthy_names,
        &mut memory.healthy_since,
        config,
    );

    // Batch update health status with single lock acquisition
    let failure_counts = {
        let mut tracker = state_tracker.write().await;
        // No restart is tried while the circuit breaker is open, so these checks
        // must not use up `max_retries`.
        let mut failures = Vec::new();
        for name in &unhealthy_names {
            if !tracker.is_circuit_breaker_open(name).await {
                failures.push(name.clone());
            }
        }
        tracker
            .batch_health_update(recovered, failures)
            .await
            .unwrap_or_default()
    };

    memory
        .handled_failures
        .retain(|name| !healthy_names.contains(name));

    // Close circuit breakers and clear restart history for healthy services
    if !healthy_names.is_empty() {
        let mut tracker = state_tracker.write().await;
        for service_name in &healthy_names {
            // Close circuit breaker when service becomes healthy
            if let Err(e) = tracker.close_circuit_breaker(service_name).await {
                tracing::warn!(
                    "Failed to close circuit breaker for '{}': {}",
                    service_name,
                    e
                );
            }
            // Clear restart history to reset the crash loop counter
            if let Err(e) = tracker.clear_restart_history(service_name).await {
                tracing::warn!(
                    "Failed to clear restart history for '{}': {}",
                    service_name,
                    e
                );
            }
        }
    }

    // Process restarts for unhealthy services
    let mut successful_restarts = Vec::new();

    for (service_name, manager_arc) in unhealthy {
        // A service the user explicitly stopped (any of the three `fed
        // stop` paths — whole-project, per-service, or the config-can't-
        // load fallback) must never be treated as crash-looping. This is
        // the persisted, cross-process signal: a separate `fed stop`
        // invocation never touches this process's manager objects, but it
        // does write `desired_state`, so
        // gating here — rather than only on `restart_single_service`'s own
        // same-process `manager.status()` check below — is what makes
        // `fed stop` reliably prevent resurrection across processes (the
        // supervisor's whole reason for existing). Skipped entirely,
        // before any circuit-breaker/restart-history accounting, so a
        // stopped service is never counted as a crash.
        let desired_running = {
            let tracker = state_tracker.read().await;
            tracker.is_desired_running(&service_name).await
        };
        if !desired_running {
            tracing::debug!(
                "Service '{}' is desired_state=stopped — skipping restart/circuit-breaker accounting",
                service_name
            );
            continue;
        }

        let consecutive_failures = failure_counts.get(&service_name).copied().unwrap_or(1);

        // Get service config for circuit breaker and restart settings
        let service_config = config.services.get(&service_name);
        let circuit_breaker = service_config
            .and_then(|s| s.circuit_breaker.clone())
            .unwrap_or_default();

        // Check if circuit breaker is open (in cooldown)
        let is_circuit_open = {
            let tracker = state_tracker.read().await;
            tracker.is_circuit_breaker_open(&service_name).await
        };

        if is_circuit_open {
            // Get remaining cooldown time for better logging
            let remaining = {
                let tracker = state_tracker.read().await;
                match tracker.get_circuit_breaker_remaining(&service_name).await {
                    Ok(Some(secs)) => secs,
                    Ok(None) => 0,
                    Err(e) => {
                        tracing::warn!(
                            "Failed to read circuit breaker remaining for '{}': {}",
                            service_name,
                            e
                        );
                        0
                    }
                }
            };

            tracing::warn!(
                "Service '{}' circuit breaker is open (crash loop detected) - \
                 skipping restart, {}s remaining in cooldown",
                service_name,
                remaining
            );
            continue;
        }

        // Get restart policy
        let restart_policy = service_config
            .and_then(|s| s.restart.clone())
            .unwrap_or(RestartPolicy::No);

        if should_restart_service(&restart_policy, consecutive_failures) {
            // Record restart attempt BEFORE restarting for circuit breaker tracking
            {
                let mut tracker = state_tracker.write().await;
                if let Err(e) = tracker.record_restart(&service_name).await {
                    tracing::warn!("Failed to record restart for '{}': {}", service_name, e);
                }
            }

            // Check if we should trip the circuit breaker
            let should_trip = {
                let tracker = state_tracker.read().await;
                tracker
                    .check_circuit_breaker(
                        &service_name,
                        circuit_breaker.restart_threshold,
                        circuit_breaker.window_secs,
                    )
                    .await
                    .unwrap_or(false)
            };

            if should_trip {
                // Trip the circuit breaker
                {
                    let mut tracker = state_tracker.write().await;
                    if let Err(e) = tracker
                        .open_circuit_breaker(&service_name, circuit_breaker.cooldown_secs)
                        .await
                    {
                        tracing::warn!(
                            "Failed to open circuit breaker for '{}': {}",
                            service_name,
                            e
                        );
                    }
                }

                tracing::error!(
                    "Service '{}' crash loop detected ({} restarts in {}s) - \
                     circuit breaker opened for {}s. Check logs with: fed logs {}",
                    service_name,
                    circuit_breaker.restart_threshold,
                    circuit_breaker.window_secs,
                    circuit_breaker.cooldown_secs,
                    service_name
                );
                continue;
            }

            if restart_single_service(
                &service_name,
                &manager_arc,
                consecutive_failures,
                state_tracker,
                cancel_token,
            )
            .await
            {
                probe_failures.remove(&service_name);
                next_probes.remove(&service_name);
                let start_period = config
                    .services
                    .get(&service_name)
                    .map(|s| s.start_period_or_default())
                    .unwrap_or(Duration::from_secs(5));
                start_grace.insert(
                    service_name.clone(),
                    tokio::time::Instant::now() + start_period,
                );
                // A new process, so a later failure is a new one.
                memory.handled_failures.remove(&service_name);
                successful_restarts.push(service_name);
            }
        } else if !matches!(restart_policy, RestartPolicy::No) {
            tracing::warn!(
                "Service '{}' exceeded restart limit (failures: {})",
                service_name,
                consecutive_failures
            );
        }
    }

    // Batch update restart counts for successful restarts
    if !successful_restarts.is_empty() {
        let mut tracker = state_tracker.write().await;
        if let Err(e) = tracker
            .batch_increment_restart_counts(successful_restarts)
            .await
        {
            tracing::warn!("Failed to batch increment restart counts: {}", e);
        }
    }

    // Handle dependency health propagation if there are unhealthy services
    if !unhealthy_names.is_empty() {
        let restarted = handle_dependency_health_propagation(
            &unhealthy_names,
            services,
            state_tracker,
            config,
            cancel_token,
            &mut memory.handled_failures,
        )
        .await;
        for name in restarted {
            probe_failures.remove(&name);
            next_probes.remove(&name);
            if let Some(service) = config.services.get(&name) {
                start_grace.insert(
                    name,
                    tokio::time::Instant::now() + service.start_period_or_default(),
                );
            }
        }
    }
}

/// Handle dependency health propagation.
///
/// When a service becomes unhealthy, check all services that depend on it
/// and apply their configured on_failure policies:
/// - Stop: Stop the dependent service
/// - Restart: Restart the dependent service
/// - Ignore: Do nothing
///
/// This is called after health checks complete to propagate dependency failures.
/// A dependent is restarted once per failure, listed in `handled_failures`, so
/// a dependency that stays down does not restart it on every cycle.
///
/// Returns the dependents that were restarted.
async fn handle_dependency_health_propagation(
    unhealthy_services: &[String],
    services: &ServicesMap,
    state_tracker: &StateTrackerRef,
    config: &Config,
    cancel_token: &CancellationToken,
    handled_failures: &mut HashSet<String>,
) -> Vec<String> {
    let mut restarted = Vec::new();

    // Build reverse dependency map: dependency -> dependents
    let mut reverse_deps: HashMap<String, Vec<(String, DependencyFailurePolicy)>> = HashMap::new();

    for (service_name, service_config) in &config.services {
        for depends_on in &service_config.depends_on {
            let dep_name = depends_on.service_name();
            let policy = depends_on.failure_policy();
            reverse_deps
                .entry(dep_name.to_string())
                .or_default()
                .push((service_name.clone(), policy));
        }
    }

    // For each unhealthy service, check its dependents
    for failed_service in unhealthy_services {
        let new_failure = handled_failures.insert(failed_service.clone());
        if let Some(dependents) = reverse_deps.get(failed_service) {
            for (dependent_name, policy) in dependents {
                // Check if dependent is currently running
                let dependent_status = {
                    let tracker = state_tracker.read().await;
                    tracker.get_service(dependent_name).await.map(|s| s.status)
                };

                let is_running = matches!(
                    dependent_status,
                    Some(status) if status == Status::Running || status == Status::Healthy
                );

                if !is_running {
                    continue;
                }

                match policy {
                    DependencyFailurePolicy::Stop => {
                        tracing::warn!(
                            "Dependency '{}' failed - stopping dependent service '{}'. It stays stopped when '{}' recovers; run `fed start {}` to bring it back, or set `on_failure: ignore` on that dependency to keep it running.",
                            failed_service,
                            dependent_name,
                            failed_service,
                            dependent_name
                        );

                        // Find the service manager and stop it
                        let manager_opt = {
                            let svcs = services.read().await;
                            svcs.get(dependent_name).map(Arc::clone)
                        };

                        if let Some(manager_arc) = manager_opt {
                            // LOCK ORDER: scope manager mutex, release it,
                            // then acquire state_tracker separately.
                            let stop_result = {
                                let mut manager = manager_arc.lock().await;
                                manager.stop().await
                            };
                            // manager lock released

                            if let Err(e) = &stop_result {
                                tracing::error!(
                                    "Failed to stop dependent service '{}': {}",
                                    dependent_name,
                                    e,
                                );
                            } else {
                                // Not meant to be running any more, so no
                                // later supervisor brings it back.
                                let mut tracker = state_tracker.write().await;
                                let _ = tracker
                                    .set_desired_state(
                                        dependent_name,
                                        crate::state::DesiredState::Stopped,
                                    )
                                    .await;
                                let _ = tracker
                                    .update_service_status(dependent_name, Status::Stopped)
                                    .await;
                            }
                        }
                    }
                    DependencyFailurePolicy::Restart => {
                        if !new_failure {
                            continue;
                        }
                        tracing::warn!(
                            "Dependency '{}' failed - restarting dependent service '{}'",
                            failed_service,
                            dependent_name
                        );

                        let manager_opt = {
                            let svcs = services.read().await;
                            svcs.get(dependent_name).map(Arc::clone)
                        };

                        // The same restart as for a crash, which records the
                        // new process so that `fed stop` can find it. No
                        // backoff: the dependent did not fail.
                        if let Some(manager_arc) = manager_opt
                            && restart_single_service(
                                dependent_name,
                                &manager_arc,
                                0,
                                state_tracker,
                                cancel_token,
                            )
                            .await
                        {
                            restarted.push(dependent_name.clone());
                        }
                    }
                    DependencyFailurePolicy::Ignore => {
                        // Do nothing - dependent continues running despite dependency failure
                        tracing::debug!(
                            "Dependency '{}' failed but dependent service '{}' configured to ignore",
                            failed_service,
                            dependent_name
                        );
                    }
                }
            }
        }
    }

    restarted
}

/// Add small random jitter to health check interval.
///
/// Prevents exact synchronization between multiple fed instances.
/// Uses ±500ms (±10% of 5 second interval) for predictable timing.
async fn apply_health_check_jitter() {
    use rand::Rng;
    let jitter_ms = {
        let mut rng = rand::thread_rng();
        rng.gen_range(0..=500) // ±500ms max jitter
    };
    tokio::time::sleep(Duration::from_millis(jitter_ms)).await;
}

/// Run the monitoring loop with panic recovery.
///
/// Wraps each health check cycle in panic handling to prevent
/// silent monitoring death from unexpected panics.
///
/// `filter_scope`: when `false`, every cycle passes `None` to
/// [`execute_health_check_cycle`] — bit-identical to the pre-existing,
/// unfiltered `--watch`/`tui` behavior. When `true`, [`supervised_service_names`]
/// is recomputed fresh from `config` on *every* tick (cheap — a HashMap scan)
/// rather than once at spawn time, so a later `fed start <new-service>` in
/// the same directory would be picked up without restarting the supervisor,
/// if `config` were ever live-reloaded (not yet implemented — but this keeps
/// the loop shaped so that adding it later doesn't require touching this
/// function again).
#[allow(clippy::too_many_arguments)]
async fn run_monitoring_loop(
    services: ServicesMap,
    state_tracker: StateTrackerRef,
    config: Config,
    cancel_token: CancellationToken,
    startup_complete: Arc<std::sync::atomic::AtomicBool>,
    filter_scope: bool,
    health_checkers: SharedHealthCheckerRegistry,
) {
    use futures::FutureExt;
    use std::panic::AssertUnwindSafe;

    // Consecutive configured-probe failures per service. Owned by the loop
    // rather than the state DB: it is a property of this supervisor's view
    // of the last few seconds, and a restarted supervisor should start
    // counting again from a clean slate rather than inherit a streak whose
    // probes it never ran.
    let mut probe_failures: HashMap<String, u32> = HashMap::new();
    let mut next_probes = HashMap::new();
    // Services still inside their start period, when a failed probe means
    // "still booting" rather than "unhealthy". Filled after each restart,
    // and once on the first cycle for services that have not passed a probe
    // yet: a supervisor attaching may have just restarted them, or
    // `fed start` may have handed them over before their healthcheck passed.
    let mut start_grace: HashMap<String, tokio::time::Instant> = HashMap::new();
    let mut start_grace_seeded = false;
    let mut memory = RestartMemory::default();

    // Wake often enough for the shortest configured interval. Per-service
    // deadlines prevent longer-interval probes from running on every tick;
    // projects without probes retain the existing five-second liveness poll.
    let tick = config
        .services
        .values()
        .filter_map(|s| s.healthcheck.as_ref())
        .map(|h| h.get_interval())
        .min()
        .unwrap_or(Duration::from_secs(5))
        .min(Duration::from_secs(5))
        .max(Duration::from_millis(1));
    let mut interval = tokio::time::interval(tick);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

    loop {
        tokio::select! {
            _ = cancel_token.cancelled() => {
                tracing::debug!("Monitoring loop shutting down");
                break;
            }
            _ = interval.tick() => {
                if tick >= Duration::from_secs(5) { apply_health_check_jitter().await; }

                // Skip all monitoring during startup to prevent race conditions
                if !startup_complete.load(Ordering::SeqCst) {
                    continue;
                }

                if !start_grace_seeded {
                    start_grace_seeded = true;
                    let now = tokio::time::Instant::now();
                    for (name, manager) in services.read().await.iter() {
                        let Some(service) = config.services.get(name) else {
                            continue;
                        };
                        if service.healthcheck.is_some()
                            && manager.lock().await.status() == Status::Running
                        {
                            start_grace.insert(
                                name.clone(),
                                now + service.start_period_or_default(),
                            );
                        }
                    }
                }

                // Clone references for the panic-safe closure
                let services_clone = Arc::clone(&services);
                let state_tracker_clone = Arc::clone(&state_tracker);
                let config_clone = config.clone();

                // Recomputed fresh each tick, not cached across ticks — see
                // this function's doc comment.
                let scope = if filter_scope {
                    Some(supervised_service_names(&config_clone))
                } else {
                    None
                };

                let cancel_token_clone = cancel_token.clone();
                let health_checkers_clone = Arc::clone(&health_checkers);
                let cycle = AssertUnwindSafe(async {
                    execute_health_check_cycle(
                        &services_clone,
                        &state_tracker_clone,
                        &config_clone,
                        &cancel_token_clone,
                        scope.as_ref(),
                        &health_checkers_clone,
                        &mut probe_failures,
                        &mut next_probes,
                        &mut start_grace,
                        &mut memory,
                    )
                    .await;
                })
                .catch_unwind();
                let health_check_result = tokio::select! {
                    _ = cancel_token.cancelled() => break,
                    result = cycle => result,
                };

                // Log any panics but continue monitoring
                if let Err(panic_info) = health_check_result {
                    let panic_msg = if let Some(s) = panic_info.downcast_ref::<&str>() {
                        s.to_string()
                    } else if let Some(s) = panic_info.downcast_ref::<String>() {
                        s.clone()
                    } else {
                        "Unknown panic".to_string()
                    };
                    tracing::error!(
                        "Monitoring health check cycle panicked: {}. Continuing monitoring...",
                        panic_msg
                    );
                }
            }
        }
    }
}

impl Orchestrator {
    /// Check if a service is healthy
    pub async fn check_health(&self, service_name: &str) -> Result<bool> {
        // Get Arc clone of manager
        let manager_arc = {
            let services = self.services.read().await;
            if let Some(arc) = services.get(service_name) {
                Arc::clone(arc)
            } else {
                return Err(Error::ServiceNotFound(service_name.to_string()));
            }
        };

        // First check if service is running
        {
            let manager = manager_arc.lock().await;
            let status = manager.status();
            if status != Status::Running && status != Status::Healthy {
                return Ok(false);
            }
        }

        // Use health checker if available. An Invalid entry (checker
        // configured but unconstructable, e.g. malformed URL) falls through
        // to the manager's own probe: monitoring must not flip services to
        // Failing over a config typo the start path already warned about.
        let checker = {
            let checkers = self.health_checkers.read().await;
            match checkers.get(service_name) {
                Some(super::health::HealthCheckerEntry::Ready { checker, .. }) => {
                    Some(Arc::clone(checker))
                }
                Some(super::health::HealthCheckerEntry::Invalid { .. }) | None => None,
            }
        };
        if let Some(checker) = checker {
            return checker.check().await;
        }

        // Fall back to service's own health check
        {
            let manager = manager_arc.lock().await;
            manager.health().await
        }
    }

    /// Start monitoring services in the background
    /// Checks health periodically and restarts failed services according to restart policy
    pub(super) async fn start_monitoring(&self) {
        if self.output_mode.is_file() {
            // Skip monitoring in File mode (background/detached services)
            return;
        }

        self.spawn_monitoring_loop(false).await;
    }

    /// Start monitoring unconditionally, regardless of output mode, scoped to
    /// [`supervised_service_names`] rather than every service.
    ///
    /// Used exclusively by [`Orchestrator::initialize_supervisor`]: a
    /// supervisor exists precisely to watch backgrounded (`OutputMode::File`)
    /// services, so the output-mode skip in
    /// [`Orchestrator::start_monitoring`] above must not apply, and its
    /// health-check scope must be the restart-policy/dependency union
    /// rather than "every service" (the cost argument for scoping only
    /// matters once monitoring actually runs unconditionally).
    pub(super) async fn start_monitoring_for_supervisor(&self) {
        self.spawn_monitoring_loop(true).await;
    }

    /// Shared spawn logic for [`Orchestrator::start_monitoring`] and
    /// [`Orchestrator::start_monitoring_for_supervisor`] — the only
    /// difference between the two call sites is whether the loop filters its
    /// health-check scope.
    async fn spawn_monitoring_loop(&self, filter_scope: bool) {
        let services = Arc::clone(&self.services);
        let config = self.config.clone();
        let state_tracker = Arc::clone(&self.state_tracker);
        let cancel_token = self.child_token();
        let startup_complete = Arc::clone(&self.startup_complete);

        let handle = tokio::spawn(run_monitoring_loop(
            services,
            state_tracker,
            config,
            cancel_token,
            startup_complete,
            filter_scope,
            Arc::clone(&self.health_checkers),
        ));

        // Store the handle so we can await it during cleanup
        let mut task = self.monitoring_task.lock().await;
        *task = Some(handle);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_should_restart_no_policy() {
        assert!(!should_restart_service(&RestartPolicy::No, 1));
        assert!(!should_restart_service(&RestartPolicy::No, 5));
    }

    #[test]
    fn test_should_restart_always_policy() {
        assert!(should_restart_service(&RestartPolicy::Always, 1));
        assert!(should_restart_service(&RestartPolicy::Always, 100));
    }

    #[test]
    fn test_should_restart_on_failure_with_limit() {
        let policy = RestartPolicy::OnFailure {
            max_retries: Some(3),
        };
        assert!(should_restart_service(&policy, 1));
        assert!(should_restart_service(&policy, 2));
        assert!(should_restart_service(&policy, 3));
        assert!(!should_restart_service(&policy, 4));
        assert!(!should_restart_service(&policy, 10));
    }

    #[test]
    fn test_should_restart_on_failure_unlimited() {
        let policy = RestartPolicy::OnFailure { max_retries: None };
        assert!(should_restart_service(&policy, 1));
        assert!(should_restart_service(&policy, 100));
        assert!(should_restart_service(&policy, 1000));
    }

    #[test]
    fn test_calculate_backoff_zero_failures() {
        let delay = calculate_backoff_delay(0);
        assert_eq!(delay, Duration::from_secs(0));
    }

    #[test]
    fn test_calculate_backoff_exponential() {
        // Test multiple times to account for jitter
        for _ in 0..10 {
            let delay1 = calculate_backoff_delay(1);
            assert!(delay1.as_secs() <= 2);

            let delay2 = calculate_backoff_delay(2);
            assert!(delay2.as_secs() >= 1 && delay2.as_secs() <= 3);

            let delay3 = calculate_backoff_delay(3);
            assert!(delay3.as_secs() >= 2 && delay3.as_secs() <= 6);
        }
    }

    #[test]
    fn test_calculate_backoff_capped() {
        // Test that backoff is capped at ~60 seconds (with jitter: 30-90)
        for _ in 0..10 {
            let delay = calculate_backoff_delay(10);
            assert!(delay.as_secs() <= 90);
        }
    }

    // --- supervised_service_names (union formula) ---

    fn service_with_restart(restart: Option<RestartPolicy>) -> crate::config::Service {
        crate::config::Service {
            process: Some("sleep 300".to_string()),
            restart,
            ..Default::default()
        }
    }

    #[test]
    fn test_supervised_service_names_restart_policy_included() {
        let mut config = Config::default();
        config.services.insert(
            "always".to_string(),
            service_with_restart(Some(RestartPolicy::Always)),
        );
        config.services.insert(
            "on-failure".to_string(),
            service_with_restart(Some(RestartPolicy::OnFailure {
                max_retries: Some(3),
            })),
        );
        config.services.insert(
            "no-restart".to_string(),
            service_with_restart(Some(RestartPolicy::No)),
        );
        config
            .services
            .insert("unset".to_string(), service_with_restart(None));

        let scope = supervised_service_names(&config);

        assert!(scope.contains("always"));
        assert!(scope.contains("on-failure"));
        assert!(
            !scope.contains("no-restart"),
            "restart: no must not be in scope on its own"
        );
        assert!(
            !scope.contains("unset"),
            "unset restart (defaults to No) must not be in scope on its own"
        );
    }

    #[test]
    fn test_supervised_service_names_union_includes_on_failure_restart_dependency() {
        use crate::config::{DependencyFailurePolicy, DependsOn};

        // `dependent` has restart: no, but explicitly opts in to
        // on_failure: restart against `dependency` — dependency must be in
        // scope even though dependent itself is not, and even though
        // dependency's own restart policy is `no`. This is the direct test
        // for the union formula, not just "restart != No".
        let mut config = Config::default();
        config.services.insert(
            "dependency".to_string(),
            service_with_restart(Some(RestartPolicy::No)),
        );
        let mut dependent = service_with_restart(Some(RestartPolicy::No));
        dependent.depends_on = vec![DependsOn::Structured {
            service: "dependency".to_string(),
            on_failure: DependencyFailurePolicy::Restart,
        }];
        config.services.insert("dependent".to_string(), dependent);

        let scope = supervised_service_names(&config);

        assert!(
            scope.contains("dependency"),
            "dependency must be in scope: dependent explicitly cares about its failure"
        );
        assert!(
            !scope.contains("dependent"),
            "dependent itself has restart: no and isn't anyone's on_failure target"
        );
    }

    #[test]
    fn test_supervised_service_names_ignore_policy_excluded() {
        use crate::config::{DependencyFailurePolicy, DependsOn};

        // `dependent` explicitly ignores dependency's failures and has no
        // restart policy of its own — dependency must NOT be pulled into
        // scope just because a depends_on edge exists.
        let mut config = Config::default();
        config.services.insert(
            "dependency".to_string(),
            service_with_restart(Some(RestartPolicy::No)),
        );
        let mut dependent = service_with_restart(Some(RestartPolicy::No));
        dependent.depends_on = vec![DependsOn::Structured {
            service: "dependency".to_string(),
            on_failure: DependencyFailurePolicy::Ignore,
        }];
        config.services.insert("dependent".to_string(), dependent);

        let scope = supervised_service_names(&config);

        assert!(
            !scope.contains("dependency"),
            "an Ignore-policy dependency with no restart policy of its own must stay out of scope"
        );
    }

    #[test]
    fn test_supervised_service_names_default_depends_on_policy_counts_as_caring() {
        use crate::config::DependsOn;

        // Plain `depends_on: [dependency]` (no explicit on_failure) defaults
        // to DependencyFailurePolicy::Stop, not Ignore — only Ignore is
        // excluded from the union per Design §2, so this must still pull
        // `dependency` into scope.
        let mut config = Config::default();
        config.services.insert(
            "dependency".to_string(),
            service_with_restart(Some(RestartPolicy::No)),
        );
        let mut dependent = service_with_restart(Some(RestartPolicy::No));
        dependent.depends_on = vec![DependsOn::Simple("dependency".to_string())];
        config.services.insert("dependent".to_string(), dependent);

        let scope = supervised_service_names(&config);
        assert!(
            scope.contains("dependency"),
            "default on_failure policy is Stop (not Ignore), so it counts as \
             'someone cares about this dependency's failure' per the union formula"
        );
    }

    #[test]
    fn test_supervised_service_names_restart_dependent_pulls_in_dependency_regardless_of_edge_policy()
     {
        use crate::config::{DependencyFailurePolicy, DependsOn};

        // `dependent` has restart: always — its OWN restart policy makes it
        // care about everything it depends on (the union formula's first
        // disjunct), even if the depends_on edge's own failure policy is
        // Ignore.
        let mut config = Config::default();
        config.services.insert(
            "dependency".to_string(),
            service_with_restart(Some(RestartPolicy::No)),
        );
        let mut dependent = service_with_restart(Some(RestartPolicy::Always));
        dependent.depends_on = vec![DependsOn::Structured {
            service: "dependency".to_string(),
            on_failure: DependencyFailurePolicy::Ignore,
        }];
        config.services.insert("dependent".to_string(), dependent);

        let scope = supervised_service_names(&config);
        assert!(scope.contains("dependent"));
        assert!(
            scope.contains("dependency"),
            "dependent's own restart:always makes it care about dependency \
             regardless of the on_failure policy on that edge"
        );
    }

    // --- check_all_services scope filtering ---

    /// Minimal `ServiceManager` test double — only `status()`/`health()` are
    /// exercised by `check_all_services`.
    struct FakeManager {
        status: Status,
        healthy: bool,
    }

    #[async_trait::async_trait]
    impl ServiceManager for FakeManager {
        async fn start(&mut self) -> Result<()> {
            Ok(())
        }
        async fn stop(&mut self) -> Result<()> {
            Ok(())
        }
        async fn kill(&mut self) -> Result<()> {
            Ok(())
        }
        async fn health(&self) -> Result<bool> {
            Ok(self.healthy)
        }
        fn status(&self) -> Status {
            self.status
        }
        fn name(&self) -> &str {
            "fake"
        }
        fn as_any_mut(&mut self) -> &mut dyn std::any::Any {
            self
        }
    }

    fn fake_entry(status: Status, healthy: bool) -> ServiceEntry {
        Arc::new(Mutex::new(
            Box::new(FakeManager { status, healthy }) as Box<dyn ServiceManager>
        ))
    }

    struct RestartManager {
        starts: Arc<std::sync::atomic::AtomicUsize>,
        stops: Arc<std::sync::atomic::AtomicUsize>,
        start_gate: Option<(
            tokio::sync::oneshot::Sender<()>,
            tokio::sync::oneshot::Receiver<()>,
        )>,
        stop_gate: Option<(
            tokio::sync::oneshot::Sender<()>,
            tokio::sync::oneshot::Receiver<()>,
        )>,
    }

    #[async_trait::async_trait]
    impl ServiceManager for RestartManager {
        async fn start(&mut self) -> Result<()> {
            self.starts.fetch_add(1, Ordering::SeqCst);
            if let Some((entered, release)) = self.start_gate.take() {
                let _ = entered.send(());
                let _ = release.await;
            }
            Ok(())
        }
        async fn stop(&mut self) -> Result<()> {
            self.stops.fetch_add(1, Ordering::SeqCst);
            if let Some((entered, release)) = self.stop_gate.take() {
                let _ = entered.send(());
                let _ = release.await;
            }
            Ok(())
        }
        async fn kill(&mut self) -> Result<()> {
            Ok(())
        }
        async fn health(&self) -> Result<bool> {
            Ok(false)
        }
        fn status(&self) -> Status {
            // Another process's stop cannot update the supervisor's manager.
            Status::Failing
        }
        fn name(&self) -> &str {
            "worker"
        }
        fn get_pid(&self) -> Option<u32> {
            Some(std::process::id())
        }
        fn as_any_mut(&mut self) -> &mut dyn std::any::Any {
            self
        }
    }

    async fn restart_tracker(path: &std::path::Path) -> StateTracker {
        let mut tracker = StateTracker::new(path.to_path_buf()).await.unwrap();
        tracker.initialize().await.unwrap();
        tracker
            .register_service(crate::state::ServiceState::new(
                "worker".into(),
                crate::config::ServiceType::Process,
                "root".into(),
            ))
            .await
            .unwrap();
        tracker
    }

    #[tokio::test]
    async fn restart_rechecks_cross_process_stop_after_backoff() {
        for remove_row in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let tracker = Arc::new(RwLock::new(restart_tracker(dir.path()).await));
            let mut other = StateTracker::new(dir.path().to_path_buf()).await.unwrap();
            let starts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let stops = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let manager: ServiceEntry = Arc::new(Mutex::new(Box::new(RestartManager {
                starts: starts.clone(),
                stops: stops.clone(),
                start_gate: None,
                stop_gate: None,
            })));
            let cancel = CancellationToken::new();
            let restart = restart_single_service("worker", &manager, 1, &tracker, &cancel);
            tokio::pin!(restart);
            // Poll once to arm the real one-second backoff, then write through
            // an independent DB connection while the restart is suspended.
            assert!(futures::poll!(&mut restart).is_pending());
            if remove_row {
                other.unregister_service("worker").await.unwrap();
            } else {
                other
                    .set_desired_state("worker", crate::state::DesiredState::Stopped)
                    .await
                    .unwrap();
            }
            assert!(!restart.await);
            assert_eq!(starts.load(Ordering::SeqCst), 0);
            assert_eq!(stops.load(Ordering::SeqCst), 0);
        }
    }

    #[tokio::test]
    async fn restart_rechecks_cross_process_stop_after_shutdown() {
        let dir = tempfile::tempdir().unwrap();
        let tracker = Arc::new(RwLock::new(restart_tracker(dir.path()).await));
        let mut other = StateTracker::new(dir.path().to_path_buf()).await.unwrap();
        let starts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let stops = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = tokio::sync::oneshot::channel();
        let manager: ServiceEntry = Arc::new(Mutex::new(Box::new(RestartManager {
            starts: starts.clone(),
            stops: stops.clone(),
            start_gate: None,
            stop_gate: Some((entered_tx, release_rx)),
        })));
        let cancel = CancellationToken::new();
        let restart = restart_single_service("worker", &manager, 0, &tracker, &cancel);
        let stop = async {
            entered_rx.await.unwrap();
            other
                .set_desired_state("worker", crate::state::DesiredState::Stopped)
                .await
                .unwrap();
            release_tx.send(()).unwrap();
        };
        let (restarted, ()) = tokio::time::timeout(Duration::from_secs(5), async {
            tokio::join!(restart, stop)
        })
        .await
        .expect("restart and external stop should complete");
        assert!(!restarted);
        assert_eq!(starts.load(Ordering::SeqCst), 0);
        assert_eq!(stops.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn restart_proceeds_when_still_desired_running() {
        let dir = tempfile::tempdir().unwrap();
        let tracker = Arc::new(RwLock::new(restart_tracker(dir.path()).await));
        let starts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let stops = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let manager: ServiceEntry = Arc::new(Mutex::new(Box::new(RestartManager {
            starts: starts.clone(),
            stops: stops.clone(),
            start_gate: None,
            stop_gate: None,
        })));
        assert!(
            restart_single_service("worker", &manager, 0, &tracker, &CancellationToken::new())
                .await
        );
        assert_eq!(starts.load(Ordering::SeqCst), 1);
        assert_eq!(stops.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn restart_preserves_new_process_when_monitoring_is_cancelled_during_startup() {
        let dir = tempfile::tempdir().unwrap();
        let tracker = Arc::new(RwLock::new(restart_tracker(dir.path()).await));
        let starts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let stops = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = tokio::sync::oneshot::channel();
        let manager: ServiceEntry = Arc::new(Mutex::new(Box::new(RestartManager {
            starts: starts.clone(),
            stops: stops.clone(),
            start_gate: Some((entered_tx, release_rx)),
            stop_gate: None,
        })));
        let cancel = CancellationToken::new();
        let restart = restart_single_service("worker", &manager, 0, &tracker, &cancel);
        let handoff = async {
            entered_rx.await.unwrap();
            cancel.cancel();
            release_tx.send(()).unwrap();
        };
        let (restarted, ()) = tokio::time::timeout(Duration::from_secs(5), async {
            tokio::join!(restart, handoff)
        })
        .await
        .expect("restart and supervisor handoff should complete");
        assert!(restarted, "handoff must preserve a completed restart");
        assert_eq!(starts.load(Ordering::SeqCst), 1);
        assert_eq!(stops.load(Ordering::SeqCst), 1);
        let state = tracker.read().await.get_service("worker").await.unwrap();
        assert_eq!(state.pid, Some(std::process::id()));
    }

    #[tokio::test]
    async fn restart_cleans_up_when_stopped_during_startup() {
        for remove_row in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let tracker = Arc::new(RwLock::new(restart_tracker(dir.path()).await));
            let mut other = StateTracker::new(dir.path().to_path_buf()).await.unwrap();
            let starts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let stops = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
            let (release_tx, release_rx) = tokio::sync::oneshot::channel();
            let manager: ServiceEntry = Arc::new(Mutex::new(Box::new(RestartManager {
                starts: starts.clone(),
                stops: stops.clone(),
                start_gate: Some((entered_tx, release_rx)),
                stop_gate: None,
            })));
            let cancel = CancellationToken::new();
            let restart = restart_single_service("worker", &manager, 0, &tracker, &cancel);
            let stop = async {
                entered_rx.await.unwrap();
                if remove_row {
                    other.unregister_service("worker").await.unwrap();
                } else {
                    other
                        .set_desired_state("worker", crate::state::DesiredState::Stopped)
                        .await
                        .unwrap();
                }
                release_tx.send(()).unwrap();
            };
            let (restarted, ()) = tokio::time::timeout(Duration::from_secs(5), async {
                tokio::join!(restart, stop)
            })
            .await
            .expect("restart and external stop should complete");
            assert!(!restarted);
            assert_eq!(starts.load(Ordering::SeqCst), 1);
            assert_eq!(
                stops.load(Ordering::SeqCst),
                2,
                "new child must also be stopped"
            );
        }
    }

    /// `scope: None` must remain bit-identical to the pre-scope behavior:
    /// every Running/Healthy/Failing service gets checked.
    #[tokio::test]
    async fn test_check_all_services_scope_none_checks_everything() {
        let services: ServicesMap = Arc::new(RwLock::new(HashMap::from([
            ("a".to_string(), fake_entry(Status::Running, true)),
            ("b".to_string(), fake_entry(Status::Running, false)),
        ])));

        let results = check_all_services(
            &services,
            None,
            &Arc::new(RwLock::new(HashMap::new())),
            &mut HashMap::new(),
        )
        .await;
        let names: HashSet<String> = results.iter().map(|r| r.name.clone()).collect();
        assert_eq!(names, HashSet::from(["a".to_string(), "b".to_string()]));
    }

    /// A service outside `scope` must not even get a liveness check — not
    /// just be excluded from restart consideration afterward.
    #[tokio::test]
    async fn test_check_all_services_scope_filters_out_of_scope_services() {
        let services: ServicesMap = Arc::new(RwLock::new(HashMap::from([
            ("supervised".to_string(), fake_entry(Status::Running, true)),
            (
                "unsupervised".to_string(),
                fake_entry(Status::Running, false),
            ),
        ])));

        let scope: HashSet<String> = HashSet::from(["supervised".to_string()]);
        let results = check_all_services(
            &services,
            Some(&scope),
            &Arc::new(RwLock::new(HashMap::new())),
            &mut HashMap::new(),
        )
        .await;

        assert_eq!(
            results.len(),
            1,
            "only the in-scope service should be checked"
        );
        assert_eq!(results[0].name, "supervised");
    }

    /// A service that's in scope but not in a checkable status
    /// (Running/Healthy/Failing) must still be skipped — scope narrows the
    /// candidate set, it doesn't override the existing status gate.
    #[tokio::test]
    async fn test_check_all_services_scope_still_respects_status_gate() {
        let services: ServicesMap = Arc::new(RwLock::new(HashMap::from([(
            "stopped-but-in-scope".to_string(),
            fake_entry(Status::Stopped, true),
        )])));

        let scope: HashSet<String> = HashSet::from(["stopped-but-in-scope".to_string()]);
        let results = check_all_services(
            &services,
            Some(&scope),
            &Arc::new(RwLock::new(HashMap::new())),
            &mut HashMap::new(),
        )
        .await;

        assert!(
            results.is_empty(),
            "in-scope but Stopped services must still be skipped, same as unfiltered behavior"
        );
    }

    /// Empty scope means nothing gets checked, even if everything is
    /// Running — the degenerate case of the union formula (no service has a
    /// restart policy and nothing depends on anything with non-Ignore
    /// failure handling).
    #[tokio::test]
    async fn test_check_all_services_empty_scope_checks_nothing() {
        let services: ServicesMap = Arc::new(RwLock::new(HashMap::from([(
            "a".to_string(),
            fake_entry(Status::Running, true),
        )])));

        let scope: HashSet<String> = HashSet::new();
        let results = check_all_services(
            &services,
            Some(&scope),
            &Arc::new(RwLock::new(HashMap::new())),
            &mut HashMap::new(),
        )
        .await;

        assert!(results.is_empty());
    }
    struct SwitchProbe(std::sync::atomic::AtomicBool);

    #[async_trait::async_trait]
    impl crate::healthcheck::HealthChecker for SwitchProbe {
        async fn check(&self) -> Result<bool> {
            Ok(self.0.load(Ordering::SeqCst))
        }
        fn timeout(&self) -> Duration {
            Duration::from_secs(1)
        }
    }

    /// After a restart, a slow-booting service must get its start period
    /// before failed probes count, or the supervisor kills it mid-boot.
    #[test]
    fn failed_probes_do_not_count_during_the_start_period_after_a_restart() {
        let mut config = Config::default();
        config.services.insert(
            "amber".into(),
            crate::config::Service {
                process: Some("sleep 30".into()),
                healthcheck: Some(crate::config::HealthCheck::Command("true".into())),
                ..Default::default()
            },
        );
        let probe = |outcome| {
            vec![HealthCheckResult {
                name: "amber".into(),
                manager: fake_entry(Status::Running, true),
                alive: true,
                probe: outcome,
                is_healthy: None,
            }]
        };
        let mut failures = HashMap::new();
        let now = tokio::time::Instant::now();
        let mut grace = HashMap::from([("amber".to_string(), now + Duration::from_secs(60))]);

        for _ in 0..5 {
            let mut results = probe(ProbeOutcome::Failed);
            apply_probe_retries(&mut results, &config, &mut failures, &mut grace);
            assert_eq!(results[0].is_healthy, None);
        }
        assert!(failures.is_empty());

        // A pass ends the start period early.
        let mut results = probe(ProbeOutcome::Passed);
        apply_probe_retries(&mut results, &config, &mut failures, &mut grace);
        assert_eq!(results[0].is_healthy, Some(true));
        assert!(grace.is_empty());

        // Once it has expired, failures count again.
        grace.insert("amber".into(), now - Duration::from_secs(1));
        let mut results = probe(ProbeOutcome::Failed);
        apply_probe_retries(&mut results, &config, &mut failures, &mut grace);
        assert_eq!(failures["amber"], 1);
        assert!(grace.is_empty());
    }

    #[tokio::test]
    async fn configured_probes_persist_retry_threshold_and_recovery() {
        let services: ServicesMap = Arc::new(RwLock::new(HashMap::from([(
            "amber".into(),
            fake_entry(Status::Running, true),
        )])));
        let mut config = Config::default();
        config.services.insert(
            "amber".into(),
            crate::config::Service {
                process: Some("sleep 30".into()),
                healthcheck: Some(crate::config::HealthCheck::CommandMap {
                    command: "true".into(),
                    timing: crate::config::HealthCheckTiming {
                        retries: Some(3),
                        ..Default::default()
                    },
                }),
                ..Default::default()
            },
        );
        let mut tracker = StateTracker::new_ephemeral().await.unwrap();
        tracker.initialize().await.unwrap();
        let mut state = crate::state::ServiceState::new(
            "amber".into(),
            crate::config::ServiceType::Process,
            "".into(),
        );
        state.status = Status::Running;
        tracker.register_service(state).await.unwrap();
        let tracker = Arc::new(RwLock::new(tracker));
        let probe = Arc::new(SwitchProbe(std::sync::atomic::AtomicBool::new(false)));
        let registry = Arc::new(RwLock::new(HashMap::from([(
            "amber".into(),
            HealthCheckerEntry::Ready {
                checker: probe.clone(),
                start_period: Duration::from_secs(1),
                interval: Duration::from_secs(60),
            },
        )])));
        let token = CancellationToken::new();
        let mut failures = HashMap::new();
        let mut next = HashMap::new();
        // A failed probe before the threshold must not invent a first pass.
        execute_health_check_cycle(
            &services,
            &tracker,
            &config,
            &token,
            None,
            &registry,
            &mut failures,
            &mut next,
            &mut HashMap::new(),
            &mut Default::default(),
        )
        .await;
        assert_eq!(
            tracker
                .read()
                .await
                .get_service("amber")
                .await
                .unwrap()
                .status,
            Status::Running
        );
        // Not-due cycles neither run the probe nor increment the streak.
        execute_health_check_cycle(
            &services,
            &tracker,
            &config,
            &token,
            None,
            &registry,
            &mut failures,
            &mut next,
            &mut HashMap::new(),
            &mut Default::default(),
        )
        .await;
        assert_eq!(failures["amber"], 1);
        for (passed, expected) in [
            (true, Status::Healthy),
            (false, Status::Healthy),
            (false, Status::Healthy),
            (false, Status::Failing),
            (true, Status::Healthy),
        ] {
            probe.0.store(passed, Ordering::SeqCst);
            next.clear();
            execute_health_check_cycle(
                &services,
                &tracker,
                &config,
                &token,
                None,
                &registry,
                &mut failures,
                &mut next,
                &mut HashMap::new(),
                &mut Default::default(),
            )
            .await;
            assert_eq!(
                tracker
                    .read()
                    .await
                    .get_service("amber")
                    .await
                    .unwrap()
                    .status,
                expected
            );
        }
        assert!(failures.is_empty());
        // A dead process is unhealthy immediately, independent of retries.
        services
            .write()
            .await
            .insert("amber".into(), fake_entry(Status::Running, false));
        let mut results = check_all_services(&services, None, &registry, &mut next).await;
        apply_probe_retries(&mut results, &config, &mut failures, &mut HashMap::new());
        assert_eq!(results[0].is_healthy, Some(false));
    }

    /// A process that dies as soon as it has passed one health check.
    struct CrashingManager {
        alive: Arc<std::sync::atomic::AtomicBool>,
        starts: Arc<std::sync::atomic::AtomicUsize>,
    }

    #[async_trait::async_trait]
    impl ServiceManager for CrashingManager {
        async fn start(&mut self) -> Result<()> {
            self.starts.fetch_add(1, Ordering::SeqCst);
            self.alive.store(true, Ordering::SeqCst);
            Ok(())
        }
        async fn stop(&mut self) -> Result<()> {
            Ok(())
        }
        async fn kill(&mut self) -> Result<()> {
            Ok(())
        }
        async fn health(&self) -> Result<bool> {
            Ok(self.alive.load(Ordering::SeqCst))
        }
        fn status(&self) -> Status {
            Status::Running
        }
        fn name(&self) -> &str {
            "worker"
        }
        fn as_any_mut(&mut self) -> &mut dyn std::any::Any {
            self
        }
    }

    #[tokio::test]
    async fn max_retries_counts_restarts_until_the_service_has_recovered() {
        let alive = Arc::new(std::sync::atomic::AtomicBool::new(true));
        let starts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let services: ServicesMap = Arc::new(RwLock::new(HashMap::from([(
            "worker".to_string(),
            Arc::new(Mutex::new(Box::new(CrashingManager {
                alive: alive.clone(),
                starts: starts.clone(),
            }) as Box<dyn ServiceManager>)) as ServiceEntry,
        )])));
        let mut config = Config::default();
        config.services.insert(
            "worker".into(),
            crate::config::Service {
                restart: Some(RestartPolicy::OnFailure {
                    max_retries: Some(1),
                }),
                circuit_breaker: Some(crate::config::CircuitBreakerConfig {
                    window_secs: 2,
                    ..Default::default()
                }),
                ..Default::default()
            },
        );
        let dir = tempfile::tempdir().unwrap();
        let tracker = Arc::new(RwLock::new(restart_tracker(dir.path()).await));
        let registry = Arc::new(RwLock::new(HashMap::new()));
        let token = CancellationToken::new();
        let mut memory = RestartMemory::default();
        let mut cycle = async |crash: bool| {
            if crash {
                alive.store(false, Ordering::SeqCst);
            }
            execute_health_check_cycle(
                &services,
                &tracker,
                &config,
                &token,
                None,
                &registry,
                &mut HashMap::new(),
                &mut HashMap::new(),
                &mut HashMap::new(),
                &mut memory,
            )
            .await;
            starts.load(Ordering::SeqCst)
        };

        assert_eq!(cycle(true).await, 1);
        // Healthy for one check, then dead again: the retry is used up.
        cycle(false).await;
        assert_eq!(cycle(true).await, 1);

        // Back up, and healthy for longer than the window.
        alive.store(true, Ordering::SeqCst);
        cycle(false).await;
        tokio::time::sleep(Duration::from_millis(2100)).await;
        cycle(false).await;
        assert_eq!(cycle(true).await, 2);
    }

    /// Runs on when it is told to stop.
    struct StubbornManager(Arc<std::sync::atomic::AtomicUsize>);

    #[async_trait::async_trait]
    impl ServiceManager for StubbornManager {
        async fn start(&mut self) -> Result<()> {
            self.0.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
        async fn stop(&mut self) -> Result<()> {
            Err(Error::Process("still there".into()))
        }
        async fn kill(&mut self) -> Result<()> {
            Ok(())
        }
        async fn health(&self) -> Result<bool> {
            Ok(true)
        }
        fn status(&self) -> Status {
            Status::Running
        }
        fn name(&self) -> &str {
            "worker"
        }
        fn as_any_mut(&mut self) -> &mut dyn std::any::Any {
            self
        }
    }

    /// Starting a Docker service removes the container that has its name.
    #[tokio::test]
    async fn a_dependent_that_cannot_be_stopped_is_not_replaced() {
        let starts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let manager: ServiceEntry = Arc::new(Mutex::new(
            Box::new(StubbornManager(starts.clone())) as Box<dyn ServiceManager>
        ));
        let dir = tempfile::tempdir().unwrap();
        let tracker = Arc::new(RwLock::new(restart_tracker(dir.path()).await));
        let token = CancellationToken::new();

        assert!(!restart_single_service("worker", &manager, 0, &tracker, &token).await);
        assert_eq!(starts.load(Ordering::SeqCst), 0);
        // A service that failed itself is started again regardless.
        assert!(restart_single_service("worker", &manager, 1, &tracker, &token).await);
        assert_eq!(starts.load(Ordering::SeqCst), 1);
    }
}
