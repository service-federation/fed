use crate::cloud::VaultSource;
use crate::config::Config;
use crate::error::{Error, Result};
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};

/// Analysis of secret parameters in a config.
pub struct SecretAnalysis {
    /// Secret parameter names that need auto-generated values.
    pub needs_generation: Vec<String>,
    /// Required manual secrets missing from .env: (name, description).
    pub missing_manual: Vec<(String, Option<String>)>,
    /// Optional manual secrets with no value anywhere. Eligible for a vault
    /// lookup; fall back to empty string when the vault can't supply them.
    pub missing_optional_manual: Vec<String>,
    /// Path to the .env file that holds (or will hold) secrets.
    pub env_path: PathBuf,
    /// Whether the .env file is gitignored.
    pub is_gitignored: bool,
    /// Whether we're inside a git repository at all.
    pub in_git_repo: bool,
    /// Existing values already loaded from .env (generated secrets file and
    /// user env_files merged — NOT the vault cache).
    pub existing_values: HashMap<String, String>,
    /// Values from the vault cache (`.fed/secrets.cache.env`), filtered to
    /// currently-declared secret parameter names. These do NOT count as
    /// present: when online the vault is authoritative and is re-queried;
    /// the cache satisfies secrets only when the vault is unreachable.
    pub cache_values: HashMap<String, String>,
    /// Per-entry fetched-at stamps (unix seconds) parsed from the cache's
    /// comment lines, filtered to declared names. Drives the freshness bound:
    /// an entry with no stamp (pre-upgrade cache) counts as too old.
    pub cache_stamps: HashMap<String, u64>,
}

/// A vault-cache entry: the value plus when it was fetched (unix seconds).
/// `fetched_at` is `None` for values carried forward from a pre-stamp cache.
#[derive(Debug, Clone)]
pub struct CacheEntry {
    pub value: String,
    pub fetched_at: Option<u64>,
}

/// Check if a path is gitignored in the enclosing repository.
///
/// Returns `(in_git_repo, is_ignored)`.
pub fn is_gitignored(work_dir: &Path, relative_path: &str) -> (bool, bool) {
    match git2::Repository::discover(work_dir) {
        Ok(repo) => {
            let ignored = repo.is_path_ignored(relative_path).unwrap_or(false);
            (true, ignored)
        }
        Err(_) => (false, false),
    }
}

/// Git status of an arbitrary (absolute) file path, discovering the enclosing
/// repository from the path itself rather than from the work dir.
///
/// Returns `(in_git_repo, is_ignored)`. Paths outside any git repository are
/// `(false, false)` — safe by construction, nothing to warn about.
pub fn path_git_status(path: &Path) -> (bool, bool) {
    // Discover from the nearest existing ancestor (the file or even its
    // parent directory may not exist yet on first run).
    let mut probe = path.parent();
    let start = loop {
        match probe {
            Some(p) if p.exists() => break p,
            Some(p) => probe = p.parent(),
            None => return (false, false),
        }
    };
    // Canonicalize so symlinked temp dirs (e.g. /var → /private/var on macOS)
    // compare correctly against the repository's workdir.
    let canon_start = start.canonicalize().unwrap_or_else(|_| start.to_path_buf());
    let path = match path.strip_prefix(start) {
        Ok(suffix) => canon_start.join(suffix),
        Err(_) => path.to_path_buf(),
    };
    let path = path.as_path();
    match git2::Repository::discover(&canon_start) {
        Ok(repo) => {
            let Some(workdir) = repo.workdir() else {
                return (false, false);
            };
            match path.strip_prefix(workdir) {
                Ok(rel) => {
                    let ignored = repo
                        .is_path_ignored(rel.to_string_lossy().as_ref())
                        .unwrap_or(false);
                    (true, ignored)
                }
                // Discovered repo doesn't actually contain the path.
                Err(_) => (false, false),
            }
        }
        Err(_) => (false, false),
    }
}

/// Scan config for secret parameters and classify what's present vs. missing.
///
/// `secrets_file` is the absolute path to the file where generated secrets are
/// stored (`.fed/secrets.generated.env`). `cache_file` is the absolute path to the
/// vault secrets cache (`.fed/secrets.cache.env`); its values are reported
/// separately in `cache_values` and do not count as present — the vault stays
/// authoritative when reachable, the cache covers `--offline`.
///
/// Returns `None` if no secret parameters exist.
pub fn analyze_secrets(
    config: &Config,
    work_dir: &Path,
    secrets_file: &Path,
    cache_file: &Path,
) -> Result<Option<SecretAnalysis>> {
    let effective_params = config.get_effective_parameters();

    // Collect all secret parameters
    let secret_params: Vec<(&String, &crate::config::Parameter)> = effective_params
        .iter()
        .filter(|(_, p)| p.is_secret_type())
        .collect();

    if secret_params.is_empty() {
        return Ok(None);
    }

    let env_path = secrets_file.to_path_buf();

    // Load existing values: the generated secrets file, then all env_files.
    // Later loads override earlier ones, matching runtime priority where fed's
    // own files are prepended to env_file = loaded first = lowest priority.
    // The vault cache is deliberately NOT merged here — cached values must not
    // shadow the vault (rotated secrets would never be re-fetched); it is
    // loaded separately and only consulted when the vault can't be.
    let mut existing_values = load_existing_env(secrets_file);
    for env_file in &config.env_file {
        let expanded = super::expand_tilde(Path::new(env_file));
        let ef_path = if expanded.is_absolute() {
            expanded
        } else {
            work_dir.join(expanded)
        };
        for (k, v) in load_existing_env(&ef_path) {
            existing_values.insert(k, v);
        }
    }

    // Vault cache, filtered to declared secret names — stale keys left over
    // from config changes are ignored (and pruned on the next cache write).
    // Values and stamps are parsed from a SINGLE read of the file: reading it
    // twice would let a concurrent atomic cache replacement between the reads
    // pair an old value with a new stamp (making a rotated value look fresh).
    let declared: HashSet<&str> = secret_params.iter().map(|(n, _)| n.as_str()).collect();
    let source = crate::cloud::vault_source(work_dir);
    let (mut cache_values, mut cache_stamps) =
        load_cache_values_and_stamps(cache_file, source.as_ref());
    cache_values.retain(|k, _| declared.contains(k.as_str()));
    cache_stamps.retain(|k, _| declared.contains(k.as_str()));

    // Git status of the secrets file itself (it may be an absolute path
    // outside this work dir's repository, or outside any repository).
    let (in_git_repo, is_gitignored) = path_git_status(&env_path);

    let mut needs_generation = Vec::new();
    let mut missing_manual = Vec::new();
    let mut missing_optional_manual = Vec::new();

    for (name, param) in &secret_params {
        // Already resolved (from .env or explicit value)?
        if param.value.is_some() || existing_values.contains_key(name.as_str()) {
            continue;
        }

        if param.is_manual_secret() {
            if param.is_optional() {
                missing_optional_manual.push((*name).clone());
            } else {
                missing_manual.push(((*name).clone(), param.description.clone()));
            }
        } else {
            needs_generation.push((*name).clone());
        }
    }

    Ok(Some(SecretAnalysis {
        needs_generation,
        missing_manual,
        missing_optional_manual,
        env_path,
        is_gitignored,
        in_git_repo,
        existing_values,
        cache_values,
        cache_stamps,
    }))
}

/// Encode a value for a `.env` line.
///
/// Generated secrets are alphanumeric, but vault-sourced values can be anything —
/// PEM keys, values with spaces, `#`, or newlines. Anything outside a conservative
/// safe set is double-quoted with escapes, which `dotenvy` parses back exactly.
/// `$` is escaped because dotenvy expands variables inside double quotes, and a
/// carriage return is written as itself because dotenvy rejects `\r`.
pub fn encode_env_value(value: &str) -> String {
    let safe = !value.is_empty()
        && value
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || "_.:/@+-".contains(c));
    if safe {
        return value.to_string();
    }
    let mut out = String::with_capacity(value.len() + 2);
    out.push('"');
    for c in value.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '$' => out.push_str("\\$"),
            _ => out.push(c),
        }
    }
    out.push('"');
    out
}

/// Generate a random secret string using a CSPRNG (ChaCha12 via `thread_rng`).
///
/// 32-char alphanumeric (~190 bits of entropy).
pub fn generate_secret() -> String {
    use rand::Rng;
    const CHARSET: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789";
    let mut rng = rand::thread_rng();
    (0..32)
        .map(|_| {
            let idx = rng.gen_range(0..CHARSET.len());
            CHARSET[idx] as char
        })
        .collect()
}

/// Write generated secret values to an env file.
///
/// Creates the file if it doesn't exist. For new keys, appends them. For
/// existing keys with new values (invalidated secrets), the value line is
/// rewritten in place while every other line — comments, blanks, other keys —
/// is preserved verbatim. The result is written atomically (temp + rename,
/// 0600) so a concurrent single-read reader never observes a torn file.
///
/// Serializes concurrent writers with an exclusive advisory lock and reads the
/// current contents through that locked handle before rewriting.
pub fn write_env_file(path: &Path, generated_values: &[(String, String)]) -> Result<()> {
    use fs2::FileExt;

    if generated_values.is_empty() {
        return Ok(());
    }

    let mut opts = std::fs::OpenOptions::new();
    opts.create(true).truncate(false).read(true).write(true);
    // 0600 atomically at creation — no window where the file is world-readable.
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600);
    }
    let file = opts
        .open(path)
        .map_err(|e| Error::Filesystem(format!("Cannot write '{}': {}", path.display(), e)))?;

    file.lock_exclusive()
        .map_err(|e| Error::Filesystem(format!("Cannot lock '{}': {}", path.display(), e)))?;

    // Pre-existing files: tighten to 0600 via the held handle (fchmod — no
    // path race) and surface failures instead of silently leaving it open.
    crate::fsutil::tighten_to_owner_only(&file, path)?;

    // Read the current contents through the locked handle, never by pathname.
    let content = {
        use std::io::{Read, Seek, SeekFrom};
        let mut f = &file;
        f.seek(SeekFrom::Start(0))
            .map_err(|e| Error::Filesystem(format!("Seek error: {}", e)))?;
        let mut s = String::new();
        f.read_to_string(&mut s)
            .map_err(|e| Error::Filesystem(format!("Read error: {}", e)))?;
        s
    };
    let existing: HashMap<String, String> = dotenvy::from_read_iter(content.as_bytes())
        .filter_map(|r| r.ok())
        .collect();
    let generated_map: HashMap<&str, &str> = generated_values
        .iter()
        .map(|(k, v)| (k.as_str(), v.as_str()))
        .collect();

    // Rebuild the file: update changed value lines, keep every other line
    // (comments, blanks, keys fed does not own) verbatim, then append truly-new
    // managed keys.
    let mut output = String::new();
    // Header only on a brand-new (empty) file; an existing header is a comment
    // line and survives verbatim, so we must not re-add it.
    if content.trim().is_empty() {
        output.push_str("# Auto-generated by fed — do not commit this file\n");
    }

    let mut written_keys: HashSet<&str> = HashSet::new();
    for line in content.lines() {
        if let Some(eq_pos) = line.find('=') {
            let key = &line[..eq_pos];
            if let Some(new_value) = generated_map.get(key) {
                output.push_str(&format!("{key}={}\n", encode_env_value(new_value)));
                written_keys.insert(key);
                continue;
            }
        }
        output.push_str(line);
        output.push('\n');
    }

    // Append any truly new keys.
    for (key, value) in generated_values {
        if !written_keys.contains(key.as_str()) && !existing.contains_key(key) {
            output.push_str(&format!("{key}={}\n", encode_env_value(value)));
        }
    }

    // Nothing to change (values and header all already on disk): leave the file
    // — and its mtime — untouched.
    if output == content {
        return Ok(());
    }

    // Replace atomically (temp + rename, 0600) instead of truncating in place:
    // a concurrent reader taking a single snapshot then sees either the whole
    // old file or the whole new one, never a torn/empty window. The exclusive
    // lock above still serializes the read-modify-write against other writers;
    // it is released when `file` drops after this returns.
    crate::fsutil::write_owner_only_atomic(path, output.as_bytes(), true)?;

    Ok(())
}

/// Replace the vault secrets cache wholesale (owner-only, sorted keys).
///
/// The cache is fed-managed state, so unlike `write_env_file` this does not
/// merge: entries absent from `entries` are pruned (stale keys from config
/// changes, vault misses on rotation). An empty map removes the file.
///
/// The replacement is atomic: contents are written to a 0600 temp file in the
/// same directory and renamed over the destination, so concurrent readers
/// (dry-runs, direct resolver calls) see either the old or the new cache,
/// never a truncated one.
pub fn write_cache_file(
    path: &Path,
    source: Option<&VaultSource>,
    entries: &HashMap<String, CacheEntry>,
) -> Result<()> {
    if entries.is_empty() {
        if path.exists() {
            std::fs::remove_file(path).map_err(|e| {
                Error::Filesystem(format!("Cannot remove '{}': {}", path.display(), e))
            })?;
        }
        return Ok(());
    }

    let mut out = String::from("# Vault secrets cache — managed by fed, do not commit\n");
    if let Some(source) = source {
        out.push_str(&format!(
            "# source {} {} {}\n",
            source.org,
            source.project,
            source.url.as_deref().unwrap_or_default()
        ));
    }
    let mut keys: Vec<&String> = entries.keys().collect();
    keys.sort();
    for key in keys {
        let entry = &entries[key];
        // Stamp lives in an adjacent comment so the value lines stay a plain
        // KEY=VALUE .env that dotenvy (and offline resolution) reads as-is;
        // the freshness bound reads the stamps separately.
        if let Some(ts) = entry.fetched_at {
            out.push_str(&format!("# fetched-at {key} {ts}\n"));
        }
        out.push_str(&format!("{key}={}\n", encode_env_value(&entry.value)));
    }
    // Atomic 0600 replacement (shared helper): concurrent readers (dry-runs,
    // direct resolver calls) see either the old or the new cache, never a
    // truncated one. sync=true so a freshly fetched cache survives a crash —
    // cheap, since the cache is rewritten at most once per run.
    crate::fsutil::write_owner_only_atomic(path, out.as_bytes(), true)
}

/// Drop one name from the vault cache, keeping every other entry and its stamp.
/// Used after `fed secrets set` or `fed secrets rm`, so the next run asks the
/// vault instead of reusing the old value within `FED_VAULT_TTL`. Returns
/// whether an entry was removed. A missing cache file is left missing.
pub fn forget_cached_secret(path: &Path, name: &str) -> Result<bool> {
    let (values, stamps) = load_cache_values_and_stamps(path, None);
    if !values.contains_key(name) {
        return Ok(false);
    }
    let entries: HashMap<String, CacheEntry> = values
        .into_iter()
        .filter(|(key, _)| key != name)
        .map(|(key, value)| {
            let fetched_at = stamps.get(&key).copied();
            (key, CacheEntry { value, fetched_at })
        })
        .collect();
    let source = std::fs::read_to_string(path)
        .ok()
        .and_then(|content| parse_cache_source(&content));
    write_cache_file(path, source.as_ref(), &entries)?;
    Ok(true)
}

/// Parse per-entry fetched-at stamps from the vault cache's comment lines.
///
/// Lines have the shape `# fetched-at <NAME> <unix-seconds>`. Entries without a
/// stamp (a pre-upgrade cache, or a hand-written file) simply don't appear —
/// the freshness bound then treats them as too old, costing one announced
/// refresh after upgrading.
pub fn load_cache_stamps(path: &Path) -> HashMap<String, u64> {
    let Ok(content) = std::fs::read_to_string(path) else {
        return HashMap::new();
    };
    parse_cache_stamps(&content)
}

/// Load both the cached values and their fetched-at stamps from a **single**
/// read of the cache file.
///
/// A cache filled from another vault project than `current` counts as empty.
/// One written by an older fed does not say where it came from and is used.
///
/// Reading values and stamps in two separate `read_to_string` calls opens a
/// race: the cache is replaced atomically (temp file + rename), so a rotation
/// landing between the two reads would pair an *old* value with the *new*
/// stamp — making a rotated value look freshly fetched and bypassing the
/// freshness bound. One read means values and stamps always come from the same
/// on-disk snapshot.
pub fn load_cache_values_and_stamps(
    path: &Path,
    current: Option<&VaultSource>,
) -> (HashMap<String, String>, HashMap<String, u64>) {
    let Ok(content) = std::fs::read_to_string(path) else {
        return (HashMap::new(), HashMap::new());
    };
    if let (Some(cached), Some(current)) = (parse_cache_source(&content), current) {
        let other_server = matches!((&cached.url, &current.url), (Some(a), Some(b)) if a != b);
        if other_server || cached.org != current.org || cached.project != current.project {
            return (HashMap::new(), HashMap::new());
        }
    }
    let upgraded: Vec<String> = content.split('\n').map(upgrade_cache_line).collect();
    let values: HashMap<String, String> = dotenvy::from_read_iter(upgraded.join("\n").as_bytes())
        .filter_map(|r| r.ok())
        .collect();
    let stamps = parse_cache_stamps(&content);
    (values, stamps)
}

/// Older versions of fed left `$` unescaped in the cache and wrote a carriage
/// return as `\r`, so dotenvy expanded the first and rejected the second.
/// Rewrite such a line into what [`encode_env_value`] writes now, so it reads
/// back as the value the vault sent. A current line comes out unchanged.
///
/// Only for the cache, which holds copies of vault values. The generated
/// secrets file is read as before: the value fed handed to services from an old
/// line is what a database may have been created with.
fn upgrade_cache_line(line: &str) -> String {
    let Some((key, quoted)) = line.split_once("=\"") else {
        return line.to_string();
    };
    let mut out = format!("{key}=\"");
    let mut chars = quoted.chars();
    while let Some(c) = chars.next() {
        match c {
            '\\' => match chars.next() {
                Some('r') => out.push('\r'),
                Some(escaped) => out.extend(['\\', escaped]),
                None => out.push('\\'),
            },
            '$' => out.push_str("\\$"),
            _ => out.push(c),
        }
    }
    out
}

/// Parse the `# source <org> <project> <url>` comment line, if there is one.
fn parse_cache_source(content: &str) -> Option<VaultSource> {
    let mut parts = content
        .lines()
        .find_map(|line| line.strip_prefix("# source "))?
        .split_whitespace();
    Some(VaultSource {
        org: parts.next()?.to_string(),
        project: parts.next()?.to_string(),
        url: parts.next().map(str::to_string),
    })
}

/// Parse `# fetched-at <NAME> <unix-seconds>` comment lines from an already-read
/// cache buffer.
fn parse_cache_stamps(content: &str) -> HashMap<String, u64> {
    let mut out = HashMap::new();
    for line in content.lines() {
        if let Some(rest) = line.strip_prefix("# fetched-at ") {
            let mut parts = rest.split_whitespace();
            if let (Some(name), Some(ts)) = (parts.next(), parts.next())
                && let Ok(t) = ts.parse::<u64>()
            {
                out.insert(name.to_string(), t);
            }
        }
    }
    out
}

/// Load key-value pairs from an existing .env file, if it exists.
pub(crate) fn load_existing_env(path: &Path) -> HashMap<String, String> {
    if !path.exists() {
        return HashMap::new();
    }

    // Use dotenvy's iterator to parse the file
    match dotenvy::from_path_iter(path) {
        Ok(iter) => iter.filter_map(|r| r.ok()).collect(),
        Err(_) => HashMap::new(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // ========================================================================
    // generate_secret
    // ========================================================================

    #[test]
    fn generate_secret_length() {
        let secret = generate_secret();
        assert_eq!(secret.len(), 32);
    }

    #[test]
    fn generate_secret_alphanumeric() {
        let secret = generate_secret();
        assert!(
            secret.chars().all(|c| c.is_ascii_alphanumeric()),
            "Secret should be alphanumeric, got: {}",
            secret
        );
    }

    #[test]
    fn generate_secret_uniqueness() {
        let a = generate_secret();
        let b = generate_secret();
        assert_ne!(a, b, "Two generated secrets should differ");
    }

    // ========================================================================
    // write_env_file
    // ========================================================================

    #[test]
    fn write_env_creates_file_with_header() {
        let dir = tempfile::tempdir().unwrap();
        let env_path = dir.path().join(".env");

        write_env_file(
            &env_path,
            &[("SECRET_KEY".to_string(), "abc123".to_string())],
        )
        .unwrap();

        let content = std::fs::read_to_string(&env_path).unwrap();
        assert!(content.contains("# Auto-generated by fed"));
        assert!(content.contains("SECRET_KEY=abc123"));
    }

    #[test]
    fn write_env_appends_to_existing() {
        let dir = tempfile::tempdir().unwrap();
        let env_path = dir.path().join(".env");
        std::fs::write(&env_path, "EXISTING=value\n").unwrap();

        write_env_file(
            &env_path,
            &[("NEW_KEY".to_string(), "new_value".to_string())],
        )
        .unwrap();

        let content = std::fs::read_to_string(&env_path).unwrap();
        assert!(content.starts_with("EXISTING=value"));
        assert!(content.contains("NEW_KEY=new_value"));
        // Should NOT have the header since file already existed
        assert!(!content.contains("Auto-generated"));
    }

    #[test]
    fn write_env_preserves_comments_blanks_and_export_lines() {
        // A hand-edited generated-secrets file with a user comment,
        // a blank line, and a valid `export OTHER=value` line must survive a fed
        // rewrite that updates ONE managed secret — verbatim — and `OTHER` must
        // still parse.
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("secrets.generated.env");
        std::fs::write(
            &path,
            "# Auto-generated by fed — do not commit this file\n\
             # user note: keep this around\n\
             \n\
             MANAGED=old\n\
             export OTHER=value\n",
        )
        .unwrap();

        write_env_file(&path, &[("MANAGED".to_string(), "new".to_string())]).unwrap();

        let content = std::fs::read_to_string(&path).unwrap();
        assert!(
            content.contains("# user note: keep this around"),
            "user comment must survive verbatim, got:\n{content}"
        );
        assert!(
            content.contains("\n\n") || content.lines().any(|l| l.is_empty()),
            "blank line must survive, got:\n{content}"
        );
        assert!(
            content.contains("export OTHER=value"),
            "`export OTHER=value` must survive verbatim, got:\n{content}"
        );
        assert!(content.contains("MANAGED=new"), "managed secret updated");
        assert!(
            !content.contains("MANAGED=old"),
            "stale managed value replaced"
        );

        // Both keys still parse (dotenvy strips the `export` prefix for OTHER).
        let loaded = load_existing_env(&path);
        assert_eq!(loaded.get("OTHER").map(String::as_str), Some("value"));
        assert_eq!(loaded.get("MANAGED").map(String::as_str), Some("new"));
    }

    // ========================================================================
    // is_gitignored
    // ========================================================================

    #[test]
    fn is_gitignored_outside_repo() {
        let dir = tempfile::tempdir().unwrap();
        let (in_repo, ignored) = is_gitignored(dir.path(), ".env");
        assert!(!in_repo);
        assert!(!ignored);
    }

    #[test]
    fn is_gitignored_not_ignored_in_repo() {
        let dir = tempfile::tempdir().unwrap();
        // Initialize a git repo without a .gitignore
        git2::Repository::init(dir.path()).unwrap();

        let (in_repo, ignored) = is_gitignored(dir.path(), ".env");
        assert!(in_repo);
        assert!(!ignored);
    }

    #[test]
    fn is_gitignored_ignored_in_repo() {
        let dir = tempfile::tempdir().unwrap();
        git2::Repository::init(dir.path()).unwrap();
        std::fs::write(dir.path().join(".gitignore"), ".env\n").unwrap();

        let (in_repo, ignored) = is_gitignored(dir.path(), ".env");
        assert!(in_repo);
        assert!(ignored);
    }

    // ========================================================================
    // analyze_secrets
    // ========================================================================

    #[test]
    fn analyze_no_secrets_returns_none() {
        let config = Config::default();
        let dir = tempfile::tempdir().unwrap();
        let secrets_file = dir.path().join(".env.secrets");
        let cache = dir.path().join(".fed/secrets.cache.env");
        let result = analyze_secrets(&config, dir.path(), &secrets_file, &cache).unwrap();
        assert!(result.is_none());
    }

    #[test]
    fn analyze_classifies_generated_and_manual() {
        let dir = tempfile::tempdir().unwrap();

        let mut config = Config::default();
        config.parameters.insert(
            "SESSION_KEY".to_string(),
            crate::config::Parameter {
                param_type: Some("secret".to_string()),
                ..Default::default()
            },
        );
        config.parameters.insert(
            "GITHUB_SECRET".to_string(),
            crate::config::Parameter {
                param_type: Some("secret".to_string()),
                source: Some("manual".to_string()),
                description: Some("GitHub OAuth secret".to_string()),
                ..Default::default()
            },
        );

        let secrets_file = dir.path().join(".env.secrets");
        let cache = dir.path().join(".fed/secrets.cache.env");
        let analysis = analyze_secrets(&config, dir.path(), &secrets_file, &cache)
            .unwrap()
            .unwrap();
        assert!(
            analysis
                .needs_generation
                .contains(&"SESSION_KEY".to_string()),
            "Should need to generate SESSION_KEY"
        );
        assert_eq!(analysis.missing_manual.len(), 1);
        assert_eq!(analysis.missing_manual[0].0, "GITHUB_SECRET");
        assert_eq!(
            analysis.missing_manual[0].1.as_deref(),
            Some("GitHub OAuth secret")
        );
    }

    #[test]
    fn analyze_skips_secrets_with_existing_env_values() {
        let dir = tempfile::tempdir().unwrap();
        let secrets_file = dir.path().join(".env.secrets");
        std::fs::write(&secrets_file, "SESSION_KEY=already_set\n").unwrap();

        let mut config = Config::default();
        config.parameters.insert(
            "SESSION_KEY".to_string(),
            crate::config::Parameter {
                param_type: Some("secret".to_string()),
                ..Default::default()
            },
        );

        let cache = dir.path().join(".fed/secrets.cache.env");
        let analysis = analyze_secrets(&config, dir.path(), &secrets_file, &cache)
            .unwrap()
            .unwrap();
        assert!(
            analysis.needs_generation.is_empty(),
            "Should not need to generate an already-present secret"
        );
    }

    #[test]
    fn analyze_separates_optional_manual_secrets() {
        let dir = tempfile::tempdir().unwrap();

        let mut config = Config::default();
        config.parameters.insert(
            "OPTIONAL_KEY".to_string(),
            crate::config::Parameter {
                param_type: Some("secret".to_string()),
                source: Some("manual".to_string()),
                optional: Some(true),
                ..Default::default()
            },
        );
        config.parameters.insert(
            "REQUIRED_KEY".to_string(),
            crate::config::Parameter {
                param_type: Some("secret".to_string()),
                source: Some("manual".to_string()),
                ..Default::default()
            },
        );

        let secrets_file = dir.path().join(".env.secrets");
        let cache = dir.path().join(".fed/secrets.cache.env");
        let analysis = analyze_secrets(&config, dir.path(), &secrets_file, &cache)
            .unwrap()
            .unwrap();
        assert_eq!(analysis.missing_manual.len(), 1);
        assert_eq!(analysis.missing_manual[0].0, "REQUIRED_KEY");
        assert_eq!(
            analysis.missing_optional_manual,
            vec!["OPTIONAL_KEY".to_string()],
            "Optional manual secrets should be listed for vault lookup"
        );
    }

    #[test]
    fn analyze_reports_cache_separately_and_still_missing() {
        // Cached values must NOT count as present — the vault stays
        // authoritative when online — but they are surfaced in cache_values
        // (filtered to declared names) for offline fallback.
        let dir = tempfile::tempdir().unwrap();
        let cache = dir.path().join("secrets.cache.env");
        std::fs::write(
            &cache,
            "OPTIONAL_KEY=from_vault_cache\nAPI_KEY=cached\nSTALE_KEY=leftover\n",
        )
        .unwrap();

        let mut config = Config::default();
        config.parameters.insert(
            "OPTIONAL_KEY".to_string(),
            crate::config::Parameter {
                param_type: Some("secret".to_string()),
                source: Some("manual".to_string()),
                optional: Some(true),
                ..Default::default()
            },
        );
        config.parameters.insert(
            "API_KEY".to_string(),
            crate::config::Parameter {
                param_type: Some("secret".to_string()),
                source: Some("manual".to_string()),
                ..Default::default()
            },
        );

        let secrets_file = dir.path().join(".env.secrets");
        let analysis = analyze_secrets(&config, dir.path(), &secrets_file, &cache)
            .unwrap()
            .unwrap();
        assert_eq!(analysis.missing_manual.len(), 1, "cache must not satisfy");
        assert_eq!(analysis.missing_optional_manual.len(), 1);
        assert_eq!(
            analysis.cache_values.get("API_KEY").map(String::as_str),
            Some("cached")
        );
        assert!(
            !analysis.cache_values.contains_key("STALE_KEY"),
            "undeclared keys are filtered out of the loaded cache"
        );
        assert!(
            !analysis.existing_values.contains_key("API_KEY"),
            "cache values must not leak into existing_values"
        );
    }

    fn entry(value: &str, fetched_at: Option<u64>) -> CacheEntry {
        CacheEntry {
            value: value.to_string(),
            fetched_at,
        }
    }

    #[test]
    fn write_cache_file_replaces_wholesale_and_removes_when_empty() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("secrets.cache.env");
        std::fs::write(&path, "OLD=1\nKEEP=old\n").unwrap();

        let entries: HashMap<String, CacheEntry> =
            [("KEEP".to_string(), entry("new", Some(1_721_000_000)))]
                .into_iter()
                .collect();
        write_cache_file(&path, None, &entries).unwrap();
        let content = std::fs::read_to_string(&path).unwrap();
        assert!(content.contains("KEEP=new"));
        assert!(!content.contains("OLD="), "unlisted entries are pruned");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(&path).unwrap().permissions().mode();
            assert_eq!(mode & 0o777, 0o600);
        }

        write_cache_file(&path, None, &HashMap::new()).unwrap();
        assert!(!path.exists(), "empty cache removes the file");
    }

    #[test]
    fn forget_cached_secret_drops_one_name_and_keeps_the_rest() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("secrets.cache.env");
        std::fs::write(
            &path,
            "# fetched-at API_KEY 1721000000\nAPI_KEY=old\n# fetched-at OTHER 1721000001\nOTHER=kept\n",
        )
        .unwrap();

        assert!(forget_cached_secret(&path, "API_KEY").unwrap());
        let (values, stamps) = load_cache_values_and_stamps(&path, None);
        assert!(!values.contains_key("API_KEY"));
        assert_eq!(values.get("OTHER").map(String::as_str), Some("kept"));
        assert_eq!(stamps.get("OTHER"), Some(&1_721_000_001));

        assert!(!forget_cached_secret(&path, "API_KEY").unwrap());
        assert!(forget_cached_secret(&path, "OTHER").unwrap());
        assert!(!path.exists(), "the last entry removes the file");
        assert!(!forget_cached_secret(&path, "OTHER").unwrap());
        assert!(!path.exists(), "a missing cache stays missing");
    }

    #[test]
    fn a_cache_from_another_vault_project_counts_as_empty() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("secrets.cache.env");
        let source = |url: Option<&str>, project: &str| VaultSource {
            url: url.map(str::to_string),
            org: "acme".to_string(),
            project: project.to_string(),
        };
        let web = source(Some("https://vault.example"), "web");
        let entries: HashMap<String, CacheEntry> = [
            ("A".to_string(), entry("va", Some(1_700_000_000))),
            ("B".to_string(), entry("vb", None)),
        ]
        .into_iter()
        .collect();
        write_cache_file(&path, Some(&web), &entries).unwrap();

        let read = |current: &VaultSource| load_cache_values_and_stamps(&path, Some(current)).0;
        assert_eq!(read(&web).len(), 2);
        assert_eq!(read(&source(None, "web")).len(), 2, "signed out");
        assert!(read(&source(Some("https://vault.example"), "catalog")).is_empty());
        assert!(read(&source(Some("https://other.example"), "web")).is_empty());

        // Dropping one name keeps the record of where the rest came from.
        assert!(forget_cached_secret(&path, "A").unwrap());
        assert_eq!(read(&web).len(), 1);
        assert!(read(&source(None, "catalog")).is_empty());

        // A cache from an older fed says nothing about where it is from.
        std::fs::write(&path, "A=va\n").unwrap();
        assert_eq!(read(&web).len(), 1);
    }

    #[test]
    fn cache_stamps_round_trip_and_values_stay_dotenv_readable() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("secrets.cache.env");
        let entries: HashMap<String, CacheEntry> = [
            ("A".to_string(), entry("va", Some(1_700_000_000))),
            ("B".to_string(), entry("vb", Some(1_700_000_500))),
        ]
        .into_iter()
        .collect();
        write_cache_file(&path, None, &entries).unwrap();

        // Values still parse as a plain .env (offline resolution reads these).
        let loaded = load_existing_env(&path);
        assert_eq!(loaded.get("A").map(String::as_str), Some("va"));
        assert_eq!(loaded.get("B").map(String::as_str), Some("vb"));

        // Stamps parse back from the comment lines.
        let stamps = load_cache_stamps(&path);
        assert_eq!(stamps.get("A"), Some(&1_700_000_000));
        assert_eq!(stamps.get("B"), Some(&1_700_000_500));
    }

    #[test]
    fn load_values_and_stamps_come_from_one_read() {
        // Values and stamps must be parsed from the same buffer so a concurrent
        // atomic replacement can never pair an old value with a new stamp.
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("secrets.cache.env");
        let entries: HashMap<String, CacheEntry> = [
            ("A".to_string(), entry("va", Some(1_700_000_000))),
            ("B".to_string(), entry("vb", None)),
        ]
        .into_iter()
        .collect();
        write_cache_file(&path, None, &entries).unwrap();

        let (values, stamps) = load_cache_values_and_stamps(&path, None);
        assert_eq!(values.get("A").map(String::as_str), Some("va"));
        assert_eq!(values.get("B").map(String::as_str), Some("vb"));
        assert_eq!(stamps.get("A"), Some(&1_700_000_000));
        assert!(
            !stamps.contains_key("B"),
            "an unstamped entry yields a value but no stamp"
        );
        // A missing file yields two empty maps, never a panic.
        let (v, s) = load_cache_values_and_stamps(&dir.path().join("nope"), None);
        assert!(v.is_empty() && s.is_empty());
    }

    #[test]
    fn unstamped_entries_have_no_stamp() {
        // A pre-upgrade cache (plain KEY=VALUE, no comments) yields values but
        // no stamps — the freshness bound then treats them as too old.
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("secrets.cache.env");
        std::fs::write(&path, "# header\nAPI_KEY=cached\n").unwrap();
        assert_eq!(
            load_existing_env(&path).get("API_KEY").map(String::as_str),
            Some("cached")
        );
        assert!(
            load_cache_stamps(&path).is_empty(),
            "no stamp comments means no stamps"
        );
    }

    #[test]
    fn entry_without_stamp_writes_bare_value_line() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("secrets.cache.env");
        let entries: HashMap<String, CacheEntry> =
            [("K".to_string(), entry("v", None))].into_iter().collect();
        write_cache_file(&path, None, &entries).unwrap();
        let content = std::fs::read_to_string(&path).unwrap();
        assert!(content.contains("K=v"));
        assert!(
            !content.contains("fetched-at"),
            "a stampless entry writes no stamp comment: {content}"
        );
    }

    // ========================================================================
    // path_git_status
    // ========================================================================

    #[test]
    fn path_git_status_outside_any_repo() {
        let dir = tempfile::tempdir().unwrap();
        let (in_repo, ignored) = path_git_status(&dir.path().join("secrets.env"));
        assert!(!in_repo);
        assert!(!ignored);
    }

    #[test]
    fn path_git_status_absolute_path_outside_work_repo() {
        // An absolute path outside the work repo must be
        // treated as outside-any-repo even though the work dir is a repo.
        let repo_dir = tempfile::tempdir().unwrap();
        git2::Repository::init(repo_dir.path()).unwrap();
        let outside = tempfile::tempdir().unwrap();
        let (in_repo, _) = path_git_status(&outside.path().join("secrets.env"));
        assert!(!in_repo);
    }

    #[test]
    fn path_git_status_not_ignored_in_repo() {
        let dir = tempfile::tempdir().unwrap();
        git2::Repository::init(dir.path()).unwrap();
        let (in_repo, ignored) = path_git_status(&dir.path().join("secrets.env"));
        assert!(in_repo);
        assert!(!ignored);
    }

    #[test]
    fn path_git_status_ignored_via_nested_gitignore() {
        let dir = tempfile::tempdir().unwrap();
        git2::Repository::init(dir.path()).unwrap();
        crate::fed_dir::ensure_fed_dir(dir.path()).unwrap();
        let (in_repo, ignored) = path_git_status(&dir.path().join(".fed/secrets.generated.env"));
        assert!(in_repo);
        assert!(
            ignored,
            ".fed/.gitignore should make the default path ignored"
        );
    }

    #[test]
    fn path_git_status_nonexistent_ancestors() {
        let dir = tempfile::tempdir().unwrap();
        git2::Repository::init(dir.path()).unwrap();
        std::fs::write(dir.path().join(".gitignore"), "deep/\n").unwrap();
        let (in_repo, ignored) = path_git_status(&dir.path().join("deep/nested/secrets.env"));
        assert!(in_repo);
        assert!(ignored);
    }
}

#[cfg(test)]
mod env_encoding_tests {
    use super::*;

    #[test]
    fn plain_values_are_unquoted() {
        assert_eq!(encode_env_value("abc123"), "abc123");
        assert_eq!(
            encode_env_value("postgres://host:5432/db"),
            "postgres://host:5432/db"
        );
    }

    /// Every string of up to four characters that dotenvy treats specially,
    /// plus longer values that look like real secrets.
    fn awkward_values() -> Vec<String> {
        const ALPHABET: &[&str] = &[
            "a", "1", "_", "é", " ", "\t", "\n", "\r", "$", "{", "}", "\"", "'", "\\", "#", "=",
        ];
        let mut values = vec![String::new()];
        let mut start = 0;
        for _ in 0..4 {
            let end = values.len();
            for i in start..end {
                for c in ALPHABET {
                    values.push(format!("{}{c}", values[i]));
                }
            }
            start = end;
        }
        values.extend(
            [
                "$2b$12$abcdefgh.ijk",
                "pa$word",
                "abc$",
                "p@ss${HOME}x",
                "r$HOME!",
                "${unterminated",
                "\\$HOME",
                "line1\r\nline2\r\n",
                "trailing space ",
                "trailing return\r",
            ]
            .map(String::from),
        );
        values
    }

    #[test]
    fn every_awkward_value_roundtrips_through_the_env_file_and_the_cache() {
        let values = awkward_values();
        let pairs: Vec<(String, String)> = values
            .iter()
            .enumerate()
            .map(|(i, v)| (format!("K{i}"), v.clone()))
            .collect();
        let dir = tempfile::tempdir().unwrap();

        let env = dir.path().join("secrets.generated.env");
        write_env_file(&env, &pairs).unwrap();
        let loaded = load_existing_env(&env);

        let cache = dir.path().join("secrets.cache.env");
        let entries: HashMap<String, CacheEntry> = pairs
            .iter()
            .map(|(k, v)| {
                let entry = CacheEntry {
                    value: v.clone(),
                    fetched_at: None,
                };
                (k.clone(), entry)
            })
            .collect();
        write_cache_file(&cache, None, &entries).unwrap();
        let (cached, _) = load_cache_values_and_stamps(&cache, None);

        for (k, v) in &pairs {
            assert_eq!(loaded.get(k), Some(v), "generated file, {v:?}");
            assert_eq!(cached.get(k), Some(v), "cache, {v:?}");
        }
    }

    /// The lines fed 8.4 wrote for `pa$word`, `p@ss${HOME}x`, `abc$` and a
    /// CRLF value. The cache is a copy of the vault, so it must give the vault's
    /// value back.
    #[test]
    fn a_cache_written_by_fed_8_4_reads_back_as_the_vault_values() {
        let dir = tempfile::tempdir().unwrap();
        let cache = dir.path().join("secrets.cache.env");
        std::fs::write(
            &cache,
            "# fetched-at A 1721000000\nA=\"pa$word\"\nB=\"p@ss${HOME}x\"\nC=\"abc$\"\n\
             D=\"a\\r\\nb\"\nE=\"back\\\\$slash\"\n",
        )
        .unwrap();

        let (values, stamps) = load_cache_values_and_stamps(&cache, None);

        let expected = [
            ("A", "pa$word"),
            ("B", "p@ss${HOME}x"),
            ("C", "abc$"),
            ("D", "a\r\nb"),
            ("E", "back\\$slash"),
        ];
        for (name, value) in expected {
            assert_eq!(values.get(name).map(String::as_str), Some(value), "{name}");
        }
        assert_eq!(stamps.get("A"), Some(&1_721_000_000));
    }

    /// fed 8.4 handed services what dotenvy made of an unescaped line, and a
    /// database may have been created with that. Upgrading must not change it,
    /// also when another secret is written to the same file.
    #[test]
    fn a_generated_line_written_by_fed_8_4_keeps_its_value() {
        let dir = tempfile::tempdir().unwrap();
        let env = dir.path().join("secrets.generated.env");
        std::fs::write(&env, "HASH=\"$2b$12$abcdefgh.ijk\"\n").unwrap();
        let before = load_existing_env(&env);
        assert_ne!(before["HASH"], "$2b$12$abcdefgh.ijk");

        write_env_file(&env, &[("OTHER".to_string(), "x$y".to_string())]).unwrap();

        let after = load_existing_env(&env);
        assert_eq!(after["HASH"], before["HASH"]);
        assert_eq!(after["OTHER"], "x$y");
    }

    #[test]
    fn tricky_values_roundtrip_through_dotenvy() {
        let cases = [
            "value with spaces",
            "has#hash",
            "-----BEGIN KEY-----\nline2\nline3\n-----END KEY-----",
            "quote\"inside",
            "back\\slash",
            "",
        ];
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(".env");
        let pairs: Vec<(String, String)> = cases
            .iter()
            .enumerate()
            .map(|(i, v)| (format!("K{i}"), v.to_string()))
            .collect();
        write_env_file(&path, &pairs).unwrap();

        let loaded = load_existing_env(&path);
        for (k, v) in &pairs {
            assert_eq!(
                loaded.get(k).map(String::as_str),
                Some(v.as_str()),
                "key {k}"
            );
        }
    }
}
