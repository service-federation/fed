//! File watching and automatic service restart functionality.
//!
//! This module provides file system monitoring to automatically restart services
//! when their source files change. This is useful during development to avoid
//! manual restarts after code changes.
//!
//! # Usage
//!
//! ```ignore
//! use fed::{WatchMode, Config};
//!
//! let watch = WatchMode::new(&config, &work_dir)?;
//! while let Some(event) = watch.next_event().await {
//!     println!("Service {} needs restart", event.service_name);
//! }
//! ```
//!
//! # Configuration
//!
//! Services can specify custom watch paths in their configuration:
//!
//! ```yaml
//! services:
//!   my-service:
//!     process: "npm run dev"
//!     watch:
//!       - src/
//!       - package.json
//!       - ./config/**/*.yaml
//! ```
//!
//! An entry is a file, a directory, or a glob: `*` and `?` match within one
//! path segment, `**` matches any number of segments, and `{a,b}` and `[ab]`
//! work as in a shell.

use crate::config::Config;
use crate::error::Result;
use notify_debouncer_full::{
    DebounceEventResult, Debouncer, FileIdMap, new_debouncer,
    notify::{RecursiveMode, Watcher},
};
use regex::Regex;
use std::collections::{HashMap, HashSet};
use std::path::{Component, Path, PathBuf};
use std::time::Duration;
use tokio::sync::mpsc;

/// File change event with affected service
#[derive(Debug, Clone)]
pub struct FileChangeEvent {
    pub service_name: String,
    pub changed_paths: Vec<PathBuf>,
}

/// Watch mode manager
pub struct WatchMode {
    _debouncer: Debouncer<RecommendedWatcher, FileIdMap>,
    event_rx: mpsc::UnboundedReceiver<FileChangeEvent>,
}

use notify_debouncer_full::notify::RecommendedWatcher;

/// One `cwd` or `watch:` entry of a service.
struct Watched {
    /// The file or directory given to the file watcher.
    root: PathBuf,
    /// For a glob, what the path below `root` must match.
    pattern: Option<Regex>,
    service_name: String,
}

impl Watched {
    fn matches(&self, path: &Path) -> bool {
        // Canonicalize the root too for a consistent comparison.
        let root = self
            .root
            .canonicalize()
            .unwrap_or_else(|_| self.root.clone());
        match path.strip_prefix(&root) {
            Ok(below) => self
                .pattern
                .as_ref()
                .is_none_or(|pattern| pattern.is_match(&below.to_string_lossy())),
            Err(_) => false,
        }
    }
}

/// Turn a `watch:` entry into what to watch. A path that exists is taken
/// literally, even if it contains characters such as `[`.
fn parse_watch_entry(work_dir: &Path, entry: &str) -> Option<(PathBuf, Option<Regex>)> {
    let path = work_dir.join(entry);
    if path.exists() {
        return Some((path, None));
    }
    let is_glob = |part: &str| part.contains(['*', '?', '[', '{']);
    if !is_glob(entry) {
        return None;
    }

    let mut root = work_dir.to_path_buf();
    let mut rest = Vec::new();
    for component in Path::new(entry).components() {
        let part = component.as_os_str().to_string_lossy();
        if rest.is_empty() && !is_glob(&part) {
            root.push(component);
        } else if component != Component::CurDir {
            rest.push(part.into_owned());
        }
    }
    if !root.exists() {
        return None;
    }
    let pattern = Regex::new(&glob_to_regex(&rest.join("/"))).ok()?;
    Some((root, Some(pattern)))
}

fn glob_to_regex(glob: &str) -> String {
    let mut regex = String::from("^");
    let mut chars = glob.chars().peekable();
    let mut braces = 0;
    while let Some(c) = chars.next() {
        match c {
            '*' if chars.next_if_eq(&'*').is_some() => {
                // `**/` also matches no directory at all.
                if chars.next_if_eq(&'/').is_some() {
                    regex.push_str("(?:[^/]*/)*");
                } else {
                    regex.push_str(".*");
                }
            }
            '*' => regex.push_str("[^/]*"),
            '?' => regex.push_str("[^/]"),
            '{' => {
                braces += 1;
                regex.push_str("(?:");
            }
            '}' if braces > 0 => {
                braces -= 1;
                regex.push(')');
            }
            ',' if braces > 0 => regex.push('|'),
            '[' => {
                regex.push('[');
                if chars.next_if_eq(&'!').is_some() {
                    regex.push('^');
                }
                for c in chars.by_ref() {
                    if c == ']' {
                        regex.push(']');
                        break;
                    }
                    if c == '\\' || c == '[' {
                        regex.push('\\');
                    }
                    regex.push(c);
                }
            }
            c => regex.push_str(&regex::escape(&c.to_string())),
        }
    }
    regex.push('$');
    regex
}

impl WatchMode {
    /// Create a new watch mode instance
    ///
    /// This sets up file watchers for all services with:
    /// - Their working directory (cwd)
    /// - Custom watch paths specified in the service config
    pub fn new(config: &Config, work_dir: &Path) -> Result<Self> {
        let (event_tx, event_rx) = mpsc::unbounded_channel();

        let mut watched = Vec::new();

        for (service_name, service) in &config.services {
            // Watch the service's working directory if it exists
            if let Some(cwd) = &service.cwd {
                let root = work_dir.join(cwd);
                if root.exists() {
                    watched.push(Watched {
                        root,
                        pattern: None,
                        service_name: service_name.clone(),
                    });
                }
            }

            // Watch custom paths specified in the service config
            for entry in &service.watch {
                match parse_watch_entry(work_dir, entry) {
                    Some((root, pattern)) => watched.push(Watched {
                        root,
                        pattern,
                        service_name: service_name.clone(),
                    }),
                    None => tracing::warn!(
                        "Not watching '{}' for service '{}': no such file, directory or valid \
                         glob. Fix the `watch:` entry, or create the directory, and start again.",
                        entry,
                        service_name
                    ),
                }
            }
        }

        let roots: HashSet<PathBuf> = watched.iter().map(|w| w.root.clone()).collect();
        // fed writes its own state and logs here.
        let fed_dir = work_dir
            .canonicalize()
            .unwrap_or_else(|_| work_dir.to_path_buf())
            .join(".fed");

        // Create the debounced file watcher
        let event_tx_clone = event_tx.clone();

        // Use 500ms debounce to handle editors with format-on-save that
        // may save the file twice in quick succession (save + format)
        let mut debouncer = new_debouncer(
            Duration::from_millis(500),
            None,
            move |result: DebounceEventResult| {
                match result {
                    Ok(events) => {
                        // Group events by service
                        let mut service_events: HashMap<String, Vec<PathBuf>> = HashMap::new();

                        for event in events {
                            for path in &event.paths {
                                // Canonicalize to resolve symlinks
                                let canonical_path =
                                    path.canonicalize().unwrap_or_else(|_| path.clone());

                                if should_ignore_path(path) || canonical_path.starts_with(&fed_dir)
                                {
                                    continue;
                                }

                                // Find which services this path belongs to
                                for entry in &watched {
                                    if entry.matches(&canonical_path) {
                                        service_events
                                            .entry(entry.service_name.clone())
                                            .or_default()
                                            .push(path.clone());
                                    }
                                }
                            }
                        }

                        // Send events for each affected service
                        for (service_name, changed_paths) in service_events {
                            let _ = event_tx_clone.send(FileChangeEvent {
                                service_name,
                                changed_paths,
                            });
                        }
                    }
                    Err(errors) => {
                        tracing::warn!("Watch error: {:?}", errors);
                    }
                }
            },
        )
        .map_err(|e| {
            crate::error::Error::Filesystem(format!("Failed to create file watcher: {}", e))
        })?;

        // Add all paths to the watcher
        for path in &roots {
            debouncer
                .watcher()
                .watch(path, RecursiveMode::Recursive)
                .map_err(|e| {
                    crate::error::Error::Filesystem(format!(
                        "Failed to watch path {}: {}",
                        path.display(),
                        e
                    ))
                })?;

            tracing::debug!("Watching path: {}", path.display());
        }

        Ok(Self {
            _debouncer: debouncer,
            event_rx,
        })
    }

    /// Receive the next file change event
    pub async fn next_event(&mut self) -> Option<FileChangeEvent> {
        self.event_rx.recv().await
    }
}

/// Check if a path should be ignored (common build artifacts, dependencies, etc.)
fn should_ignore_path(path: &Path) -> bool {
    let ignored_names = [
        "node_modules",
        ".git",
        "target",
        "dist",
        "build",
        ".next",
        ".nuxt",
        "__pycache__",
        ".pytest_cache",
        ".venv",
        "venv",
        ".DS_Store",
    ];

    path.components().any(|component| {
        let name = component.as_os_str().to_string_lossy();
        ignored_names.contains(&name.as_ref())
            || [".log", ".swp", ".swo", "~"]
                .iter()
                .any(|suffix| name.ends_with(suffix))
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_should_ignore_path() {
        assert!(should_ignore_path(Path::new("/foo/node_modules/bar")));
        assert!(should_ignore_path(Path::new("/foo/.git/config")));
        assert!(should_ignore_path(Path::new("/foo/target/debug/bar")));
        assert!(!should_ignore_path(Path::new("/foo/src/main.rs")));
        assert!(!should_ignore_path(Path::new("/foo/package.json")));
    }

    #[test]
    fn ignore_patterns_match_names_and_suffixes() {
        for path in [
            "/foo/app.log",
            "/foo/.main.rs.swp",
            "/foo/.main.rs.swo",
            "/foo/main.rs~",
            "/foo/.next/server/app.js",
        ] {
            assert!(should_ignore_path(Path::new(path)), "{path}");
        }
        for path in [
            "/foo/.github/workflows/ci.yml",
            "/foo/src/rebuild.rs",
            "/foo/build-tools/config.json",
            "/foo/targeting/main.rs",
            "/foo/src/distinct.rs",
            "/foo/app.log.rs",
        ] {
            assert!(!should_ignore_path(Path::new(path)), "{path}");
        }
    }

    #[tokio::test]
    async fn changes_in_similarly_named_source_paths_emit_events() {
        let temp = tempfile::tempdir().unwrap();
        let source_dir = temp.path().join("build-tools");
        std::fs::create_dir(&source_dir).unwrap();
        let source = source_dir.join("rebuild.rs");
        std::fs::write(&source, "before").unwrap();
        let mut config = Config::default();
        config.services.insert(
            "app".into(),
            crate::config::Service {
                watch: vec!["build-tools".into()],
                ..Default::default()
            },
        );
        let mut watcher = WatchMode::new(&config, temp.path()).unwrap();
        std::fs::write(&source, "after").unwrap();
        let source = source.canonicalize().unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let event = watcher.next_event().await.unwrap();
                assert_eq!(event.service_name, "app");
                // macOS can report /private/var for a fixture under /var.
                // Other events may arrive before the changed source file.
                if event
                    .changed_paths
                    .iter()
                    .any(|path| path.canonicalize().ok().as_ref() == Some(&source))
                {
                    break;
                }
            }
        })
        .await
        .expect("source changes should reach the watch restart loop");
    }

    #[test]
    fn globs_match_whole_paths() {
        for (glob, matches, misses) in [
            (
                "**/*.ts",
                &["a.ts", "deep/er/a.ts"][..],
                &["a.tsx", "a.ts.bak"][..],
            ),
            ("*.ts", &["a.ts"], &["deep/a.ts"]),
            ("**", &["a", "deep/er/a"], &[]),
            ("**/*.{ts,tsx}", &["a.ts", "d/a.tsx"], &["a.js"]),
            ("v?/[!x]*.go", &["v1/a.go"], &["v1/x.go", "v10/a.go"]),
        ] {
            let regex = Regex::new(&glob_to_regex(glob)).unwrap();
            for path in matches {
                assert!(regex.is_match(path), "{glob} should match {path}");
            }
            for path in misses {
                assert!(!regex.is_match(path), "{glob} should not match {path}");
            }
        }
    }

    #[tokio::test]
    async fn glob_entries_report_matching_changes_only() {
        let temp = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(temp.path().join("src/orders")).unwrap();
        let mut config = Config::default();
        config.services.insert(
            "orders".into(),
            crate::config::Service {
                watch: vec!["./src/**/*.ts".into()],
                ..Default::default()
            },
        );
        let mut watcher = WatchMode::new(&config, temp.path()).unwrap();
        std::fs::write(temp.path().join("src/orders/notes.md"), "no").unwrap();
        std::fs::write(temp.path().join("src/orders/index.ts"), "yes").unwrap();

        let event = tokio::time::timeout(Duration::from_secs(5), watcher.next_event())
            .await
            .expect("a change matching the glob should be reported")
            .unwrap();
        assert_eq!(event.service_name, "orders");
        assert!(
            event
                .changed_paths
                .iter()
                .all(|path| path.ends_with("src/orders/index.ts")),
            "{:?}",
            event.changed_paths
        );
    }
}
