// SPDX-License-Identifier: GPL-3.0-or-later

//! Failure classes of backend starts and crashes (M13).
//!
//! Every failed start ends in a [`StartError`] with a [`FailClass`]; the
//! lifecycle turns it into a `Failed` state whose wait depends on the class:
//!
//! | Class | `failures` | Wait before the next start |
//! |---|---|---|
//! | `Crash`, first after a healthy run | +1 | 0 |
//! | `Crash`, repeated | +1 | `backoff(failures - 1)` |
//! | `StartTimeout`, `StartExit`, `SpawnFailed`, `InitError`, `Http` | +1 | `backoff(failures)` |
//! | `Auth` | unchanged | 0 |
//! | `ConfigError` | unchanged | [`CONFIG_RECHECK`] |
//!
//! A start failure becomes `ConfigError` when it is deterministic: a spawn
//! that failed with `NotFound` / `PermissionDenied`, or a failure with the
//! same [`signature`] as the previous start failure where both failed within
//! [`DETERMINISTIC_WINDOW`] of their spawn.
//!
//! The cause line shown to agents is one line of at most [`MAX_CAUSE`]
//! characters, always scrubbed with the `diag` scrubber (whatever the debug
//! mode). It is never written to the statistics log.

use std::collections::hash_map::DefaultHasher;
use std::fmt;
use std::hash::{Hash, Hasher};
use std::time::Duration;

use tokio::time::Instant;

use super::{BackendSpec, CallError, Tuning, TOKEN_ENV_VAR};
use crate::diag::{url_secret_parts, ArgSet, Salt, ScrubContext, Scrubber};

/// Fixed wait before a server in `config_error` is started again.
pub const CONFIG_RECHECK: Duration = Duration::from_secs(30);
/// Two start failures with the same signature, each within this long of its
/// spawn, make the failure deterministic (`config_error`).
pub const DETERMINISTIC_WINDOW: Duration = Duration::from_secs(10);
/// Longest cause line, in characters.
pub const MAX_CAUSE: usize = 200;

/// Class of a backend failure.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum FailClass {
    /// The process (or upstream session) went away while running.
    Crash,
    /// Spawn plus `initialize` did not finish within the start timeout.
    StartTimeout,
    /// The process exited before `initialize` was answered.
    StartExit,
    /// The process could not be spawned.
    SpawnFailed,
    /// `initialize` was answered with an error, or the handshake failed.
    InitError,
    /// An HTTP backend answered `initialize` with an error status or could
    /// not be reached.
    Http,
    /// An HTTP backend answered 401/403 during `initialize`.
    Auth,
    /// A deterministic start failure: re-checked every [`CONFIG_RECHECK`].
    ConfigError,
}

impl FailClass {
    /// Snake-case name (`crash`, `start_timeout`, `start_exit`,
    /// `spawn_failed`, `init_error`, `http`, `http_auth`, `config_error`).
    pub fn as_str(self) -> &'static str {
        match self {
            FailClass::Crash => "crash",
            FailClass::StartTimeout => "start_timeout",
            FailClass::StartExit => "start_exit",
            FailClass::SpawnFailed => "spawn_failed",
            FailClass::InitError => "init_error",
            FailClass::Http => "http",
            FailClass::Auth => "http_auth",
            FailClass::ConfigError => "config_error",
        }
    }

    /// Classes whose first failed start is retried once, transparently.
    pub(crate) fn retried_once(self) -> bool {
        matches!(
            self,
            FailClass::StartTimeout | FailClass::StartExit | FailClass::InitError
        )
    }
}

impl fmt::Display for FailClass {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// `diag` kind names used in refusal texts and [`FailureView::kind`].
pub mod kind {
    /// The start timed out after the backend wrote to stdout.
    pub const INIT_TIMEOUT: &str = "init_timeout";
    /// The start timed out without any stdout output.
    pub const INIT_NO_OUTPUT: &str = "init_no_output";
    /// `initialize` failed (error answer, bad frame, handshake error).
    pub const INIT_ERROR: &str = "init_error";
    /// The process exited (before `initialize`, or while running).
    pub const EXIT_UNEXPECTED: &str = "exit_unexpected";
    /// The process could not be spawned.
    pub const SPAWN_FAILED: &str = "spawn_failed";
    /// The upstream answered with an HTTP error status.
    pub const HTTP_STATUS: &str = "http_status";
    /// The upstream could not be reached.
    pub const CONNECT_FAILED: &str = "connect_failed";
    /// The upstream answered 401/403.
    pub const HTTP_AUTH: &str = "http_auth";
}

/// Why one start attempt failed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StartError {
    /// Failure class.
    pub class: FailClass,
    /// `diag` kind name (see [`kind`]).
    pub kind: &'static str,
    /// Human-readable message; becomes `last_error` (may name paths, not
    /// shown to agents).
    pub message: String,
    /// The broker's own one-line reason, used as the cause when the backend
    /// wrote nothing to stderr. Never contains env or header values.
    pub reason: Option<String>,
    /// Exit code of the process, when it exited.
    pub exit_code: Option<i32>,
}

impl StartError {
    /// A start error without a reason or exit code.
    pub fn new(class: FailClass, kind: &'static str, message: impl Into<String>) -> Self {
        Self {
            class,
            kind,
            message: message.into(),
            reason: None,
            exit_code: None,
        }
    }

    /// Sets the broker's own reason.
    pub fn reason(mut self, reason: impl Into<String>) -> Self {
        self.reason = Some(reason.into());
        self
    }
}

impl fmt::Display for StartError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for StartError {}

/// The current failure of an instance, for status output.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FailureView {
    /// Failure class.
    pub class: FailClass,
    /// `diag` kind name.
    pub kind: &'static str,
    /// Scrubbed one-line cause (at most [`MAX_CAUSE`] characters).
    pub cause: String,
    /// Time until the next start is allowed; `None` for `Auth` (every call
    /// tries again).
    pub retry_in: Option<Duration>,
}

/// The failure held by a `Failed` instance.
#[derive(Debug, Clone)]
pub(crate) struct Failure {
    pub(crate) class: FailClass,
    pub(crate) kind: &'static str,
    pub(crate) cause: String,
    pub(crate) until: Instant,
    /// See [`signature`]; kept with the failure for diagnostics and tests.
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) signature: u64,
}

impl Failure {
    /// The status view at `now`.
    pub(crate) fn view(&self, now: Instant) -> FailureView {
        FailureView {
            class: self.class,
            kind: self.kind,
            cause: self.cause.clone(),
            retry_in: (self.class != FailClass::Auth)
                .then(|| self.until.saturating_duration_since(now)),
        }
    }

    /// The error a call gets while the instance is in this failure (5.3).
    pub(crate) fn refusal(&self, now: Instant) -> CallError {
        let secs = whole_secs(self.until.saturating_duration_since(now));
        match self.class {
            FailClass::ConfigError => CallError::Refused(format!(
                "backend cannot start (config_error): {}; next attempt in {secs} s, \
                 or fix the server and run \"mcpdoze reload\"",
                self.cause
            )),
            FailClass::Auth => CallError::Refused(format!(
                "backend authentication failed (http_auth): {}; update the credential and call again",
                self.cause
            )),
            _ => CallError::Unavailable(format!(
                "{}: {}; retry in {secs} s",
                self.kind, self.cause
            )),
        }
    }
}

/// Whole seconds, rounded up, at least 1.
pub(crate) fn whole_secs(d: Duration) -> u64 {
    let s = d.as_secs() + u64::from(d.subsec_nanos() > 0);
    s.max(1)
}

/// Class, `failures` and wait after one failure.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Outcome {
    pub(crate) class: FailClass,
    pub(crate) failures: u32,
    pub(crate) wait: Duration,
}

/// The outcome of a failed start with `failures` counted so far. `class` is
/// already `ConfigError` when the failure is deterministic.
pub(crate) fn start_outcome(t: &Tuning, failures: u32, class: FailClass) -> Outcome {
    match class {
        FailClass::Auth => Outcome {
            class,
            failures,
            wait: Duration::ZERO,
        },
        FailClass::ConfigError => Outcome {
            class,
            failures,
            wait: CONFIG_RECHECK,
        },
        _ => {
            let failures = failures.saturating_add(1);
            Outcome {
                class,
                failures,
                wait: t.backoff(failures),
            }
        }
    }
}

/// The outcome of a crash with `failures` counted so far (after the healthy
/// reset): the first crash restarts at once, later ones back off by
/// `backoff(failures - 1)`.
pub(crate) fn crash_outcome(t: &Tuning, failures: u32) -> Outcome {
    let failures = failures.saturating_add(1);
    Outcome {
        class: FailClass::Crash,
        failures,
        wait: if failures <= 1 {
            Duration::ZERO
        } else {
            t.backoff(failures - 1)
        },
    }
}

/// Signature of a failure: class, exit code and a hash of the cause line
/// with digits removed (pids, ports and timings do not make two failures
/// different).
pub(crate) fn signature(class: FailClass, exit_code: Option<i32>, cause: &str) -> u64 {
    let mut h = DefaultHasher::new();
    class.as_str().hash(&mut h);
    exit_code.hash(&mut h);
    for c in cause.chars().filter(|c| !c.is_ascii_digit()) {
        c.hash(&mut h);
    }
    h.finish()
}

/// Substrings that make a stderr line look like an error.
const ERROR_MARKERS: [&str; 9] = [
    "Error",
    "Cannot find module",
    "ModuleNotFoundError",
    "not recognized",
    "command not found",
    "ENOENT",
    "No such file",
    "Traceback",
    "panic",
];

/// Picks the raw cause line: the last stderr line that looks like an error,
/// else the last non-empty stderr line, else `reason`.
pub(crate) fn pick_cause<'a>(stderr: &'a [String], reason: &'a str) -> &'a str {
    let lines = || {
        stderr
            .iter()
            .rev()
            .map(|l| l.trim())
            .filter(|l| !l.is_empty())
    };
    lines()
        .find(|l| ERROR_MARKERS.iter().any(|m| l.contains(m)))
        .or_else(|| lines().next())
        .unwrap_or(reason)
}

/// Scrubs `raw` and reduces it to one line of at most [`MAX_CAUSE`]
/// characters. The scrub runs on the whole first line before the cut, so a
/// secret split by the cut is still replaced.
pub(crate) fn one_line(raw: &str, ctx: &ScrubContext, salt: &Salt) -> String {
    let first = raw
        .lines()
        .map(str::trim)
        .find(|l| !l.is_empty())
        .unwrap_or("");
    let args = ArgSet::new();
    let scrubbed = Scrubber::new(ctx, salt, &args).scrub(first);
    let s = scrubbed.as_str().trim();
    let s = s.lines().next().unwrap_or("");
    if s.chars().count() <= MAX_CAUSE {
        return s.to_owned();
    }
    let mut cut: String = s.chars().take(MAX_CAUSE - 1).collect();
    cut.push('…');
    cut
}

/// The scrub context for an instance's cause lines: its env and header
/// values, credential parts of its URL, the broker token, this machine's
/// home, user and host names and its working directory.
pub(crate) fn scrub_context(spec: &BackendSpec) -> ScrubContext {
    let mut secrets: Vec<(String, String)> = spec
        .env
        .iter()
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    if let Some(h) = &spec.http {
        secrets.extend(h.headers.iter().map(|(k, v)| (k.clone(), v.clone())));
        secrets.extend(
            url_secret_parts(&h.url)
                .into_iter()
                .map(|v| ("URL".to_owned(), v)),
        );
    }
    if let Ok(t) = std::env::var(TOKEN_ENV_VAR) {
        secrets.push((TOKEN_ENV_VAR.to_owned(), t));
    }
    let mut ctx = ScrubContext::new(secrets).with_system();
    if let Some(c) = spec.cwd.as_deref().and_then(std::path::Path::to_str) {
        ctx = ctx.with_cwd(c);
    }
    ctx
}

#[cfg(test)]
mod tests {
    use super::*;

    fn t() -> Tuning {
        Tuning::default()
    }

    #[test]
    fn outcomes_follow_the_table() {
        // Crash: first restarts at once, repeated backs off by failures - 1.
        let c1 = crash_outcome(&t(), 0);
        assert_eq!((c1.failures, c1.wait), (1, Duration::ZERO));
        let c2 = crash_outcome(&t(), 1);
        assert_eq!((c2.failures, c2.wait), (2, Duration::from_secs(1)));
        let c3 = crash_outcome(&t(), 2);
        assert_eq!((c3.failures, c3.wait), (3, Duration::from_secs(2)));
        // Start failures: backoff(failures) as before.
        for class in [
            FailClass::StartTimeout,
            FailClass::StartExit,
            FailClass::InitError,
            FailClass::Http,
            FailClass::SpawnFailed,
        ] {
            let o = start_outcome(&t(), 2, class);
            assert_eq!((o.failures, o.wait), (3, Duration::from_secs(4)), "{class}");
        }
        // Auth: no backoff, failures unchanged.
        let a = start_outcome(&t(), 3, FailClass::Auth);
        assert_eq!((a.failures, a.wait), (3, Duration::ZERO));
        // ConfigError: fixed recheck, failures held.
        let c = start_outcome(&t(), 4, FailClass::ConfigError);
        assert_eq!((c.failures, c.wait), (4, CONFIG_RECHECK));
    }

    #[test]
    fn signature_ignores_digits_only() {
        let a = signature(FailClass::StartExit, Some(1), "port 4711 in use (pid 12)");
        let b = signature(FailClass::StartExit, Some(1), "port 8080 in use (pid 99)");
        assert_eq!(a, b);
        assert_ne!(
            a,
            signature(FailClass::StartExit, Some(2), "port 1 in use (pid 1)")
        );
        assert_ne!(
            a,
            signature(FailClass::InitError, Some(1), "port 1 in use (pid 1)")
        );
        assert_ne!(a, signature(FailClass::StartExit, Some(1), "other"));
    }

    #[test]
    fn cause_prefers_error_lines_then_last_line_then_reason() {
        let lines: Vec<String> = [
            "starting up",
            "Error: Cannot find module 'example-missing'",
            "  at load (internal)",
            "",
        ]
        .map(String::from)
        .to_vec();
        assert_eq!(
            pick_cause(&lines, "fallback"),
            "Error: Cannot find module 'example-missing'"
        );
        let plain: Vec<String> = ["one", "two", "  "].map(String::from).to_vec();
        assert_eq!(pick_cause(&plain, "fallback"), "two");
        assert_eq!(pick_cause(&[], "fallback"), "fallback");
    }

    #[test]
    fn one_line_is_scrubbed_and_capped() {
        let ctx = ScrubContext::new([("API_KEY".to_owned(), "canary-value-5521".to_owned())]);
        let salt = Salt::from_bytes([3; 32]);
        let s = one_line("Error: bad key canary-value-5521\nsecond", &ctx, &salt);
        assert!(!s.contains("canary-value-5521"), "{s}");
        assert!(s.contains("<env:API_KEY>"), "{s}");
        assert!(!s.contains("second"), "{s}");
        let long = format!("Error: {}", "x ".repeat(400));
        let s = one_line(&long, &ctx, &salt);
        assert!(s.chars().count() <= MAX_CAUSE, "{}", s.chars().count());
    }

    #[test]
    fn whole_secs_round_up_and_floor_at_one() {
        assert_eq!(whole_secs(Duration::ZERO), 1);
        assert_eq!(whole_secs(Duration::from_millis(200)), 1);
        assert_eq!(whole_secs(Duration::from_millis(1001)), 2);
        assert_eq!(whole_secs(Duration::from_secs(30)), 30);
    }

    #[test]
    fn refusal_texts_match_the_formats() {
        let now = Instant::now();
        let mut f = Failure {
            class: FailClass::StartExit,
            kind: kind::EXIT_UNEXPECTED,
            cause: "Error: boom".into(),
            until: now + Duration::from_millis(1500),
            signature: 0,
        };
        assert_eq!(
            f.refusal(now).to_string(),
            "backend unavailable: exit_unexpected: Error: boom; retry in 2 s"
        );
        f.class = FailClass::ConfigError;
        f.until = now + CONFIG_RECHECK;
        assert_eq!(
            f.refusal(now).to_string(),
            "backend cannot start (config_error): Error: boom; next attempt in 30 s, \
             or fix the server and run \"mcpdoze reload\""
        );
        f.class = FailClass::Auth;
        f.cause = "upstream answered HTTP 401".into();
        assert_eq!(
            f.refusal(now).to_string(),
            "backend authentication failed (http_auth): upstream answered HTTP 401; \
             update the credential and call again"
        );
        assert_eq!(f.view(now).retry_in, None);
    }
}
