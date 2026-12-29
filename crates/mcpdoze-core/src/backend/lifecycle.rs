// SPDX-License-Identifier: GPL-3.0-or-later

//! Per-instance lifecycle:
//!
//! ```text
//! Stopped -> Starting -> Running -> Draining -> Stopping -> Stopped
//!               |           |
//!               +-----------+--> Failed(backoff) -> (next call) Starting
//! ```
//!
//! * Calls hold a [`CallGuard`] (RAII in-flight count). When the count drops
//!   to zero an idle deadline is armed; any new call clears it.
//! * The idle check and the move `Running -> Draining` happen in one critical
//!   section under the instance lock, the same lock [`Instance::acquire`]
//!   takes. A racing call therefore either finds `Running` (and clears the
//!   deadline, so the unload is abandoned) or finds `Draining`/`Stopping`, waits
//!   for the stop to finish and starts a fresh process.
//! * Concurrent callers during `Starting` share one start (a watch channel).
//! * A crash (stdout closes while `Running`) fails in-flight calls and moves
//!   to `Failed`. The first crash after a healthy run restarts on the next
//!   call at once; repeated crashes back off exponentially. Calls during a
//!   backoff fail fast.
//! * Start failures are classified ([`super::failure`]): the wait before the
//!   next start depends on the class (no wait for `http_auth`, a fixed
//!   re-check for `config_error`). A first failed start that timed out,
//!   exited or failed its handshake is retried once inside the same
//!   `Starting` state, so waiting callers see one start. A shutdown during
//!   that retry wins: the retry is abandoned.
//! * A caller that waited for a start which failed gets that failure, even
//!   when the class has no wait, so one call starts at most once.
//!
//! All timing uses `tokio::time`, so pure state-machine tests can run under
//! `tokio::time::pause`. Tests with real processes should use short real
//! durations instead (auto-advance would fire timeouts while waiting on
//! process I/O).

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, RwLock, Weak};
use std::time::Duration;

use tokio::sync::{watch, Notify};
use tokio::time::Instant;

use super::failure::{
    crash_outcome, kind, one_line, pick_cause, scrub_context, signature, start_outcome, FailClass,
    Failure, FailureView, StartError, DETERMINISTIC_WINDOW,
};
use super::http::HttpConn;
use super::stdio::{lock, InstCounters, StderrRing, StdioConn, EXIT_DRAIN, STATE_NAMES};
use super::{BackendEvents, BackendSpec, CallError, Conn, SubscriptionPolicy};
use crate::diag::{
    launcher_basename, BackendView, DiagTap, ExitView, Phase, Salt, ScrubContext, StderrView,
};
use crate::proctree::ExitInfo;

/// Timing knobs of the lifecycle; defaults follow the development plan.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Tuning {
    /// Grace between closing stdin and killing the tree on unload.
    pub stop_grace: Duration,
    /// First crash backoff.
    pub backoff_base: Duration,
    /// Backoff ceiling.
    pub backoff_max: Duration,
    /// Uptime after which the failure count resets.
    pub healthy_reset: Duration,
    /// Timeout of one `tools/list`-style request to a backend.
    pub list_timeout: Duration,
}

impl Default for Tuning {
    fn default() -> Self {
        Self {
            stop_grace: Duration::from_secs(3),
            backoff_base: Duration::from_secs(1),
            backoff_max: Duration::from_secs(60),
            healthy_reset: Duration::from_secs(30),
            list_timeout: Duration::from_secs(30),
        }
    }
}

impl Tuning {
    /// Backoff after `failures` consecutive failures (`failures >= 1`):
    /// `base * 2^(failures-1)`, capped at `backoff_max`.
    pub fn backoff(&self, failures: u32) -> Duration {
        let exp = failures.saturating_sub(1).min(20);
        self.backoff_base
            .saturating_mul(1u32 << exp)
            .min(self.backoff_max)
    }
}

/// Why a backend process went away.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UnloadReason {
    /// Idle TTL expired.
    Idle,
    /// The process exited on its own while running.
    Crash,
    /// Stopped on request (admin `stop`, server removed, broker shutdown).
    Stop,
    /// Stopped because a config reload changed or removed the server.
    Reload,
    /// Unloaded while idle to stay within a memory budget or limit. Not a
    /// failure: no backoff, the failure count is untouched.
    Memory,
}

impl UnloadReason {
    /// Lower-case name (`idle`, `crash`, `stop`, `reload`, `memory`).
    pub fn as_str(self) -> &'static str {
        match self {
            UnloadReason::Idle => "idle",
            UnloadReason::Crash => "crash",
            UnloadReason::Stop => "stop",
            UnloadReason::Reload => "reload",
            UnloadReason::Memory => "memory",
        }
    }
}

/// A process-level lifecycle event of one instance.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LifecycleEvent {
    /// A new process is up and initialised.
    Spawned {
        /// Lifecycle generation of the process.
        generation: u64,
        /// From the start decision to `Running` (a transparent start retry
        /// included).
        startup: Duration,
        /// The start was a prewarm ([`Instance::prewarm`]), not a call.
        prewarm: bool,
    },
    /// A process went away.
    Unloaded {
        /// Lifecycle generation of the process.
        generation: u64,
        /// Why.
        reason: UnloadReason,
        /// How long the process ran.
        uptime: Duration,
        /// How the root process ended, when known (stdio backends only).
        exit: Option<ExitInfo>,
    },
}

/// Callback run (outside the instance lock) on every [`LifecycleEvent`].
pub type LifecycleHook = Arc<dyn Fn(&LifecycleEvent) + Send + Sync>;

/// Externally visible lifecycle state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StateKind {
    /// No process.
    Stopped,
    /// Spawning and handshaking.
    Starting,
    /// Serving calls.
    Running,
    /// Idle TTL expired; no new calls accepted on this process.
    Draining,
    /// Stdin closed, waiting for exit / killing the tree.
    Stopping,
    /// Crashed or failed to start; backing off.
    Failed,
}

enum State {
    Stopped,
    /// `cancel` is set by a shutdown or drain: no start retry after it.
    Starting {
        done: watch::Receiver<bool>,
        cancel: Arc<watch::Sender<bool>>,
    },
    Running {
        conn: Arc<Conn>,
        idle: Arc<Notify>,
    },
    Draining {
        done: watch::Receiver<bool>,
    },
    Stopping {
        done: watch::Receiver<bool>,
    },
    Failed(Box<Failure>),
}

impl StateKind {
    /// Lower-case state name (as written in diagnostics records).
    pub fn name(self) -> &'static str {
        STATE_NAMES[self.idx()]
    }

    fn idx(self) -> usize {
        match self {
            StateKind::Stopped => 0,
            StateKind::Starting => 1,
            StateKind::Running => 2,
            StateKind::Draining => 3,
            StateKind::Stopping => 4,
            StateKind::Failed => 5,
        }
    }
}

impl State {
    fn kind(&self) -> StateKind {
        match self {
            State::Stopped => StateKind::Stopped,
            State::Starting { .. } => StateKind::Starting,
            State::Running { .. } => StateKind::Running,
            State::Draining { .. } => StateKind::Draining,
            State::Stopping { .. } => StateKind::Stopping,
            State::Failed(_) => StateKind::Failed,
        }
    }

    /// Sets the cancel flag of a start under way (no retry after it).
    fn cancel_start(&self) {
        if let State::Starting { cancel, .. } = self {
            let _ = cancel.send(true);
        }
    }

    fn done(&self) -> Option<&watch::Receiver<bool>> {
        match self {
            State::Starting { done, .. } | State::Draining { done } | State::Stopping { done } => {
                Some(done)
            }
            _ => None,
        }
    }
}

struct Inner {
    state: State,
    in_flight: usize,
    idle_deadline: Option<Instant>,
    failures: u32,
    generation: u64,
    /// Stop as soon as the in-flight count reaches zero.
    drain: bool,
    last_error: Option<String>,
    /// Live resource subscriptions held on this instance.
    pins: usize,
    /// Reported reason of the stop `drain` arms.
    drain_reason: UnloadReason,
    /// The previous start failure, for the deterministic rule; cleared when
    /// a start succeeds.
    prev_start: Option<PrevStart>,
}

/// What the deterministic rule keeps of the previous start failure.
#[derive(Debug, Clone, Copy)]
struct PrevStart {
    signature: u64,
    /// Failed within [`DETERMINISTIC_WINDOW`] of its spawn.
    quick: bool,
}

/// One classified failed start attempt.
struct AttemptFailure {
    err: StartError,
    cause: String,
    signature: u64,
    quick: bool,
    /// Already recorded as the previous start failure (the first attempt of
    /// a start whose retry was abandoned).
    replay: bool,
}

impl AttemptFailure {
    fn prev(&self) -> PrevStart {
        PrevStart {
            signature: self.signature,
            quick: self.quick,
        }
    }

    /// The deterministic rule: a direct `config_error`, or the same
    /// signature as the previous start failure with both quick.
    fn deterministic(&self, prev: Option<PrevStart>) -> bool {
        if self.err.class == FailClass::ConfigError {
            return true;
        }
        self.err.class != FailClass::Auth
            && !self.replay
            && self.quick
            && prev.is_some_and(|p| p.quick && p.signature == self.signature)
    }
}

/// Test hook replacing the `initialize` exchange of HTTP connections, called
/// with the spawn count; lets paused-time tests script start outcomes.
#[cfg(test)]
type InitScript = Arc<
    dyn Fn(
            u64,
        )
            -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), StartError>> + Send>>
        + Send
        + Sync,
>;

/// One backend instance: at most one process at a time, started lazily and
/// unloaded when idle.
pub struct Instance {
    name: String,
    spec: BackendSpec,
    tuning: Tuning,
    events: Arc<dyn BackendEvents>,
    stderr: Arc<StderrRing>,
    inner: Mutex<Inner>,
    /// Spawn and call counts, state and start phase, shared with the
    /// connections for diagnostics views.
    counters: Arc<InstCounters>,
    tap: RwLock<Arc<DiagTap>>,
    spawn_hooks: Mutex<Vec<SpawnHook>>,
    lifecycle_hooks: Mutex<Vec<LifecycleHook>>,
    /// Scrub context and salt for cause lines, built on first use.
    scrub: OnceLock<(ScrubContext, Salt)>,
    /// Stderr ring position when the current process was spawned.
    proc_mark: AtomicU64,
    #[cfg(test)]
    script: Mutex<Option<InitScript>>,
}

/// Callback run each time an instance reaches `Running` on a new process,
/// with that process's lifecycle generation.
pub type SpawnHook = Arc<dyn Fn(u64) + Send + Sync>;

impl std::fmt::Debug for Instance {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Instance")
            .field("name", &self.name)
            .field("state", &self.state())
            .finish_non_exhaustive()
    }
}

enum Next {
    Wait(watch::Receiver<bool>),
    Start,
    Settle,
}

impl Instance {
    /// A stopped instance with default [`Tuning`].
    pub fn new(name: &str, spec: BackendSpec, events: Arc<dyn BackendEvents>) -> Arc<Self> {
        Self::with_tuning(name, spec, events, Tuning::default())
    }

    /// A stopped instance with explicit timing.
    pub fn with_tuning(
        name: &str,
        spec: BackendSpec,
        events: Arc<dyn BackendEvents>,
        tuning: Tuning,
    ) -> Arc<Self> {
        Arc::new(Self {
            name: name.to_owned(),
            spec,
            tuning,
            events,
            stderr: Arc::new(StderrRing::default()),
            inner: Mutex::new(Inner {
                state: State::Stopped,
                in_flight: 0,
                idle_deadline: None,
                failures: 0,
                generation: 0,
                drain: false,
                last_error: None,
                pins: 0,
                drain_reason: UnloadReason::Stop,
                prev_start: None,
            }),
            counters: Arc::new(InstCounters::default()),
            tap: RwLock::new(DiagTap::disabled()),
            spawn_hooks: Mutex::new(Vec::new()),
            lifecycle_hooks: Mutex::new(Vec::new()),
            scrub: OnceLock::new(),
            proc_mark: AtomicU64::new(0),
            #[cfg(test)]
            script: Mutex::new(None),
        })
    }

    /// Sets the diagnostics tap of this instance (the router makes one per
    /// instance; the default is a tap that is always off). Connections
    /// started afterwards use it.
    pub fn set_tap(&self, tap: Arc<DiagTap>) {
        *self.tap.write().unwrap_or_else(|e| e.into_inner()) = tap;
    }

    /// The diagnostics tap.
    pub fn tap(&self) -> Arc<DiagTap> {
        self.tap.read().unwrap_or_else(|e| e.into_inner()).clone()
    }

    fn tap_ref(&self) -> std::sync::RwLockReadGuard<'_, Arc<DiagTap>> {
        self.tap.read().unwrap_or_else(|e| e.into_inner())
    }

    /// Records a state change in the shared counters and the tap's
    /// transition ring. Call right after assigning `g.state`.
    fn trans(&self, g: &Inner, reason: &'static str) {
        let kind = g.state.kind();
        self.counters
            .state
            .store(u8::try_from(kind.idx()).unwrap_or(0), Ordering::Relaxed);
        self.counters
            .failures
            .store(u64::from(g.failures), Ordering::Relaxed);
        self.tap_ref()
            .on_transition(kind.name(), reason, g.in_flight);
    }

    fn view_locked(&self, g: &Inner) -> BackendView<'static> {
        let mut v = BackendView::new(g.state.kind().name(), g.generation);
        v.in_flight = g.in_flight as u64;
        v.calls_served = self.calls();
        v.restarts = self.spawn_count().saturating_sub(1);
        v.failures = u64::from(g.failures);
        v
    }

    /// Runs `f` with a view of this instance's backend state, handshake
    /// facts included when it is running. Allocates: call it only when the
    /// tap is enabled.
    pub fn with_view<R>(&self, f: impl FnOnce(&BackendView<'_>) -> R) -> R {
        let conn = self.running_conn();
        self.view_for(conn.as_deref(), None, f)
    }

    fn view_for<R>(
        &self,
        conn: Option<&Conn>,
        state: Option<&'static str>,
        f: impl FnOnce(&BackendView<'_>) -> R,
    ) -> R {
        let mut base = self.view_locked(&lock(&self.inner));
        if let Some(s) = state {
            base.state = s;
        }
        let Some(conn) = conn else { return f(&base) };
        let init = conn.init_result();
        let caps: Vec<&str> = init["capabilities"]
            .as_object()
            .map(|o| o.keys().map(String::as_str).collect())
            .unwrap_or_default();
        let mut v = base;
        v.uptime_ms = u64::try_from(conn.started().elapsed().as_millis()).unwrap_or(u64::MAX);
        v.pending = conn.pending_len() as u64;
        v.protocol = init["protocolVersion"].as_str();
        v.server_info = init["serverInfo"]["name"]
            .as_str()
            .map(|n| (n, init["serverInfo"]["version"].as_str()));
        v.caps = &caps;
        f(&v)
    }

    /// Runs `f` with the stderr tail (call only when the tap is enabled).
    pub fn with_stderr<R>(&self, f: impl FnOnce(&StderrView<'_>) -> R) -> R {
        let (total, lines, ts) = self.stderr.snapshot();
        f(&StderrView {
            total,
            lines: &lines,
            ts: &ts,
        })
    }

    /// Registers `hook`, run (outside the instance lock) on every process
    /// spawn and unload of this instance. Hooks must not block.
    pub fn on_lifecycle(&self, hook: impl Fn(&LifecycleEvent) + Send + Sync + 'static) {
        lock(&self.lifecycle_hooks).push(Arc::new(hook));
    }

    fn emit(&self, ev: LifecycleEvent) {
        let hooks = lock(&self.lifecycle_hooks).clone();
        for h in hooks {
            h(&ev);
        }
    }

    /// Registers `hook`, run (outside the instance lock) every time a new
    /// process of this instance is up and initialised, with its lifecycle
    /// generation, before callers waiting on the start resume. Hooks are
    /// kept for the life of the instance and must not block.
    pub fn on_spawn(&self, hook: impl Fn(u64) + Send + Sync + 'static) {
        lock(&self.spawn_hooks).push(Arc::new(hook));
    }

    /// Adds one resource-subscription pin. With the `keep-alive` policy a
    /// pinned instance is not unloaded at its idle TTL and is respawned
    /// eagerly after a crash.
    pub fn pin(&self) {
        lock(&self.inner).pins += 1;
    }

    /// Removes one pin; the idle timer restarts when the last goes.
    pub fn unpin(&self) {
        let g = &mut *lock(&self.inner);
        g.pins = g.pins.saturating_sub(1);
        if g.pins == 0 && g.in_flight == 0 {
            if let State::Running { idle, .. } = &g.state {
                let idle = idle.clone();
                g.idle_deadline = Some(Instant::now() + self.spec.idle_ttl);
                idle.notify_one();
            }
        }
    }

    /// Resource-subscription pins held.
    pub fn pins(&self) -> usize {
        lock(&self.inner).pins
    }

    fn keeps_alive(&self, g: &Inner) -> bool {
        g.pins > 0 && self.spec.subscriptions == SubscriptionPolicy::KeepAlive
    }

    /// Server name.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Launch spec.
    pub fn spec(&self) -> &BackendSpec {
        &self.spec
    }

    /// Current state.
    pub fn state(&self) -> StateKind {
        lock(&self.inner).state.kind()
    }

    /// Pid of the running process, if `Running`.
    pub fn pid(&self) -> Option<u32> {
        match &lock(&self.inner).state {
            State::Running { conn, .. } => conn.pid(),
            _ => None,
        }
    }

    /// Calls currently holding a [`CallGuard`].
    pub fn in_flight(&self) -> usize {
        lock(&self.inner).in_flight
    }

    /// Calls awaiting a backend response on the running process.
    pub fn pending_calls(&self) -> usize {
        match &lock(&self.inner).state {
            State::Running { conn, .. } => conn.pending_len(),
            _ => 0,
        }
    }

    /// Consecutive failures counted for backoff.
    pub fn failures(&self) -> u32 {
        lock(&self.inner).failures
    }

    /// Number of processes spawned so far.
    pub fn spawn_count(&self) -> u64 {
        self.counters.spawns.load(Ordering::Relaxed)
    }

    /// Last lines of backend stderr (across restarts).
    pub fn stderr_tail(&self) -> Vec<String> {
        self.stderr.lines()
    }

    /// Calls handed a [`CallGuard`] so far.
    pub fn calls(&self) -> u64 {
        self.counters.calls.load(Ordering::Relaxed)
    }

    /// The most recent start failure or crash, if any.
    pub fn last_error(&self) -> Option<String> {
        lock(&self.inner).last_error.clone()
    }

    /// The current failure (class, kind, scrubbed cause, time until the
    /// next start) while the instance is `Failed`; `None` otherwise.
    pub fn failure(&self) -> Option<FailureView> {
        match &lock(&self.inner).state {
            State::Failed(f) => Some(f.view(Instant::now())),
            _ => None,
        }
    }

    /// Starts the instance ahead of a call and waits until it runs. One
    /// start attempt: a backoff is honoured (the refusal is returned), a
    /// failure is returned and not retried here. A start under way is
    /// joined; a running instance is left as it is. The spawn is reported
    /// with `prewarm: true` and arms the idle timer like any other.
    pub async fn prewarm(self: &Arc<Self>) -> Result<(), CallError> {
        self.obtain(true).await.map(|_| ())
    }

    /// Unloads the instance when it is idle: `Running`, no call in flight
    /// and no pending backend request, not pinned by a subscription. The
    /// check and the move to `Draining` are one critical section, so a call
    /// racing it either holds a guard (and nothing is unloaded) or waits for
    /// the stop and starts a fresh process. Returns whether the unload began.
    pub fn unload_if_idle(self: &Arc<Self>, reason: UnloadReason) -> bool {
        let g = &mut *lock(&self.inner);
        let State::Running { conn, .. } = &g.state else {
            return false;
        };
        if g.in_flight != 0 || g.pins != 0 || conn.pending_len() != 0 {
            return false;
        }
        self.begin_stop(g, reason);
        true
    }

    /// Scrub context and salt for cause lines.
    fn scrubber(&self) -> &(ScrubContext, Salt) {
        self.scrub
            .get_or_init(|| (scrub_context(&self.spec), Salt::ephemeral()))
    }

    /// The scrubbed cause line of a failure: the backend's stderr since
    /// `mark` (stdio only), else `reason`.
    fn cause_line(&self, mark: u64, reason: &str) -> String {
        let lines = if self.spec.http.is_none() {
            self.stderr.lines_since(mark)
        } else {
            Vec::new()
        };
        let raw = pick_cause(&lines, reason);
        let (ctx, salt) = self.scrubber();
        one_line(raw, ctx, salt)
    }

    /// Installs a scripted `initialize` outcome for HTTP specs (tests).
    #[cfg(test)]
    fn set_script(&self, script: InitScript) {
        *lock(&self.script) = Some(script);
    }

    /// Time left before the idle unload, when `Running` with nothing in
    /// flight.
    pub fn idle_remaining(&self) -> Option<Duration> {
        let g = lock(&self.inner);
        match (&g.state, g.idle_deadline) {
            (State::Running { .. }, Some(d)) if g.in_flight == 0 => {
                Some(d.saturating_duration_since(Instant::now()))
            }
            _ => None,
        }
    }

    /// The live connection, if `Running` (for status: pids, memory).
    pub fn running_conn(&self) -> Option<Arc<Conn>> {
        match &lock(&self.inner).state {
            State::Running { conn, .. } => Some(conn.clone()),
            _ => None,
        }
    }

    /// Unloads the backend once no call is in flight, waiting at most
    /// `timeout` before stopping it like [`shutdown`](Instance::shutdown)
    /// (which fails the calls still running). Calls arriving meanwhile are
    /// served; a later call starts a fresh process as usual.
    pub async fn drain(self: &Arc<Self>, timeout: Duration) {
        self.drain_for(timeout, UnloadReason::Stop).await;
    }

    /// [`drain`](Instance::drain), reporting `reason` for the unload.
    pub async fn drain_for(self: &Arc<Self>, timeout: Duration, reason: UnloadReason) {
        let graceful = tokio::time::timeout(timeout, async {
            loop {
                let done = {
                    let g = &mut *lock(&self.inner);
                    match &g.state {
                        State::Stopped | State::Failed(_) => return,
                        State::Running { .. } if g.in_flight == 0 => {
                            Some(self.begin_stop(g, reason))
                        }
                        State::Running { .. } => {
                            // `release` begins the stop when the count hits zero.
                            g.drain = true;
                            g.drain_reason = reason;
                            None
                        }
                        s => {
                            // No transparent start retry for an instance
                            // that is going away.
                            s.cancel_start();
                            s.done().cloned()
                        }
                    }
                };
                match done {
                    Some(mut done) => {
                        if done.wait_for(|d| *d).await.is_err() {
                            self.abandon(&done);
                        }
                    }
                    None => tokio::time::sleep(Duration::from_millis(20)).await,
                }
            }
        })
        .await;
        if graceful.is_err() {
            lock(&self.inner).drain = false;
            self.shutdown_for(reason).await;
        }
    }

    /// Gets a running connection for one call, starting the backend if needed.
    /// The returned guard counts as in flight until dropped.
    pub async fn acquire(self: &Arc<Self>) -> Result<CallGuard, CallError> {
        // `obtain(false)` always hands out a guard on success.
        self.obtain(false)
            .await?
            .ok_or_else(|| CallError::Unavailable("no connection".into()))
    }

    /// [`acquire`](Self::acquire) (`prewarm == false`, returns a guard) or
    /// [`prewarm`](Self::prewarm) (returns `None` once running).
    async fn obtain(self: &Arc<Self>, prewarm: bool) -> Result<Option<CallGuard>, CallError> {
        // Set once this caller began or joined a start: if that start
        // fails, its failure is the answer, whatever wait the class has
        // (`http_auth` has none), so one caller never starts twice.
        let mut joined_start = false;
        loop {
            let done = {
                let g = &mut *lock(&self.inner);
                let next = match &g.state {
                    // The connection has failed its calls but the monitor
                    // has not recorded the crash yet: wait for it.
                    State::Running { conn, .. } if conn.is_closed() => Next::Settle,
                    State::Running { .. } if prewarm => return Ok(None),
                    State::Running { conn, .. } => {
                        let conn = conn.clone();
                        g.in_flight += 1;
                        g.idle_deadline = None;
                        self.counters.calls.fetch_add(1, Ordering::Relaxed);
                        return Ok(Some(CallGuard {
                            inst: self.clone(),
                            conn,
                        }));
                    }
                    State::Failed(f) => {
                        let now = Instant::now();
                        if joined_start {
                            return Err(f.refusal(now));
                        }
                        if now < f.until {
                            let err = f.refusal(now);
                            let tap = self.tap_ref();
                            if tap.enabled() {
                                tap.on_backoff_rejected(&self.view_locked(g));
                            }
                            return Err(err);
                        }
                        Next::Start
                    }
                    State::Stopped => Next::Start,
                    s => Next::Wait(s.done().cloned().expect("transitional state")),
                };
                match next {
                    Next::Wait(rx) => {
                        match g.state {
                            State::Draining { .. } | State::Stopping { .. } => {
                                let tap = self.tap_ref();
                                if tap.enabled() {
                                    tap.on_race_unload("acquire", &self.view_locked(g));
                                }
                            }
                            State::Starting { .. } => joined_start = true,
                            _ => {}
                        }
                        Some(rx)
                    }
                    Next::Settle => None,
                    // Same critical section as the decision: one start only.
                    Next::Start => {
                        joined_start = true;
                        Some(self.begin_start(g, prewarm))
                    }
                }
            };
            let Some(mut done) = done else {
                tokio::time::sleep(Duration::from_millis(5)).await;
                continue;
            };
            if done.wait_for(|d| *d).await.is_err() {
                self.abandon(&done);
            }
        }
    }

    /// Stops the backend now (fails calls still in flight) and waits until
    /// it is `Stopped` or `Failed`. Used on broker shutdown.
    pub async fn shutdown(self: &Arc<Self>) {
        self.shutdown_for(UnloadReason::Stop).await;
    }

    /// [`shutdown`](Instance::shutdown), reporting `reason` for the unload.
    pub async fn shutdown_for(self: &Arc<Self>, reason: UnloadReason) {
        loop {
            let mut done = {
                let g = &mut *lock(&self.inner);
                match &g.state {
                    State::Stopped | State::Failed(_) => return,
                    State::Running { .. } => self.begin_stop(g, reason),
                    s => {
                        // A transparent start retry under way is abandoned:
                        // the shutdown wins.
                        s.cancel_start();
                        s.done().cloned().expect("transitional state")
                    }
                }
            };
            if done.wait_for(|d| *d).await.is_err() {
                self.abandon(&done);
            }
        }
    }

    /// A lifecycle task vanished without signalling (runtime shutdown or a
    /// panic): mark the instance failed so waiters do not spin.
    fn abandon(&self, done: &watch::Receiver<bool>) {
        let g = &mut *lock(&self.inner);
        if g.state.done().is_some_and(|d| d.same_channel(done)) {
            const WHY: &str = "lifecycle task ended unexpectedly";
            g.state = State::Failed(Box::new(Failure {
                class: FailClass::InitError,
                kind: kind::INIT_ERROR,
                cause: WHY.into(),
                until: Instant::now(),
                signature: signature(FailClass::InitError, None, WHY),
            }));
            self.trans(g, "abandoned");
        }
    }

    fn begin_start(self: &Arc<Self>, g: &mut Inner, prewarm: bool) -> watch::Receiver<bool> {
        g.generation += 1;
        let generation = g.generation;
        let (tx, rx) = watch::channel(false);
        let (cancel, cancel_rx) = watch::channel(false);
        g.state = State::Starting {
            done: rx.clone(),
            cancel: Arc::new(cancel),
        };
        self.trans(g, if prewarm { "prewarm" } else { "call" });
        self.counters.spawns.fetch_add(1, Ordering::Relaxed);
        self.counters.reset_phase();
        tokio::spawn(self.clone().run_start(generation, tx, cancel_rx, prewarm));
        rx
    }

    /// One spawn plus `initialize`, bounded by the start timeout.
    async fn attempt(&self, generation: u64) -> Result<Arc<Conn>, StartError> {
        let tap = self.tap();
        let start = async {
            let conn = if self.spec.http.is_some() {
                let c = HttpConn::new(&self.name, generation, &self.spec, self.events.clone())
                    .map_err(|e| {
                        // An unusable header in the configuration: retrying
                        // cannot help.
                        StartError::new(FailClass::ConfigError, kind::INIT_ERROR, e.clone())
                            .reason(e)
                    })?;
                c.set_diag(tap.clone());
                Conn::Http(c)
            } else {
                match StdioConn::spawn(
                    &self.name,
                    generation,
                    &self.spec,
                    self.events.clone(),
                    self.stderr.clone(),
                    tap.clone(),
                    self.counters.clone(),
                ) {
                    Ok(c) => Conn::Stdio(Box::new(c)),
                    Err(e) => {
                        if tap.enabled() {
                            let cmd = self.spec.command.to_ascii_lowercase();
                            let shim = cmd.ends_with(".cmd") || cmd.ends_with(".bat");
                            self.view_for(None, Some("starting"), |v| {
                                tap.on_spawn_failed(e.kind(), shim, v);
                            });
                        }
                        return Err(self.spawn_error(&e));
                    }
                }
            };
            let conn = Arc::new(conn);
            #[cfg(test)]
            {
                let script = lock(&self.script).clone();
                if let Some(script) = script {
                    script(self.counters.spawns.load(Ordering::Relaxed)).await?;
                    return Ok(conn);
                }
            }
            if let Err(mut e) = conn.initialize().await {
                // The process went away before answering: an exit, not a
                // timeout or a protocol error.
                if let Conn::Stdio(c) = &*conn {
                    if *c.closed().borrow() {
                        let exit = c.exit_info_wait(EXIT_DRAIN * 3).await;
                        // Let stderr drain so the cause line is complete.
                        c.stderr_drained(EXIT_DRAIN).await;
                        if e.class == FailClass::StartExit {
                            e.exit_code = exit.and_then(|x| x.code);
                            if let Some(x) = exit {
                                e.reason = Some(x.describe());
                            }
                        }
                        if tap.enabled() {
                            let ev = ExitView {
                                code: exit.and_then(|x| x.code),
                                signal: exit.and_then(|x| x.signal),
                            };
                            self.view_for(Some(&conn), Some("starting"), |v| {
                                self.with_stderr(|s| tap.on_exit(ev, v, Some(s)));
                            });
                        }
                    }
                }
                return Err(e);
            }
            Ok::<_, StartError>(conn)
        };
        match tokio::time::timeout(self.spec.start_timeout, start).await {
            Ok(r) => r,
            Err(_) => {
                let phase = self.counters.phase();
                if tap.enabled() && self.spec.http.is_none() {
                    self.view_for(None, Some("starting"), |v| {
                        self.with_stderr(|s| tap.on_init_timeout(phase, v, Some(s)));
                    });
                }
                let silent =
                    self.spec.http.is_none() && matches!(phase, Phase::Spawned | Phase::InitSent);
                let (k, reason) = if silent {
                    (kind::INIT_NO_OUTPUT, "no output before the start timeout")
                } else {
                    (
                        kind::INIT_TIMEOUT,
                        "no initialize answer before the start timeout",
                    )
                };
                Err(StartError::new(
                    FailClass::StartTimeout,
                    k,
                    format!(
                        "start timed out after {} ms",
                        self.spec.start_timeout.as_millis()
                    ),
                )
                .reason(reason))
            }
        }
    }

    /// Classifies a failed spawn: a missing or non-executable program is a
    /// `config_error` at once.
    fn spawn_error(&self, e: &std::io::Error) -> StartError {
        let base = launcher_basename(&self.spec.command);
        let (class, reason) = match e.kind() {
            std::io::ErrorKind::NotFound => (
                FailClass::ConfigError,
                format!("program not found: {}", base.as_str()),
            ),
            std::io::ErrorKind::PermissionDenied => (
                FailClass::ConfigError,
                format!("program not executable: {}", base.as_str()),
            ),
            k => (FailClass::SpawnFailed, format!("spawn failed: {k}")),
        };
        StartError::new(class, kind::SPAWN_FAILED, format!("spawn failed: {e}")).reason(reason)
    }

    /// Classifies one failed attempt started at `t0` with stderr at `mark`.
    fn attempt_failure(&self, err: StartError, mark: u64, t0: Instant) -> AttemptFailure {
        let reason = err.reason.clone().unwrap_or_else(|| err.message.clone());
        let cause = self.cause_line(mark, &reason);
        AttemptFailure {
            signature: signature(err.class, err.exit_code, &cause),
            quick: t0.elapsed() < DETERMINISTIC_WINDOW,
            err,
            cause,
            replay: false,
        }
    }

    async fn run_start(
        self: Arc<Self>,
        mut generation: u64,
        done: watch::Sender<bool>,
        mut cancel: watch::Receiver<bool>,
        prewarm: bool,
    ) {
        let t0 = Instant::now();
        // The first attempt's failure while its transparent retry runs.
        let mut first: Option<AttemptFailure> = None;
        let res: Result<Arc<Conn>, AttemptFailure> = loop {
            let mark = self.stderr.total();
            self.proc_mark.store(mark, Ordering::Relaxed);
            let a0 = Instant::now();
            let out = if first.is_some() {
                // A shutdown during the retry wins (also when the sender
                // is gone: the state left `Starting`).
                tokio::select! {
                    biased;
                    _ = cancel.wait_for(|c| *c) => None,
                    r = self.attempt(generation) => Some(r),
                }
            } else {
                Some(self.attempt(generation).await)
            };
            let err = match out {
                Some(Ok(conn)) => break Ok(conn),
                Some(Err(e)) => e,
                None => break Err(first.take().expect("retry under way")),
            };
            let failed = self.attempt_failure(err, mark, a0);
            if first.is_some() {
                break Err(failed);
            }
            // The transparent retry: a first failed start (failures was 0)
            // that timed out, exited or failed its handshake, unless it is
            // already deterministic or a shutdown asked to stop.
            let retry = {
                let g = &mut *lock(&self.inner);
                let current =
                    g.generation == generation && matches!(g.state, State::Starting { .. });
                let ok = current
                    && !*cancel.borrow()
                    && failed.err.class.retried_once()
                    && g.failures == 0
                    && !failed.deterministic(g.prev_start);
                if ok {
                    g.prev_start = Some(failed.prev());
                    g.last_error = Some(failed.err.message.clone());
                    // Every spawn gets its own generation.
                    g.generation += 1;
                    generation = g.generation;
                    self.counters.spawns.fetch_add(1, Ordering::Relaxed);
                    self.counters.reset_phase();
                    self.trans(g, "start_retry");
                }
                ok
            };
            if !retry {
                break Err(failed);
            }
            tracing::info!(
                server = %self.name,
                class = failed.err.class.as_str(),
                "backend start failed, retrying once"
            );
            first = Some(AttemptFailure {
                replay: true,
                ..failed
            });
        };
        let mut spawned = None;
        let leftover = {
            let g = &mut *lock(&self.inner);
            let current = g.generation == generation && matches!(g.state, State::Starting { .. });
            match res {
                Ok(conn) if current => {
                    let idle = Arc::new(Notify::new());
                    g.state = State::Running {
                        conn: conn.clone(),
                        idle: idle.clone(),
                    };
                    g.prev_start = None;
                    self.trans(g, "started");
                    let weak = Arc::downgrade(&self);
                    tokio::spawn(monitor(weak.clone(), generation, conn.closed()));
                    tokio::spawn(idle_task(weak, generation, idle.clone()));
                    if g.in_flight == 0 {
                        g.idle_deadline = Some(Instant::now() + self.spec.idle_ttl);
                        idle.notify_one();
                    }
                    tracing::info!(server = %self.name, pid = ?conn.pid(), "backend running");
                    spawned = Some(generation);
                    None
                }
                Ok(conn) => Some(conn),
                Err(failed) => {
                    let class = if failed.deterministic(g.prev_start) {
                        FailClass::ConfigError
                    } else {
                        failed.err.class
                    };
                    let out = start_outcome(&self.tuning, g.failures, class);
                    g.failures = out.failures;
                    if !failed.replay && failed.err.class != FailClass::Auth {
                        g.prev_start = Some(failed.prev());
                    }
                    tracing::warn!(
                        server = %self.name,
                        error = %failed.err.message,
                        class = class.as_str(),
                        backoff_ms = out.wait.as_millis() as u64,
                        "backend start failed"
                    );
                    g.last_error = Some(failed.err.message);
                    if current {
                        g.state = State::Failed(Box::new(Failure {
                            class,
                            kind: failed.err.kind,
                            cause: failed.cause,
                            until: Instant::now() + out.wait,
                            signature: failed.signature,
                        }));
                        self.trans(g, "start_failed");
                    } else {
                        self.counters
                            .failures
                            .store(u64::from(g.failures), Ordering::Relaxed);
                    }
                    None
                }
            }
        };
        if let Some(conn) = leftover {
            conn.shutdown(Duration::ZERO).await;
        }
        if let Some(generation) = spawned {
            self.emit(LifecycleEvent::Spawned {
                generation,
                startup: t0.elapsed(),
                prewarm,
            });
            let hooks = lock(&self.spawn_hooks).clone();
            for hook in hooks {
                hook(generation);
            }
        }
        let _ = done.send(true);
    }

    /// `Running -> Draining`; caller holds the lock and has checked the state.
    fn begin_stop(self: &Arc<Self>, g: &mut Inner, reason: UnloadReason) -> watch::Receiver<bool> {
        let State::Running { conn, idle } = std::mem::replace(&mut g.state, State::Stopped) else {
            unreachable!("begin_stop outside Running");
        };
        idle.notify_one();
        let (tx, rx) = watch::channel(false);
        g.state = State::Draining { done: rx.clone() };
        self.trans(g, reason.as_str());
        g.idle_deadline = None;
        g.drain = false;
        tokio::spawn(self.clone().run_stop(g.generation, conn, tx, reason));
        rx
    }

    async fn run_stop(
        self: Arc<Self>,
        generation: u64,
        conn: Arc<Conn>,
        done: watch::Sender<bool>,
        reason: UnloadReason,
    ) {
        let uptime = conn.started().elapsed();
        {
            let g = &mut *lock(&self.inner);
            if g.generation == generation {
                if let State::Draining { done } = &g.state {
                    g.state = State::Stopping { done: done.clone() };
                    self.trans(g, "stop");
                }
            }
        }
        tracing::info!(server = %self.name, pid = ?conn.pid(), "unloading backend");
        conn.shutdown(self.tuning.stop_grace).await;
        {
            let g = &mut *lock(&self.inner);
            if g.generation == generation && matches!(g.state, State::Stopping { .. }) {
                g.state = State::Stopped;
                if conn.started().elapsed() >= self.tuning.healthy_reset {
                    g.failures = 0;
                }
                self.trans(g, "stopped");
            }
        }
        self.emit(LifecycleEvent::Unloaded {
            generation,
            reason,
            uptime,
            exit: stdio_exit(&conn),
        });
        let _ = done.send(true);
    }

    /// Idle check; returns true when the idle task should exit.
    fn try_idle_unload(self: &Arc<Self>, generation: u64) -> bool {
        let g = &mut *lock(&self.inner);
        if g.generation != generation || !matches!(g.state, State::Running { .. }) {
            return true;
        }
        let expired = g.idle_deadline.is_some_and(|d| Instant::now() >= d);
        if g.in_flight != 0 || !expired {
            return false;
        }
        // Checked in the same critical section: a subscription pinned the
        // instance (keep-alive policy). Re-arm instead of unloading.
        if self.keeps_alive(g) {
            g.idle_deadline = Some(Instant::now() + self.spec.idle_ttl);
            return false;
        }
        // The atomic step: still Running, nothing in flight, deadline passed.
        self.begin_stop(g, UnloadReason::Idle);
        true
    }

    fn idle_deadline(&self, generation: u64) -> Option<Option<Instant>> {
        let g = lock(&self.inner);
        if g.generation != generation || !matches!(g.state, State::Running { .. }) {
            return None;
        }
        Some(g.idle_deadline)
    }

    fn running_conn_gen(&self, generation: u64) -> Option<Arc<Conn>> {
        let g = lock(&self.inner);
        match &g.state {
            State::Running { conn, .. } if g.generation == generation => Some(conn.clone()),
            _ => None,
        }
    }

    fn on_closed(self: &Arc<Self>, generation: u64, exit: Option<ExitInfo>) {
        let eager;
        // Built before taking the lock (scrubbing allocates); dropped when
        // the event turns out to be stale.
        let reason = match (exit, self.spec.http.is_some()) {
            (_, true) => "upstream connection lost".to_owned(),
            (Some(e), false) => e.describe(),
            (None, false) => "backend exited unexpectedly".to_owned(),
        };
        let cause = self.cause_line(self.proc_mark.load(Ordering::Relaxed), &reason);
        let conn = {
            let g = &mut *lock(&self.inner);
            if g.generation != generation || !matches!(g.state, State::Running { .. }) {
                return;
            }
            let State::Running { conn, idle } = std::mem::replace(&mut g.state, State::Stopped)
            else {
                return;
            };
            idle.notify_one();
            if conn.started().elapsed() >= self.tuning.healthy_reset {
                g.failures = 0;
            }
            // First crash after a healthy run: no wait; repeated: backoff.
            let out = crash_outcome(&self.tuning, g.failures);
            g.failures = out.failures;
            let wait = out.wait;
            g.idle_deadline = None;
            g.drain = false;
            let error = exit.map_or_else(
                || "backend exited unexpectedly".to_owned(),
                |e| e.describe(),
            );
            g.last_error = Some(error);
            g.state = State::Failed(Box::new(Failure {
                class: FailClass::Crash,
                kind: kind::EXIT_UNEXPECTED,
                signature: signature(FailClass::Crash, exit.and_then(|e| e.code), &cause),
                cause,
                until: Instant::now() + wait,
            }));
            self.trans(g, "crash");
            tracing::warn!(server = %self.name, pid = ?conn.pid(), backoff_ms = wait.as_millis() as u64, "backend crashed");
            eager = self.keeps_alive(g);
            conn
        };
        {
            let tap = self.tap();
            if tap.enabled() {
                let ev = ExitView {
                    code: exit.and_then(|x| x.code),
                    signal: exit.and_then(|x| x.signal),
                };
                self.view_for(Some(&conn), Some("running"), |v| {
                    self.with_stderr(|s| tap.on_exit(ev, v, Some(s)));
                });
            }
        }
        self.emit(LifecycleEvent::Unloaded {
            generation,
            reason: UnloadReason::Crash,
            uptime: conn.started().elapsed(),
            exit,
        });
        // Reap whatever is left of the tree (grandchildren).
        tokio::spawn(async move { conn.shutdown(Duration::ZERO).await });
        if eager {
            tokio::spawn(respawn_pinned(Arc::downgrade(self)));
        }
    }

    fn release(self: &Arc<Self>, conn: &Conn) {
        let g = &mut *lock(&self.inner);
        g.in_flight = g.in_flight.saturating_sub(1);
        if g.in_flight != 0 || g.generation != conn.generation() {
            return;
        }
        if g.drain && matches!(g.state, State::Running { .. }) {
            let reason = g.drain_reason;
            self.begin_stop(g, reason);
            return;
        }
        if let State::Running { idle, .. } = &g.state {
            let idle = idle.clone();
            g.idle_deadline = Some(Instant::now() + self.spec.idle_ttl);
            idle.notify_one();
        }
    }
}

/// Restarts a crashed instance that holds subscriptions (keep-alive), after
/// each backoff, until it runs again or nothing pins it any more. The spawn
/// hooks then replay the subscriptions. In `http_auth` (no wait of its own)
/// and `config_error` it waits at least `backoff_max` between attempts so it
/// cannot spin.
async fn respawn_pinned(inst: Weak<Instance>) {
    loop {
        let wait = {
            let Some(i) = inst.upgrade() else { return };
            let g = lock(&i.inner);
            if !i.keeps_alive(&g) {
                return;
            }
            match &g.state {
                State::Failed(f) => {
                    let left = f.until.saturating_duration_since(Instant::now());
                    if matches!(f.class, FailClass::Auth | FailClass::ConfigError) {
                        left.max(i.tuning.backoff_max)
                    } else {
                        left
                    }
                }
                State::Stopped => Duration::ZERO,
                // Running, or a start / stop is under way.
                _ => return,
            }
        };
        tokio::time::sleep(wait).await;
        let Some(i) = inst.upgrade() else { return };
        if !i.keeps_alive(&lock(&i.inner)) {
            return;
        }
        match i.acquire().await {
            Ok(guard) => {
                tracing::info!(server = %i.name, "pinned backend respawned");
                drop(guard);
                return;
            }
            Err(e) => {
                tracing::debug!(server = %i.name, error = %e, "pinned backend respawn failed");
                // Back to `Failed` with a longer backoff; loop.
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }
    }
}

async fn monitor(inst: Weak<Instance>, generation: u64, mut closed: watch::Receiver<bool>) {
    let _ = closed.wait_for(|c| *c).await;
    let Some(inst) = inst.upgrade() else { return };
    // The stdout EOF can arrive a moment before the exit status is reaped.
    let conn = inst.running_conn_gen(generation);
    let exit = match conn.as_deref() {
        Some(Conn::Stdio(c)) => c.exit_info_wait(EXIT_DRAIN).await,
        _ => None,
    };
    inst.on_closed(generation, exit);
}

/// Exit status of a stdio connection's root process, if it has ended.
fn stdio_exit(conn: &Conn) -> Option<ExitInfo> {
    match conn {
        Conn::Stdio(c) => c.exit_info(),
        Conn::Http(_) => None,
    }
}

async fn idle_task(inst: Weak<Instance>, generation: u64, idle: Arc<Notify>) {
    loop {
        let Some(deadline) = inst.upgrade().and_then(|i| i.idle_deadline(generation)) else {
            return;
        };
        match deadline {
            None => idle.notified().await,
            Some(d) => {
                tokio::select! {
                    _ = tokio::time::sleep_until(d) => {
                        let Some(i) = inst.upgrade() else { return };
                        if i.try_idle_unload(generation) {
                            return;
                        }
                    }
                    _ = idle.notified() => {}
                }
            }
        }
    }
}

/// An in-flight call on a running backend. Dropping it ends the call's
/// claim on the instance (and may arm the idle timer).
pub struct CallGuard {
    inst: Arc<Instance>,
    conn: Arc<Conn>,
}

impl std::fmt::Debug for CallGuard {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CallGuard")
            .field("server", &self.inst.name)
            .field("pid", &self.conn.pid())
            .finish()
    }
}

impl CallGuard {
    /// The connection this call uses.
    pub fn conn(&self) -> &Arc<Conn> {
        &self.conn
    }

    /// The instance this call runs on.
    pub fn instance(&self) -> &Arc<Instance> {
        &self.inst
    }
}

impl Drop for CallGuard {
    fn drop(&mut self) {
        self.inst.release(&self.conn);
    }
}

#[cfg(test)]
mod tests {
    use super::super::failure::CONFIG_RECHECK;
    use super::super::NoEvents;
    use super::*;

    #[test]
    fn backoff_doubles_and_caps() {
        let t = Tuning::default();
        let secs: Vec<u64> = (1..=8).map(|f| t.backoff(f).as_secs()).collect();
        assert_eq!(secs, [1, 2, 4, 8, 16, 32, 60, 60]);
        assert_eq!(t.backoff(u32::MAX), Duration::from_secs(60));
    }

    /// Scripted outcome of one start attempt (paused-time tests).
    #[derive(Clone)]
    enum Step {
        Ok,
        Fail(StartError),
        /// Never answers (the start timeout decides).
        Hang,
        /// Fails after this long (outside the deterministic window).
        SlowFail(Duration, StartError),
    }

    const START: Duration = Duration::from_secs(20);
    const HOUR: Duration = Duration::from_secs(3600);

    fn tuning() -> Tuning {
        Tuning {
            backoff_max: Duration::from_secs(5),
            ..Tuning::default()
        }
    }

    /// An HTTP instance whose `initialize` is replaced by `steps(spawn)`;
    /// no network traffic happens.
    fn scripted(steps: impl Fn(u64) -> Step + Send + Sync + 'static) -> Arc<Instance> {
        let spec = BackendSpec::http("http://127.0.0.1:9/mcp")
            .start_timeout(START)
            .idle_ttl(HOUR);
        let inst = Instance::with_tuning("t", spec, Arc::new(NoEvents), tuning());
        let steps = Arc::new(steps);
        inst.set_script(Arc::new(move |n| {
            let step = steps(n);
            Box::pin(async move {
                match step {
                    Step::Ok => Ok(()),
                    Step::Fail(e) => Err(e),
                    Step::Hang => {
                        tokio::time::sleep(HOUR * 10).await;
                        Ok(())
                    }
                    Step::SlowFail(d, e) => {
                        tokio::time::sleep(d).await;
                        Err(e)
                    }
                }
            })
        }));
        inst
    }

    fn exit_err() -> StartError {
        StartError::new(
            FailClass::StartExit,
            kind::EXIT_UNEXPECTED,
            "backend connection closed",
        )
        .reason("Error: Cannot find module 'example-missing'")
    }

    fn http_err() -> StartError {
        StartError::new(
            FailClass::Http,
            kind::CONNECT_FAILED,
            "backend unavailable: upstream connection failed",
        )
        .reason("upstream connection failed")
    }

    fn auth_err() -> StartError {
        StartError::new(
            FailClass::Auth,
            kind::HTTP_AUTH,
            "backend unavailable: upstream rejected the request (HTTP 401/403)",
        )
        .reason("upstream answered HTTP 401")
    }

    /// Spawned events seen, as `(generation, prewarm)`.
    fn spawned_events(inst: &Arc<Instance>) -> Arc<Mutex<Vec<(u64, bool)>>> {
        let seen = Arc::new(Mutex::new(Vec::new()));
        let s = seen.clone();
        inst.on_lifecycle(move |ev| {
            if let LifecycleEvent::Spawned {
                generation,
                prewarm,
                ..
            } = ev
            {
                lock(&s).push((*generation, *prewarm));
            }
        });
        seen
    }

    /// Makes the running HTTP connection report itself closed (a crash) and
    /// waits until the monitor moved the instance to `Failed`.
    async fn crash(inst: &Arc<Instance>) {
        let conn = inst.running_conn().expect("running");
        let Conn::Http(c) = &*conn else {
            panic!("http conn")
        };
        c.mark_closed();
        settle(inst, StateKind::Failed).await;
    }

    /// A call that arrives after the connection closed, but before the monitor
    /// recorded the crash, must not be handed the dead connection.
    #[tokio::test]
    async fn closed_connection_is_not_handed_out() {
        let inst = scripted(|_| Step::Ok);
        drop(inst.acquire().await.expect("first start"));
        let dead = inst.running_conn().expect("running");
        let Conn::Http(c) = &*dead else {
            panic!("http conn")
        };
        // No await between these two: the monitor has not run yet.
        c.mark_closed();
        let guard = inst.acquire().await.expect("restarted");
        let fresh = inst.running_conn().expect("running");
        assert!(!Arc::ptr_eq(&dead, &fresh));
        drop(guard);
    }

    async fn settle(inst: &Arc<Instance>, want: StateKind) {
        for _ in 0..200 {
            if inst.state() == want {
                return;
            }
            tokio::task::yield_now().await;
        }
        panic!("state {:?}, wanted {want:?}", inst.state());
    }

    fn view(inst: &Instance) -> FailureView {
        inst.failure().expect("failed")
    }

    fn signature_of(inst: &Instance) -> u64 {
        match &lock(&inst.inner).state {
            State::Failed(f) => f.signature,
            _ => panic!("not failed"),
        }
    }

    /// Row 1 and 2: the first crash after a healthy run restarts at once; a
    /// repeated crash backs off by `backoff(failures - 1)`; a run longer
    /// than `healthy_reset` resets the count.
    #[tokio::test(start_paused = true)]
    async fn crash_first_restarts_at_once_repeated_backs_off() {
        let inst = scripted(|_| Step::Ok);
        drop(inst.acquire().await.unwrap());
        crash(&inst).await;
        assert_eq!(inst.failures(), 1);
        let v = view(&inst);
        assert_eq!(v.class, FailClass::Crash);
        assert_eq!(v.kind, kind::EXIT_UNEXPECTED);
        assert_eq!(v.cause, "upstream connection lost");
        assert_eq!(v.retry_in, Some(Duration::ZERO));
        // The next call restarts at once.
        drop(inst.acquire().await.unwrap());
        assert_eq!(inst.spawn_count(), 2);

        // Second crash soon after: backoff(1) = 1 s, refused meanwhile.
        crash(&inst).await;
        assert_eq!(inst.failures(), 2);
        assert_eq!(view(&inst).retry_in, Some(Duration::from_secs(1)));
        let e = inst.acquire().await.unwrap_err().to_string();
        assert_eq!(
            e,
            "backend unavailable: exit_unexpected: upstream connection lost; retry in 1 s"
        );
        assert_eq!(inst.spawn_count(), 2);
        tokio::time::advance(Duration::from_secs(1)).await;
        drop(inst.acquire().await.unwrap());
        assert_eq!(inst.spawn_count(), 3);

        // Third crash: backoff(2) = 2 s.
        crash(&inst).await;
        assert_eq!(inst.failures(), 3);
        assert_eq!(view(&inst).retry_in, Some(Duration::from_secs(2)));
        tokio::time::advance(Duration::from_secs(2)).await;
        drop(inst.acquire().await.unwrap());

        // A healthy run resets the count: zero wait again.
        tokio::time::advance(tuning().healthy_reset).await;
        crash(&inst).await;
        assert_eq!(inst.failures(), 1);
        assert_eq!(view(&inst).retry_in, Some(Duration::ZERO));
        assert!(signature_of(&inst) != 0);
    }

    /// Row 3: `Http` (no transparent retry) backs off by `backoff(failures)`
    /// with the 5.3 text; calls in the backoff fail fast.
    #[tokio::test(start_paused = true)]
    async fn http_failure_backs_off_as_before() {
        let inst = scripted(|_| Step::SlowFail(Duration::from_secs(11), http_err()));
        let e = inst.acquire().await.unwrap_err().to_string();
        assert_eq!(
            e,
            "backend unavailable: connect_failed: upstream connection failed; retry in 1 s"
        );
        assert_eq!((inst.spawn_count(), inst.failures()), (1, 1));
        assert_eq!(view(&inst).class, FailClass::Http);
        assert!(inst.acquire().await.is_err());
        assert_eq!(inst.spawn_count(), 1, "fail fast in the backoff");
        tokio::time::advance(Duration::from_secs(1)).await;
        let e = inst.acquire().await.unwrap_err().to_string();
        assert!(e.ends_with("; retry in 2 s"), "{e}");
        assert_eq!((inst.spawn_count(), inst.failures()), (2, 2));
    }

    /// Row 3 for the retried classes: the first failed start is retried once
    /// (callers see one start, at most twice the start timeout); later ones
    /// back off by `backoff(failures)`. Slow failures are not deterministic.
    #[tokio::test(start_paused = true)]
    async fn start_timeout_retries_once_then_backs_off() {
        let spec = BackendSpec::http("http://127.0.0.1:9/mcp")
            .start_timeout(Duration::from_secs(11))
            .idle_ttl(HOUR);
        let inst = Instance::with_tuning("t", spec, Arc::new(NoEvents), tuning());
        inst.set_script(Arc::new(|_| {
            Box::pin(async {
                tokio::time::sleep(HOUR).await;
                Ok(())
            })
        }));
        let t0 = Instant::now();
        let e = inst.acquire().await.unwrap_err().to_string();
        assert_eq!(t0.elapsed(), Duration::from_secs(22), "two attempts");
        assert_eq!(
            e,
            "backend unavailable: init_timeout: no initialize answer before the start timeout; \
             retry in 1 s"
        );
        assert_eq!((inst.spawn_count(), inst.failures()), (2, 1));
        assert_eq!(view(&inst).class, FailClass::StartTimeout);
        assert_eq!(
            inst.last_error().as_deref(),
            Some("start timed out after 11000 ms")
        );
        // failures > 0: no second transparent retry.
        tokio::time::advance(Duration::from_secs(1)).await;
        let t1 = Instant::now();
        let e = inst.acquire().await.unwrap_err().to_string();
        assert_eq!(t1.elapsed(), Duration::from_secs(11), "one attempt");
        assert!(e.ends_with("; retry in 2 s"), "{e}");
        assert_eq!((inst.spawn_count(), inst.failures()), (3, 2));
    }

    /// Row 3, `InitError` and `StartExit` slow failures: same table entry.
    #[tokio::test(start_paused = true)]
    async fn init_error_and_start_exit_back_off_after_the_retry() {
        for err in [
            StartError::new(FailClass::InitError, kind::INIT_ERROR, "initialize failed")
                .reason("initialize failed: bad"),
            exit_err(),
        ] {
            let class = err.class;
            let inst = scripted(move |_| Step::SlowFail(Duration::from_secs(11), err.clone()));
            assert!(inst.acquire().await.is_err());
            assert_eq!((inst.spawn_count(), inst.failures()), (2, 1), "{class}");
            let v = view(&inst);
            assert_eq!(v.class, class);
            assert_eq!(v.retry_in, Some(Duration::from_secs(1)));
        }
    }

    /// The transparent retry: a first failed start is retried inside the
    /// same `Starting`; every waiter sees one start and one `Spawned` event,
    /// and the retry has its own generation.
    #[tokio::test(start_paused = true)]
    async fn first_failed_start_is_retried_transparently() {
        let inst = scripted(|n| {
            if n == 1 {
                Step::Fail(exit_err())
            } else {
                Step::Ok
            }
        });
        let seen = spawned_events(&inst);
        let calls: Vec<_> = (0..3)
            .map(|_| {
                let i = inst.clone();
                tokio::spawn(async move { i.acquire().await.map(|g| g.conn().generation()) })
            })
            .collect();
        for c in calls {
            assert_eq!(c.await.unwrap().unwrap(), 2);
        }
        assert_eq!(inst.spawn_count(), 2);
        assert_eq!(inst.failures(), 0);
        assert_eq!(*lock(&seen), vec![(2, false)]);
        assert_eq!(inst.state(), StateKind::Running);
    }

    /// Row 5 and the deterministic rule: the same quick failure twice is
    /// `config_error` on the first call (retry included), re-checked every
    /// 30 s without a retry, failures held.
    #[tokio::test(start_paused = true)]
    async fn same_quick_failure_twice_is_config_error() {
        let inst = scripted(|_| Step::Fail(exit_err()));
        let e = inst.acquire().await.unwrap_err();
        assert!(matches!(e, CallError::Refused(_)), "{e:?}");
        assert_eq!(
            e.to_string(),
            "backend cannot start (config_error): Error: Cannot find module 'example-missing'; \
             next attempt in 30 s, or fix the server and run \"mcpdoze reload\""
        );
        assert_eq!((inst.spawn_count(), inst.failures()), (2, 0));
        let v = view(&inst);
        assert_eq!(v.class, FailClass::ConfigError);
        assert_eq!(v.kind, kind::EXIT_UNEXPECTED);
        assert_eq!(v.retry_in, Some(CONFIG_RECHECK));
        // Within the re-check: nothing is spawned.
        tokio::time::advance(Duration::from_secs(29)).await;
        assert!(inst.acquire().await.is_err());
        assert_eq!(inst.spawn_count(), 2);
        // The re-check: one spawn (no retry, it is already deterministic).
        tokio::time::advance(Duration::from_secs(1)).await;
        assert!(matches!(
            inst.acquire().await.unwrap_err(),
            CallError::Refused(_)
        ));
        assert_eq!((inst.spawn_count(), inst.failures()), (3, 0));
        assert_eq!(view(&inst).class, FailClass::ConfigError);
    }

    /// Different signatures are not promoted.
    #[tokio::test(start_paused = true)]
    async fn different_failures_are_not_config_error() {
        let inst = scripted(|n| {
            Step::Fail(if n % 2 == 1 {
                exit_err()
            } else {
                StartError::new(FailClass::InitError, kind::INIT_ERROR, "x").reason("other")
            })
        });
        assert!(matches!(
            inst.acquire().await.unwrap_err(),
            CallError::Unavailable(_)
        ));
        assert_eq!((inst.spawn_count(), inst.failures()), (2, 1));
        assert_eq!(view(&inst).class, FailClass::InitError);
    }

    /// A program that does not exist is `config_error` at once (no retry).
    #[tokio::test(start_paused = true)]
    async fn missing_program_is_config_error_at_once() {
        let spec = BackendSpec::new("mcpdoze-test-no-such-program-xyz", Vec::<String>::new());
        let inst = Instance::new("missing", spec, Arc::new(NoEvents));
        let e = inst.acquire().await.unwrap_err().to_string();
        assert_eq!(
            e,
            "backend cannot start (config_error): program not found: \
             mcpdoze-test-no-such-program-xyz; next attempt in 30 s, or fix the server and \
             run \"mcpdoze reload\""
        );
        assert_eq!(inst.state(), StateKind::Failed);
        assert_eq!((inst.spawn_count(), inst.failures()), (1, 0));
        assert!(inst.last_error().unwrap().starts_with("spawn failed: "));
        // Within the re-check: fails fast without spawning.
        assert!(inst.acquire().await.is_err());
        assert_eq!(inst.spawn_count(), 1);
        tokio::time::advance(CONFIG_RECHECK).await;
        assert!(inst.acquire().await.is_err());
        assert_eq!((inst.spawn_count(), inst.failures()), (2, 0));
    }

    /// Row 4: `http_auth` never backs off and leaves `failures` alone; each
    /// call starts once; success on the very next call once fixed.
    #[tokio::test(start_paused = true)]
    async fn auth_failure_has_no_backoff() {
        let inst = scripted(|n| {
            if n <= 2 {
                Step::Fail(auth_err())
            } else {
                Step::Ok
            }
        });
        let e = inst.acquire().await.unwrap_err();
        assert_eq!(
            e.to_string(),
            "backend authentication failed (http_auth): upstream answered HTTP 401; \
             update the credential and call again"
        );
        assert_eq!((inst.spawn_count(), inst.failures()), (1, 0), "no retry");
        let v = view(&inst);
        assert_eq!(v.class, FailClass::Auth);
        assert_eq!(v.retry_in, None);
        assert!(inst.acquire().await.is_err());
        assert_eq!(inst.spawn_count(), 2, "every call tries again");
        drop(inst.acquire().await.unwrap());
        assert_eq!((inst.spawn_count(), inst.failures()), (3, 0));
    }

    /// A shutdown during the transparent retry wins: it returns at once and
    /// the waiting caller gets the first failure.
    #[tokio::test(start_paused = true)]
    async fn shutdown_during_the_retry_wins() {
        let inst = scripted(|n| {
            if n == 1 {
                Step::Fail(exit_err())
            } else {
                Step::Hang
            }
        });
        let caller = {
            let i = inst.clone();
            tokio::spawn(async move { i.acquire().await })
        };
        while inst.spawn_count() < 2 {
            tokio::task::yield_now().await;
        }
        assert_eq!(inst.state(), StateKind::Starting);
        let t0 = Instant::now();
        inst.shutdown().await;
        assert!(t0.elapsed() < START, "shutdown waited for the retry");
        assert_eq!(inst.state(), StateKind::Failed);
        let e = caller.await.unwrap().unwrap_err().to_string();
        assert!(e.contains("exit_unexpected"), "{e}");
        assert_eq!(inst.spawn_count(), 2);
    }

    /// A shutdown before the first attempt ends prevents the retry.
    #[tokio::test(start_paused = true)]
    async fn shutdown_during_the_first_attempt_prevents_the_retry() {
        let inst = scripted(|_| Step::SlowFail(Duration::from_secs(1), exit_err()));
        let caller = {
            let i = inst.clone();
            tokio::spawn(async move { i.acquire().await })
        };
        while inst.state() != StateKind::Starting {
            tokio::task::yield_now().await;
        }
        inst.shutdown().await;
        assert!(caller.await.unwrap().is_err());
        assert_eq!(inst.spawn_count(), 1);
        assert_eq!(inst.state(), StateKind::Failed);
    }

    /// `unload_if_idle` never unloads with a call in flight or a pin; an
    /// idle unload for memory is not a failure.
    #[tokio::test(start_paused = true)]
    async fn unload_if_idle_respects_calls_and_pins() {
        let inst = scripted(|_| Step::Ok);
        let reasons = Arc::new(Mutex::new(Vec::new()));
        let r = reasons.clone();
        inst.on_lifecycle(move |ev| {
            if let LifecycleEvent::Unloaded { reason, .. } = ev {
                lock(&r).push(*reason);
            }
        });
        assert!(!inst.unload_if_idle(UnloadReason::Memory), "stopped");
        let guard = inst.acquire().await.unwrap();
        assert!(!inst.unload_if_idle(UnloadReason::Memory), "call in flight");
        assert_eq!(inst.state(), StateKind::Running);
        drop(guard);
        inst.pin();
        assert!(!inst.unload_if_idle(UnloadReason::Memory), "pinned");
        inst.unpin();
        assert!(inst.unload_if_idle(UnloadReason::Memory));
        settle(&inst, StateKind::Stopped).await;
        assert_eq!(*lock(&reasons), vec![UnloadReason::Memory]);
        assert_eq!(inst.failures(), 0);
        assert!(inst.failure().is_none());
        // The next call starts at once.
        drop(inst.acquire().await.unwrap());
        assert_eq!(inst.spawn_count(), 2);
    }

    /// A call racing `unload_if_idle` either keeps the process (it holds a
    /// guard first) or waits for the stop and gets a fresh one.
    #[tokio::test(start_paused = true)]
    async fn call_racing_a_memory_unload_gets_a_fresh_process() {
        let inst = scripted(|_| Step::Ok);
        drop(inst.acquire().await.unwrap());
        assert!(inst.unload_if_idle(UnloadReason::Memory));
        let g = inst.acquire().await.unwrap();
        assert_eq!(g.conn().generation(), 2);
        assert_eq!(inst.spawn_count(), 2);
    }

    /// `prewarm` starts without a call (reported as such), joins nothing
    /// when running, and honours a backoff.
    #[tokio::test(start_paused = true)]
    async fn prewarm_is_one_start_attempt() {
        let inst = scripted(|n| {
            if n == 2 {
                Step::SlowFail(Duration::from_secs(11), http_err())
            } else {
                Step::Ok
            }
        });
        let seen = spawned_events(&inst);
        inst.prewarm().await.unwrap();
        assert_eq!(inst.state(), StateKind::Running);
        assert_eq!(inst.in_flight(), 0);
        assert_eq!(inst.calls(), 0);
        assert!(inst.idle_remaining().is_some(), "idle timer armed");
        inst.prewarm().await.unwrap();
        assert_eq!(inst.spawn_count(), 1, "running: nothing to do");
        assert_eq!(*lock(&seen), vec![(1, true)]);
        inst.shutdown().await;
        // A failed prewarm is returned, and the backoff is honoured.
        assert!(inst.prewarm().await.is_err());
        assert_eq!(inst.spawn_count(), 2);
        assert!(inst.prewarm().await.is_err());
        assert_eq!(inst.spawn_count(), 2, "backoff honoured");
    }

    /// A pinned instance in `http_auth` (no wait of its own) respawns at
    /// most every `backoff_max`, never spinning.
    #[tokio::test(start_paused = true)]
    async fn pinned_respawn_in_auth_waits_backoff_max() {
        let inst = scripted(|n| {
            if n == 1 {
                Step::Ok
            } else {
                Step::Fail(auth_err())
            }
        });
        drop(inst.acquire().await.unwrap());
        inst.pin();
        crash(&inst).await;
        // The first crash respawns at once; that start fails with http_auth.
        for _ in 0..200 {
            if inst.spawn_count() == 2 && inst.failure().is_some_and(|f| f.class == FailClass::Auth)
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        assert_eq!(inst.spawn_count(), 2);
        tokio::time::sleep(tuning().backoff_max - Duration::from_millis(500)).await;
        assert_eq!(inst.spawn_count(), 2, "waits backoff_max");
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert_eq!(inst.spawn_count(), 3);
        tokio::time::sleep(tuning().backoff_max * 2).await;
        assert!(inst.spawn_count() <= 5, "spins: {}", inst.spawn_count());
        inst.unpin();
    }
}
