// SPDX-License-Identifier: GPL-3.0-or-later

//! Runtime control of the broker: the desired server set (config file or
//! in-memory), diff-and-apply on reload, and the admin REST API under
//! [`api::BASE`].
//!
//! The config file is the source of truth when a path is set: registering
//! or removing a server edits the file (format-preserving, atomic) and then
//! applies the file, so a later hot reload of the same file is a no-op.
//! Without a path, changes live in memory until the broker exits.
//!
//! Every mutating operation runs under one async lock, so concurrent admin
//! calls and file-watch reloads are applied one at a time.

pub mod api;
mod debug;
pub mod persist;

use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use axum::body::Bytes;
use axum::extract::{Path as UrlPath, Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::Json;

use crate::backend::stdio::STDERR_LINES;
use crate::backend::{BackendSpec, Conn, Instance, StateKind, UnloadReason};
use crate::config::{self, Config, ServerConfig, Transport};
use crate::router::optimize;
use crate::router::{scope_name, CatalogOptions, Router, ScopeOptions, Server};
use api::*;

/// Longest wait for in-flight calls on `stop` before the backend is killed.
pub const STOP_DRAIN_TIMEOUT: Duration = Duration::from_secs(30);
/// Longest wait for in-flight calls of removed or changed servers on reload.
pub const RELOAD_DRAIN_TIMEOUT: Duration = Duration::from_secs(10);
/// Log lines returned when `lines` is not given.
pub const DEFAULT_LOG_LINES: usize = 100;
/// Largest admin request body.
pub const MAX_ADMIN_BODY: usize = 256 * 1024;
const MAX_NAME_LEN: usize = 64;

/// True if `peer` may use the admin API: loopback only, whatever the bind
/// address (IPv4-mapped IPv6 loopback included).
pub fn peer_allowed(peer: &SocketAddr) -> bool {
    peer.ip().to_canonical().is_loopback()
}

/// True if `name` is acceptable as a server name for registration.
pub fn valid_server_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= MAX_NAME_LEN
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.'))
}

/// An admin operation failure; maps to an HTTP status and [`ErrorResponse`].
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ControlError {
    /// Unknown server.
    #[error("no server named {0:?}")]
    NotFound(String),
    /// Name already in use, or the operation needs a config file.
    #[error("{0}")]
    Conflict(String),
    /// The request or resulting config is invalid.
    #[error("{0}")]
    Invalid(String, Vec<String>),
    /// Reading or writing the config file failed.
    #[error("{0}")]
    Io(String),
}

impl ControlError {
    fn status(&self) -> StatusCode {
        match self {
            ControlError::NotFound(_) => StatusCode::NOT_FOUND,
            ControlError::Conflict(_) => StatusCode::CONFLICT,
            ControlError::Invalid(..) => StatusCode::BAD_REQUEST,
            ControlError::Io(_) => StatusCode::INTERNAL_SERVER_ERROR,
        }
    }
}

impl IntoResponse for ControlError {
    fn into_response(self) -> Response {
        let details = match &self {
            ControlError::Invalid(_, d) => d.clone(),
            _ => Vec::new(),
        };
        let body = ErrorResponse {
            error: self.to_string(),
            details,
        };
        (self.status(), Json(body)).into_response()
    }
}

/// What a configured server was registered as.
#[derive(Debug, Clone)]
struct Applied {
    prefix: String,
    spec: BackendSpec,
    catalog: CatalogOptions,
    scope: ScopeOptions,
}

impl Applied {
    /// Same registration, ignoring `call_timeout`, `start_timeout` and
    /// `retry_read_only` (`prewarm` and `memory_limit_mb` are not in the spec): changing it must not
    /// unload a backend (it is read when the server is next registered).
    fn same_launch(&self, other: &Applied) -> bool {
        let mut a = self.spec.clone();
        let mut b = other.spec.clone();
        for x in [&mut a, &mut b] {
            x.call_timeout = None;
            x.start_timeout = Duration::ZERO;
            x.retry_read_only = true;
        }
        self.prefix == other.prefix
            && a == b
            && self.catalog == other.catalog
            && self.scope == other.scope
    }
}

#[derive(Default)]
struct ControlState {
    config: Config,
    applied: BTreeMap<String, Applied>,
    /// Configured but not registered: name -> reason.
    skipped: BTreeMap<String, String>,
    /// Initial config, applied by `apply_initial`.
    pending: Option<Config>,
    /// CLI, env and runtime debug overrides (`config::DebugLayers`).
    debug_layers: config::DebugLayers,
}

/// Broker control plane shared by the admin API and the config watcher.
pub struct Control {
    router: Arc<Router>,
    path: Option<PathBuf>,
    state: tokio::sync::Mutex<ControlState>,
    /// Effective debug settings; republished on every apply and override
    /// change. Backends subscribe via [`Control::debug_settings`]. Changing
    /// it never unloads a backend.
    debug: tokio::sync::watch::Sender<Arc<config::DebugSettings>>,
    /// Bumped on every runtime debug change; a pending `for` timer reverts
    /// the runtime layer only if it still holds its own number.
    debug_epoch: std::sync::atomic::AtomicU64,
    /// When the runtime debug layer reverts (`POST /debug` with `for`).
    debug_until: std::sync::Mutex<Option<tokio::time::Instant>>,
    /// Newest failure per instance, cached on the log file's state.
    last_failures: std::sync::Mutex<debug::LastCache>,
}

impl std::fmt::Debug for Control {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Control")
            .field("path", &self.path)
            .finish_non_exhaustive()
    }
}

/// Builds the launch spec of one configured server. Errors never contain
/// environment values.
fn build_spec(server: &ServerConfig, broker: &config::BrokerConfig) -> Result<BackendSpec, String> {
    let ttl = server.idle_ttl_or(broker);
    let spec = match server.transport {
        Transport::Stdio => {
            let command = server
                .command
                .clone()
                .ok_or("stdio transport requires `command`")?;
            let mut spec = BackendSpec::new(command, server.args.clone());
            spec.env = config::resolve_env(server).map_err(|e| e.to_string())?;
            spec.ref_env = server
                .env
                .iter()
                .filter(|(_, v)| matches!(v, config::EnvValue::Ref { .. }))
                .map(|(k, _)| k.clone())
                .collect();
            spec.cwd = server.cwd.clone();
            if let Some(var) = &broker.token_env {
                spec.strip_env.insert(var.clone());
            }
            spec
        }
        Transport::Http => {
            let url = server.url.clone().ok_or("http transport requires `url`")?;
            let mut spec = BackendSpec::http(url);
            for (k, v) in config::resolve_headers(server).map_err(|e| e.to_string())? {
                spec = spec.header(k, v);
            }
            if let Some(h) = &server.headers_helper {
                spec = spec.headers_helper(h.clone());
            }
            spec
        }
    };
    let mut spec = spec
        .idle_ttl(ttl)
        .start_timeout(server.start_timeout_or(broker));
    spec.retry_read_only = server.retry_read_only;
    if let Some(t) = server.call_timeout {
        spec = spec.call_timeout(t);
    }
    spec.subscriptions = server.subscriptions;
    Ok(spec)
}

fn broker_restart_fields(old: &config::BrokerConfig, new: &config::BrokerConfig) -> Vec<String> {
    let mut out = Vec::new();
    let mut check = |name: &str, same: bool| {
        if !same {
            out.push(format!("broker.{name}"));
        }
    };
    check("bind", old.bind == new.bind);
    check("token_file", old.token_file == new.token_file);
    check("token_env", old.token_env == new.token_env);
    check("allow_remote", old.allow_remote == new.allow_remote);
    check("allowed_hosts", old.allowed_hosts == new.allowed_hosts);
    check("log_dir", old.log_dir == new.log_dir);
    check("catalog_dir", old.catalog_dir == new.catalog_dir);
    out
}

fn state_name(s: StateKind) -> String {
    match s {
        StateKind::Stopped => "stopped",
        StateKind::Starting => "starting",
        StateKind::Running => "running",
        StateKind::Draining => "draining",
        StateKind::Stopping => "stopping",
        StateKind::Failed => "failed",
    }
    .to_owned()
}

fn validation_details(errs: Vec<config::ValidationError>) -> Vec<String> {
    errs.into_iter().map(|e| e.to_string()).collect()
}

/// Reads the config file; a missing file is an empty config.
async fn read_config_text(path: &Path) -> Result<String, ControlError> {
    let p = path.to_path_buf();
    let res = tokio::task::spawn_blocking(move || std::fs::read_to_string(&p))
        .await
        .map_err(|e| ControlError::Io(e.to_string()))?;
    match res {
        Ok(t) => Ok(t),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(String::new()),
        Err(e) => Err(ControlError::Io(format!("cannot read config: {e}"))),
    }
}

async fn write_config_text(path: &Path, text: String) -> Result<(), ControlError> {
    let p = path.to_path_buf();
    tokio::task::spawn_blocking(move || persist::write_atomic(&p, &text))
        .await
        .map_err(|e| ControlError::Io(e.to_string()))?
        .map_err(|e| ControlError::Io(format!("cannot write config: {e}")))
}

fn parse_config(text: &str) -> Result<Config, ControlError> {
    Config::parse(text)
        .map_err(|e| ControlError::Invalid("config file is invalid".into(), vec![e.to_string()]))
}

fn refresh_result(name: &str, res: Result<crate::router::RefreshOutcome, String>) -> RefreshResult {
    match res {
        Ok(o) => RefreshResult {
            name: name.to_owned(),
            changed: o.changed,
            tools: o.tools,
            prompts: o.prompts,
            resources: o.resources,
            resource_templates: o.resource_templates,
            error: None,
        },
        Err(e) => RefreshResult {
            name: name.to_owned(),
            error: Some(e),
            ..RefreshResult::default()
        },
    }
}

/// Newest failure per instance, for `last_failure` in `GET /status`.
#[derive(Default)]
struct LastView {
    map: debug::LastMap,
    diag: Option<Arc<crate::diag::Diag>>,
}

impl LastView {
    fn get(&self, server: &str, scope_key: &str) -> Option<LastFailure> {
        if self.map.is_empty() {
            return None;
        }
        let instance = if scope_key.is_empty() {
            None
        } else {
            Some(self.diag.as_ref()?.salt().hash8("instance", scope_key))
        };
        self.map.get(&(server.to_owned(), instance)).cloned()
    }
}

/// Status of one instance (memory scanned in a blocking task).
async fn instance_status(key: String, inst: Arc<Instance>, last: &LastView) -> InstanceStatus {
    let (pids, mem) = match inst.running_conn() {
        Some(conn) => tokio::task::spawn_blocking(move || match &*conn {
            Conn::Stdio(c) => (c.pids(), c.memory()),
            _ => (Vec::new(), Default::default()),
        })
        .await
        .unwrap_or_default(),
        None => (Vec::new(), Default::default()),
    };
    let last_failure = last.get(inst.name(), &key);
    let failure = inst.failure();
    InstanceStatus {
        scope_key: key,
        state: state_name(inst.state()),
        pids,
        rss_bytes: mem.rss_bytes,
        private_bytes: mem.private_bytes,
        in_flight: inst.in_flight(),
        idle_remaining_secs: inst.idle_remaining().map(|d| d.as_secs()),
        calls: inst.calls(),
        restarts: inst.spawn_count().saturating_sub(1),
        failures: inst.failures(),
        last_error: inst.last_error(),
        debug: inst.tap().level().as_str().to_owned(),
        last_failure,
        fail_class: failure.as_ref().map(|f| f.class.as_str().to_owned()),
        last_cause: failure.as_ref().map(|f| f.cause.clone()),
        retry_in_secs: failure
            .as_ref()
            .and_then(|f| f.retry_in)
            .map(crate::backend::failure::whole_secs),
    }
}

/// Status of one server: its instances plus the aggregate.
async fn server_status(server: &Server, last: &LastView) -> ServerStatus {
    let mut instances = Vec::new();
    for (key, inst) in server.instances() {
        instances.push(instance_status(key, inst, last).await);
    }
    let transport = if server.instance.spec().http.is_some() {
        Transport::Http
    } else {
        Transport::Stdio
    };
    let mut st = ServerStatus {
        name: server.name.clone(),
        prefix: server.prefix.clone(),
        transport,
        state: state_name(server.state()),
        pids: Vec::new(),
        rss_bytes: 0,
        private_bytes: 0,
        in_flight: 0,
        idle_remaining_secs: None,
        calls: 0,
        restarts: 0,
        failures: 0,
        last_error: None,
        scope: scope_name(server.scope()).to_owned(),
        instances: Vec::new(),
        fail_class: None,
        last_cause: None,
        retry_in_secs: None,
    };
    for i in &instances {
        st.pids.extend(&i.pids);
        st.rss_bytes += i.rss_bytes;
        st.private_bytes += i.private_bytes;
        st.in_flight += i.in_flight;
        st.idle_remaining_secs = st.idle_remaining_secs.max(i.idle_remaining_secs);
        st.calls += i.calls;
        st.restarts += i.restarts;
        st.failures = st.failures.max(i.failures);
        if st.last_error.is_none() {
            st.last_error = i.last_error.clone();
        }
        if st.fail_class.is_none() && i.fail_class.is_some() {
            st.fail_class = i.fail_class.clone();
            st.last_cause = i.last_cause.clone();
            st.retry_in_secs = i.retry_in_secs;
        }
    }
    st.instances = instances;
    st
}

/// Unloads `instances` concurrently, each draining for at most `timeout`.
async fn unload_all(instances: Vec<Arc<Instance>>, timeout: Duration, reason: UnloadReason) {
    let mut set = tokio::task::JoinSet::new();
    for inst in instances {
        set.spawn(async move { inst.drain_for(timeout, reason).await });
    }
    while set.join_next().await.is_some() {}
}

impl Control {
    /// A control plane over `router` with `config` as the desired state
    /// (not applied until [`apply_initial`](Control::apply_initial)).
    /// `path` enables persistence and reload.
    pub fn new(router: Arc<Router>, config: Config, path: Option<PathBuf>) -> Arc<Self> {
        let debug = Arc::new(config::resolve_debug(
            &config,
            &config::DebugLayers::default(),
        ));
        Arc::new(Self {
            router,
            path,
            debug: tokio::sync::watch::channel(debug).0,
            debug_epoch: std::sync::atomic::AtomicU64::new(0),
            debug_until: std::sync::Mutex::new(None),
            last_failures: std::sync::Mutex::new(debug::LastCache::default()),
            state: tokio::sync::Mutex::new(ControlState {
                // Same broker baseline as `config`, so applying it reports
                // no restart-only changes.
                config: Config {
                    broker: config.broker.clone(),
                    servers: BTreeMap::new(),
                    stats: config.stats.clone(),
                    debug: config.debug.clone(),
                    optimize: config.optimize.clone(),
                },
                pending: Some(config),
                ..ControlState::default()
            }),
        })
    }

    /// Subscribes to the effective debug settings. The value is republished
    /// after every apply (config reload) and after [`set_debug_inputs`] or
    /// [`set_runtime_debug`]; a change never restarts a backend.
    ///
    /// [`set_debug_inputs`]: Control::set_debug_inputs
    /// [`set_runtime_debug`]: Control::set_runtime_debug
    pub fn debug_settings(&self) -> tokio::sync::watch::Receiver<Arc<config::DebugSettings>> {
        self.debug.subscribe()
    }

    /// The current effective debug settings.
    pub fn debug_now(&self) -> Arc<config::DebugSettings> {
        self.debug.borrow().clone()
    }

    /// Sets the CLI and environment layers (`serve --debug`,
    /// `MCPDOZE_DEBUG`) and republishes the debug settings.
    pub async fn set_debug_inputs(&self, cli: config::DebugLayer, env: config::DebugLayer) {
        let mut st = self.state.lock().await;
        st.debug_layers.cli = cli;
        st.debug_layers.env = env;
        self.publish_debug(&st);
    }

    /// Sets the runtime layer (admin API; not persisted) and republishes.
    pub async fn set_runtime_debug(&self, runtime: config::DebugLayer) {
        let mut st = self.state.lock().await;
        st.debug_layers.runtime = runtime;
        self.publish_debug(&st);
    }

    /// Resolves the debug settings of the applied config under the current
    /// layers and publishes them. Only the debug settings change; the
    /// backend registrations are untouched.
    fn publish_debug(&self, st: &ControlState) {
        self.debug.send_replace(Arc::new(config::resolve_debug(
            &st.config,
            &st.debug_layers,
        )));
    }

    /// The router this controls.
    pub fn router(&self) -> &Arc<Router> {
        &self.router
    }

    /// The config file, if any.
    pub fn config_path(&self) -> Option<&Path> {
        self.path.as_deref()
    }

    /// Registers the initial config's servers.
    pub async fn apply_initial(&self) -> ReloadResponse {
        let mut st = self.state.lock().await;
        let pending = st.pending.take().unwrap_or_default();
        self.apply(&mut st, pending, UnloadReason::Reload).await
    }

    /// Diffs `new` against what is registered and applies it.
    async fn apply(
        &self,
        st: &mut ControlState,
        new: Config,
        reason: UnloadReason,
    ) -> ReloadResponse {
        let mut resp = ReloadResponse {
            restart_required: broker_restart_fields(&st.config.broker, &new.broker),
            optimize_changed: config::optimize_changed(&st.config, &new),
            ..ReloadResponse::default()
        };
        if st.config.stats != new.stats {
            resp.restart_required.push("stats".to_owned());
        }
        // `[debug]` and `servers.*.debug` are not part of `Applied`, so a
        // change here never re-registers or unloads a backend; the new
        // settings are published at the end of this function.
        if st.config.debug != new.debug {
            tracing::info!(mode = new.debug.mode.as_str(), "debug settings changed");
        }
        let mut desired = BTreeMap::new();
        let mut skipped = BTreeMap::new();
        for (name, s) in &new.servers {
            if !s.enabled {
                skipped.insert(name.clone(), "disabled".to_owned());
                continue;
            }
            match build_spec(s, &new.broker) {
                Ok(spec) => {
                    desired.insert(
                        name.clone(),
                        Applied {
                            prefix: s.effective_prefix(name),
                            spec,
                            catalog: CatalogOptions {
                                probe: s.probe,
                                max_age: s.catalog_max_age_or(&new.broker),
                            },
                            scope: ScopeOptions {
                                scope: s.scope,
                                max_instances: s.max_instances_or_default(),
                            },
                        },
                    );
                }
                Err(e) => {
                    resp.errors.push(format!("{name}: {e}"));
                    skipped.insert(name.clone(), e);
                }
            }
        }
        let mut unload = Vec::new();
        for (name, old) in &st.applied {
            let removed = match desired.get(name) {
                None => {
                    resp.removed.push(name.clone());
                    true
                }
                Some(d) if !d.same_launch(old) => {
                    resp.changed.push(name.clone());
                    false
                }
                Some(d) => {
                    if d.spec.call_timeout != old.spec.call_timeout {
                        resp.restart_required
                            .push(format!("servers.{name}.call_timeout"));
                    }
                    continue;
                }
            };
            if let Some(server) = self.router.unregister(name) {
                unload.extend(server.all_instances());
            }
            // A changed server keeps its catalog; registration checks the
            // fingerprint and re-probes if the launch spec differs.
            if removed {
                self.router.forget_catalog(name);
            }
        }
        unload_all(unload, RELOAD_DRAIN_TIMEOUT, reason).await;
        let mut applied = BTreeMap::new();
        for (name, d) in desired {
            let unchanged = st.applied.get(&name).is_some_and(|o| o.same_launch(&d));
            if !unchanged {
                if let Err(e) = self.router.register_scoped(
                    &name,
                    &d.prefix,
                    d.spec.clone(),
                    d.catalog,
                    d.scope,
                ) {
                    resp.errors.push(format!("{name}: {e}"));
                    skipped.insert(name, e.to_string());
                    continue;
                }
                if !resp.changed.contains(&name) {
                    resp.added.push(name.clone());
                }
            }
            // An unchanged server keeps its running registration (which may
            // differ in `call_timeout` only).
            let keep = match st.applied.get(&name) {
                Some(old) if unchanged => old.clone(),
                _ => d,
            };
            applied.insert(name, keep);
        }
        for f in &resp.restart_required {
            tracing::warn!(field = %f, "config change takes effect after a restart");
        }
        if !resp.added.is_empty() || !resp.removed.is_empty() || !resp.changed.is_empty() {
            tracing::info!(
                added = ?resp.added,
                removed = ?resp.removed,
                changed = ?resp.changed,
                "servers updated"
            );
        }
        for e in &resp.errors {
            tracing::warn!(error = %e, "server skipped");
        }
        // Optimisation policies: swapped without touching any backend. A
        // change to what lists show is announced to streaming sessions.
        for server in self.router.servers() {
            let policy = new.servers.get(&server.name).and_then(|s| {
                match optimize::ServerPolicy::compile(s) {
                    Ok(p) => p,
                    Err(e) => {
                        tracing::warn!(server = %server.name, error = %e, "optimize ignored");
                        None
                    }
                }
            });
            self.router.set_policy(&server.name, policy);
        }
        if resp.optimize_changed {
            self.router.notify_tools_changed();
        }
        self.router
            .set_client_request_timeout(new.broker.client_request_timeout);
        self.router
            .set_session_idle_timeout(new.broker.session_idle_timeout);
        st.applied = applied;
        st.skipped = skipped;
        st.config = new;
        self.publish_debug(st);
        resp
    }

    /// Re-reads the config file and applies it. On a parse or validation
    /// error nothing changes.
    pub async fn reload(&self) -> Result<ReloadResponse, ControlError> {
        let path = self.path.as_deref().ok_or_else(|| {
            ControlError::Conflict("the broker runs without a config file".into())
        })?;
        let mut st = self.state.lock().await;
        let p = path.to_path_buf();
        let text = tokio::task::spawn_blocking(move || Config::load(&p))
            .await
            .map_err(|e| ControlError::Io(e.to_string()))?
            .map_err(|e| match e {
                config::ConfigError::Io(e) => ControlError::Io(format!("cannot read config: {e}")),
                other => {
                    ControlError::Invalid("config file is invalid".into(), vec![other.to_string()])
                }
            })?;
        text.validate().map_err(|e| {
            ControlError::Invalid("config file is invalid".into(), validation_details(e))
        })?;
        Ok(self.apply(&mut st, text, UnloadReason::Reload).await)
    }

    /// Registers a server (persisted when a config file is set).
    pub async fn register(&self, req: RegisterRequest) -> Result<RegisterResponse, ControlError> {
        let RegisterRequest { name, server } = req;
        if !valid_server_name(&name) {
            return Err(ControlError::Invalid(
                format!("invalid server name {name:?}"),
                vec![format!(
                    "names use [A-Za-z0-9_.-], at most {MAX_NAME_LEN} characters"
                )],
            ));
        }
        let mut st = self.state.lock().await;
        let (mut candidate, text) = match &self.path {
            Some(p) => {
                let text = read_config_text(p).await?;
                (parse_config(&text)?, Some(text))
            }
            None => (st.config.clone(), None),
        };
        if candidate.servers.contains_key(&name)
            || st.config.servers.contains_key(&name)
            || self.router.instance(&name).is_some()
        {
            return Err(ControlError::Conflict(format!(
                "server {name:?} already exists"
            )));
        }
        candidate.servers.insert(name.clone(), server.clone());
        candidate.validate().map_err(|e| {
            ControlError::Invalid("invalid server configuration".into(), validation_details(e))
        })?;
        if server.enabled {
            build_spec(&server, &candidate.broker).map_err(|e| {
                ControlError::Invalid("invalid server configuration".into(), vec![e])
            })?;
        }
        let persisted = match (&self.path, text) {
            (Some(p), Some(text)) => {
                let new_text = persist::upsert_server(&text, &name, &server)
                    .map_err(|e| ControlError::Io(e.to_string()))?;
                write_config_text(p, new_text).await?;
                true
            }
            _ => false,
        };
        self.apply(&mut st, candidate, UnloadReason::Reload).await;
        let entry = self.entry(&st, &name);
        if let Some(e) = &entry.error {
            if server.enabled {
                return Err(ControlError::Invalid(
                    format!("server {name:?} not registered"),
                    vec![e.clone()],
                ));
            }
        }
        Ok(RegisterResponse {
            server: entry,
            persisted,
        })
    }

    /// Removes a server: from the config (file or memory) if it is there,
    /// else from the router; its backend is drained and stopped.
    pub async fn remove(&self, name: &str) -> Result<RemoveResponse, ControlError> {
        let mut st = self.state.lock().await;
        if let Some(p) = &self.path {
            let text = read_config_text(p).await?;
            let mut candidate = parse_config(&text)?;
            if candidate.servers.remove(name).is_some() {
                let new_text = persist::remove_server(&text, name)
                    .map_err(|e| ControlError::Io(e.to_string()))?
                    .ok_or_else(|| ControlError::NotFound(name.to_owned()))?;
                write_config_text(p, new_text).await?;
                self.apply(&mut st, candidate, UnloadReason::Stop).await;
                return Ok(RemoveResponse {
                    name: name.to_owned(),
                    persisted: true,
                });
            }
        } else if st.config.servers.contains_key(name) {
            let mut candidate = st.config.clone();
            candidate.servers.remove(name);
            self.apply(&mut st, candidate, UnloadReason::Stop).await;
            return Ok(RemoveResponse {
                name: name.to_owned(),
                persisted: false,
            });
        }
        if st.applied.contains_key(name) {
            // Registered from a config the file no longer has: unregister it.
            st.applied.remove(name);
            st.config.servers.remove(name);
        }
        match self.router.unregister(name) {
            Some(server) => {
                self.router.forget_catalog(name);
                unload_all(
                    server.all_instances(),
                    STOP_DRAIN_TIMEOUT,
                    UnloadReason::Stop,
                )
                .await;
                Ok(RemoveResponse {
                    name: name.to_owned(),
                    persisted: false,
                })
            }
            None => Err(ControlError::NotFound(name.to_owned())),
        }
    }

    /// Stops a server's backend: drains it (or kills it with `force`). The
    /// server stays registered; the next call starts it again.
    pub async fn stop(&self, name: &str, force: bool) -> Result<StopResponse, ControlError> {
        let server = self
            .router
            .server(name)
            .ok_or_else(|| ControlError::NotFound(name.to_owned()))?;
        let all = server.all_instances();
        if force {
            for inst in &all {
                inst.shutdown().await;
            }
        } else {
            unload_all(all, STOP_DRAIN_TIMEOUT, UnloadReason::Stop).await;
        }
        Ok(StopResponse {
            name: name.to_owned(),
            state: state_name(server.state()),
        })
    }

    /// Re-lists one server now (on its running process, else by probing)
    /// and stores the catalog if it changed. A listing failure is reported
    /// in `error`, not as an HTTP error.
    pub async fn refresh(&self, name: &str) -> Result<RefreshResult, ControlError> {
        let res = self
            .router
            .refresh(name)
            .await
            .ok_or_else(|| ControlError::NotFound(name.to_owned()))?;
        Ok(refresh_result(name, res))
    }

    /// Re-lists every registered server, concurrently.
    pub async fn refresh_all(&self) -> RefreshResponse {
        let mut set = tokio::task::JoinSet::new();
        for s in self.router.servers() {
            let router = self.router.clone();
            set.spawn(async move {
                let res = router
                    .refresh(&s.name)
                    .await
                    .unwrap_or_else(|| Err("server is no longer registered".into()));
                refresh_result(&s.name, res)
            });
        }
        let mut servers = Vec::new();
        while let Some(r) = set.join_next().await {
            if let Ok(r) = r {
                servers.push(r);
            }
        }
        servers.sort_by(|a, b| a.name.cmp(&b.name));
        RefreshResponse { servers }
    }

    /// The last `lines` stderr lines of a server.
    pub fn logs(&self, name: &str, lines: Option<usize>) -> Result<LogsResponse, ControlError> {
        let server = self
            .router
            .server(name)
            .ok_or_else(|| ControlError::NotFound(name.to_owned()))?;
        let n = lines.unwrap_or(DEFAULT_LOG_LINES).clamp(1, STDERR_LINES);
        let mut all = Vec::new();
        for (key, inst) in server.instances() {
            if key.is_empty() {
                all.extend(inst.stderr_tail());
            } else {
                all.extend(
                    inst.stderr_tail()
                        .into_iter()
                        .map(|l| format!("[{key}] {l}")),
                );
            }
        }
        let skip = all.len().saturating_sub(n);
        Ok(LogsResponse {
            name: name.to_owned(),
            lines: all.into_iter().skip(skip).collect(),
        })
    }

    /// Runtime status of every registered backend.
    pub async fn status(self: &Arc<Self>) -> StatusResponse {
        let last = self.last_view().await;
        let mut servers = Vec::new();
        for server in self.router.servers() {
            servers.push(server_status(&server, &last).await);
        }
        StatusResponse {
            version: env!("CARGO_PKG_VERSION").to_owned(),
            sessions: self.router.session_count(),
            servers,
        }
    }

    fn entry(&self, st: &ControlState, name: &str) -> ServerEntry {
        let cfg = st.config.servers.get(name);
        let registered = self.router.instance(name).is_some();
        ServerEntry {
            name: name.to_owned(),
            prefix: match (st.applied.get(name), cfg) {
                (Some(a), _) => a.prefix.clone(),
                (None, Some(c)) => c.effective_prefix(name),
                (None, None) => self
                    .router
                    .servers()
                    .into_iter()
                    .find(|s| s.name == name)
                    .map(|s| s.prefix.clone())
                    .unwrap_or_default(),
            },
            registered,
            config: cfg.cloned(),
            error: st.skipped.get(name).cloned(),
        }
    }

    /// Every configured or registered server.
    pub async fn servers(&self) -> ServersResponse {
        let st = self.state.lock().await;
        let mut names: BTreeSet<String> = st.config.servers.keys().cloned().collect();
        names.extend(self.router.servers().into_iter().map(|s| s.name.clone()));
        ServersResponse {
            servers: names.iter().map(|n| self.entry(&st, n)).collect(),
        }
    }

    /// Summary of the statistics log over `since` (a duration such as
    /// `7d`; [`DEFAULT_STATS_SINCE`] when `None`). Buffered events are
    /// flushed first.
    pub async fn stats(&self, since: Option<&str>) -> Result<StatsResponse, ControlError> {
        let st = self.router.stats().ok_or_else(|| {
            ControlError::Conflict(
                "the statistics log is disabled ([stats] enabled = false)".into(),
            )
        })?;
        let since = since.unwrap_or(DEFAULT_STATS_SINCE);
        let period = config::parse_duration(since)
            .map_err(|e| ControlError::Invalid("invalid `since`".into(), vec![e]))?;
        tokio::task::spawn_blocking(move || {
            st.flush(Duration::from_secs(1));
            let until = crate::stats::now_ms();
            let from = until.saturating_sub(period.as_millis() as u64);
            crate::stats::summarize_dir(st.dir(), from, until)
        })
        .await
        .map_err(|e| ControlError::Io(e.to_string()))?
        .map_err(|e| ControlError::Io(format!("cannot read the statistics log: {e}")))
        .map(|mut summary| {
            let mut sizes: Vec<_> = self.router.tool_list_bytes().into_iter().collect();
            sizes.sort();
            summary.lists = sizes
                .into_iter()
                .map(|(server, bytes)| crate::stats::ListSize {
                    server,
                    list_bytes: bytes,
                    est_list_tokens: crate::stats::est_tokens(bytes),
                })
                .collect();
            summary
        })
    }

    /// The failure log file, when a debug directory is known.
    fn failure_file(&self) -> Option<(PathBuf, usize)> {
        let settings = self.debug_now();
        let cfg = settings.diag.as_ref()?;
        Some((cfg.dir.join(crate::diag::FILE_NAME), cfg.keep))
    }

    async fn last_view(self: &Arc<Self>) -> LastView {
        let Some((file, _)) = self.failure_file() else {
            return LastView::default();
        };
        let me = self.clone();
        let map = tokio::task::spawn_blocking(move || {
            me.last_failures
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .get(&file)
                .clone()
        })
        .await
        .unwrap_or_default();
        LastView {
            map,
            diag: self.router.diag(),
        }
    }

    fn debug_view(&self) -> DebugStatus {
        let settings = self.debug_now();
        let layers = settings.layers();
        let available = settings.diag.is_some();
        let mode_of = |m: Option<config::DebugMode>| m.map(|m| m.as_str().to_owned());
        let global = layers
            .runtime
            .all
            .or(layers.cli.all)
            .or(layers.env.all)
            .unwrap_or(settings.global);
        let stats = self.router.diag().map(|d| d.stats());
        DebugStatus {
            mode: if available {
                global
            } else {
                config::DebugMode::Off
            }
            .as_str()
            .to_owned(),
            servers: self
                .router
                .servers()
                .iter()
                .map(|s| {
                    (
                        s.name.clone(),
                        settings.mode_for(&s.name).as_str().to_owned(),
                    )
                })
                .collect(),
            runtime: DebugOverride {
                all: mode_of(layers.runtime.all),
                servers: layers
                    .runtime
                    .servers
                    .iter()
                    .map(|(k, v)| (k.clone(), v.as_str().to_owned()))
                    .collect(),
            },
            raw: false,
            expires_in_secs: self
                .debug_until
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .map(|t| {
                    t.saturating_duration_since(tokio::time::Instant::now())
                        .as_secs()
                }),
            available,
            written: stats.map_or(0, |s| s.written),
            dropped: stats.map_or(0, |s| s.dropped),
        }
    }

    /// Sets the runtime debug layer (not persisted; replaces the previous
    /// runtime layer). With `for`, it reverts after that long.
    pub async fn set_debug(
        self: &Arc<Self>,
        req: DebugSetRequest,
    ) -> Result<DebugStatus, ControlError> {
        use std::sync::atomic::Ordering;
        let mode: config::DebugMode = req
            .mode
            .parse()
            .map_err(|e: String| ControlError::Invalid("invalid `mode`".into(), vec![e]))?;
        if req.raw {
            return Err(ControlError::Invalid(
                "raw capture is not available".into(),
                vec!["raw: must be false".into()],
            ));
        }
        for n in &req.servers {
            if !valid_server_name(n) {
                return Err(ControlError::Invalid(
                    "invalid `servers`".into(),
                    vec![format!("{n:?} is not a valid server name")],
                ));
            }
        }
        let lifetime = match &req.duration {
            Some(d) => Some(
                config::parse_duration(d)
                    .map_err(|e| ControlError::Invalid("invalid `for`".into(), vec![e]))?,
            ),
            None => None,
        };
        if self.debug_now().diag.is_none() {
            return Err(ControlError::Conflict(
                "no debug directory can be determined; set [debug] dir".into(),
            ));
        }
        let epoch = self.debug_epoch.fetch_add(1, Ordering::SeqCst) + 1;
        *self.debug_until.lock().unwrap_or_else(|e| e.into_inner()) =
            lifetime.map(|d| tokio::time::Instant::now() + d);
        self.set_runtime_debug(config::DebugLayer::from_cli(Some(mode), &req.servers))
            .await;
        tracing::info!(
            mode = mode.as_str(),
            servers = req.servers.len(),
            "runtime debug override set"
        );
        if let Some(d) = lifetime {
            let weak = Arc::downgrade(self);
            tokio::spawn(async move {
                tokio::time::sleep(d).await;
                let Some(c) = weak.upgrade() else { return };
                if c.debug_epoch.load(Ordering::SeqCst) == epoch {
                    *c.debug_until.lock().unwrap_or_else(|e| e.into_inner()) = None;
                    c.set_runtime_debug(config::DebugLayer::default()).await;
                    tracing::info!("runtime debug override expired");
                }
            });
        }
        Ok(self.debug_view())
    }

    /// Failure records of the debug log, filtered. Pending records are
    /// flushed first.
    pub async fn failures(&self, q: FailuresQuery) -> Result<FailuresResponse, ControlError> {
        let now = crate::stats::now_ms();
        let since_ms = match q.since.as_deref() {
            Some(s) => debug::parse_since(s, now)
                .map_err(|e| ControlError::Invalid("invalid `since`".into(), vec![e]))?,
            None => 0,
        };
        let limit = q
            .limit
            .unwrap_or(debug::DEFAULT_LIMIT)
            .clamp(1, debug::MAX_LIMIT);
        let filter = debug::Filter {
            server: q.server,
            kind: q.kind,
            since_ms,
        };
        let Some((file, keep)) = self.failure_file() else {
            return Ok(FailuresResponse {
                records: Vec::new(),
            });
        };
        let diag = self.router.diag();
        let records = tokio::task::spawn_blocking(move || {
            if let Some(d) = diag {
                d.flush(Duration::from_millis(500));
            }
            debug::read_failures(&file, keep, &filter, limit)
        })
        .await
        .map_err(|e| ControlError::Io(e.to_string()))?;
        Ok(FailuresResponse { records })
    }

    /// The runtime debug state.
    pub fn debug_state(&self) -> DebugStatus {
        self.debug_view()
    }

    /// Stops every backend (broker shutdown).
    pub async fn shutdown(&self) {
        self.router.shutdown().await;
    }
}

// ------------------------------------------------------------------ routes

/// Admin routes, relative to [`api::BASE`]. Authentication and the loopback
/// check are applied by the HTTP layer.
pub fn routes(control: Arc<Control>) -> axum::Router {
    axum::Router::new()
        .route("/status", get(get_status))
        .route("/servers", get(get_servers).post(post_server))
        .route("/servers/{name}", axum::routing::delete(delete_server))
        .route("/servers/{name}/stop", post(post_stop))
        .route("/servers/{name}/logs", get(get_logs))
        .route("/servers/{name}/refresh", post(post_refresh_one))
        .route("/reload", post(post_reload))
        .route("/refresh", post(post_refresh_all))
        .route("/stats", get(get_stats))
        .route("/debug", get(get_debug).post(post_debug))
        .route("/debug/failures", get(get_failures))
        .with_state(control)
}

async fn post_refresh_one(
    State(c): State<Arc<Control>>,
    UrlPath(name): UrlPath<String>,
) -> Result<Json<RefreshResult>, ControlError> {
    c.refresh(&name).await.map(Json)
}

async fn post_refresh_all(State(c): State<Arc<Control>>) -> Json<RefreshResponse> {
    Json(c.refresh_all().await)
}

async fn get_stats(
    State(c): State<Arc<Control>>,
    Query(q): Query<StatsQuery>,
) -> Result<Json<StatsResponse>, ControlError> {
    c.stats(q.since.as_deref()).await.map(Json)
}

async fn get_debug(State(c): State<Arc<Control>>) -> Json<DebugStatus> {
    Json(c.debug_state())
}

async fn post_debug(State(c): State<Arc<Control>>, body: Bytes) -> Response {
    if body.len() > MAX_ADMIN_BODY {
        return ControlError::Invalid("request body too large".into(), Vec::new()).into_response();
    }
    let req: DebugSetRequest = match serde_json::from_slice(&body) {
        Ok(r) => r,
        Err(e) => {
            return ControlError::Invalid("invalid request body".into(), vec![e.to_string()])
                .into_response()
        }
    };
    match c.set_debug(req).await {
        Ok(r) => Json(r).into_response(),
        Err(e) => e.into_response(),
    }
}

async fn get_failures(
    State(c): State<Arc<Control>>,
    Query(q): Query<FailuresQuery>,
) -> Result<Json<FailuresResponse>, ControlError> {
    c.failures(q).await.map(Json)
}

async fn get_status(State(c): State<Arc<Control>>) -> Json<StatusResponse> {
    Json(c.status().await)
}

async fn get_servers(State(c): State<Arc<Control>>) -> Json<ServersResponse> {
    Json(c.servers().await)
}

async fn post_server(State(c): State<Arc<Control>>, body: Bytes) -> Response {
    if body.len() > MAX_ADMIN_BODY {
        return ControlError::Invalid("request body too large".into(), Vec::new()).into_response();
    }
    let req: RegisterRequest = match serde_json::from_slice(&body) {
        Ok(r) => r,
        Err(e) => {
            return ControlError::Invalid("invalid request body".into(), vec![e.to_string()])
                .into_response()
        }
    };
    match c.register(req).await {
        Ok(r) => (StatusCode::CREATED, Json(r)).into_response(),
        Err(e) => e.into_response(),
    }
}

async fn delete_server(
    State(c): State<Arc<Control>>,
    UrlPath(name): UrlPath<String>,
) -> Result<Json<RemoveResponse>, ControlError> {
    c.remove(&name).await.map(Json)
}

async fn post_stop(
    State(c): State<Arc<Control>>,
    UrlPath(name): UrlPath<String>,
    Query(q): Query<StopQuery>,
) -> Result<Json<StopResponse>, ControlError> {
    c.stop(&name, q.force).await.map(Json)
}

async fn get_logs(
    State(c): State<Arc<Control>>,
    UrlPath(name): UrlPath<String>,
    Query(q): Query<LogsQuery>,
) -> Result<Json<LogsResponse>, ControlError> {
    c.logs(&name, q.lines).map(Json)
}

async fn post_reload(State(c): State<Arc<Control>>) -> Result<Json<ReloadResponse>, ControlError> {
    c.reload().await.map(Json)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn admin_peer_must_be_loopback() {
        for ok in [
            "127.0.0.1:1",
            "127.8.9.10:2",
            "[::1]:3",
            "[::ffff:127.0.0.1]:4",
        ] {
            assert!(peer_allowed(&ok.parse().unwrap()), "{ok}");
        }
        for bad in [
            "203.0.113.5:1",
            "0.0.0.0:2",
            "[2001:db8::1]:3",
            "[::ffff:203.0.113.5]:4",
            "[::]:5",
        ] {
            assert!(!peer_allowed(&bad.parse().unwrap()), "{bad}");
        }
    }

    #[test]
    fn server_names() {
        assert!(valid_server_name("example-1.v2_x"));
        for bad in ["", "a b", "a/b", "ä", &"a".repeat(65)] {
            assert!(!valid_server_name(bad), "{bad}");
        }
    }

    #[test]
    fn spec_resolution_never_leaks_values() {
        let s: ServerConfig = serde_json::from_str(
            r#"{"transport":"stdio","command":"prog","env":{"K":{"from_env":"MCPDOZE_TEST_UNSET_VAR_XYZ"}}}"#,
        )
        .unwrap();
        let e = build_spec(&s, &config::BrokerConfig::default()).unwrap_err();
        assert!(e.contains("MCPDOZE_TEST_UNSET_VAR_XYZ"), "{e}");
    }

    #[test]
    fn spec_strips_broker_token_variables() {
        let s: ServerConfig =
            serde_json::from_str(r#"{"transport":"stdio","command":"prog"}"#).unwrap();
        let spec = build_spec(&s, &config::BrokerConfig::default()).unwrap();
        assert!(spec.strip_env.contains("MCPDOZE_TOKEN"));
        let broker = config::BrokerConfig {
            token_env: Some("EXAMPLE_BROKER_TOKEN".into()),
            ..config::BrokerConfig::default()
        };
        let spec = build_spec(&s, &broker).unwrap();
        assert!(spec.strip_env.contains("MCPDOZE_TOKEN"));
        assert!(spec.strip_env.contains("EXAMPLE_BROKER_TOKEN"));
    }

    #[test]
    fn call_timeout_maps_into_the_spec_without_changing_the_launch() {
        let broker = config::BrokerConfig::default();
        let plain: ServerConfig =
            serde_json::from_str(r#"{"transport":"stdio","command":"prog"}"#).unwrap();
        let timed: ServerConfig =
            serde_json::from_str(r#"{"transport":"stdio","command":"prog","call_timeout":"90s"}"#)
                .unwrap();
        let a = build_spec(&plain, &broker).unwrap();
        let b = build_spec(&timed, &broker).unwrap();
        assert_eq!(a.call_timeout, None);
        assert_eq!(b.call_timeout, Some(Duration::from_secs(90)));
        let reg = |spec: BackendSpec| Applied {
            prefix: "p".into(),
            spec,
            catalog: CatalogOptions::default(),
            scope: ScopeOptions::default(),
        };
        assert!(reg(a).same_launch(&reg(b)));
    }
}

#[cfg(test)]
mod debug_reload_tests {
    use super::*;
    use crate::config::DebugMode;
    use crate::router::MemoryCatalog;

    const BEFORE: &str = r#"
[servers.srv]
transport = "stdio"
command = "prog"
probe = false
"#;

    const AFTER: &str = r#"
[debug]
mode = "failures"

[servers.srv]
transport = "stdio"
command = "prog"
probe = false
debug = "trace"
"#;

    /// A `[debug]` or `servers.*.debug` change applies on reload without
    /// touching the registration, so the backend (and its pid) survives.
    #[tokio::test]
    async fn debug_change_reloads_without_reregistering() {
        let dir = std::env::temp_dir().join(format!("mcpdoze-admin-debug-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("config.toml");
        std::fs::write(&path, BEFORE).unwrap();

        let router = Router::with(Arc::new(MemoryCatalog::default()), Default::default());
        let control = Control::new(
            router.clone(),
            Config::load(&path).unwrap(),
            Some(path.clone()),
        );
        let first = control.apply_initial().await;
        assert_eq!(first.added, vec!["srv".to_owned()]);
        assert_eq!(control.debug_now().mode_for("srv"), DebugMode::Off);

        std::fs::write(&path, AFTER).unwrap();
        let mut rx = control.debug_settings();
        let resp = control.reload().await.unwrap();
        assert!(resp.added.is_empty(), "{resp:?}");
        assert!(resp.removed.is_empty(), "{resp:?}");
        assert!(resp.changed.is_empty(), "{resp:?}");
        assert!(resp.restart_required.is_empty(), "{resp:?}");
        assert!(router.server("srv").is_some());

        assert!(rx.has_changed().unwrap());
        rx.mark_unchanged();
        let now = control.debug_now();
        assert_eq!(now.mode_for("srv"), DebugMode::Trace);
        assert_eq!(now.global, DebugMode::Failures);

        // Runtime override wins over the config and does not reregister.
        control
            .set_runtime_debug(config::DebugLayer::from_cli(Some(DebugMode::Off), &[]))
            .await;
        assert_eq!(control.debug_now().mode_for("srv"), DebugMode::Off);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn optimize_change_is_flagged_without_reregistering() {
        const SERVER: &str = "[servers.srv]\ntransport = \"stdio\"\ncommand = \"c\"\n";
        let dir = std::env::temp_dir().join(format!("mcpdoze-admin-opt-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("config.toml");
        std::fs::write(&path, SERVER).unwrap();

        let router = Router::with(Arc::new(MemoryCatalog::default()), Default::default());
        let control = Control::new(
            router.clone(),
            Config::load(&path).unwrap(),
            Some(path.clone()),
        );
        assert_eq!(control.apply_initial().await.added, vec!["srv".to_owned()]);

        // Adding an optimize table flags the change; the backend is kept.
        std::fs::write(
            &path,
            format!("{SERVER}[servers.srv.optimize]\nminify_json = true\n"),
        )
        .unwrap();
        let resp = control.reload().await.unwrap();
        assert!(resp.optimize_changed, "{resp:?}");
        assert!(resp.changed.is_empty(), "{resp:?}");
        assert!(resp.restart_required.is_empty(), "{resp:?}");
        assert!(resp.added.is_empty() && resp.removed.is_empty(), "{resp:?}");
        assert!(router.server("srv").is_some());

        // The same file again is not a change.
        let resp = control.reload().await.unwrap();
        assert!(!resp.optimize_changed, "{resp:?}");
        let _ = std::fs::remove_dir_all(&dir);
    }
}
