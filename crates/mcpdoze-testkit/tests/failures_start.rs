// SPDX-License-Identifier: GPL-3.0-or-later

//! M13 start-failure classes end to end (WP-5): `config_error` on the first
//! call to a broken server, the transparent start retry, `http_auth` without
//! backoff, the scrubbed cause line and the zero first-crash backoff. Every
//! test has a hard timeout; mocks are killed when their handles drop.

use std::future::Future;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use mcpdoze_core::backend::{jsonrpc, BackendSpec, FailClass, StateKind, Tuning};
use mcpdoze_core::router::{MemoryCatalog, Router, Session};
use mcpdoze_testkit::{MockHttpSpec, MockServerSpec};
use serde_json::{json, Value};
use tokio::time::{sleep, timeout, Instant};

const BIN: &str = env!("CARGO_BIN_EXE_mock-mcp-stdio");
const HTTP_BIN: &str = env!("CARGO_BIN_EXE_mock-mcp-http");
const VERSION: &str = "2025-11-25";
/// Planted in the backend's env and printed on its stderr; must never reach
/// the agent.
const CANARY: &str = "canary-start-secret-7d41c9";

fn tuning() -> Tuning {
    Tuning {
        stop_grace: Duration::from_millis(300),
        // Long enough that a call right after a repeated crash lands inside
        // the backoff even on a slow runner.
        backoff_base: Duration::from_secs(3),
        backoff_max: Duration::from_secs(6),
        healthy_reset: Duration::from_secs(30),
        list_timeout: Duration::from_secs(30),
    }
}

async fn guarded<F: Future>(f: F) -> F::Output {
    timeout(Duration::from_secs(90), f)
        .await
        .expect("test exceeded its hard timeout")
}

fn setup(spec: BackendSpec) -> (Arc<Router>, Arc<Session>) {
    let router = Router::with(Arc::new(MemoryCatalog::default()), tuning());
    router.register("srv", "p", spec).unwrap();
    let session = router.create_session(VERSION);
    (router, session)
}

fn stdio(mock: &MockServerSpec) -> BackendSpec {
    BackendSpec::new(BIN, mock.args()).start_timeout(Duration::from_secs(20))
}

async fn call(r: &Router, s: &Arc<Session>, id: i64, tool: &str) -> Value {
    let msg = json!({"jsonrpc":"2.0","id":id,"method":"tools/call",
        "params":{"name": format!("p__{tool}"), "arguments": {"text": "hi"}}});
    timeout(Duration::from_secs(60), r.handle(s, msg))
        .await
        .expect("call timed out")
        .expect("response")
}

fn error_text(resp: &Value) -> String {
    assert_eq!(
        resp["error"]["code"],
        jsonrpc::BACKEND_UNAVAILABLE,
        "not a refusal: {resp}"
    );
    resp["error"]["message"].as_str().unwrap().to_owned()
}

fn ok(resp: &Value) {
    assert!(resp.get("result").is_some(), "not a result: {resp}");
}

fn launches(dir: &Path) -> u64 {
    std::fs::read_to_string(dir.join("launches"))
        .ok()
        .and_then(|s| s.trim().parse().ok())
        .unwrap_or(0)
}

async fn wait_state(r: &Router, want: StateKind) {
    let inst = r.instance("srv").unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    while inst.state() != want {
        assert!(Instant::now() < deadline, "state {:?}", inst.state());
        sleep(Duration::from_millis(20)).await;
    }
}

/// `--fail-always`: the first call already returns `config_error` with the
/// module line, after exactly two launches; later calls within the
/// re-check spawn nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn broken_server_is_config_error_on_the_first_call() {
    guarded(async {
        let dir = tempfile::tempdir().unwrap();
        let mock = MockServerSpec::new()
            .tools(&["echo"])
            .state_dir(dir.path())
            .fail_always();
        let (r, s) = setup(stdio(&mock));
        let msg = error_text(&call(&r, &s, 1, "echo").await);
        assert!(
            msg.starts_with(
                "backend cannot start (config_error): Error: Cannot find module 'example-missing'"
            ),
            "{msg}"
        );
        assert!(
            msg.ends_with("or fix the server and run \"mcpdoze reload\""),
            "{msg}"
        );
        assert!(msg.contains("; next attempt in 30 s"), "{msg}");
        assert_eq!(launches(dir.path()), 2);
        let inst = r.instance("srv").unwrap();
        let f = inst.failure().expect("failed");
        assert_eq!(f.class, FailClass::ConfigError);
        assert_eq!(f.cause, "Error: Cannot find module 'example-missing'");
        for id in 2..5 {
            let again = error_text(&call(&r, &s, id, "echo").await);
            assert!(again.contains("(config_error)"), "{again}");
        }
        assert_eq!(launches(dir.path()), 2, "no spawn within the re-check");
        r.shutdown().await;
    })
    .await;
}

/// `--fail-starts 1`: the transparent retry makes the first call succeed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn one_failed_start_is_retried_transparently() {
    guarded(async {
        let dir = tempfile::tempdir().unwrap();
        let mock = MockServerSpec::new()
            .tools(&["echo"])
            .state_dir(dir.path())
            .fail_starts(1);
        let (r, s) = setup(stdio(&mock));
        ok(&call(&r, &s, 1, "echo").await);
        assert_eq!(launches(dir.path()), 2);
        let inst = r.instance("srv").unwrap();
        assert_eq!(inst.failures(), 0);
        assert_eq!(inst.spawn_count(), 2);
        r.shutdown().await;
    })
    .await;
}

/// `--slow-first-start` above the start timeout: the retry succeeds.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn slow_first_start_succeeds_on_the_retry() {
    guarded(async {
        let dir = tempfile::tempdir().unwrap();
        let mock = MockServerSpec::new()
            .tools(&["echo"])
            .state_dir(dir.path())
            .slow_first_start_ms(6000);
        let spec = BackendSpec::new(BIN, mock.args()).start_timeout(Duration::from_secs(3));
        let (r, s) = setup(spec);
        let t0 = Instant::now();
        ok(&call(&r, &s, 1, "echo").await);
        assert!(t0.elapsed() < Duration::from_secs(6), "{:?}", t0.elapsed());
        assert_eq!(launches(dir.path()), 2);
        r.shutdown().await;
    })
    .await;
}

/// HTTP 401 at start: `http_auth` text; once the credential works the very
/// next call succeeds without any wait.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn auth_failure_retries_on_the_next_call() {
    guarded(async {
        let dir = tempfile::tempdir().unwrap();
        let flag = dir.path().join("authorised");
        let srv = MockHttpSpec::new()
            .auth_fail_until(&flag)
            .program(HTTP_BIN)
            .spawn()
            .await
            .expect("mock-mcp-http");
        let (r, s) = setup(BackendSpec::http(srv.url()));
        let msg = error_text(&call(&r, &s, 1, "echo").await);
        assert_eq!(
            msg,
            "backend authentication failed (http_auth): upstream answered HTTP 401; \
             update the credential and call again"
        );
        let inst = r.instance("srv").unwrap();
        assert_eq!(inst.failures(), 0);
        assert_eq!(inst.spawn_count(), 1, "auth is not retried transparently");
        let again = error_text(&call(&r, &s, 2, "echo").await);
        assert!(again.contains("(http_auth)"), "{again}");
        assert_eq!(inst.spawn_count(), 2, "no backoff: every call tries");
        std::fs::write(&flag, "ok").unwrap();
        ok(&call(&r, &s, 3, "echo").await);
        assert_eq!(inst.spawn_count(), 3);
        r.shutdown().await;
    })
    .await;
}

/// An env value the backend prints on stderr before dying is absent from
/// the returned text and the status cause.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stderr_canary_never_reaches_the_agent() {
    guarded(async {
        let dir = tempfile::tempdir().unwrap();
        let script = dir.path().join("script.json");
        let steps = json!([{
            "on": {"method": "initialize"},
            "do": [
                {"stderr": format!("Error: token {CANARY} was rejected")},
                {"exit": {"code": 1}}
            ]
        }]);
        std::fs::write(&script, steps.to_string()).unwrap();
        let mock = MockServerSpec::new().tools(&["echo"]).script(&script);
        let mut spec = stdio(&mock);
        spec.env.insert("MCPDOZE_TEST_CANARY".into(), CANARY.into());
        let (r, s) = setup(spec);
        let resp = call(&r, &s, 1, "echo").await;
        let msg = error_text(&resp);
        assert!(!resp.to_string().contains(CANARY), "canary leaked: {resp}");
        assert!(msg.contains("(config_error)"), "{msg}");
        // The line is still the cause, with the value replaced.
        assert!(msg.contains("Error: token <"), "{msg}");
        assert!(msg.contains("> was rejected"), "{msg}");
        let f = r.instance("srv").unwrap().failure().expect("failed");
        assert!(!f.cause.contains(CANARY), "{}", f.cause);
        r.shutdown().await;
    })
    .await;
}

/// The first crash after a healthy run restarts on the very next call; a
/// second crash soon after backs off.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn first_crash_restarts_at_once_second_backs_off() {
    guarded(async {
        let mock = MockServerSpec::new().tools(&["echo", "exit"]).exit_code(7);
        let (r, s) = setup(stdio(&mock));
        let inst = r.instance("srv").unwrap();
        ok(&call(&r, &s, 1, "echo").await);
        let crashed = error_text(&call(&r, &s, 2, "exit").await);
        assert!(crashed.contains("connection closed"), "{crashed}");
        wait_state(&r, StateKind::Failed).await;
        assert_eq!(inst.failures(), 1);
        ok(&call(&r, &s, 3, "echo").await);
        assert_eq!(inst.spawn_count(), 2, "restarted at once");

        error_text(&call(&r, &s, 4, "exit").await);
        wait_state(&r, StateKind::Failed).await;
        assert_eq!(inst.failures(), 2);
        let refused = error_text(&call(&r, &s, 5, "echo").await);
        assert!(
            refused.starts_with("backend unavailable: exit_unexpected: "),
            "{refused}"
        );
        assert!(refused.contains("; retry in "), "{refused}");
        assert_eq!(inst.spawn_count(), 2, "second crash backs off");
        let f = inst.failure().expect("failed");
        assert_eq!(f.class, FailClass::Crash);
        assert!(f.retry_in.is_some_and(|d| d > Duration::ZERO));
        r.shutdown().await;
    })
    .await;
}
