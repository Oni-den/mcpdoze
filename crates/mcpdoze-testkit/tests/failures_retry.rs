// SPDX-License-Identifier: GPL-3.0-or-later

//! M13 read-only retry end to end (WP-7, plan 5.5): a `readOnlyHint` tool
//! call lost in a backend crash is sent once more to a fresh process; tools
//! without the hint, `retry_read_only = false`, a second crash and an agent
//! cancel during the second attempt behave as specified. Every test has a
//! hard timeout; mocks are killed when their handles drop.

use std::future::Future;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use mcpdoze_core::backend::{jsonrpc, BackendSpec, StateKind, Tuning};
use mcpdoze_core::config::StatsConfig;
use mcpdoze_core::router::{MemoryCatalog, Router, Session};
use mcpdoze_core::stats::Stats;
use mcpdoze_testkit::MockServerSpec;
use serde_json::{json, Value};
use tokio::time::{sleep, timeout, Instant};

const BIN: &str = env!("CARGO_BIN_EXE_mock-mcp-stdio");
const VERSION: &str = "2025-11-25";
const RETRY_TEXT: &str = "backend connection closed (retried once after a backend crash)";

fn tuning() -> Tuning {
    Tuning {
        stop_grace: Duration::from_millis(300),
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

/// The crash-once mock: `slow` exits the process on launch 1 only.
fn crashing(dir: &Path, read_only: &[&str]) -> MockServerSpec {
    MockServerSpec::new()
        .tools(&["slow", "echo"])
        .read_only(read_only)
        .state_dir(dir)
        .crash_on_tool("slow")
        .crash_once()
        .delay_ms(50)
}

fn call_msg(id: i64, tool: &str, token: Option<&str>) -> Value {
    let mut params = json!({"name": format!("p__{tool}"), "arguments": {"text": "hi"}});
    if let Some(t) = token {
        params["_meta"] = json!({"progressToken": t});
    }
    json!({"jsonrpc":"2.0","id":id,"method":"tools/call","params":params})
}

async fn call(r: &Router, s: &Arc<Session>, id: i64, tool: &str) -> Value {
    timeout(
        Duration::from_secs(60),
        r.handle(s, call_msg(id, tool, None)),
    )
    .await
    .expect("call timed out")
    .expect("response")
}

/// Lists the tools so the catalog holds a valid entry (and the backend runs:
/// launch 1).
async fn list(r: &Router, s: &Arc<Session>) {
    let msg = json!({"jsonrpc":"2.0","id":0,"method":"tools/list","params":{}});
    let resp = timeout(Duration::from_secs(60), r.handle(s, msg))
        .await
        .expect("list timed out")
        .expect("response");
    assert!(resp["result"]["tools"].is_array(), "{resp}");
}

fn error_text(resp: &Value) -> String {
    assert_eq!(
        resp["error"]["code"],
        jsonrpc::BACKEND_UNAVAILABLE,
        "not a refusal: {resp}"
    );
    resp["error"]["message"].as_str().unwrap().to_owned()
}

fn launches(dir: &Path) -> u64 {
    std::fs::read_to_string(dir.join("launches"))
        .ok()
        .and_then(|s| s.trim().parse().ok())
        .unwrap_or(0)
}

async fn wait_for(what: &str, mut ok: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(15);
    while !ok() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        sleep(Duration::from_millis(10)).await;
    }
}

/// The `call` events of the statistics log for tool `slow`.
fn slow_calls(dir: &Path) -> Vec<Value> {
    let mut text = String::new();
    for e in std::fs::read_dir(dir).unwrap() {
        text.push_str(&std::fs::read_to_string(e.unwrap().path()).unwrap_or_default());
    }
    text.lines()
        .filter_map(|l| serde_json::from_str::<Value>(l).ok())
        .filter(|e| e["ev"] == "call" && e["name"].as_str().is_some_and(|n| n.ends_with("slow")))
        .collect()
}

/// A read-only call lost in a crash succeeds on a fresh process: one `call`
/// event with `retried`, two spawns, progress routed under the agent's token.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn read_only_call_is_retried_after_a_crash() {
    guarded(async {
        let dir = tempfile::tempdir().unwrap();
        let logdir = tempfile::tempdir().unwrap();
        let (r, s) = setup(stdio(&crashing(dir.path(), &["slow"])));
        let st = Stats::start(&StatsConfig::default(), logdir.path().to_path_buf()).unwrap();
        r.set_stats(st.clone());
        list(&r, &s).await;
        assert_eq!(launches(dir.path()), 1);

        let resp = timeout(
            Duration::from_secs(60),
            r.handle(&s, call_msg(1, "slow", Some("agent-token"))),
        )
        .await
        .expect("call timed out")
        .expect("response");
        assert!(resp["result"].is_object(), "not a result: {resp}");
        assert_eq!(resp["id"], 1);
        assert_eq!(launches(dir.path()), 2);
        let inst = r.instance("srv").unwrap();
        assert_eq!(inst.spawn_count(), 2);
        assert_eq!(s.in_flight(), 0);
        assert_eq!(inst.in_flight(), 0);

        // Progress of the second attempt reaches the agent under its token.
        let progress: Vec<Value> = s
            .take_notifications()
            .into_iter()
            .filter(|n| n["method"] == "notifications/progress")
            .collect();
        assert!(!progress.is_empty(), "no progress routed");
        assert!(
            progress
                .iter()
                .all(|n| n["params"]["progressToken"] == "agent-token"),
            "{progress:?}"
        );

        assert!(st.flush(Duration::from_secs(5)));
        let calls = slow_calls(logdir.path());
        assert_eq!(calls.len(), 1, "one call event: {calls:?}");
        assert_eq!(calls[0]["retried"], true, "{}", calls[0]);
        assert_eq!(calls[0]["ok"], true, "{}", calls[0]);
        assert!(
            calls[0].get("fail").is_none_or(Value::is_null),
            "{}",
            calls[0]
        );
        r.shutdown().await;
    })
    .await;
}

/// The same crash on a tool without `readOnlyHint`: `crash_in_flight`, no
/// spawn until the next call, which then succeeds on launch 2.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tool_without_hint_is_not_retried() {
    guarded(async {
        let dir = tempfile::tempdir().unwrap();
        let logdir = tempfile::tempdir().unwrap();
        let (r, s) = setup(stdio(&crashing(dir.path(), &["echo"])));
        let st = Stats::start(&StatsConfig::default(), logdir.path().to_path_buf()).unwrap();
        r.set_stats(st.clone());
        list(&r, &s).await;
        let msg = error_text(&call(&r, &s, 1, "slow").await);
        assert_eq!(msg, "backend connection closed");
        sleep(Duration::from_millis(500)).await;
        assert_eq!(launches(dir.path()), 1, "no spawn until the next call");
        assert!(call(&r, &s, 2, "slow").await["result"].is_object());
        assert_eq!(launches(dir.path()), 2);

        assert!(st.flush(Duration::from_secs(5)));
        let calls = slow_calls(logdir.path());
        assert_eq!(calls.len(), 2, "{calls:?}");
        assert_eq!(calls[0]["fail"], "crash_in_flight", "{}", calls[0]);
        assert!(
            calls.iter().all(|c| c.get("retried").is_none()),
            "{calls:?}"
        );
        r.shutdown().await;
    })
    .await;
}

/// `retry_read_only = false`: a read-only call is not retried.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn retry_can_be_turned_off() {
    guarded(async {
        let dir = tempfile::tempdir().unwrap();
        let spec = stdio(&crashing(dir.path(), &["slow"])).retry_read_only(false);
        let (r, s) = setup(spec);
        list(&r, &s).await;
        let msg = error_text(&call(&r, &s, 1, "slow").await);
        assert_eq!(msg, "backend connection closed");
        sleep(Duration::from_millis(500)).await;
        assert_eq!(launches(dir.path()), 1);
        r.shutdown().await;
    })
    .await;
}

/// Crash on both attempts: the retry text, and no third spawn (the second
/// crash backs off).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn second_crash_returns_the_retry_text() {
    guarded(async {
        let dir = tempfile::tempdir().unwrap();
        let mock = MockServerSpec::new()
            .tools(&["slow", "echo"])
            .read_only(&["slow"])
            .state_dir(dir.path())
            .crash_on_tool("slow");
        let (r, s) = setup(stdio(&mock));
        list(&r, &s).await;
        let msg = error_text(&call(&r, &s, 1, "slow").await);
        assert_eq!(msg, RETRY_TEXT);
        assert_eq!(launches(dir.path()), 2);
        let inst = r.instance("srv").unwrap();
        wait_for("failed state", || inst.state() == StateKind::Failed).await;
        sleep(Duration::from_millis(500)).await;
        assert_eq!(launches(dir.path()), 2, "no third spawn");
        assert_eq!(s.in_flight(), 0);
        assert_eq!(inst.in_flight(), 0);
        r.shutdown().await;
    })
    .await;
}

/// An agent cancel during the second attempt: `request cancelled` and
/// nothing left in flight.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancel_during_the_second_attempt() {
    guarded(async {
        let dir = tempfile::tempdir().unwrap();
        let mock = MockServerSpec::new()
            .tools(&["slow", "echo"])
            .read_only(&["slow"])
            .state_dir(dir.path())
            .crash_on_tool("slow")
            .crash_once()
            .delay_ms(30_000);
        let (r, s) = setup(stdio(&mock));
        list(&r, &s).await;
        let inst = r.instance("srv").unwrap();
        let task = {
            let (r, s) = (r.clone(), s.clone());
            tokio::spawn(async move { r.handle(&s, call_msg(7, "slow", None)).await })
        };
        wait_for("second attempt in flight", || {
            launches(dir.path()) == 2
                && inst.state() == StateKind::Running
                && inst.pending_calls() == 1
        })
        .await;
        assert_eq!(s.in_flight(), 1, "entry registered for the whole call");
        let cancel = json!({"jsonrpc":"2.0","method":"notifications/cancelled",
            "params":{"requestId":7,"reason":"test"}});
        assert!(r.handle(&s, cancel).await.is_none());
        let resp = timeout(Duration::from_secs(10), task)
            .await
            .expect("cancelled call did not end")
            .unwrap()
            .expect("response");
        assert_eq!(resp["error"]["code"], jsonrpc::REQUEST_CANCELLED, "{resp}");
        assert_eq!(resp["error"]["message"], "request cancelled");
        assert_eq!(s.in_flight(), 0);
        wait_for("instance idle", || {
            inst.in_flight() == 0 && inst.pending_calls() == 0
        })
        .await;
        assert_eq!(launches(dir.path()), 2);
        r.shutdown().await;
    })
    .await;
}
