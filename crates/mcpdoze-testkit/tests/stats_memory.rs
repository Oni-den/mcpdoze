// SPDX-License-Identifier: GPL-3.0-or-later

//! M11 end to end: stateless clients are counted by address and user agent,
//! idle-unloaded servers leave actual memory but stay in the baseline, and
//! the log holds no client identity and no error text.

#[path = "support/harness.rs"]
mod harness;

use std::net::{IpAddr, Ipv4Addr};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use harness::{wait_until, with_timeout, Broker, Client};
use mcpdoze_core::backend::BackendSpec;
use mcpdoze_core::config::StatsConfig;
use mcpdoze_core::router::{MemoryCatalog, Router};
use mcpdoze_core::stats::{self, Stats};
use mcpdoze_testkit::MockServerSpec;
use serde_json::{json, Value};

const BIN: &str = env!("CARGO_BIN_EXE_mock-mcp-stdio");
const LIMIT: Duration = Duration::from_secs(90);
const UA_A: &str = "example-agent-alpha/1.0";
const UA_B: &str = "example-agent-beta/2.0";
const ERROR_TEXT: &str = "rate limit exceeded: marker-5c91e0";

fn read_log(dir: &Path) -> String {
    let mut out = String::new();
    for e in std::fs::read_dir(dir).unwrap() {
        let p = e.unwrap().path();
        if p.extension().is_some_and(|x| x == "jsonl") {
            out.push_str(&std::fs::read_to_string(p).unwrap());
        }
    }
    out
}

fn events(text: &str, ev: &str) -> Vec<Value> {
    text.lines()
        .filter_map(|l| serde_json::from_str::<Value>(l).ok())
        .filter(|e| e["ev"] == ev)
        .collect()
}

fn samples(dir: &Path) -> Vec<Value> {
    events(&read_log(dir), "sample")
}

struct Setup {
    router: Arc<Router>,
    st: Arc<Stats>,
    broker: Broker,
    dir: tempfile::TempDir,
}

async fn setup(servers: usize, spec: impl Fn() -> MockServerSpec, idle: Duration) -> Setup {
    let dir = tempfile::tempdir().unwrap();
    let router = Router::with(Arc::new(MemoryCatalog::default()), harness::tuning());
    for i in 0..servers {
        let b = BackendSpec::new(BIN, spec().args())
            .idle_ttl(idle)
            .start_timeout(Duration::from_secs(20));
        let prefix = if servers == 1 {
            "m".to_owned()
        } else {
            format!("m{i}")
        };
        router.register(&format!("mock{i}"), &prefix, b).unwrap();
    }
    let cfg = StatsConfig {
        sample_interval_secs: 1,
        ..StatsConfig::default()
    };
    let st = Stats::start(&cfg, dir.path().to_path_buf()).unwrap();
    router.set_stats(st.clone());
    let broker = Broker::start(router.clone()).await;
    Setup {
        router,
        st,
        broker,
        dir,
    }
}

/// Waits for a sample with `clients == n` and returns the run's samples.
async fn wait_clients(s: &Setup, n: u64) -> Vec<Value> {
    let dir = s.dir.path().to_path_buf();
    let st = s.st.clone();
    wait_until(
        "a sample with the client count",
        Duration::from_secs(20),
        || {
            st.flush(Duration::from_secs(1));
            samples(&dir).iter().any(|x| x["clients"] == n)
        },
    )
    .await;
    samples(&dir)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_user_agents_are_two_clients() {
    with_timeout(LIMIT, async {
        let s = setup(
            1,
            || MockServerSpec::new().tools(&["echo"]),
            Duration::from_secs(60),
        )
        .await;
        for (i, ua) in [UA_A, UA_B].iter().enumerate() {
            let c = Client::stateless(s.broker.addr, ua);
            let r = c.call(i as i64 + 1, "echo", json!({})).await;
            assert!(r["result"].is_object(), "{r}");
        }
        let all = wait_clients(&s, 2).await;
        let two = all.iter().find(|x| x["clients"] == 2).unwrap();
        assert_eq!(two["stateless_clients"], 2, "{two}");
        s.broker.finish().await;
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn same_user_agent_twice_is_one_client() {
    with_timeout(LIMIT, async {
        let s = setup(
            1,
            || MockServerSpec::new().tools(&["echo"]),
            Duration::from_secs(60),
        )
        .await;
        for id in 1..=2 {
            let c = Client::stateless(s.broker.addr, UA_A);
            let r = c.call(id, "echo", json!({})).await;
            assert!(r["result"].is_object(), "{r}");
        }
        let all = wait_clients(&s, 1).await;
        assert!(
            all.iter().all(|x| x["clients"].as_u64().unwrap() <= 1),
            "{all:?}"
        );
        s.broker.finish().await;
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn idle_unloaded_servers_leave_actual_memory_but_not_the_baseline() {
    with_timeout(LIMIT, async {
        // The test process stands in for the broker here, so the total saving
        // (which subtracts the broker) can be negative: compare backends only.
        let s = setup(
            6,
            || MockServerSpec::new().tools(&["echo"]),
            Duration::from_millis(2500),
        )
        .await;
        let c = Client::init(s.broker.addr).await;
        for i in 0..6 {
            let r = c
                .rpc(
                    i as i64 + 1,
                    "tools/call",
                    json!({"name": format!("m{i}__echo"), "arguments": {}}),
                )
                .await;
            assert!(r["result"].is_object(), "{r}");
        }
        let dir = s.dir.path().to_path_buf();
        let st = s.st.clone();
        // Every server gets unloaded after the idle TTL; wait for a sample
        // taken afterwards.
        wait_until(
            "a sample with every backend unloaded and a baseline",
            Duration::from_secs(40),
            || {
                st.flush(Duration::from_secs(1));
                let text = read_log(&dir);
                let unloads = events(&text, "unload").len();
                let last = samples(&dir).into_iter().last();
                unloads >= 6
                    && last.is_some_and(|x| {
                        let mb = |k: &str| x[k].as_f64().unwrap_or(f64::NAN);
                        x["clients"] == 1
                            && x["running_instances"] == 0
                            && mb("baseline_mb") > 0.0
                            && (mb("actual_mb") - mb("broker_private_mb")).abs() < 0.2
                    })
            },
        )
        .await;
        assert!(s.st.flush(Duration::from_secs(5)));
        let sum = stats::summarize_dir(s.dir.path(), 0, stats::now_ms() + 1000).unwrap();
        assert!(sum.memory.samples_with_baseline > 0, "{:?}", sum.memory);
        assert!(sum.memory.avg_baseline_mb > 0.0, "{:?}", sum.memory);
        s.broker.finish().await;
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn log_holds_no_identity_and_no_error_text() {
    with_timeout(LIMIT, async {
        let s = setup(
            1,
            || {
                MockServerSpec::new()
                    .tools(&["echo"])
                    .tool_error(ERROR_TEXT)
            },
            Duration::from_secs(60),
        )
        .await;
        let c = Client::stateless(s.broker.addr, UA_A);
        let r = c.call(1, "fail", json!({})).await;
        assert_eq!(r["result"]["isError"], true, "{r}");
        let ok = c.call(2, "echo", json!({})).await;
        assert!(ok["result"].is_object(), "{ok}");
        wait_clients(&s, 1).await;
        assert!(s.st.flush(Duration::from_secs(5)));

        let text = read_log(s.dir.path());
        let key = s
            .router
            .client_key(Some(IpAddr::V4(Ipv4Addr::LOCALHOST)), Some(UA_A));
        for private in [
            UA_A,
            "127.0.0.1",
            ERROR_TEXT,
            &key.to_string(),
            &format!("{key:x}"),
        ] {
            assert!(!text.contains(private), "log leaks {private:?}:\n{text}");
        }
        let calls = events(&text, "call");
        let failed = calls.iter().find(|e| e["name"] == "fail").unwrap();
        assert_eq!(failed["error_class"], "rate_limit", "{failed}");
        assert_eq!(failed["ok"], false);
        let fine = calls.iter().find(|e| e["name"] == "echo").unwrap();
        assert!(fine.get("error_class").is_none(), "{fine}");
        s.broker.finish().await;
    })
    .await;
}
