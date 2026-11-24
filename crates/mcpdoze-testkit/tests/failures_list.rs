// SPDX-License-Identifier: GPL-3.0-or-later

//! Stale catalog fallback (M13, WP-6): an entry with another launch
//! fingerprint is listed at once with zero backends running and refreshed
//! behind the request (`list_changed`); a list that times out with no entry
//! answers without the server and a later list has it; a stale entry never
//! makes a tool read-only for the result cache.

#[path = "support/harness.rs"]
mod harness;

use std::sync::Arc;
use std::time::Duration;

use harness::{with_timeout, Broker, Client};
use mcpdoze_core::backend::BackendSpec;
use mcpdoze_core::config::Config;
use mcpdoze_core::router::optimize::ServerPolicy;
use mcpdoze_core::router::{Catalog, CatalogEntry, CatalogOptions, MemoryCatalog, Router, Session};
use mcpdoze_testkit::MockServerSpec;
use serde_json::{json, Value};

const BIN: &str = env!("CARGO_BIN_EXE_mock-mcp-stdio");
const LIMIT: Duration = Duration::from_secs(90);
/// Test hook of the list timeout (milliseconds).
const LIST_TIMEOUT_ENV: &str = "MCPDOZE_TEST_LIST_TIMEOUT_MS";

fn spec(mock: MockServerSpec) -> BackendSpec {
    BackendSpec::new(BIN, mock.args()).start_timeout(Duration::from_secs(20))
}

fn foreign(tools: Vec<Value>) -> CatalogEntry {
    CatalogEntry {
        version: mcpdoze_core::router::CATALOG_VERSION,
        fingerprint: "v1-foreign".into(),
        tools,
        ..CatalogEntry::default()
    }
}

fn names(list: &[Value]) -> Vec<String> {
    list.iter()
        .map(|t| t["name"].as_str().unwrap().to_owned())
        .collect()
}

fn saw_list_changed(s: &Session, seen: &mut bool) {
    *seen |= s
        .take_notifications()
        .iter()
        .any(|n| n["method"] == "notifications/tools/list_changed");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stale_entry_is_listed_with_zero_backends_then_refreshed() {
    with_timeout(LIMIT, async {
        let catalog = Arc::new(MemoryCatalog::default());
        let router = Router::with(catalog.clone(), harness::tuning());
        router
            .register_with(
                "m",
                "m",
                spec(MockServerSpec::new().tools(&["fresh"])),
                CatalogOptions {
                    probe: true,
                    max_age: None,
                },
            )
            .unwrap();
        // The registration probe fills the entry; then another launch spec
        // is simulated by overwriting it with a foreign fingerprint.
        harness::wait_until("probe", Duration::from_secs(20), || {
            router.refresh_count() >= 1
        })
        .await;
        catalog.put("m", foreign(vec![json!({"name": "old"})]));

        let server = router.server("m").unwrap();
        let s = router.create_session("2025-11-25");
        s.open_stream().unwrap();
        // Served at once from the stale entry; the server is not started.
        assert_eq!(names(&router.list_tools(&s).await), ["m__old"]);
        assert_eq!(server.instance.spawn_count(), 0);

        let mut changed = false;
        harness::wait_until("list_changed", Duration::from_secs(20), || {
            saw_list_changed(&s, &mut changed);
            changed
        })
        .await;
        assert_eq!(names(&router.list_tools(&s).await), ["m__fresh"]);
        let e = catalog.entry("m").unwrap();
        assert_ne!(e.fingerprint, "v1-foreign");
        assert_eq!(server.instance.spawn_count(), 0, "probe is a throwaway");
        router.shutdown().await;
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn list_timeout_without_entry_skips_server_then_refresh_fills_it() {
    with_timeout(LIMIT, async {
        let router = Router::with(Arc::new(MemoryCatalog::default()), harness::tuning());
        router
            .register(
                "m",
                "m",
                spec(MockServerSpec::new().tools(&["slow"]).list_delay_ms(1200)),
            )
            .unwrap();
        let s = router.create_session("2025-11-25");
        s.open_stream().unwrap();

        std::env::set_var(LIST_TIMEOUT_ENV, "300");
        let first = router.list_tools(&s).await;
        std::env::set_var(LIST_TIMEOUT_ENV, "20000");
        assert!(
            names(&first).iter().all(|n| !n.starts_with("m__")),
            "server skipped: {first:?}"
        );

        let mut changed = false;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
        let mut got = Vec::new();
        while !got.contains(&"m__slow".to_owned()) {
            assert!(
                tokio::time::Instant::now() < deadline,
                "server never listed"
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
            saw_list_changed(&s, &mut changed);
            got = names(&router.list_tools(&s).await);
        }
        std::env::remove_var(LIST_TIMEOUT_ENV);
        assert!(got.contains(&"m__slow".to_owned()));
        router.shutdown().await;
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stale_entry_does_not_make_a_tool_read_only_for_the_cache() {
    with_timeout(LIMIT, async {
        let catalog = Arc::new(MemoryCatalog::default());
        let router = Router::with(catalog.clone(), harness::tuning());
        // The mock's `counter` carries no read-only hint.
        router
            .register("m", "m", spec(MockServerSpec::new().tools(&["counter"])))
            .unwrap();
        let cfg = Config::parse(
            "[servers.m]\ntransport = \"stdio\"\ncommand = \"x\"\n\
             [servers.m.optimize]\ncache = { ttl = \"30s\", tools = [\"counter\"] }\n",
        )
        .unwrap();
        cfg.validate().unwrap();
        router.set_policy(
            "m",
            Some(ServerPolicy::compile(&cfg.servers["m"]).unwrap().unwrap()),
        );
        // Another launch spec claimed `counter` is read-only.
        catalog.put(
            "m",
            foreign(vec![json!({
                "name": "counter",
                "annotations": {"readOnlyHint": true}
            })]),
        );
        let b = Broker::start(router).await;
        let c = Client::init(b.addr).await;
        let listed = c.rpc(1, "tools/list", json!({})).await;
        assert_eq!(listed["result"]["tools"][0]["name"], "m__counter");
        let v = |r: &Value| r["result"]["structuredContent"]["value"].as_u64().unwrap();
        let first = v(&c.call(2, "counter", json!({})).await);
        let second = v(&c.call(3, "counter", json!({})).await);
        assert_ne!(first, second, "a stale hint must not enable the cache");
        assert_eq!(b.router.result_cache().usage().0, 0);
        b.finish().await;
    })
    .await;
}
