// SPDX-License-Identifier: GPL-3.0-or-later

//! M12 round 2 (WP-8): `strip_output_schema` (list view only, results keep
//! `structuredContent`), `auto = "safe"` (table-less servers only, never
//! changes tool names, `isError` results or servers with an `optimize`
//! table, strips only above the threshold) and per-tool `encode`.

#[path = "support/harness.rs"]
mod harness;

use std::sync::Arc;
use std::time::Duration;

use harness::{with_timeout, Broker, Client};
use mcpdoze_core::backend::BackendSpec;
use mcpdoze_core::config::{AutoMode, Config, GlobalOptimizeConfig};
use mcpdoze_core::router::optimize::ServerPolicy;
use mcpdoze_core::router::{MemoryCatalog, Router};
use mcpdoze_testkit::MockServerSpec;
use serde_json::{json, Value};

const BIN: &str = env!("CARGO_BIN_EXE_mock-mcp-stdio");
const LIMIT: Duration = Duration::from_secs(90);

fn spec(mock: MockServerSpec) -> BackendSpec {
    BackendSpec::new(BIN, mock.args()).start_timeout(Duration::from_secs(20))
}

/// The compiled policy of server `name` with `extra` appended to its entry.
fn policy(name: &str, extra: &str) -> Option<ServerPolicy> {
    let cfg = Config::parse(&format!(
        "[servers.{name}]\ntransport = \"stdio\"\ncommand = \"x\"\n{extra}"
    ))
    .unwrap();
    cfg.validate().unwrap();
    ServerPolicy::compile(&cfg.servers[name]).unwrap()
}

fn safe() -> GlobalOptimizeConfig {
    GlobalOptimizeConfig {
        auto: AutoMode::Safe,
        ..GlobalOptimizeConfig::default()
    }
}

fn names(list: &Value) -> Vec<String> {
    let mut v: Vec<String> = list["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| t["name"].as_str().unwrap().to_owned())
        .collect();
    v.sort();
    v
}

fn tool<'a>(list: &'a Value, name: &str) -> &'a Value {
    list["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .find(|t| t["name"] == name)
        .unwrap_or_else(|| panic!("{name} not listed"))
}

fn new_router() -> Arc<Router> {
    Router::with(Arc::new(MemoryCatalog::default()), harness::tuning())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn strip_output_schema_shrinks_the_list_and_keeps_results() {
    with_timeout(LIMIT, async {
        let router = new_router();
        router
            .register(
                "m",
                "m",
                spec(
                    MockServerSpec::new()
                        .tools(&["echo"])
                        .structured()
                        .big_output_schema(8000),
                ),
            )
            .unwrap();
        router.set_policy(
            "m",
            policy("m", "[servers.m.optimize]\nstrip_output_schema = true\n"),
        );
        let b = Broker::start(router.clone()).await;
        let c = Client::init(b.addr).await;
        let list = c.rpc(1, "tools/list", json!({})).await;
        assert!(tool(&list, "m__structured").get("outputSchema").is_none());
        assert!(tool(&list, "m__echo").get("outputSchema").is_none());

        let rows = router.list_preview(Some("m"));
        assert_eq!(rows.len(), 1);
        let r = &rows[0];
        assert_eq!(r.source, "table");
        assert!(r.output_schema_bytes > 8000, "{r:?}");
        assert!(
            (r.listed_bytes as f64) <= 0.6 * r.raw_bytes as f64,
            "listed {} raw {}",
            r.listed_bytes,
            r.raw_bytes
        );

        let res = c.call(2, "structured", json!({})).await;
        assert_eq!(res["result"]["structuredContent"]["value"], 42, "{res}");
        b.finish().await;
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn auto_safe_is_conservative_and_skips_tables() {
    with_timeout(LIMIT, async {
        let mock = |schema: u64| {
            MockServerSpec::new()
                .tools(&["echo", "big"])
                .verbose_descriptions()
                .structured()
                .tool_error("boom")
                .big_output_schema(schema)
        };
        let build = |auto: bool| {
            let router = new_router();
            // a: large schemas (over threshold); b: small; t: empty table.
            router.register("a", "a", spec(mock(40_000))).unwrap();
            router.register("b", "b", spec(mock(100))).unwrap();
            router.register("t", "t", spec(mock(40_000))).unwrap();
            router.set_policy("t", policy("t", "[servers.t.optimize]\n"));
            if auto {
                router.set_auto(Some(safe()));
            }
            router
        };

        // Baseline with auto off.
        let off = build(false);
        let boff = Broker::start(off.clone()).await;
        let coff = Client::init(boff.addr).await;
        let list_off = coff.rpc(1, "tools/list", json!({})).await;
        let err_off = coff
            .rpc(2, "tools/call", json!({"name":"a__fail","arguments":{}}))
            .await;
        let raw_off = off.list_preview(None);
        boff.finish().await;

        let on = build(true);
        let bon = Broker::start(on.clone()).await;
        let con = Client::init(bon.addr).await;
        let list_on = con.rpc(1, "tools/list", json!({})).await;
        let err_on = con
            .rpc(2, "tools/call", json!({"name":"a__fail","arguments":{}}))
            .await;
        let rows = on.list_preview(None);

        // Same tool names (plus none hidden; result_get is listed as the
        // truncation meta-tool).
        let mut n_on = names(&list_on);
        n_on.retain(|n| !n.starts_with("mcpdoze__"));
        assert_eq!(n_on, names(&list_off));
        assert!(names(&list_on).contains(&"mcpdoze__result_get".to_owned()));

        // isError result is byte-identical.
        assert_eq!(err_on["result"]["isError"], true);
        assert_eq!(err_on.to_string(), err_off.to_string());

        let row = |rows: &Vec<mcpdoze_core::admin::api::ListPreview>, n: &str| {
            rows.iter().find(|r| r.server == n).cloned().unwrap()
        };
        // a: above threshold -> stripped and trimmed.
        assert_eq!(row(&rows, "a").source, "auto");
        assert!(tool(&list_on, "a__structured")
            .get("outputSchema")
            .is_none());
        assert!(row(&rows, "a").listed_bytes < row(&rows, "a").raw_bytes / 2);
        let desc = tool(&list_on, "a__echo")["description"].as_str().unwrap();
        assert!(desc.chars().count() <= 300, "{}", desc.len());
        // b: below threshold -> schema kept, description still trimmed.
        assert_eq!(row(&rows, "b").source, "auto");
        assert!(tool(&list_on, "b__structured")
            .get("outputSchema")
            .is_some());
        // t: empty table -> untouched.
        assert_eq!(row(&rows, "t").source, "table");
        assert_eq!(row(&rows, "t").listed_bytes, row(&rows, "t").raw_bytes);
        assert_eq!(
            row(&rows, "t").raw_bytes,
            row(&raw_off, "t").raw_bytes,
            "raw list is the backend's"
        );
        assert_eq!(
            tool(&list_on, "t__echo"),
            tool(&list_off, "t__echo"),
            "table server untouched"
        );
        assert_eq!(row(&raw_off, "a").source, "none");

        // Clearing auto restores the old view.
        on.set_auto(None);
        let list_back = con.rpc(3, "tools/list", json!({})).await;
        assert_eq!(list_back["result"], list_off["result"]);
        bon.finish().await;
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn per_tool_encode_none_exempts_a_tool() {
    with_timeout(LIMIT, async {
        let text_of = |extra: &'static str| async move {
            let router = new_router();
            router
                .register(
                    "m",
                    "m",
                    spec(MockServerSpec::new().tools(&["echo"]).big_items(60)),
                )
                .unwrap();
            router.set_policy(
                "m",
                policy(
                    "m",
                    &format!("[servers.m.optimize]\nencode = \"toon\"\n{extra}"),
                ),
            );
            let b = Broker::start(router).await;
            let c = Client::init(b.addr).await;
            let r = c.call(1, "big", json!({})).await;
            let t = r["result"]["content"][0]["text"]
                .as_str()
                .unwrap()
                .to_owned();
            b.finish().await;
            t
        };
        let encoded = text_of("").await;
        let exempt = text_of("[servers.m.tools.big]\nencode = \"none\"\n").await;
        // Exempt: the backend's pretty JSON, untouched.
        let parsed: Value = serde_json::from_str(&exempt).expect("exempt text is JSON");
        assert_eq!(parsed.as_array().unwrap().len(), 60);
        // Server-wide toon encodes it (smaller, not JSON).
        assert!(encoded.len() * 10 <= exempt.len() * 8, "{}", encoded.len());
        assert!(serde_json::from_str::<Value>(&encoded).is_err());
    })
    .await;
}
