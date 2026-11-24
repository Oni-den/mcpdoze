// SPDX-License-Identifier: GPL-3.0-or-later

use super::*;

const DAY: u64 = MS_PER_DAY;
/// 2026-03-15T00:00:00Z.
const MAR_15: u64 = 20_527 * DAY;

fn call(server: &str, ts: u64, ms: u64, ok: bool, cold: bool, session: u64) -> Event {
    Event::Call(CallEvent {
        ts,
        server: server.into(),
        kind: CallKind::Tool,
        name: "echo".into(),
        duration_ms: ms,
        ok,
        error_code: (!ok).then_some(-32000),
        fail: None,
        cold_start: cold,
        spawn_wait_ms: if cold { 100 } else { 0 },
        bytes_in: 10,
        bytes_out: 20,
        era: "legacy".into(),
        scope: "shared".into(),
        instance: None,
        req_id: None,
        acquire_ms: None,
        backend_ms: None,
        bytes_sent: None,
        opt: Vec::new(),
        cached: false,
        dup: false,
        session: Some(session),
        ..CallEvent::default()
    })
}

fn mem(private_mb: u64, rss_mb: u64, procs: usize) -> TreeMemory {
    TreeMemory {
        rss_bytes: rss_mb * 1024 * 1024,
        private_bytes: private_mb * 1024 * 1024,
        process_count: procs,
    }
}

#[test]
fn dates_and_file_names() {
    assert_eq!(civil_from_days(0), (1970, 1, 1));
    assert_eq!(civil_from_days(20_527), (2026, 3, 15));
    for d in [-1000i64, 0, 59, 60, 10_957, 20_527, 40_000] {
        let (y, m, dd) = civil_from_days(d);
        assert_eq!(days_from_civil(y, m, dd), d);
    }
    assert_eq!(month_of(MAR_15), "2026-03");
    assert_eq!(file_name_for(MAR_15), "stats-2026-03.jsonl");
    assert_eq!(
        month_end_ms("stats-2026-12.jsonl"),
        Some(days_from_civil(2027, 1, 1) as u64 * DAY)
    );
    assert_eq!(month_end_ms("stats-2026-13.jsonl"), None);
    assert_eq!(month_end_ms("notes.txt"), None);
}

#[test]
fn call_event_shape() {
    let ev = call("example", MAR_15, 12, false, true, 42);
    let v: serde_json::Value = serde_json::to_value(&ev).unwrap();
    assert_eq!(v["ev"], "call");
    assert_eq!(v["server"], "example");
    assert_eq!(v["kind"], "tool");
    assert_eq!(v["duration_ms"], 12);
    assert_eq!(v["ok"], false);
    assert_eq!(v["error_code"], -32000);
    assert_eq!(v["cold_start"], true);
    assert_eq!(v["spawn_wait_ms"], 100);
    assert_eq!(v["era"], "legacy");
    // The in-memory session key and unset debug fields are not written.
    assert!(v.get("session").is_none(), "{v}");
    assert!(v.get("req_id").is_none(), "{v}");
    assert!(v.get("instance").is_none(), "{v}");
    let back: Event = serde_json::from_value(v).unwrap();
    let Event::Call(c) = back else { panic!() };
    assert_eq!(c.session, None);
    assert_eq!(c.duration_ms, 12);
}

#[test]
fn other_event_shapes() {
    let v = serde_json::to_value(Event::Unload(UnloadEvent {
        ts: 1,
        server: "s".into(),
        instance: Some(short_hash("/work/example")),
        reason: "idle".into(),
        uptime_s: 5,
        rss_mb: None,
        exit_code: None,
        signal: None,
        generation: 2,
    }))
    .unwrap();
    assert_eq!(v["ev"], "unload");
    assert_eq!(v["instance"].as_str().unwrap().len(), 12);
    assert!(v.get("rss_mb").is_none());
    let v = serde_json::to_value(Event::Session(SessionEvent {
        ts: 1,
        action: "open".into(),
        count: 3,
    }))
    .unwrap();
    assert_eq!(
        v,
        serde_json::json!({"ev":"session","ts":1,"action":"open","count":3})
    );
}

#[test]
fn hashes_are_short_stable_and_opaque() {
    let h = short_hash("/home/example/project");
    assert_eq!(h.len(), 12);
    assert_eq!(h, short_hash("/home/example/project"));
    assert_ne!(h, short_hash("/home/example/other"));
    assert!(!h.contains("example"));
    assert_ne!(session_key("a"), session_key("b"));
    assert_ne!(session_key(""), STATELESS_SESSION);
}

#[test]
fn sample_estimates_direct_memory() {
    let mut agg = Aggregator::default();
    // Two sessions call `a`, one calls `b`; `c` runs but is not called.
    for (server, s) in [("a", 1), ("a", 2), ("a", 1), ("b", 3)] {
        agg.on_event(&mut call(server, MAR_15, 1, true, false, s));
    }
    let input = SampleInput {
        broker: mem(10, 20, 1),
        sessions: 3,
        instances: vec![
            InstanceMeasure {
                server: "a".into(),
                instance: None,
                memory: mem(50, 60, 2),
            },
            InstanceMeasure {
                server: "b".into(),
                instance: None,
                memory: mem(30, 35, 1),
            },
            InstanceMeasure {
                server: "c".into(),
                instance: None,
                memory: mem(5, 6, 1),
            },
        ],
        ..SampleInput::default()
    };
    let s = agg.sample(input, MAR_15, Duration::from_secs(60), 7);
    assert_eq!(s.interval_s, 60);
    assert_eq!(s.running_instances, 3);
    assert_eq!(s.dropped, 7);
    let a = s.servers.iter().find(|x| x.server == "a").unwrap();
    assert_eq!((a.sessions, a.est_direct_mb, a.pids), (2, 100.0, 2));
    let b = s.servers.iter().find(|x| x.server == "b").unwrap();
    assert_eq!((b.sessions, b.est_direct_mb), (1, 30.0));
    let c = s.servers.iter().find(|x| x.server == "c").unwrap();
    assert_eq!((c.sessions, c.est_direct_mb), (0, 0.0));
    assert_eq!(s.est_direct_mb, 130.0);
    // broker 10 + backends 50 + 30 + 5
    assert_eq!(s.actual_mb, 95.0);
    assert_eq!(s.saved_mb, 35.0);

    // Next window: `a` unloaded but called again by one session; its last
    // measured size is used. The interval comes from the timestamps.
    agg.on_event(&mut call("a", MAR_15 + 1, 1, true, true, 9));
    let mut unload = Event::Unload(UnloadEvent {
        ts: MAR_15 + 2,
        server: "b".into(),
        instance: None,
        reason: "idle".into(),
        uptime_s: 30,
        rss_mb: None,
        exit_code: None,
        signal: None,
        generation: 1,
    });
    agg.on_event(&mut unload);
    let Event::Unload(u) = unload else { panic!() };
    assert_eq!(u.rss_mb, Some(35.0));
    let s2 = agg.sample(
        SampleInput {
            broker: mem(10, 20, 1),
            sessions: 1,
            instances: Vec::new(),
            ..SampleInput::default()
        },
        MAR_15 + 30_000,
        Duration::from_secs(60),
        0,
    );
    assert_eq!(s2.interval_s, 30);
    let a = s2.servers.iter().find(|x| x.server == "a").unwrap();
    assert_eq!((a.instances, a.sessions, a.est_direct_mb), (0, 1, 50.0));
    assert_eq!(s2.actual_mb, 10.0);
}

#[test]
fn summary_math() {
    let mut b = SummaryBuilder::new(MAR_15, MAR_15 + DAY);
    for (i, ms) in (1..=20u64).enumerate() {
        let ok = i % 10 != 0; // 2 errors
        let cold = i < 4; // 4 cold starts
        b.add(&call("a", MAR_15 + i as u64, ms, ok, cold, 1));
    }
    // Outside the period.
    b.add(&call("a", MAR_15 - 1, 9999, true, false, 1));
    b.add(&Event::Spawn(SpawnEvent {
        ts: MAR_15,
        server: "a".into(),
        instance: None,
        startup_ms: 80,
        generation: 1,
        ..SpawnEvent::default()
    }));
    for reason in ["idle", "idle", "crash"] {
        b.add(&Event::Unload(UnloadEvent {
            ts: MAR_15,
            server: "a".into(),
            instance: None,
            reason: reason.into(),
            uptime_s: 1,
            rss_mb: None,
            exit_code: None,
            signal: None,
            generation: 1,
        }));
    }
    b.add(&Event::Session(SessionEvent {
        ts: MAR_15,
        action: "open".into(),
        count: 1,
    }));
    for (est, actual, sessions) in [(100.0, 40.0, 2), (200.0, 60.0, 4)] {
        b.add(&Event::Sample(SampleEvent {
            ts: MAR_15 + 10,
            interval_s: 1800,
            broker_rss_mb: 0.0,
            broker_private_mb: 0.0,
            sessions,
            running_instances: 1,
            servers: Vec::new(),
            est_direct_mb: est,
            actual_mb: actual,
            saved_mb: est - actual,
            dropped: 3,
            ..SampleEvent::default()
        }));
    }
    let s = b.finish();
    assert_eq!(s.events, 20 + 1 + 3 + 1 + 2);
    assert_eq!(s.sessions_opened, 1);
    assert_eq!(s.peak_sessions, 4);
    assert_eq!(s.dropped, 3);
    let a = &s.servers[0];
    assert_eq!(a.calls, 20);
    assert_eq!(a.errors, 2);
    assert_eq!(a.error_rate, 0.1);
    assert_eq!(a.cold_starts, 4);
    assert_eq!(a.cold_start_rate, 0.2);
    assert_eq!(a.p50_ms, 10);
    assert_eq!(a.p95_ms, 19);
    assert_eq!(a.spawns, 1);
    assert_eq!(a.unloads["idle"], 2);
    assert_eq!(a.unloads["crash"], 1);
    let m = &s.memory;
    assert_eq!(m.samples, 2);
    assert_eq!(m.avg_actual_mb, 50.0);
    assert_eq!(m.peak_actual_mb, 60.0);
    assert_eq!(m.avg_est_direct_mb, 150.0);
    assert_eq!(m.peak_est_direct_mb, 200.0);
    assert_eq!(m.avg_saved_mb, 100.0);
    // (60 + 140) MB over half an hour each.
    assert_eq!(m.mb_hours_saved, 100.0);
    assert_eq!(percentile(&[], 50.0), 0);
    assert_eq!(percentile(&[7], 95.0), 7);
}

#[test]
fn retention_prunes_whole_old_months() {
    let dir = tempfile::tempdir().unwrap();
    for name in [
        "stats-2025-11.jsonl",
        "stats-2025-12.jsonl",
        "stats-2026-01.jsonl",
        "stats-2026-03.jsonl",
        "unrelated.txt",
    ] {
        fs::write(dir.path().join(name), "{}\n").unwrap();
    }
    // Now 2026-03-15, keep 60 days: cutoff 2026-01-14. December ended
    // 2026-01-01 (gone); January ends 2026-02-01 (kept).
    let removed = prune(dir.path(), 60, MAR_15).unwrap();
    assert_eq!(removed, ["stats-2025-11.jsonl", "stats-2025-12.jsonl"]);
    assert!(dir.path().join("stats-2026-01.jsonl").exists());
    assert!(dir.path().join("stats-2026-03.jsonl").exists());
    assert!(dir.path().join("unrelated.txt").exists());
}

#[test]
fn overflow_drops_and_counts() {
    // No writer thread: the queue fills up after two messages.
    let (tx, _rx) = mpsc::sync_channel(2);
    let stats = Stats {
        tx: Some(tx),
        thread: Mutex::new(None),
        dropped: Arc::new(AtomicU64::new(0)),
        dir: PathBuf::new(),
        debug: false,
        interval: Duration::from_secs(60),
        dups: DupTracker::default(),
    };
    for i in 0..5 {
        stats.record(call("a", i, 1, true, false, 1));
    }
    assert_eq!(stats.dropped(), 3);
    stats.sample(SampleInput::default());
    assert_eq!(stats.dropped(), 4);
    assert!(!stats.flush(Duration::from_millis(20)));
}

#[test]
fn writer_appends_jsonl_and_summarizes() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = StatsConfig::default();
    let stats = Stats::start(&cfg, dir.path().to_path_buf()).unwrap();
    let ts = now_ms();
    stats.record(call("a", ts, 5, true, true, 1));
    stats.record(call("a", ts, 7, true, false, 2));
    stats.sample(SampleInput {
        broker: mem(10, 12, 1),
        sessions: 2,
        instances: vec![InstanceMeasure {
            server: "a".into(),
            instance: None,
            memory: mem(40, 50, 1),
        }],
        ..SampleInput::default()
    });
    assert!(stats.flush(Duration::from_secs(5)));
    let text = fs::read_to_string(dir.path().join(file_name_for(ts))).unwrap();
    let lines: Vec<&str> = text.lines().collect();
    assert_eq!(lines.len(), 3, "{text}");
    let sample: serde_json::Value = serde_json::from_str(lines[2]).unwrap();
    assert_eq!(sample["ev"], "sample");
    assert_eq!(sample["est_direct_mb"], 80.0);
    assert_eq!(sample["actual_mb"], 50.0);
    drop(stats);
    let s = summarize_dir(dir.path(), ts - 1000, now_ms() + 1000).unwrap();
    assert_eq!(s.servers[0].calls, 2);
    assert_eq!(s.memory.samples, 1);
    assert_eq!(s.memory.avg_saved_mb, 30.0);
    let empty = summarize_dir(&dir.path().join("missing"), 0, u64::MAX).unwrap();
    assert_eq!(empty.events, 0);
}

#[test]
fn json_len_counts_compact_bytes() {
    let v = serde_json::json!({"a":[1,2],"b":"x"});
    assert_eq!(json_len(&v), v.to_string().len() as u64);
}

fn tool_call(tool: &str, bytes_out: u64, dup: bool, sent: Option<u64>) -> Event {
    let Event::Call(mut c) = call("srv", MAR_15, 1, true, false, 1) else {
        unreachable!()
    };
    c.name = tool.into();
    c.bytes_out = bytes_out;
    c.dup = dup;
    c.bytes_sent = sent;
    Event::Call(c)
}

#[test]
fn tool_table_ranks_by_bytes() {
    let mut b = SummaryBuilder::new(MAR_15 - 1, MAR_15 + 1);
    for ev in [
        tool_call("small", 100, false, None),
        tool_call("small", 100, true, None),
        tool_call("big", 9000, false, Some(1000)),
        tool_call("big", 1000, false, None),
    ] {
        b.add(&ev);
    }
    let s = b.finish();
    assert_eq!(s.tools.len(), 2);
    let big = &s.tools[0];
    assert_eq!(
        (big.tool.as_str(), big.calls, big.total_bytes),
        ("big", 2, 10_000)
    );
    assert_eq!((big.avg_bytes_out, big.p95_bytes_out), (5000, 9000));
    assert_eq!(
        (big.est_tokens, big.bytes_saved, big.dup_calls),
        (2500, 8000, 0)
    );
    assert!((big.share - 0.980).abs() < 0.001);
    assert_eq!(s.tools[1].dup_calls, 1);
}

#[test]
fn old_call_lines_parse_and_new_fields_are_not_written_by_default() {
    let old = r#"{"ev":"call","ts":1,"server":"a","kind":"tool","name":"x","duration_ms":1,"ok":true,"cold_start":false,"spawn_wait_ms":0,"bytes_in":1,"bytes_out":2,"era":"legacy","scope":"shared"}"#;
    let Event::Call(c) = serde_json::from_str::<Event>(old).unwrap() else {
        panic!()
    };
    assert!(!c.dup && !c.cached && c.opt.is_empty() && c.bytes_sent.is_none());
    let line = serde_json::to_string(&Event::Call(c)).unwrap();
    assert!(!line.contains("dup") && !line.contains("cached") && !line.contains("opt"));
}

#[test]
fn dup_tracker_window() {
    let t = DupTracker::default();
    let h = call_hash("s", "t", &serde_json::json!({"a": 1}));
    assert!(!t.check(1, h));
    assert!(t.check(1, h));
    assert!(!t.check(2, h), "rings are per session");
    for i in 0..DUP_WINDOW as u64 {
        t.check(1, 1000 + i);
    }
    assert!(!t.check(1, h), "pushed out of the window");
}

fn cfg(name: &str, scope: Scope) -> ConfiguredServer {
    ConfiguredServer {
        name: name.into(),
        scope,
        local: true,
    }
}

fn seeded(per: &[(&str, f64)]) -> Aggregator {
    let mut agg = Aggregator::default();
    agg.seed(per.iter().map(|(k, v)| ((*k).to_owned(), *v)).collect());
    agg
}

fn running(server: &str, private_mb: u64) -> InstanceMeasure {
    InstanceMeasure {
        server: server.into(),
        instance: None,
        memory: mem(private_mb, private_mb, 1),
    }
}

fn sample_of(agg: &mut Aggregator, input: SampleInput) -> SampleEvent {
    agg.sample(input, MAR_15, Duration::from_secs(60), 0)
}

fn assert_identity(s: &SampleEvent) {
    assert!(
        (s.saved_total_mb - (s.saved_idle_mb + s.saved_sharing_mb)).abs() < 0.051,
        "{s:?}"
    );
}

#[test]
fn one_client_all_unloaded_saves_memory() {
    let mut agg = seeded(&[("a", 100.0), ("b", 50.0)]);
    let s = sample_of(
        &mut agg,
        SampleInput {
            broker: mem(10, 12, 1),
            sessions: 1,
            clients: 1,
            configured: vec![cfg("a", Scope::Shared), cfg("b", Scope::Shared)],
            ..SampleInput::default()
        },
    );
    assert_eq!(s.clients, Some(1));
    assert_eq!(s.baseline_mb, 150.0);
    assert_eq!(s.actual_mb, 10.0);
    assert_eq!(s.saved_total_mb, 140.0);
    assert_eq!(s.saved_sharing_mb, 0.0);
    assert_eq!(s.saved_idle_mb, 140.0);
    assert_identity(&s);
    assert_eq!(s.unmeasured, 0);
    let a = s.servers.iter().find(|x| x.server == "a").unwrap();
    assert_eq!(
        (a.per_instance_mb, a.baseline_mb, a.instances),
        (100.0, 100.0, 0)
    );
}

#[test]
fn identity_holds_with_sharing_and_running_backends() {
    let mut agg = seeded(&[("a", 100.0)]);
    let s = sample_of(
        &mut agg,
        SampleInput {
            broker: mem(10, 12, 1),
            sessions: 2,
            clients: 3,
            stateless_clients: 1,
            instances: vec![running("a", 100), running("other", 40)],
            configured: vec![cfg("a", Scope::Shared)],
        },
    );
    assert_eq!(s.stateless_clients, 1);
    assert_eq!(s.baseline_mb, 300.0);
    assert_eq!(s.saved_sharing_mb, 200.0);
    // baseline 300 - (broker 10 + 100 + 40 not configured)
    assert_eq!(s.saved_total_mb, 150.0);
    assert_identity(&s);
}

#[test]
fn no_clients_gives_zero_baseline() {
    let mut agg = seeded(&[("a", 100.0)]);
    let s = sample_of(
        &mut agg,
        SampleInput {
            broker: mem(10, 12, 1),
            configured: vec![cfg("a", Scope::Shared)],
            ..SampleInput::default()
        },
    );
    assert_eq!(s.baseline_mb, 0.0);
    assert_eq!(s.saved_sharing_mb, 0.0);
    assert_eq!(s.saved_total_mb, -10.0);
    assert_identity(&s);
}

#[test]
fn per_session_scope_has_no_sharing() {
    for (scope, sharing) in [(Scope::PerSession, 0.0), (Scope::PerCwd, 200.0)] {
        let mut agg = seeded(&[("a", 100.0)]);
        let s = sample_of(
            &mut agg,
            SampleInput {
                broker: mem(10, 12, 1),
                sessions: 3,
                clients: 3,
                instances: vec![running("a", 100)],
                configured: vec![cfg("a", scope)],
                ..SampleInput::default()
            },
        );
        assert_eq!(s.saved_sharing_mb, sharing, "{scope:?}");
        assert_eq!(s.saved_total_mb, 190.0);
        assert_eq!(s.saved_idle_mb, 190.0 - sharing);
        assert_identity(&s);
    }
}

#[test]
fn unmeasured_and_remote_servers_count_zero() {
    let mut agg = Aggregator::default();
    let s = sample_of(
        &mut agg,
        SampleInput {
            broker: mem(10, 12, 1),
            clients: 2,
            configured: vec![
                cfg("never", Scope::Shared),
                ConfiguredServer {
                    name: "remote".into(),
                    scope: Scope::Shared,
                    local: false,
                },
            ],
            ..SampleInput::default()
        },
    );
    assert_eq!((s.baseline_mb, s.unmeasured), (0.0, 1));
}

#[test]
fn old_samples_parse_and_are_excluded_from_new_averages() {
    let old = r#"{"ev":"sample","ts":1000,"interval_s":60,"broker_rss_mb":1.0,"broker_private_mb":1.0,"sessions":1,"running_instances":0,"servers":[{"server":"a","instances":0,"pids":0,"private_mb":0.0,"working_mb":0.0,"sessions":1,"est_direct_mb":5.0}],"est_direct_mb":5.0,"actual_mb":1.0,"saved_mb":4.0,"dropped":0}"#;
    let Event::Sample(o) = serde_json::from_str::<Event>(old).unwrap() else {
        panic!()
    };
    assert_eq!(o.clients, None);
    assert_eq!(o.servers[0].per_instance_mb, 0.0);
    let line = serde_json::to_string(&Event::Sample(o.clone())).unwrap();
    assert!(!line.contains("\"clients\""), "{line}");

    let new = SampleEvent {
        ts: 2000,
        interval_s: 3600,
        clients: Some(2),
        baseline_mb: 200.0,
        saved_idle_mb: 100.0,
        saved_sharing_mb: 50.0,
        saved_total_mb: 150.0,
        lower_bound_mb: 10.0,
        unmeasured: 1,
        est_direct_mb: 10.0,
        actual_mb: 50.0,
        saved_mb: -40.0,
        ..SampleEvent::default()
    };
    let mut b = SummaryBuilder::new(0, 10_000);
    b.add(&Event::Sample(o));
    b.add(&Event::Sample(new));
    let s = b.finish();
    let m = &s.memory;
    assert_eq!((m.samples, m.samples_with_baseline), (2, 1));
    assert_eq!(m.avg_clients, 2.0);
    assert_eq!(m.avg_baseline_mb, 200.0);
    assert_eq!(m.avg_saved_idle_mb, 100.0);
    assert_eq!(m.avg_saved_sharing_mb, 50.0);
    assert_eq!(m.avg_saved_total_mb, 150.0);
    assert_eq!(m.avg_lower_bound_mb, 10.0);
    assert_eq!(m.mb_hours_saved_total, 150.0);
    assert_eq!(m.max_unmeasured, 1);
    // The old fields still average over every sample.
    assert_eq!(m.avg_saved_mb, -18.0);
    let none = SummaryBuilder::new(0, 10_000).finish();
    assert_eq!(none.memory.samples_with_baseline, 0);
}

#[test]
fn classify_table() {
    for (text, class) in [
        ("Rate limit exceeded", "rate_limit"),
        ("HTTP 429 Too Many Requests", "rate_limit"),
        ("quota used up", "rate_limit"),
        ("Unauthorized", "auth"),
        ("please log in first", "auth"),
        ("403 forbidden", "auth"),
        ("Token expired", "auth"),
        ("request timed out", "timeout"),
        ("deadline exceeded", "timeout"),
        ("File not found: x", "not_found"),
        ("no such table", "not_found"),
        ("HTTP 404", "not_found"),
        ("something broke", "other"),
        ("", "other"),
        // Only the first line counts.
        ("boom\nrate limit", "other"),
        // Order: rate_limit, auth, timeout, not_found.
        ("quota unauthorized", "rate_limit"),
        ("login timed out", "auth"),
        ("timeout, not found", "timeout"),
    ] {
        assert_eq!(error_class::classify(text), class, "{text:?}");
    }
    // Only the first 200 bytes are inspected, cut on a char boundary.
    let long = format!("{}rate limit", "\u{e9}".repeat(150));
    assert_eq!(error_class::classify(&long), "other");
}

#[test]
fn error_class_and_retried_fields() {
    let mut c = CallEvent {
        ts: MAR_15,
        server: "a".into(),
        ..CallEvent::default()
    };
    let v = serde_json::to_value(Event::Call(c.clone())).unwrap();
    assert!(v.get("error_class").is_none() && v.get("retried").is_none());
    c.error_class = Some("auth".into());
    c.retried = true;
    let mut b = SummaryBuilder::new(0, u64::MAX);
    b.add(&Event::Call(c.clone()));
    let v = serde_json::to_value(Event::Call(c)).unwrap();
    assert_eq!(v["error_class"], "auth");
    assert_eq!(v["retried"], true);
    let s = b.finish();
    assert_eq!(s.servers[0].error_classes["auth"], 1);
    assert_eq!(s.servers[0].retried, 1);
    let v = serde_json::to_value(SpawnEvent::default()).unwrap();
    assert!(v.get("prewarm").is_none());
}

#[test]
fn client_key_is_salted_stable_and_nonzero() {
    let ip: IpAddr = "192.0.2.7".parse().unwrap();
    let k = client_key(1, Some(ip), Some("agent/1"));
    assert_eq!(k, client_key(1, Some(ip), Some("agent/1")));
    assert_ne!(k, client_key(2, Some(ip), Some("agent/1")));
    assert_ne!(k, client_key(1, Some(ip), Some("agent/2")));
    assert_ne!(k, client_key(1, None, Some("agent/1")));
    assert_ne!(k, STATELESS_SESSION);
    assert_eq!(client_key(1, None, None), STATELESS_SESSION);
}

fn sample_with_servers(ts: u64, interval_s: u64, server: &str, instances: usize) -> Event {
    Event::Sample(SampleEvent {
        ts,
        interval_s,
        running_instances: instances,
        servers: vec![ServerSample {
            server: server.into(),
            instances,
            pids: instances,
            private_mb: 120.0,
            working_mb: 130.0,
            sessions: 0,
            est_direct_mb: 0.0,
            per_instance_mb: 120.0,
            baseline_mb: 120.0,
        }],
        ..SampleEvent::default()
    })
}

#[test]
fn idle_tail_gap_and_ttl() {
    // 25 calls one minute apart, then a resident sample of one hour.
    let mut b = SummaryBuilder::new(MAR_15, MAR_15 + DAY);
    for i in 0..25u64 {
        b.add(&call("a", MAR_15 + i * 60_000, 5, true, i == 0, 1));
    }
    // A long pause is not a gap.
    b.add(&call(
        "a",
        MAR_15 + 25 * 60_000 + 3_600_000,
        5,
        true,
        true,
        1,
    ));
    b.add(&sample_with_servers(MAR_15 + 100, 3600, "a", 1));
    b.add(&sample_with_servers(MAR_15 + 200, 600, "a", 0));
    b.add(&Event::Spawn(SpawnEvent {
        ts: MAR_15,
        server: "a".into(),
        startup_ms: 900,
        ..SpawnEvent::default()
    }));
    let s = b.finish();
    let a = &s.servers[0];
    assert_eq!(a.calls, 26);
    assert_eq!(a.resident_s, 3600);
    assert_eq!(a.call_minutes, 26);
    // 1 - 26 * 60 / 3600
    assert!(
        (a.idle_tail_share - 0.567).abs() < 0.001,
        "{}",
        a.idle_tail_share
    );
    assert_eq!(a.avg_private_mb, 120.0);
    assert_eq!(a.gap_p90_s, 60.0);
    // 1.5 * 60 = 90 s, rounded up to 30 s steps.
    assert_eq!(a.suggested_idle_ttl_s, Some(90));
    assert_eq!(a.cold_p95_ms, 100);
    assert_eq!(a.startup_p95_ms, 900);
    assert!((s.memory.resident_share - 0.857).abs() < 0.001);
}

#[test]
fn ttl_needs_calls_and_is_clamped() {
    let mut few = SummaryBuilder::new(0, u64::MAX);
    for i in 0..10u64 {
        few.add(&call("a", MAR_15 + i * 60_000, 1, true, false, 1));
    }
    let s = few.finish();
    assert_eq!(s.servers[0].suggested_idle_ttl_s, None);
    assert_eq!(s.servers[0].gap_p90_s, 60.0);

    let mut slow = SummaryBuilder::new(0, u64::MAX);
    for i in 0..30u64 {
        slow.add(&call("a", MAR_15 + i * 500_000, 1, true, false, 1));
    }
    assert_eq!(slow.finish().servers[0].suggested_idle_ttl_s, Some(600));

    let mut fast = SummaryBuilder::new(0, u64::MAX);
    for i in 0..30u64 {
        fast.add(&call("a", MAR_15 + i * 1_000, 1, true, false, 1));
    }
    assert_eq!(fast.finish().servers[0].suggested_idle_ttl_s, Some(60));
}

#[test]
fn seeding_from_the_log_tail() {
    let dir = tempfile::tempdir().unwrap();
    let ts = MAR_15 + 5000;
    let path = dir.path().join(file_name_for(ts));
    // Without a file there is nothing to seed.
    assert!(read_seed(dir.path(), ts).is_empty());
    let mut text = String::new();
    // A big filler so that only the tail is read, then two samples.
    let filler = serde_json::to_string(&call("a", ts, 1, true, false, 1)).unwrap();
    for _ in 0..(SEED_TAIL as usize / filler.len() + 10) {
        text.push_str(&filler);
        text.push('\n');
    }
    text.push_str(&serde_json::to_string(&sample_with_servers(ts, 60, "a", 1)).unwrap());
    text.push('\n');
    let Event::Sample(mut newest) = sample_with_servers(ts + 1, 60, "a", 1) else {
        unreachable!()
    };
    newest.servers[0].per_instance_mb = 64.0;
    text.push_str(&serde_json::to_string(&Event::Sample(newest)).unwrap());
    text.push('\n');
    fs::write(&path, text).unwrap();
    let seed = read_seed(dir.path(), ts);
    assert_eq!(seed.get("a"), Some(&64.0));

    // Seeding is by the clock month: also check the writer path with the
    // seed applied directly, as `Stats::start` does for the current month.
    let mut agg = Aggregator::default();
    agg.seed(seed);
    let s = sample_of(
        &mut agg,
        SampleInput {
            broker: mem(10, 12, 1),
            clients: 2,
            configured: vec![cfg("a", Scope::Shared)],
            ..SampleInput::default()
        },
    );
    assert_eq!(s.baseline_mb, 128.0);
    assert_eq!(s.unmeasured, 0);
}
