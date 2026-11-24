// SPDX-License-Identifier: GPL-3.0-or-later

//! List preview (`GET /admin/v1/optimize/preview`): what the tool list of a
//! server costs raw and as listed to agents under its current policy.

use crate::admin::api::ListPreview;
use crate::router::Router;
use crate::stats::est_tokens;

fn len(v: &impl serde::Serialize) -> u64 {
    serde_json::to_vec(v).map_or(0, |b| b.len() as u64)
}

impl Router {
    /// One row per server (or only `server`) that has a catalog entry.
    /// Sizes are compact JSON bytes of backend-named tools; the listed list
    /// is the raw list through the server's policy (table, else `auto`).
    pub fn list_preview(&self, server: Option<&str>) -> Vec<ListPreview> {
        let mut out = Vec::new();
        for s in self.servers() {
            if server.is_some_and(|n| n != s.name) {
                continue;
            }
            let Some((entry, _)) = self.entry_for(&s, None) else {
                continue;
            };
            let raw = &entry.tools;
            let listed = self.view_tools(&s, raw);
            let raw_bytes = len(raw);
            let listed_bytes = len(&listed);
            let source = match self.policy(&s.name) {
                None => "none",
                Some(p) if p.is_auto() => "auto",
                Some(_) => "table",
            };
            out.push(ListPreview {
                server: s.name.clone(),
                source: source.to_owned(),
                tools: raw.len(),
                tools_listed: listed.len(),
                raw_bytes,
                listed_bytes,
                est_raw_tokens: est_tokens(raw_bytes),
                est_listed_tokens: est_tokens(listed_bytes),
                output_schema_bytes: raw
                    .iter()
                    .filter_map(|t| t.get("outputSchema"))
                    .map(len)
                    .sum(),
                description_bytes: raw
                    .iter()
                    .filter_map(|t| t["description"].as_str())
                    .map(|d| d.len() as u64)
                    .sum(),
            });
        }
        out
    }
}
