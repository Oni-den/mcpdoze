// SPDX-License-Identifier: GPL-3.0-or-later

//! `[optimize] auto = "safe"`: the conservative policy of servers without an
//! `[servers.<name>.optimize]` table.
//!
//! It trims descriptions, minifies JSON text, truncates oversized results
//! (stateful clients only, see `forward`) and strips `outputSchema` when the
//! raw tool list is large. It never sets `tools_allow`, `tools_deny`,
//! `strip_schema_descriptions`, `encode`, `cache` or `batch`.

use std::sync::Mutex;

use super::ServerPolicy;
use crate::config::{AutoMode, GlobalOptimizeConfig};

impl ServerPolicy {
    /// The automatic policy of a server without an `optimize` table. `base`
    /// is the policy compiled from its per-tool entries (`default_args`,
    /// `keep`, `drop`, `encode`), which still apply on top. `None` when
    /// `auto` is off.
    pub fn auto(global: &GlobalOptimizeConfig, base: Option<&ServerPolicy>) -> Option<Self> {
        if global.auto != AutoMode::Safe {
            return None;
        }
        Some(Self {
            description_max_chars: Some(global.auto_description_max_chars as usize),
            minify_json: true,
            max_result_bytes: global.auto_max_result_bytes,
            auto_strip_bytes: Some(global.auto_strip_output_schema_bytes),
            is_auto: true,
            filters: base.map(|b| b.filters.clone()).unwrap_or_default(),
            default_args: base.map(|b| b.default_args.clone()).unwrap_or_default(),
            tool_encode: base.map(|b| b.tool_encode.clone()).unwrap_or_default(),
            warned: Mutex::default(),
            ..Self::default()
        })
    }
}
