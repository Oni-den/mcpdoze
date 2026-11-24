// SPDX-License-Identifier: GPL-3.0-or-later

//! Live stateless clients, for the statistics sampler. A client is known by
//! an in-memory key (see [`crate::stats::client_key`]) and counts as live for
//! the session idle timeout after its last request, like a stored session.
//! Nothing here is ever written to disk.

use std::collections::HashMap;
use std::sync::Mutex;
use std::time::Duration;

use tokio::time::Instant;

use crate::backend::stdio::lock;

/// Most client keys remembered; beyond it new keys are not added, so the
/// count stays a lower bound.
pub(super) const MAX_CLIENTS: usize = 4096;

/// Stateless client keys with their last request time.
#[derive(Debug, Default)]
pub(super) struct ClientTable {
    seen: Mutex<HashMap<u64, Instant>>,
}

impl ClientTable {
    /// Notes a request of client `key`. True when the client was not live
    /// before (new, or aged out). A full table does not take new keys.
    pub(super) fn touch(&self, key: u64, idle: Duration) -> bool {
        let mut seen = lock(&self.seen);
        let now = Instant::now();
        if let Some(last) = seen.get_mut(&key) {
            let fresh = now.duration_since(*last) >= idle;
            *last = now;
            return fresh;
        }
        if seen.len() >= MAX_CLIENTS {
            seen.retain(|_, last| now.duration_since(*last) < idle);
            if seen.len() >= MAX_CLIENTS {
                return true;
            }
        }
        seen.insert(key, now);
        true
    }

    /// Clients with a request within `idle`; forgets the others.
    pub(super) fn live(&self, idle: Duration) -> usize {
        let mut seen = lock(&self.seen);
        let now = Instant::now();
        seen.retain(|_, last| now.duration_since(*last) < idle);
        seen.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn counts_distinct_keys_and_ages_them_out() {
        let t = ClientTable::default();
        let idle = Duration::from_secs(60);
        assert!(t.touch(1, idle));
        assert!(!t.touch(1, idle));
        assert!(t.touch(2, idle));
        assert_eq!(t.live(idle), 2);
        tokio::time::advance(Duration::from_secs(61)).await;
        assert_eq!(t.live(idle), 0);
        assert!(t.touch(1, idle));
    }

    #[tokio::test(start_paused = true)]
    async fn full_table_keeps_the_count_a_lower_bound() {
        let t = ClientTable::default();
        let idle = Duration::from_secs(60);
        for k in 1..=(MAX_CLIENTS as u64 + 10) {
            t.touch(k, idle);
        }
        assert_eq!(t.live(idle), MAX_CLIENTS);
    }
}
