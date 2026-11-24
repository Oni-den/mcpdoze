// SPDX-License-Identifier: GPL-3.0-or-later

//! Coarse class of a tool result with `isError: true`, for the statistics
//! log. Only the class is kept; the text is never stored or logged.

/// Longest prefix of the first line that is inspected.
const MAX_BYTES: usize = 200;

const RATE_LIMIT: &[&str] = &["rate limit", "too many requests", "429", "quota"];
const AUTH: &[&str] = &[
    "unauthor",
    "not logged in",
    "log in",
    "login",
    "authenticat",
    "forbidden",
    "permission denied",
    "credential",
    "token expired",
    "401",
    "403",
];
const TIMEOUT: &[&str] = &["timed out", "timeout", "deadline"];
const NOT_FOUND: &[&str] = &["not found", "no such", "does not exist", "404"];

/// Classifies the text of the first content block of an error result by its
/// first line (at most 200 bytes, case-insensitive). One of `rate_limit`,
/// `auth`, `timeout`, `not_found` or `other`, checked in that order.
pub fn classify(text: &str) -> &'static str {
    let line = text.lines().next().unwrap_or("");
    let mut end = line.len().min(MAX_BYTES);
    while !line.is_char_boundary(end) {
        end -= 1;
    }
    let line = line[..end].to_lowercase();
    let has = |words: &[&str]| words.iter().any(|w| line.contains(w));
    if has(RATE_LIMIT) {
        "rate_limit"
    } else if has(AUTH) {
        "auth"
    } else if has(TIMEOUT) {
        "timeout"
    } else if has(NOT_FOUND) {
        "not_found"
    } else {
        "other"
    }
}
