//! Shared helpers for the transport tests. Everything is local: daemons bind
//! 127.0.0.1:0 on temp data directories; no external network or API is used.
#![allow(dead_code)]

use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;

use engine::paid::Clock;
use wsm_mcp::config::{DaemonConfig, env};
use wsm_mcp::daemon::{self, DaemonHandle};

/// A valid test token (>= 32 visible ASCII characters).
pub const TOKEN: &str = "wsm-test-token-0123456789abcdefghijklmnop";

/// Minimal `initialize` request body for raw HTTP tests.
pub const INIT_BODY: &str = r#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"test","version":"1.0"}}}"#;

/// 2026-11-05T12:00:00Z.
pub const NOW: i64 = 1_793_880_000;

/// A pinned clock.
pub struct FixedClock(pub i64);

impl Clock for FixedClock {
    fn now_unix(&self) -> i64 {
        self.0
    }
}

/// Build a lookup function from pairs.
pub fn lookup(pairs: Vec<(String, String)>) -> impl Fn(&str) -> Option<String> {
    let map: HashMap<String, String> = pairs.into_iter().collect();
    move |key| map.get(key).cloned()
}

/// Daemon config on loopback port 0 over `data_dir`, plus extra variables.
pub fn daemon_config(data_dir: &Path, extra: &[(&str, &str)]) -> DaemonConfig {
    let mut pairs = vec![
        (env::BIND.to_owned(), "127.0.0.1:0".to_owned()),
        (env::TOKEN.to_owned(), TOKEN.to_owned()),
        (env::DATA_DIR.to_owned(), data_dir.display().to_string()),
    ];
    for (k, v) in extra {
        pairs.retain(|(key, _)| key != k);
        pairs.push(((*k).to_owned(), (*v).to_owned()));
    }
    DaemonConfig::from_lookup(lookup(pairs)).expect("valid test config")
}

/// Start a daemon with a pinned clock.
pub async fn start(config: DaemonConfig) -> DaemonHandle {
    daemon::start(config, Arc::new(FixedClock(NOW)))
        .await
        .expect("daemon starts")
}

/// `http://<addr>/mcp` for a running daemon.
pub fn mcp_url(handle: &DaemonHandle) -> String {
    format!("http://{}/mcp", handle.local_addr())
}

/// Plain reqwest client (no proxy) for raw HTTP assertions.
pub fn http() -> reqwest::Client {
    daemon::install_crypto_provider();
    reqwest::Client::builder().no_proxy().build().unwrap()
}

/// POST an MCP `initialize` with the given extra headers.
pub async fn post_init(
    client: &reqwest::Client,
    url: &str,
    headers: &[(&str, &str)],
) -> reqwest::Response {
    let mut req = client
        .post(url)
        .header("content-type", "application/json")
        .header("accept", "application/json, text/event-stream")
        .body(INIT_BODY);
    for (k, v) in headers {
        req = req.header(*k, *v);
    }
    req.send().await.expect("request reaches the daemon")
}

/// `Authorization` header value for `TOKEN`.
pub fn bearer() -> String {
    format!("Bearer {TOKEN}")
}
