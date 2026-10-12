//! D15 compose exemption: the shipped local compose config passes validation
//! and the daemon starts with it; its port is published on host loopback only;
//! and the token is never baked into the files.

mod common;

use std::path::PathBuf;

use common::*;
use wsm_mcp::config::{ConfigError, DaemonConfig, Exposure, env};

fn repo_file(rel: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .join(rel)
}

/// Parse `KEY=VALUE` lines, skipping blanks and `#` comments (the subset of
/// the compose env-file format the shipped file uses).
fn read_env_file(rel: &str) -> Vec<(String, String)> {
    let text = std::fs::read_to_string(repo_file(rel)).unwrap();
    text.lines()
        .map(str::trim)
        .filter(|l| !l.is_empty() && !l.starts_with('#'))
        .map(|l| {
            let (k, v) = l.split_once('=').expect("KEY=VALUE line");
            (k.trim().to_owned(), v.trim().to_owned())
        })
        .collect()
}

fn compose_env(data_dir: &std::path::Path) -> Vec<(String, String)> {
    let mut pairs = read_env_file("deploy/engine.env");
    assert!(
        pairs.iter().all(|(k, _)| k != env::TOKEN),
        "the token must not live in the env file"
    );
    // What compose adds: the token from the shell/.env. The data dir is the
    // container's /data; point it at a temp dir for the test.
    pairs.retain(|(k, _)| k != env::DATA_DIR);
    pairs.push((env::TOKEN.into(), TOKEN.into()));
    pairs.push((env::DATA_DIR.into(), data_dir.display().to_string()));
    pairs
}

#[test]
fn compose_publishes_only_on_host_loopback_and_requires_the_token() {
    let compose = std::fs::read_to_string(repo_file("compose.yaml")).unwrap();
    let port_lines: Vec<&str> = compose
        .lines()
        .map(str::trim)
        .filter(|l| l.starts_with("- \"") && l.matches(':').count() >= 2)
        .collect();
    assert_eq!(port_lines, vec![r#"- "127.0.0.1:8787:8787""#]);
    assert!(
        compose.contains("WSM_TOKEN: ${WSM_TOKEN:?"),
        "token must be required, not defaulted"
    );
    assert!(compose.contains("env_file: deploy/engine.env"));
}

#[tokio::test]
async fn the_local_compose_config_starts() {
    let dir = tempfile::tempdir().unwrap();
    let pairs = compose_env(dir.path());
    let config = DaemonConfig::from_lookup(lookup(pairs.clone())).expect("compose config is valid");
    assert_eq!(config.bind, "0.0.0.0:8787".parse().unwrap());
    assert_eq!(config.exposure, Exposure::PublishedLoopbackOnly);
    assert!(config.tls.is_none());

    // Start it for real; only the port is changed so the test binds an
    // ephemeral loopback port instead of 0.0.0.0:8787 on the test machine.
    let mut config = config;
    config.bind = "127.0.0.1:0".parse().unwrap();
    let daemon = start(config).await;
    let client = http();
    let health = client
        .get(format!("http://{}/healthz", daemon.local_addr()))
        .send()
        .await
        .unwrap();
    assert_eq!(health.status(), 200);
    let init = post_init(&client, &mcp_url(&daemon), &[("authorization", &bearer())]).await;
    assert_eq!(init.status(), 200);
    daemon.shutdown().await.unwrap();
}

#[test]
fn without_the_loopback_publish_assertion_the_compose_bind_refuses_to_start() {
    let dir = tempfile::tempdir().unwrap();
    let mut pairs = compose_env(dir.path());
    pairs.retain(|(k, _)| k != env::PUBLISHED_LOOPBACK_ONLY);
    let err = DaemonConfig::from_lookup(lookup(pairs)).unwrap_err();
    assert!(
        matches!(err, ConfigError::NonLoopbackWithoutTls { .. }),
        "{err:?}"
    );
}
