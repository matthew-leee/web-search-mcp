//! D15: daemon-terminated TLS works end to end, and bad TLS material or an
//! unprotected exposed bind refuses to start.

mod common;

use std::sync::Arc;

use common::*;
use wsm_mcp::config::{ConfigError, DaemonConfig, env};
use wsm_mcp::daemon::{self, DaemonError};

fn self_signed(dir: &std::path::Path) -> (String, String, String) {
    let cert =
        rcgen::generate_simple_self_signed(vec!["localhost".to_owned(), "127.0.0.1".to_owned()])
            .unwrap();
    let cert_pem = cert.cert.pem();
    let cert_path = dir.join("cert.pem");
    let key_path = dir.join("key.pem");
    std::fs::write(&cert_path, &cert_pem).unwrap();
    std::fs::write(&key_path, cert.signing_key.serialize_pem()).unwrap();
    (
        cert_path.display().to_string(),
        key_path.display().to_string(),
        cert_pem,
    )
}

#[tokio::test]
async fn native_tls_serves_mcp_over_https_only() {
    let dir = tempfile::tempdir().unwrap();
    let (cert, key, cert_pem) = self_signed(dir.path());
    let daemon = start(daemon_config(
        &dir.path().join("data"),
        &[(env::TLS_CERT, &cert), (env::TLS_KEY, &key)],
    ))
    .await;
    let port = daemon.local_addr().port();

    // Trust exactly the test certificate; connect by name so it verifies.
    let client = reqwest::Client::builder()
        .no_proxy()
        .tls_certs_only([reqwest::Certificate::from_pem(cert_pem.as_bytes()).unwrap()])
        .resolve("localhost", daemon.local_addr())
        .build()
        .unwrap();
    let url = format!("https://localhost:{port}/mcp");
    let ok = post_init(&client, &url, &[("authorization", &bearer())]).await;
    assert_eq!(ok.status(), 200);
    let unauth = post_init(&client, &url, &[]).await;
    assert_eq!(unauth.status(), 401, "TLS does not replace the token");

    // Plain HTTP to the TLS port gets no MCP answer.
    let plain = http()
        .post(format!("http://127.0.0.1:{port}/mcp"))
        .header("authorization", bearer())
        .body(INIT_BODY)
        .send()
        .await;
    assert!(plain.is_err() || !plain.unwrap().status().is_success());
    daemon.shutdown().await.unwrap();
}

#[tokio::test]
async fn unreadable_tls_material_refuses_to_start() {
    let dir = tempfile::tempdir().unwrap();
    let missing = dir.path().join("missing.pem").display().to_string();
    let config = daemon_config(
        dir.path(),
        &[(env::TLS_CERT, &missing), (env::TLS_KEY, &missing)],
    );
    let err = daemon::start(config, Arc::new(FixedClock(NOW)))
        .await
        .unwrap_err();
    assert!(matches!(err, DaemonError::Tls(_)), "{err:?}");
}

#[test]
fn exposed_bind_refusals_happen_before_anything_listens() {
    // The config layer rejects these, so `daemon::start` is never reached.
    let token_only = DaemonConfig::from_lookup(lookup(vec![
        (env::BIND.into(), "0.0.0.0:8787".into()),
        (env::TOKEN.into(), TOKEN.into()),
        (env::DATA_DIR.into(), "/tmp/x".into()),
    ]))
    .unwrap_err();
    assert!(matches!(
        token_only,
        ConfigError::NonLoopbackWithoutTls { .. }
    ));
    let no_token = DaemonConfig::from_lookup(lookup(vec![
        (env::BIND.into(), "0.0.0.0:8787".into()),
        (env::DATA_DIR.into(), "/tmp/x".into()),
        (env::PUBLISHED_LOOPBACK_ONLY.into(), "true".into()),
    ]))
    .unwrap_err();
    assert_eq!(no_token, ConfigError::Missing(env::TOKEN));
}
