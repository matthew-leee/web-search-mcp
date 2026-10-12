//! D4 access control on the daemon's MCP endpoint: Origin 403, token 401,
//! Host (DNS-rebinding) 403, unauthenticated liveness only.

mod common;

use common::*;

#[tokio::test]
async fn wrong_origin_is_rejected_with_403_even_with_a_valid_token() {
    let dir = tempfile::tempdir().unwrap();
    let daemon = start(daemon_config(dir.path(), &[])).await;
    let url = mcp_url(&daemon);
    let client = http();

    let resp = post_init(
        &client,
        &url,
        &[
            ("authorization", &bearer()),
            ("origin", "https://evil.example"),
        ],
    )
    .await;
    assert_eq!(resp.status(), 403);

    // Default allowlist is empty: even a localhost page is refused.
    let resp = post_init(
        &client,
        &url,
        &[
            ("authorization", &bearer()),
            ("origin", "http://localhost:3000"),
        ],
    )
    .await;
    assert_eq!(resp.status(), 403);

    // No Origin (a non-browser client like Pi): accepted.
    let resp = post_init(&client, &url, &[("authorization", &bearer())]).await;
    assert_eq!(resp.status(), 200);
    daemon.shutdown().await.unwrap();
}

#[tokio::test]
async fn an_allowlisted_origin_is_accepted() {
    let dir = tempfile::tempdir().unwrap();
    let daemon = start(daemon_config(
        dir.path(),
        &[(
            wsm_mcp::config::env::ALLOWED_ORIGINS,
            "http://localhost:3000",
        )],
    ))
    .await;
    let url = mcp_url(&daemon);
    let resp = post_init(
        &http(),
        &url,
        &[
            ("authorization", &bearer()),
            ("origin", "http://localhost:3000"),
        ],
    )
    .await;
    assert_eq!(resp.status(), 200);
    let resp = post_init(
        &http(),
        &url,
        &[
            ("authorization", &bearer()),
            ("origin", "http://localhost:4000"),
        ],
    )
    .await;
    assert_eq!(resp.status(), 403);
    daemon.shutdown().await.unwrap();
}

#[tokio::test]
async fn missing_or_wrong_token_is_rejected_with_401() {
    let dir = tempfile::tempdir().unwrap();
    let daemon = start(daemon_config(dir.path(), &[])).await;
    let url = mcp_url(&daemon);
    let client = http();

    let missing = post_init(&client, &url, &[]).await;
    assert_eq!(missing.status(), 401);
    assert_eq!(
        missing
            .headers()
            .get("www-authenticate")
            .and_then(|v| v.to_str().ok()),
        Some("Bearer realm=\"wsm-engine\"")
    );

    let wrong_token = format!("Bearer {}x", &TOKEN[..TOKEN.len() - 1]);
    for header in [wrong_token.as_str(), "Basic dXNlcjpwYXNz", "Bearer"] {
        let resp = post_init(&client, &url, &[("authorization", header)]).await;
        assert_eq!(resp.status(), 401, "{header}");
    }

    // GET (SSE stream) and DELETE (session end) are gated too, not just POST.
    let resp = client
        .get(&url)
        .header("accept", "text/event-stream")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 401);
    let resp = client.delete(&url).send().await.unwrap();
    assert_eq!(resp.status(), 401);

    let ok = post_init(&client, &url, &[("authorization", &bearer())]).await;
    assert_eq!(ok.status(), 200);
    assert!(
        ok.headers().get("mcp-session-id").is_some(),
        "session established"
    );
    daemon.shutdown().await.unwrap();
}

#[tokio::test]
async fn a_rebinding_host_header_is_rejected() {
    let dir = tempfile::tempdir().unwrap();
    let daemon = start(daemon_config(dir.path(), &[])).await;
    let url = mcp_url(&daemon);
    let resp = post_init(
        &http(),
        &url,
        &[("authorization", &bearer()), ("host", "attacker.example")],
    )
    .await;
    assert_eq!(resp.status(), 403);
    daemon.shutdown().await.unwrap();
}

#[tokio::test]
async fn healthz_needs_no_token_and_reveals_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let daemon = start(daemon_config(dir.path(), &[])).await;
    let resp = http()
        .get(format!("http://{}/healthz", daemon.local_addr()))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    assert_eq!(resp.text().await.unwrap(), "ok\n");
    daemon.shutdown().await.unwrap();
}

#[tokio::test]
async fn a_portless_allowlisted_origin_means_the_default_port_only() {
    let dir = tempfile::tempdir().unwrap();
    let daemon = start(daemon_config(
        dir.path(),
        &[(
            wsm_mcp::config::env::ALLOWED_ORIGINS,
            "https://app.example.com",
        )],
    ))
    .await;
    let url = mcp_url(&daemon);
    for (origin, expected) in [
        ("https://app.example.com", 200),
        ("https://app.example.com:443", 200),
        ("https://app.example.com:8443", 403),
        ("http://app.example.com", 403),
    ] {
        let resp = post_init(
            &http(),
            &url,
            &[("authorization", &bearer()), ("origin", origin)],
        )
        .await;
        assert_eq!(resp.status(), expected, "{origin}");
    }
    daemon.shutdown().await.unwrap();
}

#[tokio::test]
async fn duplicate_origin_headers_and_bad_origins_on_get_and_delete_are_rejected() {
    let dir = tempfile::tempdir().unwrap();
    let daemon = start(daemon_config(
        dir.path(),
        &[(
            wsm_mcp::config::env::ALLOWED_ORIGINS,
            "http://localhost:3000",
        )],
    ))
    .await;
    let url = mcp_url(&daemon);
    let client = http();
    // An allowed value first, a hostile one second: rejected outright.
    let resp = client
        .post(&url)
        .header("authorization", bearer())
        .header("content-type", "application/json")
        .header("accept", "application/json, text/event-stream")
        .header("origin", "http://localhost:3000")
        .header("origin", "https://evil.example")
        .body(INIT_BODY)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 403);
    let resp = client
        .get(&url)
        .header("authorization", bearer())
        .header("accept", "text/event-stream")
        .header("origin", "https://evil.example")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 403);
    let resp = client
        .delete(&url)
        .header("authorization", bearer())
        .header("origin", "https://evil.example")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 403);
    daemon.shutdown().await.unwrap();
}
