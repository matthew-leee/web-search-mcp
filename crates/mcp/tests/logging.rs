//! D4: the bearer token is never logged, neither the configured one nor a
//! wrong one a client presents.
//!
//! Runs on a current-thread runtime with a thread-local subscriber, so every
//! log line emitted by the daemon's async tasks lands in the capture buffer.

mod common;

use std::io::Write;
use std::sync::{Arc, Mutex};

use common::*;
use tracing_subscriber::fmt::MakeWriter;

#[derive(Clone, Default)]
struct Capture(Arc<Mutex<Vec<u8>>>);

impl Write for Capture {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl<'a> MakeWriter<'a> for Capture {
    type Writer = Capture;
    fn make_writer(&'a self) -> Self::Writer {
        self.clone()
    }
}

#[tokio::test(flavor = "current_thread")]
async fn tokens_never_appear_in_logs() {
    let capture = Capture::default();
    // The production subscriber (sink redaction), at trace level.
    let subscriber = wsm_mcp::logging::subscriber(
        capture.clone(),
        Some(TOKEN),
        tracing_subscriber::EnvFilter::new("trace"),
    );
    let _guard = tracing::subscriber::set_default(subscriber);

    let wrong = "a-wrong-presented-token-0123456789abcdefgh";
    let dir = tempfile::tempdir().unwrap();
    let daemon = start(daemon_config(dir.path(), &[])).await;
    let url = mcp_url(&daemon);
    let client = http();
    let wrong_header = format!("Bearer {wrong}");
    assert_eq!(
        post_init(&client, &url, &[("authorization", &wrong_header)])
            .await
            .status(),
        401
    );
    assert_eq!(
        post_init(&client, &url, &[("authorization", &bearer())])
            .await
            .status(),
        200
    );
    daemon.shutdown().await.unwrap();

    let logs = String::from_utf8(capture.0.lock().unwrap().clone()).unwrap();
    assert!(
        logs.contains("engine daemon listening"),
        "capture works: {logs}"
    );
    assert!(
        logs.contains("missing or invalid bearer token"),
        "rejection is logged"
    );
    assert!(!logs.contains(TOKEN), "configured token leaked into logs");
    assert!(!logs.contains(wrong), "presented token leaked into logs");
}

#[test]
fn dependency_log_lines_are_redacted_at_the_sink() {
    let capture = Capture::default();
    let subscriber = wsm_mcp::logging::subscriber(
        capture.clone(),
        Some(TOKEN),
        tracing_subscriber::EnvFilter::new("trace"),
    );
    tracing::subscriber::with_default(subscriber, || {
        // The shape of rmcp's transport-failure line, which embeds the
        // upstream error body verbatim.
        tracing::error!(
            target: "rmcp::transport::worker",
            "worker quit with fatal: UnexpectedServerResponse(\"HTTP 500: upstream saw: Bearer {TOKEN}\")"
        );
        tracing::warn!(target: "hyper::proto", header = %format!("Bearer {TOKEN}"), "reflected");
    });
    let logs = String::from_utf8(capture.0.lock().unwrap().clone()).unwrap();
    assert!(!logs.contains(TOKEN), "{logs}");
    assert_eq!(logs.matches("Bearer <redacted>").count(), 2, "{logs}");
}
