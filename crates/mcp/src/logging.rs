//! Process logging with secret redaction at the sink.
//!
//! Why redact at the sink and not only at call sites: dependencies log on
//! their own. rmcp, for example, logs transport failures at `ERROR` with the
//! upstream HTTP error body, so a proxy or endpoint that reflects the
//! `Authorization` header would put the bearer token into our logs no matter
//! how carefully this crate formats its own messages. Every formatted log
//! line, from any crate, therefore passes through [`RedactingMakeWriter`],
//! which replaces each occurrence of the token with `<redacted>` before it
//! reaches stderr.
//!
//! The fmt layer formats one whole event into a buffer and writes it with a
//! single `write_all`; [`RedactingWriter::write`] consumes that buffer whole,
//! so a token can never be split across two writes and slip through.

use std::io::{self, Write};
use std::sync::Arc;

use tracing::Subscriber;
use tracing_subscriber::EnvFilter;
use tracing_subscriber::fmt::MakeWriter;

const REDACTED: &str = "<redacted>";

/// A [`MakeWriter`] that redacts `secret` from everything written through it.
#[derive(Clone)]
pub struct RedactingMakeWriter<M> {
    inner: M,
    secret: Option<Arc<str>>,
}

// Manual `Debug`: a derived one would print the secret it protects.
impl<M> std::fmt::Debug for RedactingMakeWriter<M> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RedactingMakeWriter")
            .field("redacting", &self.secret.is_some())
            .finish_non_exhaustive()
    }
}

impl<M> RedactingMakeWriter<M> {
    /// Wrap `inner`; an empty or absent secret disables redaction.
    pub fn new(inner: M, secret: Option<&str>) -> Self {
        Self {
            inner,
            secret: secret.filter(|s| !s.is_empty()).map(Arc::from),
        }
    }
}

impl<'a, M: MakeWriter<'a>> MakeWriter<'a> for RedactingMakeWriter<M> {
    type Writer = RedactingWriter<M::Writer>;

    fn make_writer(&'a self) -> Self::Writer {
        RedactingWriter {
            inner: self.inner.make_writer(),
            secret: self.secret.clone(),
        }
    }
}

/// The per-event writer produced by [`RedactingMakeWriter`].
pub struct RedactingWriter<W> {
    inner: W,
    secret: Option<Arc<str>>,
}

impl<W> std::fmt::Debug for RedactingWriter<W> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RedactingWriter")
            .field("redacting", &self.secret.is_some())
            .finish_non_exhaustive()
    }
}

impl<W: Write> Write for RedactingWriter<W> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        match &self.secret {
            Some(secret) if contains(buf, secret.as_bytes()) => {
                let cleaned = String::from_utf8_lossy(buf).replace(&**secret, REDACTED);
                self.inner.write_all(cleaned.as_bytes())?;
            }
            _ => self.inner.write_all(buf)?,
        }
        // The whole buffer is consumed (written, possibly redacted), so the
        // caller never re-sends a tail that could hold half a token.
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        self.inner.flush()
    }
}

fn contains(haystack: &[u8], needle: &[u8]) -> bool {
    !needle.is_empty()
        && haystack
            .windows(needle.len())
            .any(|window| window == needle)
}

/// The process subscriber: `filter`, plain text (no ANSI), every line
/// redacted of `secret`, written through `make_writer`.
pub fn subscriber<M>(
    make_writer: M,
    secret: Option<&str>,
    filter: EnvFilter,
) -> impl Subscriber + Send + Sync
where
    M: for<'a> MakeWriter<'a> + Send + Sync + 'static,
{
    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(RedactingMakeWriter::new(make_writer, secret))
        .with_ansi(false)
        .finish()
}

/// Install the process-wide subscriber: stderr (stdout is the MCP stream in
/// stdio mode), level from `WSM_LOG` (default `info`), redacting the bearer
/// token taken straight from `WSM_TOKEN` (read before config validation, so
/// even a token that fails validation is never logged).
pub fn init() {
    let filter = EnvFilter::try_from_env("WSM_LOG").unwrap_or_else(|_| EnvFilter::new("info"));
    let secret = std::env::var(crate::config::env::TOKEN).ok();
    let _ =
        tracing::subscriber::set_global_default(subscriber(io::stderr, secret.as_deref(), filter));
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_copy_of_the_secret_is_replaced_and_other_bytes_pass_through() {
        let mut out = Vec::new();
        {
            let mut w = RedactingWriter {
                inner: &mut out,
                secret: Some(Arc::from("s3cr3t-token")),
            };
            w.write_all(b"a s3cr3t-token b s3cr3t-token\n").unwrap();
            w.write_all(b"clean line\n").unwrap();
        }
        assert_eq!(
            String::from_utf8(out).unwrap(),
            "a <redacted> b <redacted>\nclean line\n"
        );
    }

    #[test]
    fn debug_output_never_contains_the_secret() {
        let make = RedactingMakeWriter::new(std::io::sink, Some("s3cr3t-token"));
        assert!(!format!("{make:?}").contains("s3cr3t-token"));
        let writer = make.make_writer();
        assert!(!format!("{writer:?}").contains("s3cr3t-token"));
    }

    #[test]
    fn no_secret_means_no_rewriting() {
        let mut out = Vec::new();
        {
            let mut w = RedactingWriter {
                inner: &mut out,
                secret: None,
            };
            w.write_all(b"anything\n").unwrap();
        }
        assert_eq!(out, b"anything\n");
        assert!(!contains(b"abc", b""));
    }
}
