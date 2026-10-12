//! Daemon and forwarder configuration, read from environment variables.
//!
//! Why the rules are shaped the way they are (decisions D3, D4, D15):
//!
//! - **A bearer token is always required.** The daemon's port can spend money
//!   (paid fallbacks, the judge) and reads cached evidence, so even on loopback
//!   any local process or browser page must not be able to drive it. The token
//!   must be at least [`MIN_TOKEN_LEN`] characters so a typo like `WSM_TOKEN=1`
//!   cannot pass as a secret, drawn only from [`TOKEN_ALPHABET`]: none of
//!   those characters is ever escaped by JSON, Rust `Debug` or URL
//!   formatting, so every representation of the token is the token itself and
//!   literal redaction ([`Secret::redact`]) is complete. Hex or base64 output
//!   (`openssl rand -hex 32`) qualifies.
//! - **Loopback is the default bind.** A non-loopback bind (including the
//!   unspecified `0.0.0.0`/`::`) additionally needs one of: TLS terminated by
//!   the daemon itself, an explicit name of the TLS-terminating proxy/tunnel in
//!   front of it, or the compose exemption (the container bind is published
//!   only on the host loopback). Without one of those the daemon refuses to
//!   start, so a VPS move cannot silently expose a bearer token in cleartext.
//! - **Origin validation is always on.** A request whose `Origin` header is not
//!   on the allowlist is rejected with 403; the allowlist is empty by default,
//!   so every browser-originated request is refused unless explicitly allowed.
//! - **The secret is never printed.** [`Secret`]'s `Debug` is redacted and it
//!   has no `Display`, so `{:?}` on any config, error or log line cannot leak it;
//!   no error message here ever includes the token value.
//!
//! Configuration is parsed from a lookup function rather than straight from
//! the process environment so that tests (and the compose-config test) can
//! supply exact values without mutating global state.

use std::fmt;
use std::net::{IpAddr, SocketAddr};
use std::path::PathBuf;
use std::time::Duration;

use engine::store::ledger::Micros;

/// Default daemon bind address: loopback only.
pub const DEFAULT_BIND: &str = "127.0.0.1:8787";

/// Default daemon MCP endpoint the stdio forwarder connects to.
pub const DEFAULT_DAEMON_URL: &str = "http://127.0.0.1:8787/mcp";

/// Minimum bearer-token length in characters.
pub const MIN_TOKEN_LEN: usize = 32;

/// Default age after which an unsettled reservation is expired (charged at its
/// estimate): 24 hours, long enough for providers that report usage late.
pub const DEFAULT_RESERVATION_EXPIRY_SECS: i64 = 24 * 60 * 60;

/// Default period of the maintenance job (late-charge retry, then expiry).
pub const DEFAULT_MAINTENANCE_INTERVAL_SECS: u64 = 300;

/// Default capacity of the in-memory late-charge retry queue.
pub const DEFAULT_LATE_CHARGE_CAPACITY: usize = 1024;

/// Default upper bound for one forwarded tool call. Deep mode may take up to
/// about two minutes (design doc), so the forwarder waits longer than that.
pub const DEFAULT_FORWARD_TIMEOUT_SECS: u64 = 180;

/// How long the forwarder waits to connect and initialize with the daemon.
pub const DEFAULT_CONNECT_TIMEOUT_SECS: u64 = 5;

/// Hosts accepted in the `Host` header by default (DNS-rebinding defense).
/// Entries without a port match any port.
pub const DEFAULT_ALLOWED_HOSTS: [&str; 3] = ["localhost", "127.0.0.1", "::1"];

/// Environment variable names, in one place so docs and code agree.
pub mod env {
    /// Daemon bind address (`host:port`).
    pub const BIND: &str = "WSM_BIND";
    /// Bearer token shared by the daemon and its clients.
    pub const TOKEN: &str = "WSM_TOKEN";
    /// Comma-separated browser origins allowed to call the daemon.
    pub const ALLOWED_ORIGINS: &str = "WSM_ALLOWED_ORIGINS";
    /// Comma-separated `Host` header values the daemon accepts.
    pub const ALLOWED_HOSTS: &str = "WSM_ALLOWED_HOSTS";
    /// PEM certificate chain for daemon-terminated TLS.
    pub const TLS_CERT: &str = "WSM_TLS_CERT";
    /// PEM private key for daemon-terminated TLS.
    pub const TLS_KEY: &str = "WSM_TLS_KEY";
    /// Name of the TLS-terminating proxy or tunnel in front of the daemon.
    pub const TLS_TERMINATED_BY: &str = "WSM_TLS_TERMINATED_BY";
    /// `true` when the container bind is published only on the host loopback.
    pub const PUBLISHED_LOOPBACK_ONLY: &str = "WSM_PUBLISHED_LOOPBACK_ONLY";
    /// Directory holding the ledger database and the daemon lock file.
    pub const DATA_DIR: &str = "WSM_DATA_DIR";
    /// Optional monthly cap of the `operating` budget, in micro-USD.
    pub const BUDGET_OPERATING_MICROS: &str = "WSM_BUDGET_OPERATING_MICROS";
    /// Optional monthly cap of the `eval` budget, in micro-USD.
    pub const BUDGET_EVAL_MICROS: &str = "WSM_BUDGET_EVAL_MICROS";
    /// Age in seconds after which unsettled reservations are expired.
    pub const RESERVATION_EXPIRY_SECS: &str = "WSM_RESERVATION_EXPIRY_SECS";
    /// Period in seconds of the maintenance job.
    pub const MAINTENANCE_INTERVAL_SECS: &str = "WSM_MAINTENANCE_INTERVAL_SECS";
    /// Capacity of the late-charge retry queue.
    pub const LATE_CHARGE_CAPACITY: &str = "WSM_LATE_CHARGE_CAPACITY";
    /// Daemon MCP endpoint for the stdio forwarder.
    pub const DAEMON_URL: &str = "WSM_DAEMON_URL";
    /// Optional PEM CA certificate the forwarder trusts for an `https` daemon.
    pub const DAEMON_CA_FILE: &str = "WSM_DAEMON_CA_FILE";
    /// Upper bound in seconds for one forwarded tool call.
    pub const FORWARD_TIMEOUT_SECS: &str = "WSM_FORWARD_TIMEOUT_SECS";
}

/// A secret string (the bearer token). Its `Debug` output is redacted and it
/// deliberately has no `Display`, so it cannot end up in logs or errors.
#[derive(Clone, PartialEq, Eq)]
pub struct Secret(String);

impl Secret {
    /// Wrap a secret value. Validation happens in [`DaemonConfig::from_lookup`]
    /// and [`ForwarderConfig::from_lookup`].
    pub fn new(value: impl Into<String>) -> Self {
        Self(value.into())
    }

    /// The raw secret, for the one place that needs it (header comparison or
    /// building the outgoing `Authorization` header).
    pub fn expose(&self) -> &str {
        &self.0
    }

    /// `text` with every occurrence of the secret replaced by `<redacted>`,
    /// truncated to [`MAX_DIAGNOSTIC_CHARS`] characters.
    ///
    /// For diagnostics that originate outside this process (upstream HTTP
    /// error bodies, transport errors): a misbehaving proxy or endpoint that
    /// reflects the `Authorization` header must not turn a log line or a tool
    /// result into a token leak. Truncation keeps a reflected body from
    /// flooding logs and results.
    pub fn redact(&self, text: &str) -> String {
        let cleaned = if self.0.is_empty() {
            text.to_owned()
        } else {
            text.replace(&self.0, "<redacted>")
        };
        if cleaned.chars().count() <= MAX_DIAGNOSTIC_CHARS {
            cleaned
        } else {
            let mut cut: String = cleaned.chars().take(MAX_DIAGNOSTIC_CHARS).collect();
            cut.push_str("...[truncated]");
            cut
        }
    }
}

/// Longest diagnostic string [`Secret::redact`] returns, in characters.
pub const MAX_DIAGNOSTIC_CHARS: usize = 300;

impl fmt::Debug for Secret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Secret(<redacted>)")
    }
}

/// Configuration errors. Messages name the variable and the rule and never
/// echo rejected raw input, in any form: a value may be (or contain, or be a
/// case-folded or escaped copy of) the bearer token, which literal redaction
/// could then miss. The one value shown is a successfully *parsed* socket
/// address ([`ConfigError::NonLoopbackWithoutTls`]), which cannot hold a token.
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum ConfigError {
    /// A required variable is unset or empty.
    #[error("{0} must be set")]
    Missing(&'static str),
    /// A variable has a value that cannot be parsed or is out of range.
    #[error("{var} is invalid: {reason}")]
    Invalid {
        /// Variable name.
        var: &'static str,
        /// Why the value was rejected (never contains the token).
        reason: String,
    },
    /// The token is too short or contains characters that are not visible
    /// ASCII.
    #[error(
        "{var} is not an acceptable bearer token: it must be at least {min} characters from A-Z, a-z, 0-9 and - . _ ~ + / = (e.g. the output of `openssl rand -hex 32`)"
    )]
    WeakToken {
        /// Variable name.
        var: &'static str,
        /// Minimum length.
        min: usize,
    },
    /// A non-loopback bind without TLS, a named TLS-terminating proxy, or the
    /// compose loopback-publish exemption (decision D15).
    #[error(
        "refusing non-loopback bind {bind} without transport security: set {cert} and {key} (TLS in the daemon), {proxy} (name of the TLS-terminating proxy or tunnel), or {published}=true (container published only on host loopback)",
        cert = env::TLS_CERT,
        key = env::TLS_KEY,
        proxy = env::TLS_TERMINATED_BY,
        published = env::PUBLISHED_LOOPBACK_ONLY
    )]
    NonLoopbackWithoutTls {
        /// The rejected bind address.
        bind: SocketAddr,
    },
}

/// TLS material for daemon-terminated TLS (PEM files).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TlsFiles {
    /// PEM certificate chain.
    pub cert: PathBuf,
    /// PEM private key.
    pub key: PathBuf,
}

/// How a non-loopback bind is protected; recorded for the startup log and the
/// status tool.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Exposure {
    /// Loopback bind: traffic never leaves the host.
    Loopback,
    /// The daemon terminates TLS itself.
    NativeTls,
    /// A named TLS-terminating proxy or tunnel sits in front (operator
    /// assertion, D15).
    TerminatingProxy(String),
    /// Container bind published only on the host loopback (compose exemption,
    /// D15). The token is still required.
    PublishedLoopbackOnly,
}

/// Validated daemon configuration.
#[derive(Debug, Clone)]
pub struct DaemonConfig {
    /// Socket address to bind.
    pub bind: SocketAddr,
    /// Bearer token every MCP request must carry.
    pub token: Secret,
    /// Browser origins allowed to call `/mcp`; empty rejects every `Origin`.
    pub allowed_origins: Vec<String>,
    /// `Host` header values accepted on `/mcp`.
    pub allowed_hosts: Vec<String>,
    /// TLS material when the daemon terminates TLS itself.
    pub tls: Option<TlsFiles>,
    /// How the bind is protected.
    pub exposure: Exposure,
    /// Directory for the ledger database and the daemon lock file.
    pub data_dir: PathBuf,
    /// Optional monthly cap for the `operating` budget (micro-USD). `None`
    /// leaves whatever the ledger already holds; an unconfigured budget fails
    /// every paid reservation closed.
    pub operating_cap_micros: Option<Micros>,
    /// Optional monthly cap for the `eval` budget (micro-USD).
    pub eval_cap_micros: Option<Micros>,
    /// Age after which an unsettled reservation is expired at its estimate.
    pub reservation_expiry_secs: i64,
    /// Period of the maintenance job.
    pub maintenance_interval: Duration,
    /// Capacity of the late-charge retry queue.
    pub late_charge_capacity: usize,
}

impl DaemonConfig {
    /// Read and validate the daemon configuration from the process
    /// environment.
    pub fn from_env() -> Result<Self, ConfigError> {
        Self::from_lookup(|key| std::env::var(key).ok())
    }

    /// Read and validate the daemon configuration through `lookup` (a
    /// variable name to value function). Empty values count as unset.
    pub fn from_lookup(lookup: impl Fn(&str) -> Option<String>) -> Result<Self, ConfigError> {
        let get = |key: &str| {
            lookup(key)
                .map(|v| v.trim().to_owned())
                .filter(|v| !v.is_empty())
        };

        // The token is validated FIRST: until it is known to use only the
        // escape-free alphabet, no other value may be echoed into a
        // diagnostic (a malformed token pasted into another variable would
        // otherwise appear in an escaped form literal redaction cannot match).
        let token = parse_token(lookup(env::TOKEN))?;

        let bind_raw = get(env::BIND).unwrap_or_else(|| DEFAULT_BIND.to_owned());
        let bind: SocketAddr = bind_raw.parse().map_err(|_| ConfigError::Invalid {
            var: env::BIND,
            reason: "is not a socket address like 127.0.0.1:8787".to_owned(),
        })?;

        let allowed_origins = get(env::ALLOWED_ORIGINS)
            .map(|v| split_list(&v))
            .unwrap_or_default()
            .iter()
            .map(|origin| canonical_origin(origin))
            .collect::<Result<Vec<_>, _>>()?;
        let allowed_hosts = match get(env::ALLOWED_HOSTS) {
            Some(v) => {
                let hosts = split_list(&v);
                if hosts.is_empty() {
                    return Err(ConfigError::Invalid {
                        var: env::ALLOWED_HOSTS,
                        reason: "must list at least one host".to_owned(),
                    });
                }
                hosts
            }
            None => DEFAULT_ALLOWED_HOSTS
                .iter()
                .map(|h| (*h).to_owned())
                .collect(),
        };

        let tls = match (get(env::TLS_CERT), get(env::TLS_KEY)) {
            (Some(cert), Some(key)) => Some(TlsFiles {
                cert: PathBuf::from(cert),
                key: PathBuf::from(key),
            }),
            (None, None) => None,
            (Some(_), None) => return Err(ConfigError::Missing(env::TLS_KEY)),
            (None, Some(_)) => return Err(ConfigError::Missing(env::TLS_CERT)),
        };
        let proxy = get(env::TLS_TERMINATED_BY);
        let published_loopback_only = parse_bool(
            env::PUBLISHED_LOOPBACK_ONLY,
            get(env::PUBLISHED_LOOPBACK_ONLY),
        )?;

        let exposure = if is_loopback(bind.ip()) {
            if tls.is_some() {
                Exposure::NativeTls
            } else {
                Exposure::Loopback
            }
        } else if tls.is_some() {
            Exposure::NativeTls
        } else if let Some(name) = proxy {
            Exposure::TerminatingProxy(name)
        } else if published_loopback_only {
            Exposure::PublishedLoopbackOnly
        } else {
            return Err(ConfigError::NonLoopbackWithoutTls { bind });
        };

        let data_dir = get(env::DATA_DIR)
            .map(PathBuf::from)
            .ok_or(ConfigError::Missing(env::DATA_DIR))?;

        let operating_cap_micros = parse_cap(
            env::BUDGET_OPERATING_MICROS,
            get(env::BUDGET_OPERATING_MICROS),
        )?;
        let eval_cap_micros = parse_cap(env::BUDGET_EVAL_MICROS, get(env::BUDGET_EVAL_MICROS))?;

        let reservation_expiry_secs = match get(env::RESERVATION_EXPIRY_SECS) {
            Some(v) => parse_positive::<i64>(env::RESERVATION_EXPIRY_SECS, &v)?,
            None => DEFAULT_RESERVATION_EXPIRY_SECS,
        };
        let maintenance_interval = Duration::from_secs(match get(env::MAINTENANCE_INTERVAL_SECS) {
            Some(v) => parse_positive::<u64>(env::MAINTENANCE_INTERVAL_SECS, &v)?,
            None => DEFAULT_MAINTENANCE_INTERVAL_SECS,
        });
        let late_charge_capacity = match get(env::LATE_CHARGE_CAPACITY) {
            Some(v) => parse_positive::<usize>(env::LATE_CHARGE_CAPACITY, &v)?,
            None => DEFAULT_LATE_CHARGE_CAPACITY,
        };

        Ok(Self {
            bind,
            token,
            allowed_origins,
            allowed_hosts,
            tls,
            exposure,
            data_dir,
            operating_cap_micros,
            eval_cap_micros,
            reservation_expiry_secs,
            maintenance_interval,
            late_charge_capacity,
        })
    }
}

/// Validated stdio-forwarder configuration.
#[derive(Clone)]
pub struct ForwarderConfig {
    /// Daemon MCP endpoint (`http://` only for loopback hosts).
    pub daemon_url: String,
    /// Bearer token sent to the daemon.
    pub token: Secret,
    /// Optional extra CA certificate (PEM) to trust for an `https` daemon.
    pub ca_file: Option<PathBuf>,
    /// Upper bound for one forwarded tool call.
    pub forward_timeout: Duration,
    /// Upper bound for connecting and initializing with the daemon.
    pub connect_timeout: Duration,
}

impl ForwarderConfig {
    /// Read and validate the forwarder configuration from the process
    /// environment.
    pub fn from_env() -> Result<Self, ConfigError> {
        Self::from_lookup(|key| std::env::var(key).ok())
    }

    /// Read and validate the forwarder configuration through `lookup`.
    ///
    /// Plain `http` is accepted only for loopback hosts: the forwarder sends
    /// the bearer token on every request, so a remote daemon must be reached
    /// over `https`.
    pub fn from_lookup(lookup: impl Fn(&str) -> Option<String>) -> Result<Self, ConfigError> {
        let get = |key: &str| {
            lookup(key)
                .map(|v| v.trim().to_owned())
                .filter(|v| !v.is_empty())
        };
        // Token first, for the same reason as in `DaemonConfig::from_lookup`.
        let token = parse_token(lookup(env::TOKEN))?;
        let daemon_url = get(env::DAEMON_URL).unwrap_or_else(|| DEFAULT_DAEMON_URL.to_owned());
        validate_daemon_url(&daemon_url)?;
        // The URL is shown in diagnostics; it must never carry the secret.
        if daemon_url.contains(token.expose()) {
            return Err(ConfigError::Invalid {
                var: env::DAEMON_URL,
                reason: format!(
                    "must not contain the bearer token (put it only in {})",
                    env::TOKEN
                ),
            });
        }
        let ca_file = get(env::DAEMON_CA_FILE).map(PathBuf::from);
        let forward_timeout = Duration::from_secs(match get(env::FORWARD_TIMEOUT_SECS) {
            Some(v) => parse_positive::<u64>(env::FORWARD_TIMEOUT_SECS, &v)?,
            None => DEFAULT_FORWARD_TIMEOUT_SECS,
        });
        Ok(Self {
            daemon_url,
            token,
            ca_file,
            forward_timeout,
            connect_timeout: Duration::from_secs(DEFAULT_CONNECT_TIMEOUT_SECS),
        })
    }
}

/// The bind address the `healthcheck` subcommand probes: `raw` (the
/// `WSM_BIND` value) or [`DEFAULT_BIND`]. The healthcheck never validates the
/// token, so its error never echoes the value it rejected.
pub fn healthcheck_bind(raw: Option<String>) -> Result<SocketAddr, String> {
    let raw = raw
        .map(|v| v.trim().to_owned())
        .filter(|v| !v.is_empty())
        .unwrap_or_else(|| DEFAULT_BIND.to_owned());
    raw.parse()
        .map_err(|_| format!("{} is not a socket address like 127.0.0.1:8787", env::BIND))
}

/// URL the `healthcheck` subcommand probes for a daemon bound to `bind`.
///
/// A specific bind address is probed as-is; only the unspecified address
/// (`0.0.0.0` / `::`, which cannot be connected to) is replaced by the
/// matching loopback address.
pub fn healthcheck_url(bind: SocketAddr, tls: bool) -> String {
    let ip = match bind.ip() {
        IpAddr::V4(v4) if v4.is_unspecified() => IpAddr::V4(std::net::Ipv4Addr::LOCALHOST),
        IpAddr::V6(v6) if v6.is_unspecified() => IpAddr::V6(std::net::Ipv6Addr::LOCALHOST),
        other => other,
    };
    let scheme = if tls { "https" } else { "http" };
    format!("{scheme}://{}/healthz", SocketAddr::new(ip, bind.port()))
}

impl fmt::Debug for ForwarderConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ForwarderConfig")
            .field("daemon_url", &self.token.redact(&self.daemon_url))
            .field("token", &self.token)
            .field("ca_file", &self.ca_file)
            .field("forward_timeout", &self.forward_timeout)
            .field("connect_timeout", &self.connect_timeout)
            .finish()
    }
}

/// `true` for loopback addresses. The unspecified address (`0.0.0.0`, `::`)
/// listens on every interface, so it is *not* loopback.
pub fn is_loopback(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => v4.is_loopback(),
        IpAddr::V6(v6) => {
            v6.is_loopback() || v6.to_ipv4_mapped().is_some_and(|v4| v4.is_loopback())
        }
    }
}

/// Normalize one allowlisted origin to `scheme://host:port`.
///
/// rmcp treats an allowlist entry *without* a port as "any port", which is
/// wider than the usual exact-origin meaning (RFC 6454): allowing
/// `https://app.example.com` would also allow `https://app.example.com:8443`.
/// So a portless `http`/`https` entry is pinned to its scheme's default port,
/// and any-port matching needs an explicit `:*`.
fn canonical_origin(origin: &str) -> Result<String, ConfigError> {
    let invalid = |reason: String| ConfigError::Invalid {
        var: env::ALLOWED_ORIGINS,
        reason,
    };
    if origin == "null" {
        return Ok(origin.to_owned());
    }
    let (scheme, authority) = origin.split_once("://").ok_or_else(|| {
        invalid("an entry must include a scheme, e.g. http://localhost:3000".to_owned())
    })?;
    let scheme = scheme.to_ascii_lowercase();
    let default_port = match scheme.as_str() {
        "http" => "80",
        "https" => "443",
        _ => {
            return Err(invalid(
                "an entry has an unsupported scheme (use http or https)".to_owned(),
            ));
        }
    };
    if authority.is_empty() || authority.contains(['/', '?', '#', '@']) {
        return Err(invalid(
            "an entry must be scheme://host[:port] with no path, query or user info".to_owned(),
        ));
    }
    // A port is present when a ':' follows the host; for IPv6 literals the
    // colon must come after the closing bracket.
    let host_end = authority.rfind(']').map_or(0, |i| i + 1);
    if authority[host_end..].contains(':') {
        let port = authority.rsplit_once(':').map_or("", |(_, p)| p);
        if port != "*" && port.parse::<u16>().is_err() {
            return Err(invalid("an entry has an invalid port".to_owned()));
        }
        Ok(format!("{scheme}://{authority}"))
    } else {
        Ok(format!("{scheme}://{authority}:{default_port}"))
    }
}

fn validate_daemon_url(url: &str) -> Result<(), ConfigError> {
    // Error messages never echo the URL: a mistyped value may carry a
    // credential (`http://user:<token>@...`, `?token=...`).
    let invalid = |reason: String| ConfigError::Invalid {
        var: env::DAEMON_URL,
        reason,
    };
    let (scheme, rest) = url.split_once("://").ok_or_else(|| {
        invalid("must be an http(s) URL such as http://127.0.0.1:8787/mcp".to_owned())
    })?;
    // Authority ends at the first '/', '?' or '#'; userinfo is not allowed so
    // the token cannot be confused with URL credentials.
    // A query or fragment has no use for the daemon endpoint and is where a
    // credential would hide (`?token=...`), so neither is accepted.
    if rest.contains(['?', '#']) {
        return Err(invalid(
            "must not have a query or fragment (put the token in WSM_TOKEN)".to_owned(),
        ));
    }
    // No percent-encoding either: the daemon endpoint never needs it, and an
    // encoded credential (`/%41bc...`) would slip past the literal token check
    // and literal redaction.
    if rest.contains('%') {
        return Err(invalid(
            "must not contain percent-encoding (the daemon endpoint is a plain path like /mcp)"
                .to_owned(),
        ));
    }
    let authority = rest.split('/').next().unwrap_or_default();
    if authority.is_empty() || authority.contains('@') {
        return Err(invalid(
            "must have a host and no user info (put the token in WSM_TOKEN)".to_owned(),
        ));
    }
    let host = if let Some(stripped) = authority.strip_prefix('[') {
        stripped.split(']').next().unwrap_or_default().to_owned()
    } else {
        authority
            .rsplit_once(':')
            .map_or(authority, |(h, _)| h)
            .to_owned()
    };
    match scheme.to_ascii_lowercase().as_str() {
        "https" => Ok(()),
        "http" => {
            let loopback = host.eq_ignore_ascii_case("localhost")
                || host.parse::<IpAddr>().is_ok_and(is_loopback);
            if loopback {
                Ok(())
            } else {
                Err(invalid(
                    "plain http is only allowed for a loopback daemon; use https so the bearer token is never sent in cleartext"
                        .to_owned(),
                ))
            }
        }
        _ => Err(invalid(
            "unsupported scheme; use http (loopback only) or https".to_owned(),
        )),
    }
}

fn parse_token(raw: Option<String>) -> Result<Secret, ConfigError> {
    // Not trimmed: surrounding whitespace in a secret is a configuration bug
    // that must be reported, not silently repaired into a different token.
    let raw = raw
        .filter(|v| !v.is_empty())
        .ok_or(ConfigError::Missing(env::TOKEN))?;
    let acceptable = raw.chars().count() >= MIN_TOKEN_LEN && raw.chars().all(is_token_char);
    if acceptable {
        Ok(Secret::new(raw))
    } else {
        Err(ConfigError::WeakToken {
            var: env::TOKEN,
            min: MIN_TOKEN_LEN,
        })
    }
}

/// Punctuation allowed in a bearer token besides ASCII letters and digits.
/// Chosen so no formatter escapes it: JSON escapes `"` and `\`, Rust `Debug`
/// escapes `"`, `\` and `'`, URLs percent-encode most others.
pub const TOKEN_ALPHABET: &str = "-._~+/=";

fn is_token_char(c: char) -> bool {
    c.is_ascii_alphanumeric() || TOKEN_ALPHABET.contains(c)
}

fn split_list(raw: &str) -> Vec<String> {
    raw.split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
        .collect()
}

fn parse_bool(var: &'static str, raw: Option<String>) -> Result<bool, ConfigError> {
    match raw.as_deref().map(str::to_ascii_lowercase).as_deref() {
        None | Some("false") | Some("0") | Some("no") => Ok(false),
        Some("true") | Some("1") | Some("yes") => Ok(true),
        Some(_) => Err(ConfigError::Invalid {
            var,
            reason: "is not a boolean (true/false)".to_owned(),
        }),
    }
}

fn parse_cap(var: &'static str, raw: Option<String>) -> Result<Option<Micros>, ConfigError> {
    let Some(raw) = raw else { return Ok(None) };
    let value: Micros = raw.parse().map_err(|_| ConfigError::Invalid {
        var,
        reason: "is not an integer number of micro-USD".to_owned(),
    })?;
    if value < 0 {
        return Err(ConfigError::Invalid {
            var,
            reason: "a cap must be >= 0 (0 is an explicit kill switch)".to_owned(),
        });
    }
    Ok(Some(value))
}

fn parse_positive<T>(var: &'static str, raw: &str) -> Result<T, ConfigError>
where
    T: std::str::FromStr + PartialOrd + Default,
{
    match raw.parse::<T>() {
        Ok(v) if v > T::default() => Ok(v),
        _ => Err(ConfigError::Invalid {
            var,
            reason: "must be a positive integer".to_owned(),
        }),
    }
}

#[cfg(test)]
mod tests;
