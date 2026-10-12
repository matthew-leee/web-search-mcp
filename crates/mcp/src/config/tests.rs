//! Config validation tests (D4, D15). Offline and pure: values come from a map.

use std::collections::HashMap;

use super::*;

const TOKEN: &str = "test-token-0123456789abcdefghijklmnop";

fn lookup(pairs: &[(&str, &str)]) -> impl Fn(&str) -> Option<String> {
    let map: HashMap<String, String> = pairs
        .iter()
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect();
    move |key| map.get(key).cloned()
}

fn base<'a>(extra: &[(&'a str, &'a str)]) -> Vec<(&'a str, &'a str)> {
    let mut pairs = vec![(env::TOKEN, TOKEN), (env::DATA_DIR, "/tmp/wsm-data")];
    pairs.extend_from_slice(extra);
    pairs
}

#[test]
fn defaults_bind_loopback_with_origin_validation_and_no_caps() {
    let cfg = DaemonConfig::from_lookup(lookup(&base(&[]))).unwrap();
    assert_eq!(cfg.bind, DEFAULT_BIND.parse().unwrap());
    assert_eq!(cfg.exposure, Exposure::Loopback);
    assert!(cfg.allowed_origins.is_empty());
    assert_eq!(cfg.allowed_hosts, vec!["localhost", "127.0.0.1", "::1"]);
    assert_eq!(cfg.operating_cap_micros, None);
    assert_eq!(cfg.eval_cap_micros, None);
    assert_eq!(cfg.reservation_expiry_secs, DEFAULT_RESERVATION_EXPIRY_SECS);
    assert_eq!(cfg.late_charge_capacity, DEFAULT_LATE_CHARGE_CAPACITY);
}

#[test]
fn token_is_required_even_on_loopback() {
    let err = DaemonConfig::from_lookup(lookup(&[(env::DATA_DIR, "/d")])).unwrap_err();
    assert_eq!(err, ConfigError::Missing(env::TOKEN));
}

#[test]
fn weak_or_malformed_tokens_are_refused_without_echoing_them() {
    for bad in [
        "short",
        "has a space in the middle of it 0123456",
        " leading-space-0123456789abcdefghijk",
        // Characters some formatter escapes: refused so literal redaction
        // always sees the token exactly as it is printed.
        "0123456789abcdef\"0123456789abcdef",
        "0123456789abcdef\\0123456789abcdef",
        "0123456789abcdef'0123456789abcdef",
        "0123456789abcdef%0123456789abcdef",
        "0123456789abcdefé0123456789abcdef",
    ] {
        let err = DaemonConfig::from_lookup(lookup(&[(env::TOKEN, bad), (env::DATA_DIR, "/d")]))
            .unwrap_err();
        assert!(
            matches!(err, ConfigError::WeakToken { .. }),
            "{bad:?} -> {err:?}"
        );
        assert!(
            !err.to_string().contains(bad.trim()),
            "error must not echo the token"
        );
    }
}

#[test]
fn non_loopback_bind_without_token_refuses_to_start() {
    let err = DaemonConfig::from_lookup(lookup(&[
        (env::BIND, "0.0.0.0:8787"),
        (env::DATA_DIR, "/d"),
        (env::TLS_TERMINATED_BY, "caddy"),
    ]))
    .unwrap_err();
    assert_eq!(err, ConfigError::Missing(env::TOKEN));
}

#[test]
fn non_loopback_bind_with_token_but_no_tls_or_proxy_refuses_to_start() {
    for bind in ["0.0.0.0:8787", "192.168.1.20:8787", "[::]:8787"] {
        let err = DaemonConfig::from_lookup(lookup(&base(&[(env::BIND, bind)]))).unwrap_err();
        assert!(
            matches!(err, ConfigError::NonLoopbackWithoutTls { .. }),
            "{bind}: {err:?}"
        );
    }
}

#[test]
fn non_loopback_bind_is_allowed_with_native_tls_proxy_or_compose_exemption() {
    let tls = DaemonConfig::from_lookup(lookup(&base(&[
        (env::BIND, "0.0.0.0:8443"),
        (env::TLS_CERT, "/certs/cert.pem"),
        (env::TLS_KEY, "/certs/key.pem"),
    ])))
    .unwrap();
    assert_eq!(tls.exposure, Exposure::NativeTls);

    let proxy = DaemonConfig::from_lookup(lookup(&base(&[
        (env::BIND, "0.0.0.0:8787"),
        (env::TLS_TERMINATED_BY, "cloudflared tunnel"),
    ])))
    .unwrap();
    assert_eq!(
        proxy.exposure,
        Exposure::TerminatingProxy("cloudflared tunnel".into())
    );

    let compose = DaemonConfig::from_lookup(lookup(&base(&[
        (env::BIND, "0.0.0.0:8787"),
        (env::PUBLISHED_LOOPBACK_ONLY, "true"),
    ])))
    .unwrap();
    assert_eq!(compose.exposure, Exposure::PublishedLoopbackOnly);
}

#[test]
fn tls_needs_both_cert_and_key() {
    let err = DaemonConfig::from_lookup(lookup(&base(&[(env::TLS_CERT, "/c.pem")]))).unwrap_err();
    assert_eq!(err, ConfigError::Missing(env::TLS_KEY));
    let err = DaemonConfig::from_lookup(lookup(&base(&[(env::TLS_KEY, "/k.pem")]))).unwrap_err();
    assert_eq!(err, ConfigError::Missing(env::TLS_CERT));
}

#[test]
fn ipv6_and_ipv4_mapped_loopback_count_as_loopback() {
    assert!(is_loopback("::1".parse().unwrap()));
    assert!(is_loopback("::ffff:127.0.0.1".parse().unwrap()));
    assert!(is_loopback("127.0.0.2".parse().unwrap()));
    assert!(!is_loopback("0.0.0.0".parse().unwrap()));
    assert!(!is_loopback("::".parse().unwrap()));
    assert!(!is_loopback("10.0.0.1".parse().unwrap()));
}

#[test]
fn data_dir_is_required() {
    let err = DaemonConfig::from_lookup(lookup(&[(env::TOKEN, TOKEN)])).unwrap_err();
    assert_eq!(err, ConfigError::Missing(env::DATA_DIR));
}

#[test]
fn numeric_settings_are_validated() {
    for (var, bad) in [
        (env::BUDGET_OPERATING_MICROS, "-1"),
        (env::BUDGET_EVAL_MICROS, "1.5"),
        (env::RESERVATION_EXPIRY_SECS, "0"),
        (env::MAINTENANCE_INTERVAL_SECS, "-3"),
        (env::LATE_CHARGE_CAPACITY, "0"),
        (env::PUBLISHED_LOOPBACK_ONLY, "maybe"),
        (env::BIND, "localhost"),
    ] {
        let err = DaemonConfig::from_lookup(lookup(&base(&[(var, bad)]))).unwrap_err();
        assert!(
            matches!(err, ConfigError::Invalid { var: v, .. } if v == var),
            "{var}={bad}: {err:?}"
        );
    }
    let cfg = DaemonConfig::from_lookup(lookup(&base(&[
        (env::BUDGET_OPERATING_MICROS, "5000000"),
        (env::BUDGET_EVAL_MICROS, "0"),
    ])))
    .unwrap();
    assert_eq!(cfg.operating_cap_micros, Some(5_000_000));
    assert_eq!(cfg.eval_cap_micros, Some(0));
}

#[test]
fn origins_must_carry_a_scheme() {
    let err = DaemonConfig::from_lookup(lookup(&base(&[(env::ALLOWED_ORIGINS, "localhost:3000")])))
        .unwrap_err();
    assert!(matches!(err, ConfigError::Invalid { var, .. } if var == env::ALLOWED_ORIGINS));
    let cfg = DaemonConfig::from_lookup(lookup(&base(&[(
        env::ALLOWED_ORIGINS,
        "http://localhost:3000, https://app.example.com",
    )])))
    .unwrap();
    assert_eq!(
        cfg.allowed_origins,
        vec!["http://localhost:3000", "https://app.example.com:443"]
    );
}

#[test]
fn portless_origins_are_pinned_to_the_default_port_and_wildcards_are_explicit() {
    let cfg = DaemonConfig::from_lookup(lookup(&base(&[(
        env::ALLOWED_ORIGINS,
        "https://App.example.com, HTTP://localhost, http://localhost:*, http://[::1]:3000, null",
    )])))
    .unwrap();
    assert_eq!(
        cfg.allowed_origins,
        vec![
            "https://App.example.com:443",
            "http://localhost:80",
            "http://localhost:*",
            "http://[::1]:3000",
            "null",
        ]
    );
    for bad in [
        "https://app.example.com/path",
        "https://user@app.example.com",
        "https://app.example.com:99999",
        "ftp://app.example.com",
        "https://",
    ] {
        let err =
            DaemonConfig::from_lookup(lookup(&base(&[(env::ALLOWED_ORIGINS, bad)]))).unwrap_err();
        assert!(
            matches!(err, ConfigError::Invalid { var, .. } if var == env::ALLOWED_ORIGINS),
            "{bad}: {err:?}"
        );
    }
}

#[test]
fn rejected_daemon_urls_are_never_echoed() {
    let secret = "leaked-secret-value-0123456789abcdef";
    for bad in [
        format!("http://user:{secret}@127.0.0.1:8787/mcp"),
        format!("http://engine.example.com/mcp?token={secret}"),
        format!("ftp://127.0.0.1/{secret}"),
        format!("no-scheme-{secret}"),
        format!("http://{secret}.example/mcp"),
    ] {
        let err =
            ForwarderConfig::from_lookup(lookup(&[(env::TOKEN, TOKEN), (env::DAEMON_URL, &bad)]))
                .unwrap_err();
        assert!(!err.to_string().contains(secret), "{bad} echoed: {err}");
        assert!(!format!("{err:?}").contains(secret));
    }
}

#[test]
fn accepted_tokens_survive_every_formatter_unchanged() {
    let token = "Ab0-._~+/=Z9aaaaaaaaaaaaaaaaaaaaaaaa";
    DaemonConfig::from_lookup(lookup(&[(env::TOKEN, token), (env::DATA_DIR, "/d")])).unwrap();
    // JSON and Debug renderings contain the token verbatim, so literal
    // redaction of any rendered text catches it.
    assert!(serde_json::to_string(token).unwrap().contains(token));
    assert!(format!("{token:?}").contains(token));
    let rendered = serde_json::json!({"nested": {"echo": token}}).to_string();
    assert!(!Secret::new(token).redact(&rendered).contains(token));
}

#[test]
fn a_malformed_token_pasted_into_another_variable_is_never_echoed() {
    // The token is checked before any other value can be echoed, so the
    // escaped rendering (`\"`) that literal redaction cannot match never
    // appears in a diagnostic.
    let bad = "0123456789abcdef\"0123456789abcdef";
    let escaped = format!("{bad:?}");
    let err = DaemonConfig::from_lookup(lookup(&[
        (env::TOKEN, bad),
        (env::BIND, bad),
        (env::DATA_DIR, "/d"),
    ]))
    .unwrap_err();
    assert!(matches!(err, ConfigError::WeakToken { .. }), "{err:?}");
    for text in [err.to_string(), format!("{err:?}")] {
        assert!(
            !text.contains(bad) && !text.contains(&escaped[1..escaped.len() - 1]),
            "{text}"
        );
    }
    let err = ForwarderConfig::from_lookup(lookup(&[
        (env::TOKEN, bad),
        (env::FORWARD_TIMEOUT_SECS, bad),
    ]))
    .unwrap_err();
    assert!(matches!(err, ConfigError::WeakToken { .. }), "{err:?}");
    // A bad bind with a valid token is rejected without echoing the value.
    let err = DaemonConfig::from_lookup(lookup(&base(&[(env::BIND, "not-an-address-0123456789")])))
        .unwrap_err();
    assert!(!err.to_string().contains("not-an-address"), "{err}");
}

#[test]
fn the_healthcheck_never_echoes_a_rejected_bind() {
    let bad = "0123456789abcdef\"0123456789abcdef";
    let err = healthcheck_bind(Some(bad.to_owned())).unwrap_err();
    assert!(!err.contains("0123456789abcdef"), "{err}");
    assert_eq!(
        healthcheck_bind(None).unwrap(),
        DEFAULT_BIND.parse().unwrap()
    );
    assert_eq!(
        healthcheck_bind(Some(" 0.0.0.0:9 ".into())).unwrap(),
        "0.0.0.0:9".parse().unwrap()
    );
}

#[test]
fn the_daemon_url_may_not_carry_a_query_fragment_encoding_or_the_token() {
    // Shaped like TOKEN, with its first character percent-encoded.
    let encoded = format!("%74{}", &TOKEN[1..]);
    for bad in [
        "http://127.0.0.1:8787/mcp?x=1".to_owned(),
        "http://127.0.0.1:8787/mcp#frag".to_owned(),
        format!("http://127.0.0.1:8787/{TOKEN}/mcp"),
        format!("http://127.0.0.1:8787/{encoded}/mcp"),
    ] {
        let err =
            ForwarderConfig::from_lookup(lookup(&[(env::TOKEN, TOKEN), (env::DAEMON_URL, &bad)]))
                .unwrap_err();
        assert!(
            matches!(err, ConfigError::Invalid { var, .. } if var == env::DAEMON_URL),
            "{bad}: {err:?}"
        );
        assert!(!err.to_string().contains(TOKEN));
    }
}

#[test]
fn redact_removes_every_copy_of_the_secret_and_bounds_length() {
    let secret = Secret::new(TOKEN);
    let reflected = format!("HTTP 500: authorization: Bearer {TOKEN}; again {TOKEN}");
    let cleaned = secret.redact(&reflected);
    assert!(!cleaned.contains(TOKEN));
    assert_eq!(cleaned.matches("<redacted>").count(), 2);
    let long = "x".repeat(5_000);
    let cut = secret.redact(&long);
    assert!(cut.chars().count() <= MAX_DIAGNOSTIC_CHARS + "...[truncated]".len());
    assert!(cut.ends_with("...[truncated]"));
}

#[test]
fn healthcheck_probes_the_bound_address_and_loopback_only_for_wildcards() {
    let url = |bind: &str, tls| healthcheck_url(bind.parse().unwrap(), tls);
    assert_eq!(url("0.0.0.0:8787", false), "http://127.0.0.1:8787/healthz");
    assert_eq!(url("[::]:8787", false), "http://[::1]:8787/healthz");
    assert_eq!(
        url("127.0.0.2:9000", false),
        "http://127.0.0.2:9000/healthz"
    );
    assert_eq!(
        url("192.168.1.20:8443", true),
        "https://192.168.1.20:8443/healthz"
    );
}

#[test]
fn debug_output_never_contains_the_token() {
    let cfg = DaemonConfig::from_lookup(lookup(&base(&[]))).unwrap();
    let dbg = format!("{cfg:?}");
    assert!(!dbg.contains(TOKEN));
    assert!(dbg.contains("<redacted>"));
    let fwd = ForwarderConfig::from_lookup(lookup(&[(env::TOKEN, TOKEN)])).unwrap();
    assert!(!format!("{fwd:?}").contains(TOKEN));
}

#[test]
fn forwarder_allows_plain_http_only_for_loopback_daemons() {
    for ok in [
        "http://127.0.0.1:8787/mcp",
        "http://localhost:8787/mcp",
        "http://[::1]:8787/mcp",
        "https://engine.example.com/mcp",
    ] {
        ForwarderConfig::from_lookup(lookup(&[(env::TOKEN, TOKEN), (env::DAEMON_URL, ok)]))
            .unwrap_or_else(|e| panic!("{ok}: {e}"));
    }
    for bad in [
        "http://engine.example.com/mcp",
        "http://10.0.0.5:8787/mcp",
        "ftp://127.0.0.1/mcp",
        "http://user@127.0.0.1:8787/mcp",
        "127.0.0.1:8787",
    ] {
        let err =
            ForwarderConfig::from_lookup(lookup(&[(env::TOKEN, TOKEN), (env::DAEMON_URL, bad)]))
                .unwrap_err();
        assert!(
            matches!(err, ConfigError::Invalid { var, .. } if var == env::DAEMON_URL),
            "{bad}: {err:?}"
        );
    }
    let cfg = ForwarderConfig::from_lookup(lookup(&[(env::TOKEN, TOKEN)])).unwrap();
    assert_eq!(cfg.daemon_url, DEFAULT_DAEMON_URL);
    assert_eq!(
        cfg.forward_timeout,
        Duration::from_secs(DEFAULT_FORWARD_TIMEOUT_SECS)
    );
}

#[test]
fn no_config_error_echoes_a_token_derived_value_in_any_case() {
    // A valid, mixed-case token, and every variable set to forms derived from
    // it (as-is, case-folded, embedded in a URL/origin shape). Any error must
    // name the variable and rule only: checked case-insensitively, so a
    // lowercased or uppercased copy cannot slip past literal redaction.
    let token = "Ab0Cd1Ef2Gh3Ij4Kl5Mn6Op7Qr8St9UvWxYz";
    let variants = [
        token.to_owned(),
        token.to_ascii_lowercase(),
        token.to_ascii_uppercase(),
        format!("{token}://example.com"),
        format!("http://{token}"),
        format!("https://example.com:{token}"),
        format!("{token}:8787"),
        format!("https://example.com/{token}"),
        format!("https://user:{token}@example.com"),
    ];
    let vars = [
        env::BIND,
        env::ALLOWED_ORIGINS,
        env::ALLOWED_HOSTS,
        env::PUBLISHED_LOOPBACK_ONLY,
        env::BUDGET_OPERATING_MICROS,
        env::BUDGET_EVAL_MICROS,
        env::RESERVATION_EXPIRY_SECS,
        env::MAINTENANCE_INTERVAL_SECS,
        env::LATE_CHARGE_CAPACITY,
        env::DAEMON_URL,
        env::FORWARD_TIMEOUT_SECS,
    ];
    let lower = token.to_ascii_lowercase();
    let mut checked = 0;
    for var in vars {
        for value in &variants {
            let pairs = [
                (env::TOKEN, token),
                (env::DATA_DIR, "/d"),
                (var, value.as_str()),
            ];
            let errors = [
                DaemonConfig::from_lookup(lookup(&pairs)).err(),
                ForwarderConfig::from_lookup(lookup(&pairs)).err(),
            ];
            for err in errors.into_iter().flatten() {
                checked += 1;
                for text in [err.to_string(), format!("{err:?}")] {
                    assert!(
                        !text.to_ascii_lowercase().contains(&lower),
                        "{var}={value:?} echoed the token: {text}"
                    );
                }
            }
        }
    }
    assert!(
        checked > 20,
        "the sweep must actually produce errors ({checked})"
    );
    // Healthcheck path, same rule.
    for value in &variants {
        if let Err(text) = healthcheck_bind(Some(value.clone())) {
            assert!(!text.to_ascii_lowercase().contains(&lower), "{text}");
        }
    }
}
