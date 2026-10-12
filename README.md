# web-search-mcp

Final goal: a production-ready, cost-controlled web-search and evidence system for AI coding and research work, as useful as paid search services on an agreed set of test queries. A basic search wrapper or a list of links is not the final deliverable.

## Goal and requirements

The authoritative goal is the project's Vision.md in the shared notes:
[C:/Users/mattC/Documents/Knowledge/Projects/web-search-mcp/Vision.md](file:///C:/Users/mattC/Documents/Knowledge/Projects/web-search-mcp/Vision.md)

It lists nine requirements (SEARCH-01 to SEARCH-09). Its measurable targets are deliberately left open until they are agreed with the user: which kinds of queries, which reference services, quality thresholds, speed and cost budgets.

## Status

M1 in progress. The Rust workspace, the durable budget ledger (task T1 part A), the type-enforced paid-call gate (task T1 part B) and the engine daemon with its MCP transport (task T2) exist. Retrieval, extraction, ranking and the search tools are not built yet: the daemon currently exposes only the read-only `engine_status` tool. An approved design doc sets the route and the measurable targets: [docs/designs/rust-evidence-engine.md](docs/designs/rust-evidence-engine.md).

- **Route:** a Rust evidence engine with eval first. It has pluggable retrievers (SearXNG, plus vertical sources such as GitHub, Stack Exchange, package registries, arXiv/OpenAlex and SEC EDGAR, plus capped Exa/Parallel fallback), swappable judges (Jev, a local reranker or a heuristic) and an evaluation harness from M1.
- **Targets agreed in office hours:** Parallel and Exa as references; six query categories (version-specific docs, errors, releases, technical, scientific and market research); "statistically tied" defined as demonstrated equivalence at lower total cost; quick mode about 5-10 s and deep mode up to 1-2 min; local Docker first. The monthly budget cap will be set after M1 measurements.

The engineering plan review is done (2026-10-11, decisions D2-D18). Its record and the implementation tasks T1-T11 are at the end of the design doc. Next: harvest the eval queries (the design doc's Assignment) and continue M1 with T9 connectors and T3/T4 (see [docs/ROADMAP.md](docs/ROADMAP.md)). Live or paid evaluation spend needs explicit approval.

## Build and test

Rust is installed inside WSL2 Ubuntu only (Decisions S007). From Windows:

```sh
wsl.exe -e bash -lc 'cd /mnt/c/Users/mattC/playground/web-search-mcp && . ~/.cargo/env && export CARGO_TARGET_DIR=$HOME/.cache/wsm-target && cargo fmt --all -- --check && cargo clippy --workspace --all-targets -- -D warnings && cargo test --workspace && cargo test -p engine paid::'
```

WSL needs `build-essential` and `pkg-config` (`sudo apt install -y build-essential pkg-config`). All tests are offline: daemons bind ephemeral loopback ports on temp directories, and providers are mocked.

## Run the engine daemon

One long-lived daemon owns the ledger, budget and (later) cache (decision D3). Pi talks to it over streamable HTTP. The stdio mode is only a forwarder to the daemon.

### Docker Compose (local, recommended)

```sh
# a git-ignored .env next to compose.yaml, or export it in the shell:
echo "WSM_TOKEN=$(openssl rand -hex 32)" > .env
docker compose up -d --build
docker compose ps          # STATUS shows (healthy)
```

The container listens on `0.0.0.0:8787` inside, but `compose.yaml` publishes it only on the host loopback (`127.0.0.1:8787`). `deploy/engine.env` declares this with `WSM_PUBLISHED_LOOPBACK_ONLY=true`, the D15 exemption from daemon TLS. The image is non-root and read-only, with a `healthcheck` subcommand instead of curl. The ledger lives in the `engine-data` volume.

### Connect Pi

Add the daemon to `~/.pi/agent/mcp.json` (user level, because the entry carries a credential), with `WSM_TOKEN` set in the environment Pi starts from:

```json
{
  "mcpServers": {
    "web-search": {
      "url": "http://127.0.0.1:8787/mcp",
      "headers": { "Authorization": "Bearer ${WSM_TOKEN}" },
      "timeout": 180
    }
  }
}
```

`timeout` is raised from Pi's 60 s default because deep mode may take up to about 2 minutes. For clients that only speak stdio, use `"command": "wsm-mcp", "args": ["stdio"]` with `WSM_TOKEN` (and `WSM_DAEMON_URL` if not the default) in `env`. If the daemon is down, the forwarder answers every tool call with `status: failed, error_class: internal` and no evidence. Past `WSM_FORWARD_TIMEOUT_SECS` it answers `failed(deadline)`, and after a caller cancel `failed(cancelled)`. The forwarder ignores proxy environment variables and never follows redirects.

### Native binary

`wsm-mcp daemon`, `wsm-mcp stdio` and `wsm-mcp healthcheck` read `WSM_*` variables. Logs go to stderr (level from `WSM_LOG`, default `info`). Every log line, including lines from dependencies such as rmcp that may quote upstream error bodies, is filtered at the sink: occurrences of `WSM_TOKEN` are replaced by `<redacted>`. Fatal startup errors on stderr and upstream error text the forwarder relays are redacted the same way.

| Variable | Default | Meaning |
|---|---|---|
| `WSM_TOKEN` | required | Bearer token: at least 32 characters from `A-Z a-z 0-9 - . _ ~ + / =` (for example `openssl rand -hex 32`). No formatter escapes these characters, so redaction catches every rendering. Required on every bind, never logged. |
| `WSM_DATA_DIR` | required (daemon) | Holds `ledger.sqlite3`, `late_charges.journal` and `daemon.lock`. A second daemon on the same directory refuses to start; ownership is released only after every task using the engine state has stopped. |
| `WSM_BIND` | `127.0.0.1:8787` | A non-loopback bind (including `0.0.0.0`) also needs one of the next three settings, or the daemon refuses to start. |
| `WSM_TLS_CERT`, `WSM_TLS_KEY` | unset | PEM files for TLS terminated by the daemon (rustls). |
| `WSM_TLS_TERMINATED_BY` | unset | Name of the TLS-terminating proxy or tunnel in front of a non-loopback bind. |
| `WSM_PUBLISHED_LOOPBACK_ONLY` | `false` | Container bind published only on the host loopback (the compose case). |
| `WSM_ALLOWED_ORIGINS` | empty | Browser origins allowed on `/mcp`, as `scheme://host[:port]`. A portless entry means the scheme's default port only; `:*` allows any port explicitly. Any other `Origin`, or more than one `Origin` header, gets 403. Requests without `Origin` (Pi) pass. |
| `WSM_ALLOWED_HOSTS` | `localhost,127.0.0.1,::1` | Accepted `Host` headers (DNS-rebinding defense). Set the public name behind a proxy. |
| `WSM_BUDGET_OPERATING_MICROS`, `WSM_BUDGET_EVAL_MICROS` | unset | Monthly caps in micro-USD. Unset leaves the stored cap; a budget with no cap fails every paid reservation closed. Values are user decisions. |
| `WSM_RESERVATION_EXPIRY_SECS` | `86400` | Age at which an unsettled paid reservation is expired (still charged at its estimate). |
| `WSM_MAINTENANCE_INTERVAL_SECS` | `300` | Period of the late-charge retry and expiry job (it also runs at startup and shutdown). |
| `WSM_LATE_CHARGE_CAPACITY` | `1024` | Maximum queued plus in-flight late charges. Each admitted charge is written and fsynced to `late_charges.journal` (and the directory is fsynced on Linux) before it is acknowledged as durable, and is replayed after a crash. If the journal cannot be made durable, the charge is still kept in memory and reported as `QueuedNotDurable`. Process-crash recovery is tested; power-loss durability relies on those fsyncs and is not tested by simulated power cuts. |
| `WSM_DAEMON_URL` | `http://127.0.0.1:8787/mcp` | Forwarder target. Plain `http` is allowed only for loopback hosts; otherwise use `https`. No user info, query or fragment, and it must not contain the token. |
| `WSM_DAEMON_CA_FILE` | unset | Extra PEM CA certificate the forwarder trusts. |
| `WSM_FORWARD_TIMEOUT_SECS` | `180` | Upper bound for one forwarded tool call (`failed(deadline)` after it). |

Endpoints: `/mcp` requires `Authorization: Bearer <token>` (401 otherwise) and validates `Origin` and `Host` (403). `/healthz` is unauthenticated and returns only `ok`.

## Structure

- `crates/engine/`: library. `store::ledger` is the SQLite budget ledger: durable, fail-closed reservations with a hard monthly cap per budget. `paid` is the paid-call gate (see below). The other modules (controller, retrieve, fetch, judge, package) are placeholders.
- `crates/engine/src/store/reconcile.rs` (+ `reconcile/journal.rs`): the daemon's maintenance jobs. Provider charges whose ledger write failed, or that arrive late, are journaled durably outside SQLite, then queued and retried. Replay after a crash is idempotent. Unsettled reservations older than the expiry are expired at their estimate.
- `crates/engine/src/paid/testing.rs` (feature `test-support`, dev-dependencies only): a mock billing client, so other crates' tests can drive the real paid gate.
- `crates/mcp/`: `wsm-mcp` binary and `wsm_mcp` library. Modules: `daemon` (lifecycle, data-dir lock, router, maintenance scheduling, TLS), `config` (env validation, fail closed), `auth` (constant-time bearer check), `engine_server` (MCP handler and the `engine_status` tool), `forwarder` (stdio-to-daemon relay), `logging` (redacting log sink), `status` (`failed` results).
- `compose.yaml`, `Dockerfile`, `deploy/engine.env`: the local deployment (arm64 tested; the multi-stage build has no architecture-specific steps).
- `crates/eval/`: `wsm-eval` harness (placeholder). `mcp` never depends on it.

### Paid-call gate

Paid API calls go through `engine::paid::PaidGate`. It reserves the attempt's worst-case cost against a named budget (`operating`, or `eval` for eval reference clients) in the ledger *before* dispatching, and every dispatched outcome carries a `PaidCallRecord` (provider, reservation id, actual or estimated cost), the disclosure metadata the evidence package will attach. Billing clients implement the sealed `PaidProvider` trait inside `engine::paid` only; the gate hands them an unforgeable `Attempt` token carrying the ledger reservation id (the provider-side idempotency key). Over-cap calls return `SkippedBudget` and ledger failures `LedgerUnavailable`, both with zero provider requests. Unknown charges, timeouts and cancellation keep the liability open at its estimate until it is settled (`Ledger::settle_by_id`) or expired (`Ledger::expire_open_older_than`); each retry is a new call and a new reservation. Settlement reports the authoritative recorded charge via `SettleReceipt` (a racing or replayed settle is disclosed as `AlreadySettled`), and `PaidCallRecord::over_bound_micros` discloses a provider charge above the reserved bound (recorded as-is, never clamped). Such a bound violation is raised to the user for a decision; the provider is never disabled automatically (decision D19). No real provider clients exist yet.

- `docs/ROADMAP.md`: milestones M0 to M4, the M1 build steps and tasks T1 to T11, with status.
- `docs/designs/`: approved design docs (gstack office-hours output, with the eng review record appended).
- `TODOS.md`: deferred work items.

## Working rules

- Remote: https://github.com/matthew-leee/web-search-mcp (branch `main`).

- Git for every change, and this README and CHANGELOG.md kept current. Commit a meaningful README update before every push; nothing is pushed without approval.
- Automated tests must not call live search or model APIs; live checks need separate approval and a spending bound.
