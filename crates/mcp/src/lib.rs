//! `wsm-mcp`: the engine daemon's transport shell (decisions D2, D3, D4, D15).
//!
//! - [`daemon`]: the single long-lived engine daemon. It owns the ledger and
//!   budget, serves MCP over streamable HTTP (loopback by default; Origin,
//!   Host and bearer-token checks; TLS or a declared terminating proxy when
//!   exposed) and hosts the reservation-expiry / late-charge jobs.
//! - [`forwarder`]: the stdio entry point. It forwards to the daemon and
//!   never runs engine work itself; with the daemon down it answers
//!   `failed(internal)`.
//! - [`config`]: environment configuration and its fail-closed validation.
//!
//! State lives in the `engine` crate; this crate holds none of its own.
#![forbid(unsafe_code)]
#![warn(missing_docs)]

pub mod auth;
pub mod config;
pub mod daemon;
pub mod engine_server;
pub mod forwarder;
pub mod logging;
pub mod status;
