//! A mock billing client for tests in *other* crates (feature `test-support`).
//!
//! [`PaidProvider`](super::PaidProvider) is sealed, so code outside
//! `engine::paid` cannot fake a provider — that is the point of decision D6.
//! Transport and controller tests still need to drive the real
//! [`PaidGate`](super::PaidGate) end to end (reserve, dispatch, settle) without
//! a live API. This module provides exactly one in-crate mock for that.
//!
//! Why it is safe: the module only exists with the `test-support` feature,
//! which is enabled solely from `[dev-dependencies]`. With Cargo's resolver 3
//! (set in the workspace), dev-dependency features are not unified into
//! normal builds, so release binaries cannot contain or construct it. The mock
//! makes no network calls; it only counts dispatches.

use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use super::{Attempt, ChargeReport, PaidProvider, ProviderReply, sealed};
use crate::store::ledger::Micros;

/// A mock provider: fixed per-attempt bound, fixed reported charge, optional
/// delay, and a dispatch counter shared by its clones.
#[derive(Debug, Clone)]
pub struct MockProvider {
    max_cost_micros: Micros,
    charge_micros: Micros,
    delay: Duration,
    requests: Arc<AtomicUsize>,
}

impl MockProvider {
    /// A mock that reserves `max_cost_micros` per attempt and reports
    /// `charge_micros` as the actual charge after `delay`.
    pub fn new(max_cost_micros: Micros, charge_micros: Micros, delay: Duration) -> Self {
        Self {
            max_cost_micros,
            charge_micros,
            delay,
            requests: Arc::new(AtomicUsize::new(0)),
        }
    }

    /// Provider requests actually dispatched (reservations refused by the
    /// gate never reach the provider, so they are not counted).
    pub fn requests(&self) -> usize {
        self.requests.load(Ordering::SeqCst)
    }
}

impl sealed::Sealed for MockProvider {}

impl PaidProvider for MockProvider {
    type Request = ();
    type Response = String;

    fn provider_id(&self) -> &'static str {
        "mock"
    }

    fn max_cost_micros(&self, _req: &Self::Request) -> Micros {
        self.max_cost_micros
    }

    fn send(
        &self,
        attempt: Attempt<'_>,
        _req: Self::Request,
    ) -> impl Future<Output = Result<ProviderReply<Self::Response>, super::ProviderFailure>> + Send
    {
        self.requests.fetch_add(1, Ordering::SeqCst);
        let id = attempt.reservation_id().to_owned();
        let delay = self.delay;
        let charge = self.charge_micros;
        async move {
            tokio::time::sleep(delay).await;
            Ok(ProviderReply {
                body: id,
                charge: ChargeReport::Actual(charge),
            })
        }
    }
}
