use crustacean_core::error::ErrorCode;
use crustacean_runtime::{
    assertion::asserting,
    event::{Event, Reporter, Severity},
    fault::Fault,
    host::{Host, Operation},
};

use crate::{proxy::Proxy, queries::Question, uid::Uid};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Safety {
    Unsafe,
    Safe,
}

impl Safety {
    fn and(self, other: Self) -> Self {
        match (self, other) {
            (Self::Safe, Self::Safe) => Self::Safe,
            (Self::Unsafe, _) | (_, Self::Unsafe) => Self::Unsafe,
        }
    }
}

pub trait ExclusionQuery: Question {
    fn ask_distributor(&self) -> Option<Operation<Safety>>;
    fn blob_manager(&self) -> Option<Uid>;
    fn ask_blob_manager(&self) -> Operation<Safety>;
    fn answer(self, safety: Safety);
}

async fn assess<H: Host, Q: ExclusionQuery>(
    host: &H,
    query: &Q,
    distributor: Operation<Safety>,
) -> Result<Safety, Fault> {
    let safety = distributor.await?;
    match query.blob_manager() {
        Some(id) => {
            host.report(event(c"SafetyCheckCommitProxyBM").detail(c"BMID", id.abbreviated()));
            Ok(safety.and(query.ask_blob_manager().await?))
        }
        None => {
            host.report(event(c"SafetyCheckCommitProxyNoBM"));
            Ok(safety)
        }
    }
}

fn event(kind: &'static std::ffi::CStr) -> Event {
    Event::info(kind).by(Reporter::Nobody)
}

pub async fn check_exclusion<P: Proxy, Q: ExclusionQuery>(proxy: P, query: Q) -> Result<(), Fault> {
    let host = proxy.host();
    host.report(event(c"SafetyCheckCommitProxyBegin"));
    match query.ask_distributor() {
        None => {
            host.report(
                Event::new(Severity::Alarm, c"DataDistributorNotPresent")
                    .by(Reporter::Nobody)
                    .detail(c"Operation", "ExclusionSafetyCheck"),
            );
            query.answer(Safety::Unsafe);
        }
        Some(distributor) => match asserting(assess(host, &query, distributor)).await {
            Ok(safety) => {
                host.report(event(c"SafetyCheckCommitProxyFinish"));
                query.answer(safety);
            }
            Err(fault) => {
                Some(())
                    .filter(|()| fault.code != ErrorCode::OPERATION_CANCELLED)
                    .ok_or(fault)?;
                host.report(event(c"SafetyCheckCommitProxyResponseError").because(fault));
                query.refuse(fault);
            }
        },
    }
    Ok(())
}
