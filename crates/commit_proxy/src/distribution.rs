use crustacean_core::error::ErrorCode;
use crustacean_runtime::{fault::Fault, host::Operation};

use crate::queries::Question;

pub trait MetricsQuery: Question {
    type Metrics;

    fn ask(&self) -> Option<Operation<Self::Metrics>>;
    fn answer(self, metrics: Self::Metrics);
}

pub trait MetricsDesk: 'static {
    type Query: MetricsQuery;

    fn next_metrics_query(&self) -> Operation<Self::Query>;
}

async fn measured<Q: MetricsQuery>(query: &Q) -> Result<Q::Metrics, Fault> {
    let absent = Fault::genuine(ErrorCode::DD_NOT_FOUND);
    query.ask().ok_or(absent)?.await
}

pub async fn relay_metrics<D: MetricsDesk>(desk: D) -> Result<(), Fault> {
    loop {
        let query = desk.next_metrics_query().await?;
        match measured(&query).await {
            Ok(metrics) => query.answer(metrics),
            Err(fault) => query.refuse(fault),
        }
    }
}
