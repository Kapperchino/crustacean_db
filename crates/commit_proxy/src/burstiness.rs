use crustacean_runtime::{
    event::{Event, Reporter},
    fault::Fault,
    host::Host,
    priority::Priority,
};

use crate::proxy::{Burstiness, Meter, Proxy};

const METERS: [Meter; 4] = [
    Meter::BatchesReceived,
    Meter::TransactionsReceived,
    Meter::Mutations,
    Meter::MutationBytes,
];

pub trait Census: Proxy {
    fn count_clients_anew(&self) -> i64;
}

pub async fn log_burstiness<P: Census>(proxy: P) -> Result<(), Fault> {
    let host = proxy.host();
    let read = || METERS.map(|meter| proxy.total(meter));
    while proxy.tuning().burstiness == Burstiness::Logged {
        let (start, before) = (host.now(), read());
        let interval = proxy.tuning().burstiness_interval;
        host.pause(interval, Priority::DEFAULT_DELAY).await?;
        let after = read();
        if before
            .iter()
            .zip(&after)
            .all(|(before, after)| before <= after)
        {
            let [batches, transactions, mutations, bytes] =
                std::array::from_fn(|index| after[index] - before[index]);
            host.report(
                Event::info(c"ProxyDetailedMetrics")
                    .by(Reporter::Nobody)
                    .detail(c"Elapsed", host.now() - start)
                    .detail(c"CommitBatchIn", batches)
                    .detail(c"TxnCommitIn", transactions)
                    .detail(c"Mutations", mutations)
                    .detail(c"MutationBytes", bytes)
                    .detail(c"UniqueClients", proxy.count_clients_anew()),
            );
        }
    }
    Ok(())
}
