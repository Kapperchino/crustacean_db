use std::cell::{Ref, RefCell, RefMut};

use crustacean_runtime::{event::Event, fault::Fault, host::Host, priority::Priority};

use crate::{
    cluster::{Cluster, Transaction},
    ledger::{QUOTAS, QuotaRow, TagQuota},
    quotas::Quotas,
    tag::Tag,
    witness::attempted,
};

const REFRESH_INTERVAL: f64 = 5.0;

pub struct QuotaThrottler<H, C> {
    host: H,
    cluster: C,
    quotas: RefCell<Quotas<H>>,
}

impl<H: Host, C: Cluster> QuotaThrottler<H, C> {
    pub fn new(host: H, cluster: C, quotas: Quotas<H>) -> Self {
        Self {
            host,
            cluster,
            quotas: RefCell::new(quotas),
        }
    }

    pub fn quotas(&self) -> Ref<'_, Quotas<H>> {
        self.quotas.borrow()
    }

    pub fn quotas_mut(&self) -> RefMut<'_, Quotas<H>> {
        self.quotas.borrow_mut()
    }

    pub async fn monitor(&self) -> Result<(), Fault> {
        let transaction = self.cluster.transaction();
        loop {
            transaction.restart();
            while let Err(fault) = attempted(
                |fault| transaction.recover(fault),
                self.follow(&transaction),
            )
            .await
            {
                self.host.report(
                    Event::info(c"GlobalTagThrottler_MonitoringChangesError").because(fault),
                );
                transaction.recover(fault).await?;
            }
        }
    }

    async fn follow(&self, transaction: &C::Transaction) -> Result<(), Fault> {
        transaction.prepare();
        let rows = transaction.scan(QUOTAS).await?;
        self.host.report(
            Event::info(c"GlobalTagThrottler_ReadCurrentQuotas").detail(c"Size", rows.len()),
        );
        let quotas = rows
            .iter()
            .map(|row| {
                let QuotaRow { text, quota } =
                    QuotaRow::try_from(row).map_err(|rejection| rejection.reported(&self.host))?;
                Ok((self.cluster.tag(text), quota))
            })
            .collect::<Result<Vec<(Tag, TagQuota)>, Fault>>()?;
        self.quotas_mut().adopt(&quotas);
        self.host
            .pause(REFRESH_INTERVAL, Priority::DEFAULT_DELAY)
            .await
    }
}
