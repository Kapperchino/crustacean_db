use crustacean_core::error::ErrorCode;
use crustacean_runtime::{
    eventual::Eventual, fault::Fault, host::Operation, last_first::LastFirst,
};
use crustacean_status::{
    json::Object,
    reading::{Fields, Lapse},
    workload::{Rates, Traffic, describe_reads, hit_rate},
};

use crate::{
    correspondence::{Correspondent, briefly, every},
    notebook::Notebook,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Overlay {
    Quality,
    Data,
    Tenants,
}

pub trait Overview: Correspondent {
    fn overlay(&self, overlay: Overlay, section: &Object);
}

pub struct Proxies<W> {
    pub commit: Vec<Option<W>>,
    pub grv: Vec<Option<W>>,
}

pub struct Paced<W> {
    pub ratekeeper: W,
    pub versions_per_second: i64,
}

#[derive(Default)]
struct Workload {
    document: Object,
    operations: Object,
    keys: Object,
    bytes: Object,
}

impl Workload {
    async fn add_traffic(
        &mut self,
        overview: &impl Overview,
        [commit, grv]: &[Asked; 2],
    ) -> Result<(), Fault> {
        let commit = commit.found()?;
        let grv = grv.found()?;
        let commit_proxies = every(commit).await?;
        let grv_proxies = every(grv).await?;
        let Lapse { partial, lapse } = Traffic {
            grv_proxies,
            commit_proxies,
        }
        .describe();
        self.operations.absorb(&partial.operations);
        self.bytes.absorb(&partial.bytes);
        self.document.absorb(&partial.transactions);
        overview.overlay(Overlay::Tenants, &partial.tenants);
        overview.insists(lapse)
    }

    async fn add_reads(
        &mut self,
        overview: &impl Overview,
        storage: Operation<Vec<Fields>>,
    ) -> Result<(), Fault> {
        let Lapse { partial, lapse } = describe_reads(&storage.await?);
        self.operations.absorb(&partial.operations);
        self.keys.absorb(&partial.keys);
        self.bytes.absorb(&partial.bytes);
        overview.insists(lapse)
    }

    fn into_document(self) -> Object {
        self.document
            .with("operations", self.operations)
            .with("keys", self.keys)
            .with("bytes", self.bytes)
    }
}

enum Asked {
    Everyone(LastFirst<Eventual<Fields>>),
    Some {
        _answers: LastFirst<Eventual<Fields>>,
    },
}

impl Asked {
    fn of<C: Correspondent>(
        correspondent: &C,
        workers: &[Option<C::Worker>],
        event: &'static str,
    ) -> Self {
        let answers: LastFirst<_> = workers
            .iter()
            .map_while(Option::as_ref)
            .map(|worker| briefly(correspondent, worker, event))
            .collect();
        match answers.len() == workers.len() {
            true => Self::Everyone(answers),
            false => Self::Some { _answers: answers },
        }
    }

    fn found(&self) -> Result<&[Eventual<Fields>], Fault> {
        match self {
            Self::Everyone(answers) => Ok(answers),
            Self::Some { .. } => Err(Fault::genuine(ErrorCode::ALL_ALTERNATIVES_FAILED)),
        }
    }
}

fn ask_proxies<C: Correspondent>(correspondent: &C, proxies: &Proxies<C::Worker>) -> [Asked; 2] {
    let commit = Asked::of(correspondent, &proxies.commit, "ProxyMetrics");
    let grv = match commit {
        Asked::Everyone(_) => Asked::of(correspondent, &proxies.grv, "GrvProxyMetrics"),
        Asked::Some { .. } => Asked::Everyone(LastFirst::default()),
    };
    [commit, grv]
}

async fn rate<O: Overview>(
    overview: &O,
    answers: &[Eventual<Fields>; 2],
    versions_per_second: i64,
) -> Result<(), Fault> {
    let mut answers = every(answers).await?.into_iter();
    let mut next = || answers.next().unwrap_or_default();
    let Lapse { partial, lapse } = Rates {
        ratekeeper: next(),
        batch: next(),
        versions_per_second,
    }
    .describe();
    overview.overlay(Overlay::Quality, &partial.qos);
    overview.overlay(Overlay::Data, &partial.data);
    overview.insists(lapse)
}

pub async fn workload<O: Overview>(
    overview: O,
    proxies: Proxies<O::Worker>,
    paced: Paced<O::Worker>,
    storage: impl Fn() -> Operation<Vec<Fields>>,
) -> Result<Object, Fault> {
    let mut workload = Workload::default();
    let asked = ask_proxies(&overview, &proxies);
    let traffic = workload.add_traffic(&overview, &asked).await;
    overview.forgives(
        "Unknown mutations, conflicts, and transactions state.",
        traffic,
    )?;
    let answers =
        ["RkUpdate", "RkUpdateBatch"].map(|event| briefly(&overview, &paced.ratekeeper, event));
    let rated = rate(&overview, &answers, paced.versions_per_second).await;
    overview.forgives("Unknown performance state.", rated)?;
    let reads = workload.add_reads(&overview, storage()).await;
    overview.forgives("Unknown read state.", reads)?;
    Ok(workload.into_document())
}

async fn hits(notebook: &impl Notebook, processes: Operation<Vec<Fields>>) -> Result<f64, Fault> {
    let rate = hit_rate(&processes.await?);
    let found = rate.as_ref().copied().unwrap_or_default();
    notebook.insists(rate.err()).map(|()| found)
}

pub async fn page_cache(
    notebook: impl Notebook,
    storage: impl Fn() -> Operation<Vec<Fields>>,
    logs: impl Fn() -> Operation<Vec<Fields>>,
) -> Result<Object, Fault> {
    let mut document = Object::default();
    let outcome = async {
        let storage = hits(&notebook, storage()).await?;
        let logs = hits(&notebook, logs()).await?;
        let rates = Object::default()
            .with("storage_hit_rate", storage)
            .with("log_hit_rate", logs);
        document.put("page_cache", rates);
        Ok(())
    }
    .await;
    notebook.forgives("Unknown cache statistics.", outcome)?;
    Ok(document)
}
