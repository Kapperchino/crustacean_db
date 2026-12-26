use bytes::Bytes;
use crustacean_runtime::{coded, eventual::Eventual, fault::Fault, host::Operation};
use crustacean_status::reading::Fields;

use crate::{notebook::Notebook, patience::within};

const PATIENCE: f64 = 2.0;
const SHORT_PATIENCE: f64 = 1.0;

pub trait Correspondent: Notebook {
    type Worker: Clone + 'static;

    fn ask(&self, worker: &Self::Worker, event: &[u8]) -> Operation<Fields>;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Office {
    Storage,
    Log,
    CommitProxy,
    GrvProxy,
}

impl Office {
    fn events(self) -> &'static [&'static str] {
        match self {
            Self::Storage => &[
                "StorageMetrics",
                "ReadLatencyMetrics",
                "ReadLatencyBands",
                "BusiestReadTag",
                "BusiestWriteTag",
                "RocksDBMetrics",
            ],
            Self::Log => &["TLogMetrics"],
            Self::CommitProxy => &[
                "CommitLatencyMetrics",
                "CommitLatencyBands",
                "CommitBatchingWindowSize",
            ],
            Self::GrvProxy => &[
                "GRVLatencyMetrics",
                "GRVLatencyBands",
                "GRVBatchLatencyMetrics",
            ],
        }
    }
}

pub struct Subject<W> {
    pub worker: W,
    pub id: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Chapter {
    pub name: Bytes,
    pub fields: Fields,
}

coded!(Chapter { name, fields });

pub async fn latest<C: Correspondent>(
    correspondent: C,
    worker: C::Worker,
    event: String,
) -> Result<Option<Fields>, Fault> {
    let answer = correspondent.ask(&worker, event.as_bytes());
    Ok(within(&correspondent, PATIENCE, answer).await.ok())
}

pub fn briefly<C: Correspondent>(
    correspondent: &C,
    worker: &C::Worker,
    event: impl AsRef<[u8]>,
) -> Eventual<Fields> {
    let answer = correspondent.ask(worker, event.as_ref());
    let host = correspondent.clone();
    Eventual::launch(async move { within(&host, SHORT_PATIENCE, answer).await })
}

pub async fn every<T: Clone + 'static>(parts: &[Eventual<T>]) -> Result<Vec<T>, Fault> {
    Eventual::all(parts.to_vec()).await?;
    parts
        .iter()
        .filter_map(Eventual::outcome)
        .cloned()
        .collect()
}

pub async fn latest_from_all<C: Correspondent>(
    correspondent: C,
    workers: Vec<C::Worker>,
    event: String,
) -> Result<Vec<Option<Fields>>, Fault> {
    let answers: Vec<_> = workers
        .iter()
        .map(|worker| latest(correspondent.clone(), worker.clone(), event.clone()))
        .map(Eventual::launch)
        .collect();
    every(&answers).await
}

pub async fn dossiers<C: Correspondent>(
    correspondent: C,
    subjects: Vec<Subject<C::Worker>>,
    office: Office,
) -> Result<Vec<Vec<Chapter>>, Fault> {
    let events = office.events();
    let answers: Vec<_> = subjects
        .iter()
        .flat_map(|subject| events.iter().map(move |event| (subject, event)))
        .map(|(Subject { worker, id }, event)| {
            let event = format!("{id}/{event}");
            Eventual::launch(latest(correspondent.clone(), worker.clone(), event))
        })
        .collect();
    let answers = every(&answers).await?;
    let chapter = |(name, fields): (&&'static str, &Option<Fields>)| Chapter {
        name: Bytes::from_static(name.as_bytes()),
        fields: fields.clone().unwrap_or_default(),
    };
    Ok(answers
        .chunks(events.len())
        .map(|answers| events.iter().zip(answers).map(chapter).collect())
        .collect())
}
