use bytes::Bytes;
use crustacean_runtime::{coded, eventual::Eventual, fault::Fault, host::Operation};
use crustacean_status::{
    granules::{describe_manifest, describe_workers},
    json::Object,
    reading::Lapse,
};

use crate::{
    correspondence::{Correspondent, every, latest},
    notebook::Notebook,
    patience::within,
};

const PATIENCE: f64 = 2.0;
const RESTORE_PATIENCE: f64 = 1.0;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LogSpan {
    pub begin: Option<i64>,
    pub end: Option<i64>,
}

coded!(LogSpan { begin, end });

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Restoration {
    pub phase: i32,
    pub progress: i32,
    pub phase_started: i64,
    pub started: i64,
    pub error: Bytes,
}

coded!(Restoration {
    phase,
    progress,
    phase_started,
    started,
    error
});

pub trait Archivist: Correspondent {
    fn find_mutation_log(&self) -> Operation<Bytes>;
    fn span_of_log(&self, url: &Bytes) -> Operation<LogSpan>;
}

pub struct Granules<W> {
    pub manager: Option<W>,
    pub workers: Vec<W>,
}

pub async fn granules<A: Archivist>(
    archivist: A,
    staff: Granules<A::Worker>,
) -> Result<Object, Fault> {
    let mut document = Object::default().with("number_of_blob_workers", staff.workers.len() as i32);
    let described = describe(&archivist, &staff, &mut document).await;
    archivist.forgives("Unknown blob worker stats", described)?;
    Ok(document)
}

async fn describe<A: Archivist>(
    archivist: &A,
    staff: &Granules<A::Worker>,
    document: &mut Object,
) -> Result<(), Fault> {
    if let Some(manager) = &staff.manager {
        describe_manager(archivist, manager, document).await?;
    }
    let ask = |worker: &A::Worker| {
        Eventual::launch(latest(
            archivist.clone(),
            worker.clone(),
            "BlobWorkerMetrics".to_owned(),
        ))
    };
    let answers: Vec<_> = staff.workers.iter().map(ask).collect();
    let answered = within(archivist, PATIENCE, every(&answers)).await?;
    let workers: Vec<_> = answered.into_iter().flatten().collect();
    let Lapse { partial, lapse } = describe_workers(&workers);
    document.absorb(&partial.document);
    archivist.insists(lapse)?;
    document.put("number_of_key_ranges", partial.ranges);
    let url = archivist.find_mutation_log().await?;
    document.put("mutation_log_location", url.clone());
    if !url.is_empty() {
        let span = within(archivist, PATIENCE, archivist.span_of_log(&url)).await?;
        let described = Object::default()
            .with_some("mutation_log_end_version", span.end)
            .with_some("mutation_log_begin_version", span.begin);
        document.absorb(&described);
    }
    Ok(())
}

async fn describe_manager<A: Archivist>(
    archivist: &A,
    manager: &A::Worker,
    document: &mut Object,
) -> Result<(), Fault> {
    let answer = Eventual::launch(latest(
        archivist.clone(),
        manager.clone(),
        "BlobManagerMetrics".to_owned(),
    ));
    let answer = within(archivist, PATIENCE, answer.into_future()).await?;
    answer.map_or(Ok(()), |fields| {
        let Lapse { partial, lapse } = describe_manifest(&fields);
        document.absorb(&partial);
        archivist.insists(lapse)
    })
}

pub async fn restoration(
    notebook: impl Notebook,
    state: Operation<Option<Restoration>>,
) -> Result<Object, Fault> {
    let mut document = Object::default();
    let found = within(&notebook, RESTORE_PATIENCE, state).await;
    let outcome = found.map(|state| {
        document = state.map_or_else(Object::default, Restoration::into_document);
    });
    notebook.forgives("Unable to query blob restore status", outcome)?;
    Ok(document)
}

impl Restoration {
    fn into_document(self) -> Object {
        Object::default()
            .with("blob_full_restore_phase", self.phase)
            .with("blob_full_restore_phase_progress", self.progress)
            .with("blob_full_restore_phase_start_ts", self.phase_started)
            .with("blob_full_restore_start_ts", self.started)
            .with("blob_full_restore_error", self.error)
    }
}
