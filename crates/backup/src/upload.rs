use std::rc::Rc;

use bytes::Bytes;
use crustacean_core::{key::KeyRange, version::Version};
use crustacean_runtime::{
    event::Event, fault::Fault, host::Host, last_first::gathered, priority::Priority,
};
use futures::future::{select, try_join_all};

use crate::{
    change::{Change, Contents, Decoded},
    config::Config,
    coverage::Coverage,
    database::{Database, Dialect, Privilege, Transaction, persevere},
    job::Job,
    keys::{self, INVALID},
    log_writer::LogWriter,
    messages::{Audience, Harvest, Message},
    services::{Cluster, Container, Keyring, LogFile, LogName},
    state::{Pulling, State},
    uid::Uid,
};

type FileOf<C> = <<C as Cluster>::Container as Container>::File;
type Writers<C> = Vec<Rc<LogWriter<FileOf<C>>>>;

const URGENT: [Privilege; 3] = [
    Privilege::SystemKeys,
    Privilege::FirstInLine,
    Privilege::LockAware,
];

enum Cycle {
    Continuing,
    Finished,
}

struct Opened {
    change: Change,
    text: Bytes,
}

struct Batch<C: Cluster> {
    writers: Writers<C>,
    coverage: Coverage,
}

pub struct Uploader<C: Cluster> {
    state: Rc<State<C>>,
    uploaded: Version,
}

impl<C: Cluster> Uploader<C> {
    pub fn new(state: Rc<State<C>>) -> Self {
        Self {
            state,
            uploaded: INVALID,
        }
    }

    pub async fn run(mut self) -> Result<(), Fault> {
        let mut cycle = Cycle::Continuing;
        while let Cycle::Continuing = cycle {
            cycle = self.cycle().await?;
        }
        Ok(())
    }

    async fn cycle(&mut self) -> Result<Cycle, Fault> {
        let state = self.state.clone();
        let next_upload = state
            .cluster
            .host()
            .pause(state.knobs.upload_seconds, Priority::DEFAULT_DELAY);
        self.upload().await?;
        match (state.is_finished(), state.is_fully_pulled()) {
            (true, _) => {
                state.backlog.forget_all();
                Ok(Cycle::Finished)
            }
            (false, true) => Ok(Cycle::Continuing),
            (false, false) => {
                let woken = select(next_upload, state.finished.next()).await;
                woken.factor_first().0.map(|()| Cycle::Continuing)
            }
        }
    }

    async fn upload(&mut self) -> Result<(), Fault> {
        let state = self.state.clone();
        let reach = state.backlog.reach(self.uploaded, state.upload_limit());
        let sealed = state.backlog.sealed(reach.latest.messages);
        let harvest = match state.assignment.era.last() {
            Some(last) if state.is_fully_pulled() => Harvest {
                through: last,
                ..reach.latest
            },
            _ => reach.settled,
        };
        let is_stuck =
            harvest.messages == 0 && !state.is_fully_pulled() && state.backlog.is_blocked();
        let harvest = (!is_stuck)
            .then_some(harvest)
            .ok_or_else(|| Fault::violated("an upload without messages leaves room for more"))?;
        let uploaded = std::mem::replace(&mut self.uploaded, harvest.through);
        let has_progress = harvest.messages > 0 || harvest.through > uploaded;
        let is_due = has_progress && state.pulling.get() == Pulling::Active;
        if is_due || state.is_fully_pulled() {
            self.announce(harvest, uploaded);
            self.save(harvest, &sealed).await?;
            state.backlog.forget_first(harvest.messages);
        }
        if state.pulling.get() == Pulling::Idle && state.assignment.is_for_recruited_epoch() {
            state.backlog.forget_all();
        }
        let versions = state.versions.get();
        if harvest.through > versions.saved.max(versions.popped) {
            self.settle(harvest.through).await?;
        }
        Ok(())
    }

    fn announce(&self, harvest: Harvest, uploaded: Version) {
        let state = &self.state;
        state.report(
            Event::info(c"BackupWorkerSave")
                .detail(c"Version", harvest.through.0)
                .detail(c"LastPopVersion", uploaded.0)
                .detail(
                    c"Pulling",
                    i64::from(state.pulling.get() == Pulling::Active),
                )
                .detail(c"SavedVersion", state.versions.get().saved.0)
                .detail(c"NumMsg", harvest.messages)
                .detail(c"MsgQ", state.backlog.len()),
        );
    }

    async fn settle(&self, version: Version) -> Result<(), Fault> {
        let state = &self.state;
        let key = keys::progress_of(state.assignment.id);
        let status = Bytes::from(&state.assignment.status(version));
        persevere(
            &state.cluster.database().begin(Dialect::Native),
            &URGENT,
            async |transaction| {
                transaction.set(&key, &status)?;
                transaction.guard_reads(&KeyRange::single(key.clone()))?;
                transaction.commit().await
            },
        )
        .await?;
        state.report(
            Event::info(c"BackupWorkerSavedProgress")
                .detail(c"Tag", state.assignment.tag.to_string())
                .detail(c"Version", version.0)
                .detail(c"MsgQ", state.backlog.len()),
        );
        state.mark_saved(version);
        state.pop();
        Ok(())
    }

    async fn save(&self, harvest: Harvest, sealed: &[Bytes]) -> Result<(), Fault> {
        let state = &self.state;
        state.load_jobs().await?;
        let batch = self.open_files(harvest).await?;
        let keyring = match sealed {
            [] => None,
            sealed => Some(state.cluster.keyring(sealed).await?),
        };
        let mut index = 0;
        while index < harvest.messages {
            batch
                .write(state, state.backlog.at(index), keyring.as_ref())
                .await?;
            index += 1;
        }
        batch.close(state).await?;
        let next = Version(harvest.through.0 + 1);
        batch.writers.iter().for_each(|writer| {
            if let Some(job) = state.jobs.borrow().get(&writer.job) {
                job.saved_until.set(Some(next));
            }
        });
        self.count_bytes(&batch.writers).await
    }

    fn begin_of(&self, job: &Job<C>) -> Version {
        let state = &self.state;
        job.saved_until.get().unwrap_or_else(|| {
            let versions = state.versions.get();
            let resumed = versions
                .popped
                .max(versions.saved)
                .max(state.assignment.start);
            let begin = match state.backlog.first_version() {
                Some(first) if job.start > state.assignment.start => first,
                _ => resumed,
            };
            job.saved_until.set(Some(begin));
            state.report(Event::info(c"BackupWorkerTrueUp").detail(c"LastSavedVersion", begin.0));
            begin
        })
    }

    async fn open_files(&self, harvest: Harvest) -> Result<Batch<C>, Fault> {
        let state = &self.state;
        let jobs: Vec<(Uid, Rc<Job<C>>)> = state
            .jobs
            .borrow()
            .iter()
            .map(|(id, job)| (*id, job.clone()))
            .collect();
        let mut coverage = Coverage::default();
        let mut opening = Vec::new();
        for (uid, job) in jobs {
            match job.destination()? {
                None => {
                    state.report(Event::info(c"BackupWorkerNoContainer").detail(c"BackupId", uid));
                    let forgotten = state.jobs.borrow_mut().remove(&uid);
                    drop(forgotten);
                }
                Some(destination) => {
                    let index = opening.len();
                    for range in Coverage::requested(destination.ranges.as_ref()) {
                        coverage = coverage.including(index, &range);
                        state.report(
                            Event::info(c"BackupWorkerInsertRange")
                                .detail(c"Value", index)
                                .detail(c"Begin", range.begin())
                                .detail(c"End", range.end()),
                        );
                    }
                    let begin = self.begin_of(&job);
                    let block_bytes = state.knobs.block_bytes;
                    let created = destination.container.create(LogName {
                        begin,
                        end: Version(harvest.through.0 + 1),
                        block_bytes,
                        worker: state.assignment.tag.id,
                        workers: state.assignment.total_tags,
                    });
                    opening.push(async move {
                        created
                            .await
                            .map(|file| LogWriter::new(uid, begin, file, block_bytes))
                    });
                }
            }
        }
        if state.cluster.host().scrutinizes() {
            assert!(coverage.is_merged());
        }
        let writers = gathered(opening).await?;
        writers.iter().for_each(|writer| {
            state.report(
                Event::info(c"OpenMutationFile")
                    .detail(c"BackupID", writer.job)
                    .detail(c"TagId", i64::from(state.assignment.tag.id))
                    .detail(c"File", writer.file.name()),
            );
        });
        Ok(Batch { writers, coverage })
    }

    async fn count_bytes(&self, writers: &Writers<C>) -> Result<(), Fault> {
        persevere(
            &self.state.cluster.database().begin(Dialect::ReadsItsWrites),
            &URGENT,
            async |transaction| {
                writers.iter().try_for_each(|writer| {
                    let key = Config::of(writer.job).log_bytes();
                    transaction.add(&key, writer.file.size())
                })?;
                transaction.commit().await
            },
        )
        .await
    }
}

impl<C: Cluster> Batch<C> {
    fn open(
        state: &State<C>,
        text: Bytes,
        keyring: Option<&C::Keyring>,
    ) -> Result<Option<Opened>, Fault> {
        match (Contents::try_from(&text)?, keyring) {
            (Contents::Metadata, _) => Ok(None),
            (Contents::Change(decoded), _) => Ok(Some(Opened {
                change: decoded.checked(state.cluster.host()),
                text,
            })),
            (Contents::Sealed, Some(keyring)) => {
                let text = keyring.open(&text)?;
                let Decoded { change, .. } = Decoded::try_from(&text)?;
                Ok(Some(Opened { change, text }))
            }
            (Contents::Sealed, None) => {
                Err(Fault::violated("sealed messages come with their keys"))
            }
        }
    }

    async fn write(
        &self,
        state: &State<C>,
        message: Message,
        keyring: Option<&C::Keyring>,
    ) -> Result<(), Fault> {
        let opened = match message.audience {
            Audience::Recovery => None,
            Audience::Storage => Self::open(state, message.text, keyring)?,
        };
        match opened.filter(|opened| opened.change.is_backed_up()) {
            None => Ok(()),
            Some(Opened { change, text }) => {
                let additions = self
                    .coverage
                    .pieces(&change, &text)?
                    .into_iter()
                    .flat_map(|piece| {
                        piece
                            .destinations
                            .into_iter()
                            .map(move |index| (index, piece.text.clone()))
                    })
                    .map(|(index, text)| (self.writers[index].clone(), text))
                    .filter(|(writer, _)| message.at.version >= writer.begin)
                    .map(|(writer, text)| writer.add(message.at, text));
                try_join_all(additions).await.map(|_| ())
            }
        }
    }

    async fn close(&self, state: &State<C>) -> Result<(), Fault> {
        try_join_all(self.writers.iter().map(|writer| writer.file.finish())).await?;
        self.writers.iter().for_each(|writer| {
            state.report(
                Event::info(c"CloseMutationFile")
                    .detail(c"FileSize", writer.file.size())
                    .detail(c"TagId", i64::from(state.assignment.tag.id))
                    .detail(c"File", writer.file.name()),
            );
        });
        Ok(())
    }
}
