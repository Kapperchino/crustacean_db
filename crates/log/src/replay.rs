use std::{cmp::Ordering, rc::Rc};

use crustacean_core::error::ErrorCode;
use crustacean_runtime::{
    event::Event,
    fault::Fault,
    host::{Host, Odds, Operation, Setting, Site},
};
use crustacean_storage::{excerpt::Extent, location::Location, queue::Recovery};
use futures::future::{Either, select};

use crate::{
    edition::{Retention, Wording},
    entry::Entry,
    generation::Generation,
    packet::Packet,
    shared::Shared,
    station::Milestone,
    upkeep::Upkeep,
};

const LARGEST_PAYLOAD: usize = 100 << 20;
const SMALL_MEMORY: u32 = 15;
const ABANDONED: Fault = Fault::genuine(ErrorCode::WORKER_REMOVED);

struct Placed {
    entry: Entry,
    place: Extent,
}

enum Read {
    Valid(Placed),
    Invalid,
    Torn { missing: usize },
}

struct Reader<H: Host>(Rc<Shared<H>>);

impl<H: Host> Reader<H> {
    async fn next(&self) -> Result<Option<Placed>, Fault> {
        let mut read = self.read().await?;
        while let Read::Invalid = read {
            read = self.read().await?;
        }
        match read {
            Read::Valid(placed) => Ok(Some(placed)),
            Read::Torn { missing } => {
                self.0.queue.append(&vec![0; missing]);
                Ok(None)
            }
            Read::Invalid => Ok(None),
        }
    }

    async fn read(&self) -> Result<Read, Fault> {
        let queue = &self.0.queue;
        let start = queue.next_read();
        let prefix = queue.clone().read_next(Entry::PREFIX_BYTES).await?;
        let payload = prefix
            .iter()
            .rev()
            .fold(0, |size, byte| size << u8::BITS | usize::from(*byte));
        match (prefix.len(), payload) {
            (0, _) => Ok(Read::Torn { missing: 0 }),
            (Entry::PREFIX_BYTES, LARGEST_PAYLOAD..) => {
                Err(Fault::violated("a queue entry is smaller than its limit"))
            }
            (Entry::PREFIX_BYTES, _) => self.read_payload(start, payload).await,
            (read, _) => Ok(Read::Torn {
                missing: Entry::PREFIX_BYTES - read + payload + 1,
            }),
        }
    }

    async fn read_payload(&self, start: Location, payload: usize) -> Result<Read, Fault> {
        let Shared { host, queue, .. } = self.0.as_ref();
        let framed = queue.clone().read_next(payload + 1).await?;
        match (payload + 1 - framed.len(), framed.last()) {
            (0, Some(0)) => Ok(Read::Invalid),
            (0, _) => {
                let entry = Entry::from_payload(framed.into())
                    .map_err(|unreadable| unreadable.report(host))?;
                let end = queue.next_read();
                let place = Extent { start, end };
                Ok(Read::Valid(Placed { entry, place }))
            }
            (missing, _) => Ok(Read::Torn { missing }),
        }
    }
}

pub struct EmptyCheck<H: Host>(pub Rc<Shared<H>>);

impl<H: Host> EmptyCheck<H> {
    pub async fn run(self) -> Result<(), Fault> {
        let Shared { host, queue, .. } = self.0.as_ref();
        host.report(Event::info(c"TLogCheckEmptyQueueBegin"));
        let recovery = queue.clone().initialize(Location::START).await?;
        match (recovery, self.0.edition.wording) {
            (Recovery::Complete, Wording::Full) => Ok(()),
            (Recovery::Complete, Wording::Brief) => {
                host.report(Event::info(c"TLogCheckEmptyQueueEnd"));
                Ok(())
            }
            (Recovery::Underway, _) => match Reader(self.0.clone()).next().await? {
                Some(_) => Err(Fault::violated("the queue of a new log is empty")),
                None => {
                    host.report(Event::info(c"TLogCheckEmptyQueueEnd"));
                    Ok(())
                }
            },
        }
    }
}

pub struct Replay<H: Host> {
    pub shared: Rc<Shared<H>>,
    pub recover_at: Location,
    pub abandoned: Operation<()>,
}

impl<H: Host> Replay<H> {
    pub async fn run(mut self) -> Result<(), Fault> {
        let memory_limit = self.memory_limit();
        let reader = Reader(self.shared.clone());
        let queue = self.shared.queue.clone();
        let start = self.recover_at;
        let initialized = async move { queue.initialize(start).await };
        let recovery = match self.shared.edition.records.retention() {
            Retention::Referenced => initialized.await?,
            Retention::Spilled => self.unless_abandoned(initialized).await?,
        };
        let mut placed = match recovery {
            Recovery::Complete => None,
            Recovery::Underway => self.next(&reader).await?,
        };
        while let Some(found) = placed {
            self.restore(found, memory_limit).await?;
            placed = self.next(&reader).await?;
        }
        Ok(())
    }

    fn memory_limit(&self) -> f64 {
        let (host, tuning) = (&self.shared.host, &self.shared.tuning);
        let site = Site {
            component: self.shared.edition.component,
            number: SMALL_MEMORY,
        };
        match host.misbehaves(site, Odds::Usual) {
            true => tuning
                .erratic_recovery_memory
                .max(tuning.spill_threshold as f64),
            false => tuning.recovery_memory as f64,
        }
    }

    async fn next(&mut self, reader: &Reader<H>) -> Result<Option<Placed>, Fault> {
        self.unless_abandoned(reader.next()).await
    }

    async fn unless_abandoned<T>(
        &mut self,
        work: impl Future<Output = Result<T, Fault>>,
    ) -> Result<T, Fault> {
        match select(&mut self.abandoned, std::pin::pin!(work)).await {
            Either::Left((abandoned, _)) => abandoned.and(Err(ABANDONED)),
            Either::Right((finished, _)) => finished,
        }
    }

    async fn restore(&mut self, placed: Placed, memory_limit: f64) -> Result<(), Fault> {
        let Placed { entry, place } = placed;
        let registry = &self.shared.registry;
        let retention = self.shared.edition.records.retention();
        let owner = registry.get(entry.id);
        if owner.is_some() || retention == Retention::Spilled {
            registry.append_to_spill(entry.id);
        }
        match owner {
            None => Ok(()),
            Some(generation) => {
                generation.note_entry(entry.version, place);
                let known = &generation.marks.known_committed;
                known.set(known.get().max(entry.known_committed));
                let order = entry.version.cmp(&generation.version.get());
                match (order, retention, self.shared.host.setting()) {
                    (Ordering::Greater, ..) => self.apply(&generation, entry, memory_limit).await,
                    (Ordering::Less, Retention::Referenced, Setting::Simulated) => {
                        Err(Fault::violated("replayed versions never go back"))
                    }
                    (Ordering::Equal | Ordering::Less, ..) => Ok(()),
                }
            }
        }
    }

    async fn apply(
        &mut self,
        generation: &Generation<H>,
        entry: Entry,
        memory_limit: f64,
    ) -> Result<(), Fault> {
        generation.record(entry.version, &Packet::try_from(entry.messages)?);
        generation.reach(Milestone::Version, entry.version);
        generation.reach(Milestone::QueueCommitted, entry.version);
        while self.shared.bytes.outstanding() as f64 >= memory_limit {
            self.report_flush(generation);
            self.flush().await?;
        }
        Ok(())
    }

    fn report_flush(&self, generation: &Generation<H>) {
        let bytes = &self.shared.bytes;
        let flushing = Event::info(c"FlushLargeQueueDuringRecovery");
        let flushing = match self.shared.edition.wording {
            Wording::Brief => flushing,
            Wording::Full => flushing.detail(c"LogId", generation.settings.id),
        };
        self.shared.host.report(
            flushing
                .detail(c"BytesInput", bytes.input.get())
                .detail(c"BytesDurable", bytes.durable.get())
                .detail(c"Version", generation.version.get().0)
                .detail(c"PVer", generation.marks.spilled.get().0),
        );
    }

    async fn flush(&mut self) -> Result<(), Fault> {
        let upkeep = Upkeep(self.shared.clone());
        let turn = std::pin::pin!(upkeep.turn());
        match select(turn, &mut self.abandoned).await {
            Either::Left((finished, _)) => finished,
            Either::Right((abandoned, _)) => abandoned.and(Err(ABANDONED)),
        }
    }
}
