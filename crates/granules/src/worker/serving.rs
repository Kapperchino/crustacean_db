use std::rc::Rc;

use bytes::Bytes;
use crustacean_blob::{
    lineage::{Moment, Past},
    opening::Mode,
    reading::{Source, buffered},
    selection::{Purpose, Start},
};
use crustacean_core::{error::ErrorCode, key::KeyRange, version::Version};
use crustacean_runtime::{
    event::{Event, Repetition, Severity},
    eventual::Eventual,
    fault::Fault,
    priority::Priority,
    promise::Promised,
};
use futures::{
    FutureExt,
    future::{Either, select},
};

use crate::{
    cipher::CipherKeys,
    records::StoredFile,
    shelves::{Files, past_files},
    worker::{
        desk::{Desk, Loading, give_way, may_answer_with},
        granule::{Candidacy, Granule},
        world::{
            Answer, Beginning, Chunk, Counter, Detail, Feed, Gauge, Latency, Pointer, ReadRequest,
            Recent, World,
        },
    },
};

const WRONG_SHARD: Fault = Fault::genuine(ErrorCode::WRONG_SHARD_SERVER);
const TOO_OLD: Fault = Fault::genuine(ErrorCode::BLOB_GRANULE_TRANSACTION_TOO_OLD);
const FEED_SWITCH_REST: f64 = 0.001;

struct Inquiry<W: World> {
    desk: Rc<Desk<W>>,
    answer: Option<W::ReadAnswer>,
}

impl<W: World> Inquiry<W> {
    fn settle(&mut self, outcome: Result<Vec<Chunk<BatchOf<W>>>, Fault>) -> Result<(), Fault> {
        match outcome {
            Ok(chunks) => {
                self.conclude(Ok(chunks));
                self.desk.world.shift(Gauge::ActiveReads, -1);
                Ok(())
            }
            Err(fault) => {
                self.desk.world.shift(Gauge::ActiveReads, -1);
                if fault == WRONG_SHARD {
                    self.desk.world.count(Counter::WrongShard, 1);
                }
                match (fault, may_answer_with(fault)) {
                    (Fault::CANCELLED, _) => {
                        self.conclude(Err(WRONG_SHARD));
                        Err(fault)
                    }
                    (_, true) => {
                        self.conclude(Err(fault));
                        Ok(())
                    }
                    (_, false) => {
                        self.answer = None;
                        Err(fault)
                    }
                }
            }
        }
    }

    fn conclude(&mut self, outcome: Result<Vec<Chunk<BatchOf<W>>>, Fault>) {
        if let Some(answer) = self.answer.take() {
            answer.send(outcome);
        }
    }
}

type BatchOf<W> = <<W as World>::Feed as Feed>::Batch;

impl<W: World> Drop for Inquiry<W> {
    fn drop(&mut self) {
        if self.answer.is_some() {
            self.desk.world.shift(Gauge::ActiveReads, -1);
            self.conclude(Err(WRONG_SHARD));
        }
    }
}

struct Portion {
    range: KeyRange,
    files: Files,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Span {
    Asked,
    Collapsed,
}

pub async fn read<W: World>(
    desk: Rc<Desk<W>>,
    request: ReadRequest,
    answer: W::ReadAnswer,
) -> Result<(), Fault> {
    let world = &desk.world;
    world.count(Counter::ReadRequests, 1);
    world.shift(Gauge::ActiveReads, 1);
    if request.detail == Detail::Summary {
        world.count(Counter::SummaryReads, 1);
    }
    let reading = Eventual::launch(answer_read(desk.clone(), request, answer));
    let patience = async {
        world
            .pause(desk.knobs.request_timeout, Priority::DEFAULT_DELAY)
            .await
    }
    .boxed_local();
    match select(reading.into_future(), patience).await {
        Either::Left((read, _)) => read,
        Either::Right((expired, _reading)) => {
            expired?;
            world.count(Counter::RequestTimeouts, 1);
            Ok(())
        }
    }
}

async fn answer_read<W: World>(
    desk: Rc<Desk<W>>,
    request: ReadRequest,
    answer: W::ReadAnswer,
) -> Result<(), Fault> {
    let mut inquiry = Inquiry {
        desk: desk.clone(),
        answer: Some(answer),
    };
    let outcome = Reader {
        desk: &desk,
        request,
    }
    .read()
    .await;
    inquiry.settle(outcome)
}

struct Reader<'a, W: World> {
    desk: &'a Rc<Desk<W>>,
    request: ReadRequest,
}

enum Reached {
    Settled,
    Switched,
}

async fn unless_cancelled<T, W: World>(
    granule: &Granule<W>,
    work: impl Future<Output = Result<T, Fault>> + Unpin,
) -> Result<T, Fault> {
    match select(work, granule.cancelled.promised()).await {
        Either::Left((settled, _)) => settled,
        Either::Right((cancelled, _)) => cancelled.and(Err(WRONG_SHARD)),
    }
}

impl<W: World> Reader<'_, W> {
    fn prefix(&self) -> Result<Option<Bytes>, Fault> {
        self.request
            .tenant
            .map(|id| {
                let tenant = self.desk.tenants.by_id(id);
                tenant.map(|tenant| tenant.prefix).ok_or_else(|| {
                    self.desk.world.report(
                        Event::new(Severity::Debug, c"BlobWorkerRequestTenantNotFound")
                            .repeated(Repetition::OncePerFiveSeconds)
                            .detail(c"Tenant", id),
                    );
                    Fault::genuine(ErrorCode::TENANT_NOT_FOUND)
                })
            })
            .transpose()
    }

    async fn read(mut self) -> Result<Vec<Chunk<BatchOf<W>>>, Fault> {
        let desk = self.desk;
        let prefix = self.prefix()?;
        if let Some(prefix) = &prefix {
            self.request.range = self.request.range.prefixed(prefix);
        }
        let ReadRequest {
            since, beginning, ..
        } = self.request;
        let sensible =
            since == Version(0) || (since > Version(0) && beginning == Beginning::Collapsible);
        match sensible {
            true => Ok(()),
            false => Err(Fault::violated("a read begins at a collapsible version")),
        }?;
        let granules = self.granules()?;
        let mut chunks = Vec::new();
        let mut span = Span::Asked;
        let mut read_through = self.request.range.begin().clone();
        for granule in granules {
            if read_through < *granule.range.end() {
                for portion in self.portions(&granule).await? {
                    let chunk = self
                        .chunk(&granule, &portion, prefix.clone(), &mut span)
                        .await?;
                    let files = chunk.deltas.len() + usize::from(chunk.snapshot.is_some());
                    desk.world.count(Counter::FilesReturned, files as i64);
                    read_through = chunk.range.end().clone();
                    chunks.push(chunk);
                }
                give_way(&desk.world, Priority::DEFAULT_ENDPOINT).await?;
            }
        }
        if since != Version(0) {
            desk.world.count(Counter::ReadsWithBegin, 1);
        }
        if span == Span::Collapsed {
            desk.world.count(Counter::ReadsCollapsed, 1);
        }
        let elapsed = desk.world.timer() - self.request.asked;
        desk.world.measure(Latency::Read, elapsed);
        Ok(chunks)
    }

    fn granules(&self) -> Result<Vec<Rc<Granule<W>>>, Fault> {
        let range = &self.request.range;
        let posts = self.desk.roster.within(range);
        let covered = posts
            .last()
            .is_some_and(|last| last.range.end() >= range.end());
        let granules: Option<Vec<Rc<Granule<W>>>> = posts
            .iter()
            .map(|post| {
                let serving = post.tenure.serving.as_ref();
                serving.map(|serving| serving.granule.clone())
            })
            .collect();
        granules.filter(|_| covered).ok_or(WRONG_SHARD)
    }

    async fn portions(&self, granule: &Rc<Granule<W>>) -> Result<Vec<Portion>, Fault> {
        unless_cancelled(granule, granule.readable.promised()).await?;
        match granule.is_active() {
            true => Ok(()),
            false => Err(WRONG_SHARD),
        }?;
        let source = Source::new(
            self.request.until,
            granule.history_since.get(),
            granule.first_snapshot.get(),
        );
        let portions = match source {
            Source::Past => self.past_portions(granule).await?,
            Source::Purged => Err(TOO_OLD)?,
            Source::Active => {
                self.reach(granule).await?;
                vec![Portion {
                    range: granule.range.clone(),
                    files: granule.files.borrow().clone(),
                }]
            }
        };
        match granule.is_active() {
            true => Ok(portions),
            false => Err(Fault::violated("a granule read stays active")),
        }
    }

    async fn past_portions(&self, granule: &Granule<W>) -> Result<Vec<Portion>, Fault> {
        let desk = self.desk;
        let read = self.request.until;
        if !granule.history_loaded.is_settled() {
            unless_cancelled(granule, granule.history_loaded.promised()).await?;
        }
        let range = granule
            .range
            .since(self.request.range.begin())
            .until(self.request.range.end());
        let moment = Moment {
            granule_since: granule.history_since.get(),
            read,
        };
        let visit = desk.lineage.borrow().visit(&range, moment);
        let load = |past: &Past<Loading>| {
            past.files.started(|| {
                let (world, database) = (desk.world.clone(), desk.world.database().clone());
                Eventual::launch(past_files(world, database, past.id))
            })
        };
        visit.touched.iter().for_each(|past| drop(load(past)));
        let covering = visit.covering.map_err(Fault::genuine)?;
        let loading: Vec<(KeyRange, Eventual<Files>)> = covering
            .iter()
            .map(|past| (past.range.clone(), load(past)))
            .collect();
        let mut portions = Vec::with_capacity(loading.len());
        for (range, files) in loading {
            let files = unless_cancelled(granule, files.into_future()).await?;
            let first = files.snapshots.first().ok_or(TOO_OLD)?.version;
            match files.deltas.last() {
                Some(last) if last.version > read => Ok(()),
                _ => Err(Fault::violated("past files reach beyond the version read")),
            }?;
            match first > read {
                true => Err(TOO_OLD),
                false => Ok(()),
            }?;
            portions.push(Portion { range, files });
        }
        Ok(portions)
    }

    async fn reach(&self, granule: &Rc<Granule<W>>) -> Result<(), Fault> {
        let read = self.request.until;
        match self.desk.mode.get() {
            Mode::Restoring => Ok(()),
            Mode::Serving => {
                let mut reached = Reached::Switched;
                while let Reached::Switched = reached {
                    match granule.feed.get().is_some() && granule.is_active() {
                        true => Ok(()),
                        false => Err(WRONG_SHARD),
                    }?;
                    let catching_up = Eventual::launch(granule.clone().catch_up(read));
                    reached = match catching_up.outcome() {
                        Some(Ok(())) => Reached::Settled,
                        _ => self.wait_to_catch_up(granule, catching_up).await?,
                    };
                }
                let popped = granule.feed.get().map_or(Version(-1), |feed| feed.popped());
                let overlooked = read > granule.durable_delta.get()
                    && popped.0 - 1 > granule.progress.get().buffered.0;
                match overlooked {
                    true => Err(WRONG_SHARD),
                    false => Ok(()),
                }
            }
        }
    }

    async fn wait_to_catch_up(
        &self,
        granule: &Granule<W>,
        catching_up: Eventual<()>,
    ) -> Result<Reached, Fault> {
        let switched: Promised<()> = granule.feed.next_change();
        let outcome = unless_cancelled(
            granule,
            select(catching_up.into_future(), switched).map(|stirred| match stirred {
                Either::Left((caught_up, _)) => caught_up.map(|()| Reached::Settled),
                Either::Right((switched, _)) => switched.map(|()| Reached::Switched),
            }),
        )
        .await;
        match outcome {
            Err(fault) if fault.code == ErrorCode::CHANGE_FEED_POPPED => Err(WRONG_SHARD),
            Err(fault) if fault.code == ErrorCode::CHANGE_FEED_CANCELLED => {
                self.desk
                    .world
                    .pause(FEED_SWITCH_REST, Priority::DEFAULT_DELAY)
                    .await?;
                Ok(Reached::Switched)
            }
            settled => settled,
        }
    }

    async fn chunk(
        &self,
        granule: &Granule<W>,
        portion: &Portion,
        prefix: Option<Bytes>,
        span: &mut Span,
    ) -> Result<Chunk<BatchOf<W>>, Fault> {
        let ReadRequest {
            since,
            until,
            beginning,
            detail,
            ..
        } = self.request;
        let first = portion.files.first_snapshot()?.version;
        let collapsed = since > Version(0) && since <= first;
        let since = match collapsed {
            true => Version(0),
            false => since,
        };
        let start = match (since, beginning) {
            (Version(0), _) => Start::Snapshot,
            (since, Beginning::Collapsible) => Start::Cheapest(since),
            (since, Beginning::Fixed) => Start::Changes(since),
        };
        let purpose = match detail {
            Detail::Files => Purpose::Read,
            Detail::Summary => Purpose::Summary,
        };
        let selection = portion.files.select(start, until, purpose)?;
        let world = &self.desk.world;
        world.count(Counter::DeltaBytesReturned, selection.delta_bytes);
        let snapshot = selection
            .snapshot
            .map(|index| &portion.files.snapshots[index]);
        if collapsed || (since > Version(0) && snapshot.is_some()) {
            *span = Span::Collapsed;
        }
        let chunk = Chunk {
            range: portion.range.clone(),
            prefix,
            included: selection.included.unwrap_or(Version(-1)),
            snapshot_version: snapshot.map_or(Version(-1), |snapshot| snapshot.version),
            snapshot: snapshot.map(|file| Pointer {
                file: self.shown(file, Mention::Snapshot),
                keys: None,
            }),
            deltas: portion.files.deltas[selection.deltas]
                .iter()
                .map(|file| Pointer {
                    file: self.shown(file, Mention::Delta),
                    keys: None,
                })
                .collect(),
            recent: Vec::new(),
        };
        match detail {
            Detail::Summary => Ok(chunk),
            Detail::Files => self.completed(granule, chunk, since).await,
        }
    }

    fn shown(&self, file: &StoredFile, mention: Mention) -> StoredFile {
        let summarized = self.request.detail == Detail::Summary
            && (mention == Mention::Snapshot || file.version != self.request.until);
        match summarized {
            false => file.clone(),
            true => StoredFile {
                name: Bytes::new(),
                cipher: None,
                ..file.clone()
            },
        }
    }

    async fn completed(
        &self,
        granule: &Granule<W>,
        mut chunk: Chunk<BatchOf<W>>,
        since: Version,
    ) -> Result<Chunk<BatchOf<W>>, Fault> {
        chunk.included = self.request.until;
        let keys = chunk
            .snapshot
            .iter()
            .chain(&chunk.deltas)
            .map(|pointer| self.keys_of(&pointer.file))
            .collect::<Result<Vec<_>, _>>()?;
        chunk.recent = self.recent(granule, since)?;
        for (pointer, keys) in chunk.snapshot.iter_mut().chain(&mut chunk.deltas).zip(keys) {
            pointer.keys = match keys {
                Some(keys) => Some(keys.await?),
                None => None,
            };
        }
        let read = granule.note_read(&self.desk.knobs, self.request.until, &chunk);
        if read == Candidacy::Noticed {
            self.desk.compaction_wanted().settle(Ok(()));
        }
        Ok(chunk)
    }

    fn keys_of(&self, file: &StoredFile) -> Result<Option<Eventual<CipherKeys>>, Fault> {
        self.desk.confirm_note(file.cipher.as_ref())?;
        Ok(file.cipher.clone().map(|note| {
            let desk = self.desk.clone();
            Eventual::launch(async move { desk.known_keys(&note).await })
        }))
    }

    fn recent(&self, granule: &Granule<W>, since: Version) -> Result<Vec<Recent<W>>, Fault> {
        let recent = granule.recent.borrow();
        let durable = granule.durable_delta.get();
        match (self.request.until > durable && !recent.is_empty(), durable) {
            (false, _) => Ok(Vec::new()),
            (true, durable) if durable == granule.progress.get().pending_delta => {
                let visible = buffered(&recent, |delta| delta.version, since, self.request.until);
                Ok(recent[visible].to_vec())
            }
            (true, _) => Err(Fault::violated("buffered deltas follow the durable files")),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Mention {
    Snapshot,
    Delta,
}
