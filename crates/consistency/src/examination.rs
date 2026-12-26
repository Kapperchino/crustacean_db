use std::{
    ffi::{CStr, CString},
    rc::Rc,
};

use bytes::Bytes;
use crustacean_core::{
    key::KeyRange,
    selector::{Anchor, KeySelector},
};
use crustacean_runtime::{
    event::{Event, Severity},
    fault::Fault,
    host::{Host, Setting},
    priority::Priority,
    question::{Question, Request},
};

use crate::{
    cluster::{
        Assignment, Cluster, Contact, CustomRange, Duty, Journal, LargeTeamPolicy, Limits, Load,
        Process, Query, Server, Transaction, TwinMode, Unused,
    },
    halt::{Halt, REQUEST_MAYBE_DELIVERED},
    inspection::{Activity, Inspection, insistently, persistently},
    locate::PREFIX,
    measure::{Fit, Measured, Position, Scale},
    pace::{Pace, Quota, Urgency},
    page::{Extent, Page, Row},
    record::ScanRecord,
    replicas::{Allotment, Headcount, LargeTeams, Replication, Staffing},
    text::printable,
};

const UNKNOWN_DATABASE_SIZE: f64 = 100e12;
const UNKNOWN_SERVERS: i64 = 1_000_000;
const UNSPLIT_POINTS: usize = 2;
const UNUSED: [Unused; 3] = [Unused::Transaction, Unused::Transaction, Unused::Query];

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Itinerary {
    InKeyOrder,
    ResumedAt(Bytes),
    Shuffled(i64),
}

impl Itinerary {
    fn skipped(&self, locations: &[Row]) -> usize {
        match self {
            Self::ResumedAt(progress) => {
                locations.partition_point(|location| location.key < *progress)
            }
            Self::InKeyOrder | Self::Shuffled(_) => 0,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reach {
    Alone,
    Distributed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Share {
    pub client: usize,
    pub clients: usize,
    pub reach: Reach,
    pub sample_factor: usize,
}

impl Share {
    fn first_shard(self) -> usize {
        self.client * (self.sample_factor + 1)
    }

    fn reads(self, shard: usize) -> bool {
        self.client > 0 || shard.is_multiple_of(self.partners() * self.sample_factor)
    }

    fn partners(self) -> usize {
        match self.reach {
            Reach::Alone => 1,
            Reach::Distributed => self.clients,
        }
    }

    fn checks_teams(self) -> bool {
        self.client == 0
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Twins {
    Included,
    Ignored,
}

#[derive(Clone, Debug)]
pub struct Round {
    pub locations: Vec<Row>,
    pub quota: Quota,
    pub replication: Replication,
    pub share: Share,
    pub itinerary: Itinerary,
    pub twins: Twins,
}

struct Shard {
    index: usize,
    range: KeyRange,
    location: Bytes,
}

impl Shard {
    fn all(locations: &[Row]) -> Result<Vec<Self>, Fault> {
        locations
            .windows(2)
            .enumerate()
            .map(|(index, bounds)| {
                Ok(Self {
                    index,
                    range: KeyRange::new(bounds[0].key.clone(), bounds[1].key.clone())
                        .map_err(Fault::genuine)?,
                    location: bounds[0].value.clone(),
                })
            })
            .collect()
    }

    fn describe(&self, event: Event) -> Event {
        event
            .detail(c"ShardBegin", printable(self.range.begin()))
            .detail(c"ShardEnd", printable(self.range.end()))
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Movement {
    Settled,
    Relocating,
}

struct Team<S> {
    servers: Vec<S>,
    movement: Movement,
}

enum Reading {
    From(KeySelector),
    Finished,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Excuse {
    Nothing,
    DroppedMutations,
    FailedRegion,
}

#[derive(Clone, Copy, Default)]
struct Effort {
    bytes: i64,
    checking: f64,
    waiting: f64,
}

#[derive(Default)]
struct Ledger {
    shard: Effort,
    round: Effort,
    checked: usize,
    read: usize,
    urgency: Urgency,
}

struct Census {
    size: f64,
    servers: i64,
}

struct Examination<'a, H: Host, C: Cluster> {
    inspection: &'a Inspection<H, C>,
    limits: Limits,
    replication: Replication,
    share: Share,
    twins: Twins,
    census: Census,
    customs: Vec<CustomRange>,
    pace: Pace,
    large_teams: LargeTeams,
    shards: usize,
    ledger: Ledger,
    team: Option<Rc<Team<C::Server>>>,
    journal: Option<C::Journal>,
    request: Option<Request>,
}

pub async fn examine<H: Host, C: Cluster>(
    inspection: &Inspection<H, C>,
    round: Round,
) -> Result<i64, Halt> {
    let Inspection { host, cluster, .. } = inspection;
    UNUSED
        .into_iter()
        .for_each(|unused| cluster.skip_draws_of(unused));
    let pace = Pace::new(round.quota, host.now())?;
    let event = Event::info(c"ConsistencyCheck_RateLimitForThisRound")
        .detail(c"RateLimit", round.quota.rate()?)
        .detail(c"BytesReadInPrevRound", round.quota.previous_bytes)
        .detail(c"TargetInterval", round.quota.target_interval)
        .detail(c"MaxRate", round.quota.ceiling);
    inspection.report(event);
    let census = match host.setting() {
        Setting::Simulated => Census {
            size: database_size(cluster).await? as f64,
            servers: cluster.storage_servers().await? as i64,
        },
        Setting::Real => Census {
            size: UNKNOWN_DATABASE_SIZE,
            servers: UNKNOWN_SERVERS,
        },
    };
    let skipped = round.itinerary.skipped(&round.locations);
    report_skipped(inspection, &round, skipped);
    let shards = Shard::all(&round.locations[skipped..])?;
    let order = match round.itinerary {
        Itinerary::Shuffled(seed) => cluster.shuffled(seed, shards.len()),
        Itinerary::InKeyOrder | Itinerary::ResumedAt(_) => (0..shards.len()).collect(),
    };
    let mut examination = Examination {
        inspection,
        limits: cluster.limits(),
        replication: round.replication,
        share: round.share,
        twins: round.twins,
        census,
        customs: cluster.custom_ranges().await?,
        pace,
        large_teams: LargeTeams::default(),
        shards: shards.len(),
        ledger: Ledger::default(),
        team: None,
        journal: None,
        request: None,
    };
    let first = round.share.first_shard();
    for (turn, index) in order.into_iter().enumerate().skip(first) {
        examination.examine(turn, &shards[index]).await?;
    }
    examination.check_allotment()?;
    Ok(examination.ledger.round.bytes)
}

fn report_skipped<H: Host, C: Cluster>(
    inspection: &Inspection<H, C>,
    round: &Round,
    skipped: usize,
) {
    if let Itinerary::ResumedAt(progress) = &round.itinerary {
        for bounds in round.locations.windows(2).take(skipped) {
            let event = Event::info(c"ConsistencyCheck_SkippingRange")
                .detail(c"KeyBegin", &bounds[0].key)
                .detail(c"KeyEnd", &bounds[1].key)
                .detail(c"PrevKey", progress);
            inspection.report(event);
        }
    }
}

async fn database_size(cluster: &impl Cluster) -> Result<i64, Fault> {
    let transaction = cluster.transaction();
    persistently(&transaction, async || transaction.database_size().await).await
}

impl<H: Host, C: Cluster> Examination<'_, H, C> {
    async fn examine(&mut self, turn: usize, shard: &Shard) -> Result<(), Halt> {
        let Inspection { host, cluster, .. } = self.inspection;
        self.ledger.shard = Effort::default();
        let transaction = cluster.transaction();
        let assignment = transaction.assignment(&shard.location).await?;
        let started_at = host.now();
        self.check_staffing(shard, &assignment)?;
        self.team.take();
        let team = Rc::new(self.gather(&transaction, assignment).await?);
        self.team.replace(team.clone());
        let loads = self.loads(shard, &team).await;
        self.review_loads(shard, &team, &loads);
        if self.share.reads(shard.index) {
            self.read_through(shard, &team, &loads).await?;
        }
        self.conclude(turn, shard, started_at);
        Ok(())
    }

    async fn loads(&self, shard: &Shard, team: &Team<C::Server>) -> Vec<Result<Load, Fault>> {
        let cluster = &self.inspection.cluster;
        let Question {
            answer,
            request: _request,
        } = cluster.loads(&team.servers, &shard.range);
        answer.await.unwrap_or_else(|fault| {
            let event = Event::info(c"ConsistencyCheck_ErrorFetchingMetrics")
                .because(fault)
                .detail(c"Begin", printable(shard.range.begin()))
                .detail(c"End", printable(shard.range.end()));
            self.inspection.report(event);
            Vec::new()
        })
    }

    fn conclude(&mut self, turn: usize, shard: &Shard, started_at: f64) {
        let Inspection { host, .. } = self.inspection;
        let spent = self.ledger.shard;
        if spent.bytes > 0 {
            self.ledger.read += 1;
            let event = Event::info(c"ConsistencyCheck_ReadRange")
                .once_per_second()
                .detail(c"Range", &shard.range)
                .detail(c"BytesRead", spent.bytes);
            self.inspection.report(event);
        }
        self.ledger.checked += 1;
        let hurried = self.ledger.urgency == Urgency::CatchingUp;
        let event = Event::info(c"ConsistencyCheck_ShardComplete")
            .once_per_second()
            .detail(c"Index", turn)
            .detail(c"BytesReadInthisRound", self.ledger.round.bytes)
            .detail(c"NumCheckedReadShard", self.ledger.read)
            .detail(c"NumCheckedShard", self.ledger.checked)
            .detail(c"Range", &shard.range)
            .detail(c"BytesRead", spent.bytes)
            .detail(c"ShardCheckTime", host.now() - started_at)
            .detail(c"DataConsistencyCheckTime", spent.checking)
            .detail(c"RateLimitTime", spent.waiting)
            .detail(c"CumulatedRateLimitTime", self.ledger.round.waiting)
            .detail(c"DecideToRunAtMaxRate", i64::from(hurried))
            .detail(c"ClientId", self.share.client)
            .detail(c"ClientCount", self.share.clients)
            .detail(c"FirstClient", i64::from(self.share.checks_teams()))
            .detail(
                c"Distributed",
                i64::from(self.share.reach == Reach::Distributed),
            )
            .detail(c"PerformTSSCheck", i64::from(self.twins == Twins::Included))
            .detail(c"ShardSampleFactor", self.share.sample_factor)
            .detail(c"EffectiveClientCount", self.share.partners());
        self.inspection.report(event);
    }

    fn check_staffing(&mut self, shard: &Shard, assignment: &Assignment) -> Result<(), Halt> {
        let staffing = Staffing {
            present: assignment.sources.len() as i64,
            desired: self.desired_replicas(shard, assignment)?,
            available: self.census.servers,
        };
        match (self.inspection.activity, self.share.checks_teams()) {
            (Activity::Quiet, true) => self.check_team_size(shard, assignment, staffing),
            (Activity::Quiet, false) | (Activity::Busy, _) => Ok(()),
        }
    }

    fn desired_replicas(&self, shard: &Shard, assignment: &Assignment) -> Result<i64, Halt> {
        let customs = match self.limits.large_teams {
            LargeTeamPolicy::Forbidden => &[],
            LargeTeamPolicy::UpTo(_) => self.customs.as_slice(),
        };
        let (begin, end) = (shard.range.begin(), shard.range.end());
        customs
            .iter()
            .filter(|custom| custom.range.begin() < end && custom.range.end() > begin)
            .try_fold(self.replication.team_size, |desired, custom| {
                self.report_custom(shard, assignment, custom);
                let covered = custom.range.begin() <= begin && custom.range.end() >= end;
                match covered {
                    true => Ok(desired.max(custom.replicas.unwrap_or(0))),
                    false => Err(self.reject_boundary(shard, custom)),
                }
            })
    }

    fn report_custom(&self, shard: &Shard, assignment: &Assignment, custom: &CustomRange) {
        let event = Event::info(c"ConsistencyCheck_CheckCustomReplica");
        let event = shard
            .describe(event)
            .detail(c"SourceTeamSize", assignment.sources.len())
            .detail(c"DestServerSize", assignment.destinations.len())
            .detail(c"ConfigStorageTeamSize", self.replication.team_size)
            .detail(c"CustomBegin", custom.range.begin())
            .detail(c"CustomEnd", custom.range.end())
            .detail(c"CustomConfig", &custom.summary)
            .detail(c"UsableRegions", self.replication.regions)
            .detail(c"First", i64::from(self.share.checks_teams()))
            .detail(
                c"Perform",
                i64::from(self.inspection.activity == Activity::Quiet),
            );
        self.inspection.report(event);
    }

    fn reject_boundary(&self, shard: &Shard, custom: &CustomRange) -> Halt {
        let event = Event::new(Severity::Warning, c"ConsistencyCheck_BoundaryMissing");
        let event = shard
            .describe(event)
            .detail(c"CustomBegin", custom.range.begin())
            .detail(c"CustomEnd", custom.range.end());
        self.inspection.report(event);
        self.inspection.fail("Custom shard boundary violated");
        Halt::Abandoned
    }

    fn check_team_size(
        &mut self,
        shard: &Shard,
        assignment: &Assignment,
        staffing: Staffing,
    ) -> Result<(), Halt> {
        let large_teams = staffing.large_teams(self.replication);
        self.large_teams = self.large_teams.plus(large_teams);
        let describe = |event| {
            shard
                .describe(event)
                .detail(c"SourceTeamSize", staffing.present)
                .detail(c"DestServerSize", assignment.destinations.len())
                .detail(c"ConfigStorageTeamSize", self.replication.team_size)
                .detail(c"DesiredReplicas", staffing.desired)
                .detail(c"UsableRegions", self.replication.regions)
                .detail(c"SSCount", staffing.available)
        };
        let inspection = self.inspection;
        if large_teams.lacking > 0 {
            inspection.report(describe(Event::info(
                c"ConsistencyCheck_UnderReplicatedTeam",
            )));
        }
        if large_teams.custom > 0 {
            inspection.report(describe(Event::info(
                c"ConsistencyCheck_CustomReplicatedTeam",
            )));
        }
        match staffing.headcount(self.replication) {
            Headcount::Usual => Ok(()),
            Headcount::Invalid => {
                inspection.report(describe(Event::info(c"ConsistencyCheck_InvalidTeamSize")));
                for (index, id) in assignment.sources.iter().enumerate() {
                    let event = Event::info(c"IncorrectSizeTeamInfo")
                        .detail(c"ServerUID", *id)
                        .detail(c"TeamIndex", index);
                    inspection.report(event);
                }
                inspection.fail("Invalid team size");
                Err(Halt::Abandoned)
            }
        }
    }

    async fn gather(
        &self,
        transaction: &C::Transaction,
        assignment: Assignment,
    ) -> Result<Team<C::Server>, Fault> {
        let (ids, movement) = match assignment.destinations.is_empty() {
            true => (assignment.sources, Movement::Settled),
            false => (assignment.destinations, Movement::Relocating),
        };
        let found = persistently(transaction, async || transaction.servers(&ids).await).await?;
        if self.inspection.activity == Activity::Quiet {
            found
                .iter()
                .filter(|server| server.is_none())
                .for_each(|_| {
                    self.inspection
                        .fail("/FF/serverList changing in a quiescent database");
                });
        }
        let twins = match (movement, self.twins) {
            (Movement::Settled, Twins::Included) => ids
                .iter()
                .filter_map(|id| self.inspection.cluster.twin_of(*id))
                .collect(),
            (Movement::Relocating, _) | (_, Twins::Ignored) => Vec::new(),
        };
        Ok(Team {
            servers: found.into_iter().flatten().chain(twins).collect(),
            movement,
        })
    }

    fn review_loads(&self, shard: &Shard, team: &Team<C::Server>, loads: &[Result<Load, Fault>]) {
        let mut first = None;
        for (server, load) in team.servers.iter().zip(loads) {
            match (load, &first) {
                (Err(fault), _) => self.report_silence(shard, server, *fault),
                (Ok(load), None) => {
                    first = Some(Estimate {
                        server,
                        bytes: load.bytes,
                    });
                }
                (Ok(load), Some(first)) => {
                    let bytes = load.bytes;
                    self.review_estimate(shard, first, &Estimate { server, bytes });
                }
            }
        }
        let expected = self.inspection.activity == Activity::Quiet && self.share.checks_teams();
        if expected && loads.is_empty() {
            self.inspection.fail("Error fetching storage metrics");
        }
    }

    fn report_silence(&self, shard: &Shard, server: &C::Server, fault: Fault) {
        let event = Event::info(c"ConsistencyCheck_FailedToFetchMetrics")
            .because(fault)
            .detail(c"Begin", printable(shard.range.begin()))
            .detail(c"End", printable(shard.range.end()))
            .detail(c"StorageServer", server.id())
            .detail(c"IsTSS", testing(&[server]));
        self.inspection.report(event);
    }

    fn review_estimate(
        &self,
        shard: &Shard,
        first: &Estimate<'_, C::Server>,
        other: &Estimate<'_, C::Server>,
    ) {
        if first.bytes != other.bytes {
            let event = Event::info(c"ConsistencyCheck_InconsistentStorageMetrics")
                .detail(c"ByteEstimate1", first.bytes)
                .detail(c"ByteEstimate2", other.bytes)
                .detail(c"Begin", shard.range.begin())
                .detail(c"End", shard.range.end())
                .detail(c"StorageServer1", first.server.id())
                .detail(c"StorageServer2", other.server.id())
                .detail(c"IsTSS", testing(&[other.server, first.server]));
            self.inspection.report(event);
        }
    }

    async fn read_through(
        &mut self,
        shard: &Shard,
        team: &Team<C::Server>,
        loads: &[Result<Load, Fault>],
    ) -> Result<(), Halt> {
        let inspection = self.inspection;
        let cluster = &inspection.cluster;
        let scale = Scale {
            bounds: cluster.size_bounds(&shard.range, self.census.size),
            rules: self.limits.split,
        };
        let warn = |fault| {
            let event = Event::info(c"ConsistencyCheck_RetryDataConsistency").because(fault);
            inspection.report(event);
        };
        let retries = cluster.transaction();
        let mut measured = Measured::default();
        let start = KeySelector::first_at_or_after(shard.range.begin().clone());
        let mut reading = Reading::From(start);
        while let Reading::From(begin) = &reading {
            reading = insistently(&retries, warn, async || {
                self.read(shard, team, begin, &scale, &mut measured).await
            })
            .await?;
        }
        match inspection.activity {
            Activity::Quiet => self.check_estimates(shard, team, loads, &measured),
            Activity::Busy => {}
        }
        self.report_surprise(shard, &measured, &scale);
        let event = Event::info(c"ConsistencyCheck_CheckSplits")
            .detail(c"Range", &shard.range)
            .detail(c"CanSplit", i64::from(measured.can_split(&scale.bounds)));
        inspection.report(event);
        match inspection.activity {
            Activity::Quiet => self.check_size(shard, loads, &measured, &scale).await,
            Activity::Busy => Ok(()),
        }
    }

    async fn read(
        &mut self,
        shard: &Shard,
        team: &Team<C::Server>,
        begin: &KeySelector,
        scale: &Scale,
        measured: &mut Measured,
    ) -> Result<Reading, Halt> {
        let Inspection { host, cluster, .. } = self.inspection;
        let started_at = host.now();
        let query = Query {
            version: self.inspection.version().await?,
            begin: begin.clone(),
            end: shard.range.end().clone(),
            size: self.limits.page,
        };
        let event = Event::info(c"ConsistencyCheck_StoringGetFutures")
            .detail(c"SSISize", team.servers.len());
        self.inspection.report(event);
        self.request = None;
        let Question { answer, request } = cluster.pages(&team.servers, &query);
        self.request = Some(request);
        let pages = answer.await?;
        self.compare(shard, team, &query, &pages)?;
        self.ledger.shard.checking += host.now() - started_at;
        let reference = pages.iter().find_map(|page| page.as_ref().ok());
        let rows = reference.map_or(&[][..], |page| &page.rows);
        if let Some(last) = rows.last() {
            self.save_progress(&last.key).await?;
        }
        for (index, row) in rows.iter().enumerate() {
            let position = match index {
                0 => Position::PageStart,
                _ => Position::Later,
            };
            measured.add(position, &row.key, cluster.sample(row), scale);
        }
        let read = pages.iter().flatten().map(|page| page.weight).sum();
        self.keep_pace(read).await?;
        match (reference.map(|page| page.extent), rows.last()) {
            (Some(Extent::Partial), Some(last)) => Ok(Reading::From(KeySelector {
                key: last.key.clone(),
                anchor: Anchor::AfterKey,
                offset: 1,
            })),
            (Some(Extent::Partial), None) => Err(Fault::violated("a partial page holds rows"))?,
            (Some(Extent::Complete) | None, _) => Ok(Reading::Finished),
        }
    }

    async fn keep_pace(&mut self, read: i64) -> Result<(), Fault> {
        if let Some(rate) = self.pace.rate() {
            self.wait_for_allowance(rate, read).await?;
        }
        self.ledger.shard.bytes += read;
        self.ledger.round.bytes += read;
        let event = Event::info(c"ConsistencyCheck_BytesRead")
            .detail(c"BytesReadInRange", self.ledger.shard.bytes)
            .detail(c"BytesReadInthisRound", self.ledger.round.bytes);
        self.inspection.report(event);
        Ok(())
    }

    async fn wait_for_allowance(&mut self, rate: i64, read: i64) -> Result<(), Fault> {
        let Inspection { host, .. } = self.inspection;
        let event = Event::info(c"ConsistencyCheck_RateLimit")
            .detail(c"RateLimitForThisRound", rate)
            .detail(c"TotalAmountRead", read);
        self.inspection.report(event);
        let started_at = host.now();
        if let Some(seconds) = self.pace.spend(read, started_at) {
            host.pause(seconds, Priority::DEFAULT_DELAY).await?;
        }
        let waited = host.now() - started_at;
        self.ledger.shard.waiting += waited;
        self.ledger.round.waiting += waited;
        let event = Event::info(c"ConsistencyCheck_AmountRead").detail(c"TotalAmountRead", read);
        self.inspection.report(event);
        if let Some(rate) = self.pace.hurry_when_late(host.now()) {
            self.ledger.urgency = Urgency::CatchingUp;
            let event = Event::info(c"ConsistencyCheck_RateLimitSetMaxForThisRound")
                .detail(c"RateLimit", rate);
            self.inspection.report(event);
        }
        Ok(())
    }

    async fn save_progress(&mut self, key: &Bytes) -> Result<(), Fault> {
        let journal = &*self.journal.insert(self.inspection.cluster.journal());
        persistently(journal, async || {
            journal.begin()?;
            let record = journal.read().await?;
            journal.commit().await?;
            if let Some(record) = record {
                journal.begin()?;
                journal.write(&ScanRecord {
                    progress: key.clone(),
                    ..record
                })?;
                journal.commit().await?;
            }
            Ok(())
        })
        .await
    }

    fn compare(
        &self,
        shard: &Shard,
        team: &Team<C::Server>,
        query: &Query,
        pages: &[Result<Page, Fault>],
    ) -> Result<(), Halt> {
        let mut reference = None;
        for (index, (server, page)) in team.servers.iter().zip(pages).enumerate() {
            let answer = page.as_ref().map(|page| Answer {
                index,
                server,
                page,
            });
            match (answer, &reference) {
                (Ok(answer), None) => {
                    self.report_answer(&answer);
                    let event = Event::info(c"ConsistencyCheck_FirstValidServer")
                        .detail(c"Iter", answer.index);
                    self.inspection.report(event);
                    reference = Some(answer);
                }
                (Ok(answer), Some(reference)) => {
                    self.report_answer(&answer);
                    self.check_agreement(shard, query, &answer, reference)?;
                }
                (Err(fault), _) => self.check_absence(shard, team.movement, server, *fault)?,
            }
        }
        Ok(())
    }

    fn report_answer(&self, answer: &Answer<'_, C::Server>) {
        let event = Event::info(c"ConsistencyCheck_GetKeyValuesStream")
            .detail(c"DataSize", answer.page.rows.len())
            .detail(
                answer.name("StorageServer", ""),
                answer.server.id().to_string(),
            );
        self.inspection.report(event);
    }

    fn check_agreement(
        &self,
        shard: &Shard,
        query: &Query,
        answer: &Answer<'_, C::Server>,
        reference: &Answer<'_, C::Server>,
    ) -> Result<(), Halt> {
        match answer.page.agrees_with(reference.page) {
            true => Ok(()),
            false => self.reject(shard, query, answer, reference),
        }
    }

    fn reject(
        &self,
        shard: &Shard,
        query: &Query,
        answer: &Answer<'_, C::Server>,
        reference: &Answer<'_, C::Server>,
    ) -> Result<(), Halt> {
        let excuse = self.excuse(answer.server, reference.server);
        let severity = match excuse {
            Excuse::Nothing => Severity::Error,
            Excuse::DroppedMutations | Excuse::FailedRegion => Severity::Warning,
        };
        let discrepancy = answer.page.compare(reference.page);
        let event = Event::new(severity, c"ConsistencyCheck_DataInconsistent")
            .detail(
                answer.name("StorageServer", ""),
                answer.server.id().to_string(),
            )
            .detail(
                reference.name("StorageServer", ""),
                reference.server.id().to_string(),
            )
            .detail(c"ShardBegin", &query.begin.key)
            .detail(c"ShardEnd", &query.end)
            .detail(c"VersionNumber", query.version.0)
            .detail(answer.name("Server", "Uniques"), discrepancy.extra.count)
            .detail(answer.name("Server", "UniqueKey"), &discrepancy.extra.last)
            .detail(
                reference.name("Server", "Uniques"),
                discrepancy.missing.count,
            )
            .detail(
                reference.name("Server", "UniqueKey"),
                &discrepancy.missing.last,
            )
            .detail(c"ValueMismatches", discrepancy.conflicting.count)
            .detail(c"ValueMismatchKey", &discrepancy.conflicting.last)
            .detail(c"MatchingKVPairs", discrepancy.matching)
            .detail(c"IsTSS", testing(&[answer.server, reference.server]));
        self.inspection.report(event);
        match excuse {
            Excuse::Nothing => {
                self.inspection
                    .fail_with(Severity::Error, "Data inconsistent");
                Ok(())
            }
            Excuse::DroppedMutations => Ok(()),
            Excuse::FailedRegion => {
                let event = Event::info(c"ConsistencyCheck_StorageServerUnavailable")
                    .detail(c"StorageServer0", reference.server.id())
                    .detail(c"StorageServer1", answer.server.id());
                self.inspection.report(shard.describe(event));
                (self.inspection.flaw)();
                Err(Halt::Abandoned)
            }
        }
    }

    fn excuse(&self, one: &C::Server, other: &C::Server) -> Excuse {
        match self.inspection.host.setting() {
            Setting::Real => Excuse::Nothing,
            Setting::Simulated => self.simulated_excuse(one, other),
        }
    }

    fn simulated_excuse(&self, one: &C::Server, other: &C::Server) -> Excuse {
        let standings = [one.standing(), other.standing()];
        let separate = standings[0].data_center != standings[1].data_center;
        let failed = standings
            .iter()
            .any(|standing| standing.process == Process::Failed);
        let testing = [one.duty(), other.duty()].contains(&Duty::Testing);
        match self.inspection.cluster.twin_mode() {
            _ if failed && separate => Excuse::FailedRegion,
            TwinMode::DroppingMutations if testing => Excuse::DroppedMutations,
            TwinMode::DroppingMutations
            | TwinMode::Disabled
            | TwinMode::Normal
            | TwinMode::Delayed => Excuse::Nothing,
        }
    }

    fn check_absence(
        &self,
        shard: &Shard,
        movement: Movement,
        server: &C::Server,
        fault: Fault,
    ) -> Result<(), Halt> {
        match movement {
            Movement::Relocating => Ok(()),
            Movement::Settled => self.reject_absence(shard, server, fault),
        }
    }

    fn reject_absence(&self, shard: &Shard, server: &C::Server, fault: Fault) -> Result<(), Halt> {
        let Contact { address, token } = server.contact();
        let event = Event::info(c"ConsistencyCheck_StorageServerUnavailable")
            .once_per_second()
            .because(fault)
            .detail(c"StorageServer", server.id());
        let event = shard
            .describe(event)
            .detail(c"Address", &address)
            .detail(c"UID", server.id())
            .detail(
                c"Quiesced",
                i64::from(self.inspection.activity == Activity::Quiet),
            )
            .detail(c"GetKeyValuesToken", token)
            .detail(c"IsTSS", testing(&[server]));
        self.inspection.report(event);
        match (self.inspection.activity, server.duty()) {
            _ if fault.code == REQUEST_MAYBE_DELIVERED => {
                (self.inspection.flaw)();
                Err(Halt::Abandoned)
            }
            (Activity::Quiet, Duty::Storing) => {
                self.inspection.fail("Storage server unavailable");
                Err(Halt::Abandoned)
            }
            (Activity::Quiet, Duty::Testing) | (Activity::Busy, _) => Ok(()),
        }
    }

    fn check_estimates(
        &self,
        shard: &Shard,
        team: &Team<C::Server>,
        loads: &[Result<Load, Fault>],
        measured: &Measured,
    ) {
        let telling = match self.inspection.host.setting() {
            Setting::Simulated => self.inspection.cluster.twin_mode() <= TwinMode::Normal,
            Setting::Real => false,
        };
        let conclusive = |(server, load): &(&C::Server, &Result<Load, Fault>)| match load {
            Ok(load) => load.bytes != measured.sampled_bytes,
            Err(_) => telling || server.duty() == Duty::Storing,
        };
        let conclusion = team.servers.iter().zip(loads).find(conclusive);
        if let Some((server, Ok(load))) = conclusion {
            let event = Event::info(c"ConsistencyCheck_IncorrectEstimate")
                .detail(c"EstimatedBytes", load.bytes)
                .detail(c"CorrectSampledBytes", measured.sampled_bytes)
                .detail(c"StorageServer", server.id())
                .detail(c"Range", &shard.range)
                .detail(c"IsTSS", testing(&[server]));
            self.inspection.report(event);
            match server.duty() {
                Duty::Testing => {}
                Duty::Storing => self
                    .inspection
                    .fail("Storage servers had incorrect sampled estimate"),
            }
        }
    }

    fn report_surprise(&self, shard: &Shard, measured: &Measured, scale: &Scale) {
        if let Some(deviations) = measured.surprise() {
            let event = Event::new(
                Severity::Warning,
                c"ConsistencyCheck_InaccurateShardEstimate",
            )
            .detail(c"Min", scale.bounds.min)
            .detail(c"Max", scale.bounds.max)
            .detail(c"Estimate", measured.sampled_bytes)
            .detail(c"Actual", measured.bytes)
            .detail(c"NumStdDev", deviations)
            .detail(c"Variance", measured.variance)
            .detail(c"StdDev", measured.deviation())
            .detail(c"NumKeys", measured.keys)
            .detail(c"NumSampledKeys", measured.sampled_keys)
            .detail(c"NumSampledKeysWithProb", measured.uncertain_keys);
            self.inspection.report(shard.describe(event));
        }
    }

    async fn check_size(
        &self,
        shard: &Shard,
        loads: &[Result<Load, Fault>],
        measured: &Measured,
        scale: &Scale,
    ) -> Result<(), Halt> {
        match measured.is_divisible(&scale.bounds) {
            false => Ok(()),
            true => {
                let estimated = loads.iter().flatten().next().copied().unwrap_or_default();
                let points = self.split_points(shard, estimated, scale).await?;
                self.check_fit(shard, points, measured, scale)
            }
        }
    }

    async fn split_points(
        &self,
        shard: &Shard,
        estimated: Load,
        scale: &Scale,
    ) -> Result<usize, Fault> {
        let limit = Load {
            bytes: scale.bounds.max / 2,
            bytes_written: match shard.range.begin().as_ref() >= PREFIX {
                true => Load::UNLIMITED,
                false => self.limits.split_write_rate,
            },
            operations: Load::UNLIMITED,
            bytes_read: Load::UNLIMITED,
            reads: 0,
        };
        self.inspection
            .cluster
            .split_points(&shard.range, limit, estimated)
            .await
    }

    fn check_fit(
        &self,
        shard: &Shard,
        points: usize,
        measured: &Measured,
        scale: &Scale,
    ) -> Result<(), Halt> {
        match measured.fit(&scale.bounds) {
            _ if points <= UNSPLIT_POINTS => {
                let event =
                    Event::info(c"ConsistencyCheck_DiscardSplits").detail(c"Range", &shard.range);
                self.inspection.report(event);
                Ok(())
            }
            Fit::Fine => Ok(()),
            _ if shard.range.begin().starts_with(PREFIX) => Ok(()),
            fit @ (Fit::TooSmall | Fit::TooLarge) => {
                let event = Event::info(c"ConsistencyCheck_InvalidShardSize")
                    .detail(c"Min", scale.bounds.min)
                    .detail(c"Max", scale.bounds.max)
                    .detail(c"Size", measured.bytes)
                    .detail(c"EstimatedSize", measured.sampled_bytes)
                    .detail(c"ShardCount", self.shards)
                    .detail(c"SampledKeys", measured.sampled_keys);
                self.inspection.report(shard.describe(event));
                self.inspection.fail(match fit {
                    Fit::TooSmall => "Shard size in quiescent database is too small",
                    Fit::Fine | Fit::TooLarge => "Shard size in quiescent database is too large",
                });
                Err(Halt::Abandoned)
            }
        }
    }

    fn check_allotment(&self) -> Result<(), Halt> {
        match self.limits.large_teams {
            LargeTeamPolicy::Forbidden => Ok(()),
            LargeTeamPolicy::UpTo(limit) => self.check_large_teams(limit),
        }
    }

    fn check_large_teams(&self, limit: i64) -> Result<(), Halt> {
        match self.large_teams.allotment(limit) {
            Allotment::Fair => Ok(()),
            Allotment::Exceeded => {
                let kind = c"ConsistencyCheck_TooManyShardsOnLargeTeams";
                let event = self.describe_teams(kind, limit);
                Err(self.reject_allotment(event, "Too many shards on large teams"))
            }
            Allotment::Unused => {
                let kind = c"ConsistencyCheck_TooFewShardsOnLargeTeams";
                let event = self
                    .describe_teams(kind, limit)
                    .detail(c"UnderReplicated", self.large_teams.lacking);
                Err(self.reject_allotment(event, "Too few shards on large teams"))
            }
        }
    }

    fn describe_teams(&self, kind: &'static CStr, limit: i64) -> Event {
        Event::new(Severity::Warning, kind)
            .detail(c"ShardsOnLargeTeams", self.large_teams.custom)
            .detail(c"Limit", limit)
    }

    fn reject_allotment(&self, event: Event, reason: &str) -> Halt {
        self.inspection.report(event);
        self.inspection.fail(reason);
        Halt::Abandoned
    }
}

fn testing<S: Server>(servers: &[&S]) -> &'static str {
    match servers.iter().any(|server| server.duty() == Duty::Testing) {
        true => "True",
        false => "False",
    }
}

struct Estimate<'a, S> {
    server: &'a S,
    bytes: i64,
}

struct Answer<'a, S> {
    index: usize,
    server: &'a S,
    page: &'a Page,
}

impl<S> Answer<'_, S> {
    fn name(&self, prefix: &str, suffix: &str) -> CString {
        CString::new(format!("{prefix}{}{suffix}", self.index)).unwrap_or_default()
    }
}
