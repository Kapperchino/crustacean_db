use bytes::Bytes;
use crustacean_core::{error::ErrorCode, key::KeyRange};
use crustacean_runtime::{
    assertion::asserting,
    event::{Event, Length, Severity},
    fault::Fault,
    host::{Host, Setting},
    last_first::settled,
    priority::Priority,
};
use futures::try_join;

use crate::{
    database::{Blank, Database, Dialect, Privilege, Transaction},
    identity::{Id, describe},
    mover::{Mover, read_holding, tag_book},
    placement::{Holding, Placement, TagBook},
    reading::Reading,
    reasons::METADATA_CORRUPTED,
    region_map::{Region, RegionMap, covered},
};

const CORRUPTED: Fault = Fault::genuine(METADATA_CORRUPTED);
const PAUSE: f64 = 0.5;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Verdict {
    Consistent,
    Corrupted,
}

type Findings = Vec<Result<Verdict, Fault>>;

fn verdict(findings: &Findings) -> Verdict {
    match findings.contains(&Ok(Verdict::Corrupted)) {
        true => Verdict::Corrupted,
        false => Verdict::Consistent,
    }
}

fn fault(findings: &Findings) -> Option<Fault> {
    findings
        .iter()
        .find_map(|finding| finding.as_ref().err().copied())
}

fn is_final(fault: Fault) -> bool {
    matches!(
        fault.code,
        ErrorCode::OPERATION_CANCELLED | METADATA_CORRUPTED
    )
}

#[derive(Clone, Copy, Debug)]
pub struct Auditor<'a, M: Mover> {
    pub mover: &'a M,
    pub record: Id,
    pub occasion: &'static str,
}

impl<M: Mover> Auditor<'_, M> {
    fn placed(&self, event: Event, keys: &KeyRange) -> Event {
        event
            .detail(c"Context", self.occasion)
            .detail(c"Range", keys)
    }

    fn preceding(&self, event: Event) -> Event {
        event
            .unnamed()
            .detail(c"By", "PreCheck")
            .detail(c"DataMoveID", self.record)
    }

    fn preceding_all(&self, event: Event, keys: &KeyRange, servers: &[Id]) -> Event {
        let event = self.preceding(event);
        self.placed(event.detail(c"Servers", describe(servers)), keys)
    }

    fn following(&self, event: Event, keys: &KeyRange) -> Event {
        let event = event.unnamed().detail(c"By", "PostCheck");
        self.placed(event.detail(c"DataMoveID", self.record), keys)
    }

    fn assignment(&self, event: Event, keys: &KeyRange, server: Id) -> Event {
        event
            .unnamed()
            .detail(c"DataMoveID", self.record)
            .detail(c"Range", keys)
            .detail(c"StorageServer", server)
    }

    fn report_unassigned(&self, keys: &KeyRange, server: Id, holding: Holding) {
        self.mover.report(
            Event::error(c"ValidateRangeAssignmentCorruptionDetected")
                .unnamed()
                .limited_to(Length::Unlimited)
                .detail(c"DataMoveID", self.record)
                .detail(c"Context", self.occasion)
                .detail(c"AuditRange", keys)
                .detail(
                    c"ErrorMessage",
                    "KeyServers has range but ServerKeys does not have",
                )
                .detail(c"CurrentEmptyRange", 0_i64)
                .detail(c"CurrentAssignment", 0_i64)
                .detail(c"DataMoveType", 0_i64)
                .detail(c"ServerID", server)
                .detail(c"ShardID", holding.mover()),
        );
    }

    async fn check(
        &self,
        transaction: &impl Transaction,
        keys: &KeyRange,
        server: Id,
    ) -> Result<Verdict, Fault> {
        assert!(!keys.is_empty(), "an audited range is not empty");
        transaction.claim(Privilege::ReadSystemKeys);
        let map = RegionMap::server_keys(server);
        let portion = self.mover.rules().audit_portion();
        let mut begin = keys.begin().clone();
        let mut verdict = Verdict::Consistent;
        while verdict == Verdict::Consistent && begin < *keys.end() {
            let rest = keys.since(&begin);
            let regions = map.read(transaction, &rest, portion).await?;
            for region in &regions {
                let holding = read_holding(self.mover, &region.value)?;
                if !holding.is_assigned() {
                    verdict = Verdict::Corrupted;
                    self.report_unassigned(keys, server, holding);
                }
            }
            begin = covered(&regions).end().clone();
            if verdict == Verdict::Consistent && begin < *keys.end() {
                let kind = c"ValidateRangeAssignmentMultipleReads";
                let event = Event::new(Severity::Alarm, kind);
                self.mover.report(self.assignment(event, keys, server));
            }
        }
        if verdict == Verdict::Corrupted {
            self.halt(keys, server).await;
        }
        Ok(verdict)
    }

    async fn halt(&self, keys: &KeyRange, server: Id) {
        let (severity, kind) = match self.mover.halt_distribution().await {
            Ok(()) => (
                Severity::Info,
                c"ValidateRangeAssignmentCorruptionDetectedAndDDStopped",
            ),
            Err(_) => (
                Severity::Alarm,
                c"ValidateRangeAssignmentCorruptionDetectedButFailedToStopDD",
            ),
        };
        let event = Event::new(severity, kind);
        self.mover.report(self.assignment(event, keys, server));
    }

    async fn check_all(
        &self,
        transaction: &impl Transaction,
        shards: &[(KeyRange, Vec<Id>)],
    ) -> Findings {
        let checks = shards.iter().flat_map(|(keys, servers)| {
            servers
                .iter()
                .map(move |server| self.check(transaction, keys, *server))
        });
        settled(checks).await
    }

    pub async fn before(
        &self,
        transaction: &impl Transaction,
        keys: &KeyRange,
        placement: &Placement,
    ) -> Result<(), Fault> {
        match keys.is_empty() {
            true => {
                let kind = c"CheckLocationMetadataEmptyInputRange";
                self.mover.report(
                    Event::new(Severity::Warning, kind)
                        .unnamed()
                        .detail(c"By", "PreCheck")
                        .detail(c"Range", keys),
                );
                Ok(())
            }
            false => {
                let servers = placement.servers();
                let kind = c"CheckLocationMetadataStart";
                self.mover
                    .mention(Event::new(Severity::Verbose, kind), |event| {
                        self.preceding_all(event, keys, &servers)
                    });
                let shards = [(keys.clone(), servers.clone())];
                let findings = self.check_all(transaction, &shards).await;
                self.conclude(keys, &servers, &findings)
            }
        }
    }

    fn conclude(&self, keys: &KeyRange, servers: &[Id], findings: &Findings) -> Result<(), Fault> {
        let corruption = |kind| {
            self.mover
                .report(self.preceding_all(Event::error(kind), keys, servers));
            Err(CORRUPTED)
        };
        match (fault(findings), verdict(findings)) {
            (Some(fault), _) if is_final(fault) => Err(fault),
            (Some(fault), verdict) => {
                let event = Event::info(c"CheckLocationMetadataFailed").because(fault);
                self.mover.report(self.placed(self.preceding(event), keys));
                match verdict {
                    Verdict::Corrupted => {
                        corruption(c"CheckLocationMetadataCorruptionDetectedWhenFailed")
                    }
                    Verdict::Consistent => Ok(()),
                }
            }
            (None, Verdict::Corrupted) => corruption(c"CheckLocationMetadataCorruptionDetected"),
            (None, Verdict::Consistent) => {
                let kind = c"CheckLocationMetadataComplete";
                self.mover
                    .mention(Event::new(Severity::Verbose, kind), |event| {
                        self.preceding_all(event, keys, servers)
                    });
                Ok(())
            }
        }
    }

    pub async fn after(&self, keys: &KeyRange) -> Result<(), Fault> {
        self.mover.database().spend(Blank::Transaction);
        match keys.is_empty() {
            true => {
                let severity = match self.mover.setting() {
                    Setting::Simulated => Severity::Error,
                    Setting::Real => Severity::Alarm,
                };
                let kind = c"CheckLocationMetadataEmptyInputRange";
                self.mover.report(
                    Event::new(severity, kind)
                        .unnamed()
                        .detail(c"By", "PostCheck")
                        .detail(c"Range", keys)
                        .detail(c"Context", self.occasion)
                        .detail(c"DataMoveId", self.record.to_string()),
                );
                Ok(())
            }
            false => self.revisit(keys).await,
        }
    }

    async fn revisit(&self, keys: &KeyRange) -> Result<(), Fault> {
        let transaction = self.mover.database().begin_untraced(Dialect::Native);
        let mut round = Round {
            begin: keys.begin().clone(),
            findings: Vec::new(),
            regions: Reading::default(),
            book: Reading::default(),
            retries: 0,
        };
        let kind = c"CheckLocationMetadataStart";
        self.mover
            .mention(Event::new(Severity::Verbose, kind), |event| {
                self.placed(event.unnamed().detail(c"By", "PostCheck"), keys)
            });
        while round.begin < *keys.end() {
            let outcome = asserting(self.advance(&transaction, keys, &mut round)).await;
            if let Err(fault) = outcome {
                self.react(&transaction, keys, &mut round, fault).await?;
            }
        }
        Ok(())
    }

    async fn react(
        &self,
        transaction: &impl Transaction,
        keys: &KeyRange,
        round: &mut Round,
        fault: Fault,
    ) -> Result<(), Fault> {
        match transaction.recover(fault).await {
            Ok(()) => {
                round.retries += 1;
                Ok(())
            }
            Err(fault) if is_final(fault) => Err(fault),
            Err(_) if verdict(&round.findings) == Verdict::Corrupted => {
                let kind = c"CheckLocationMetadataCorruptionDetectedWhenFailed";
                self.mover.report(self.following(Event::error(kind), keys));
                Err(CORRUPTED)
            }
            Err(fault) if round.retries > self.mover.rules().audit_retries => {
                let event = Event::info(c"CheckLocationMetadataFailed").because(fault);
                self.mover.report(self.following(event, keys));
                Ok(())
            }
            Err(_) => {
                self.mover.pause(PAUSE, Priority::DEFAULT_DELAY).await?;
                round.retries += 1;
                Ok(())
            }
        }
    }

    async fn advance(
        &self,
        transaction: &impl Transaction,
        keys: &KeyRange,
        round: &mut Round,
    ) -> Result<(), Fault> {
        round.regions.forget();
        round.book.forget();
        round.findings.clear();
        transaction.hurry(Priority::MOVE_KEYS);
        transaction.claim(Privilege::FirstInLine);
        transaction.claim(Privilege::ReadSystemKeys);
        let rest = keys.since(&round.begin);
        let portion = self.mover.rules().audit_portion();
        let reader = transaction.clone();
        let regions = round
            .regions
            .renew(async move { RegionMap::key_servers().read(&reader, &rest, portion).await });
        let (mover, reader) = (self.mover.clone(), transaction.clone());
        let book = round
            .book
            .renew(async move { tag_book(&mover, &reader).await });
        let (regions, book) = try_join!(regions, book)?;
        let kind = c"CheckLocationMetadataReadDone";
        self.mover
            .mention(Event::new(Severity::Verbose, kind), |event| {
                event
                    .unnamed()
                    .detail(c"By", "PostCheck")
                    .detail(c"ResultSize", regions.len() + 1)
            });
        let shards = regions.iter().map(|region| {
            let placement = book.decode(&region.value)?;
            Ok((region.keys.clone(), placement.servers()))
        });
        let shards: Vec<(KeyRange, Vec<Id>)> = shards.collect::<Result<_, Fault>>()?;
        round.findings = self.check_all(transaction, &shards).await;
        fault(&round.findings).map_or(Ok(()), Err)?;
        match verdict(&round.findings) {
            Verdict::Corrupted => Err(CORRUPTED),
            Verdict::Consistent => {
                round.begin = covered(&regions).end().clone();
                if round.begin >= *keys.end() {
                    let kind = c"CheckLocationMetadataComplete";
                    self.mover
                        .mention(Event::new(Severity::Verbose, kind), |event| {
                            self.following(event, keys)
                        });
                }
                Ok(())
            }
        }
    }
}

struct Round {
    begin: Bytes,
    findings: Findings,
    regions: Reading<Vec<Region>>,
    book: Reading<TagBook>,
    retries: i32,
}
