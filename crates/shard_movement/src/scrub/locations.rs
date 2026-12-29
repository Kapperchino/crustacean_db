use std::{collections::BTreeMap, ffi::CStr, iter};

use bytes::Bytes;
use crustacean_core::{key::KeyRange, version::Version};
use crustacean_runtime::{
    assertion::asserting,
    event::{Event, Length, Repetition, Severity},
    fault::Fault,
    host::{Host, Setting},
};
use futures::future::try_join_all;

use crate::{
    database::{Blank, Database, Dialect, Privilege, Transaction},
    identity::Id,
    partition::span,
    reasons::{AUDIT_CANCELLED, AUDIT_FAILED, AUDIT_MISMATCH, AUDIT_OUTDATED},
    reports::{spell_range, spell_ranges},
    scrub::{
        comparison::{Mismatch, coalesced, overlap},
        errand::{Errand, is_cancelled},
        office::{Census, Holding, Office, Property, TransactionOf, archive, deeds},
        record::{Engine, Phase, Record},
        stored::Stored,
        subject::Sphere,
        throttle::Throttle,
    },
};

type Claims = BTreeMap<Id, Vec<KeyRange>>;

struct View {
    claimed: KeyRange,
    version: Version,
    by_keys: Claims,
    by_servers: Claims,
}

#[derive(Default)]
struct Statistics {
    keys: usize,
    servers: usize,
    waited: f64,
    last_wait: f64,
}

struct Inspection {
    keys: KeyRange,
    begin: Bytes,
    read_bytes: i64,
    statistics: Statistics,
}

struct Sides {
    by_keys: KeyRange,
    by_servers: KeyRange,
}

struct Complaint {
    message: String,
    sides: Option<Sides>,
}

fn count_ranges(claims: &Claims) -> usize {
    claims.values().map(Vec::len).sum()
}

fn report_comparison(host: &impl Host, left: &[KeyRange], right: &[KeyRange]) {
    let kinds: &[&CStr] = match (left, right) {
        ([], _) | (_, []) => &[],
        _ => &[
            c"AuditUtilRangesSameBeforeSort",
            c"AuditUtilRangesSameAfterSort",
        ],
    };
    kinds.iter().for_each(|kind| {
        host.mention(Event::new(Severity::Verbose, kind).unnamed(), |event| {
            event
                .detail(c"RangesA", spell_ranges(left))
                .detail(c"Rangesb", spell_ranges(right))
        });
    });
}

fn or_nothing(keys: Option<KeyRange>) -> KeyRange {
    keys.unwrap_or_else(|| span(&Bytes::new(), &Bytes::new()))
}

impl View {
    fn absent(&self, server: Id, [here, there]: [&str; 2]) -> Complaint {
        let claimed = spell_range(&self.claimed);
        Complaint {
            message: format!(
                "KeyServers and serverKeys mismatch: Some key {here}({claimed}, {claimed}) exists on Server({server}) in {there}"
            ),
            sides: None,
        }
    }

    fn mismatched(&self, host: &impl Host, server: Id, keys: &[KeyRange]) -> Option<Complaint> {
        let owned = self.by_servers.get(&server).map_or(&[][..], Vec::as_slice);
        report_comparison(host, keys, owned);
        Mismatch::find(keys, owned).map(|Mismatch { left, right }| {
            let sides = Sides {
                by_keys: or_nothing(left),
                by_servers: or_nothing(right),
            };
            Complaint {
                message: format!(
                    "KeyServers and serverKeys mismatch on Server({server}): KeyServer: {}; ServerKey: {}",
                    spell_range(&sides.by_keys),
                    spell_range(&sides.by_servers)
                ),
                sides: Some(sides),
            }
        })
    }

    fn complaints(&self, host: &impl Host) -> impl Iterator<Item = Complaint> {
        let by_keys = self.by_keys.iter().flat_map(move |(server, keys)| {
            let missing = (!self.by_servers.contains_key(server))
                .then(|| self.absent(*server, ["in range", "KeyServers but not ServerKeys"]));
            let mismatched =
                iter::once_with(move || self.mismatched(host, *server, keys)).flatten();
            missing.into_iter().chain(mismatched)
        });
        let strays = self.by_servers.keys();
        let strays = strays
            .filter(|server| !self.by_keys.contains_key(server))
            .map(|server| self.absent(*server, ["of range", "ServerKeys but not KeyServers"]));
        by_keys.chain(strays)
    }
}

pub struct LocationSurvey<O: Office>(pub Errand<O>);

impl<O: Office> Clone for LocationSurvey<O> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}

impl<O: Office> LocationSurvey<O> {
    pub async fn dispatch(self, keys: KeyRange) -> Result<(), Fault> {
        let Self(errand) = &self;
        let event = |kind| errand.event(Severity::Info, kind);
        errand
            .office
            .report(event(c"DDdispatchAuditLocationMetadataBegin"));
        let dispatched = self.divide(&keys).await.map(|issued| {
            errand.office.report(
                event(c"DDdispatchAuditLocationMetadataEnd").detail(c"IssuedDoAuditCount", issued),
            );
        });
        errand.conclude_dispatch(dispatched, c"DDdispatchAuditLocationMetadataError")
    }

    async fn divide(&self, keys: &KeyRange) -> Result<i64, Fault> {
        let Self(errand) = self;
        let (office, audit) = (&errand.office, &errand.audit);
        let (mut issued, mut rest) = (0, keys.clone());
        while !rest.is_empty() {
            let stretches = archive(office)
                .progress(audit.record.subject(), Sphere::Everywhere, &rest)
                .await?;
            let covered = stretches.last().expect("progress covers some keys");
            let next = rest.since(covered.keys.end());
            let event = Event::info(c"DDdispatchAuditLocationMetadataDispatch");
            let event = errand.identified(event).detail(c"CurrentRange", &rest);
            office.report(
                errand
                    .typed(event)
                    .detail(c"NextBegin", covered.keys.end())
                    .detail(c"RangeEnd", keys.end()),
            );
            for stretch in &stretches {
                if let Some(keys) = audit.unexamined(stretch) {
                    errand.take_budget("dispatchAuditLocationMetadata").await?;
                    issued += 1;
                    audit.crew.add(self.clone().inspect(keys));
                }
            }
            errand.rest().await?;
            rest = next;
        }
        Ok(issued)
    }

    async fn inspect(self, keys: KeyRange) -> Result<(), Fault> {
        self.0.office.database().spend(Blank::Transaction);
        let Self(errand) = &self;
        let audit = &errand.audit;
        errand
            .office
            .report(self.about(Event::info(c"DDDoAuditLocationMetadataBegin"), &keys));
        match asserting(self.compare_all(&keys)).await {
            Ok(()) => {
                errand.give_back_budget("doAuditLocationMetadata");
                Ok(())
            }
            Err(fault) if is_cancelled(fault) => Err(fault),
            Err(fault) => {
                let failed = Event::info(c"DDDoAuditLocationMetadataFailed");
                errand
                    .office
                    .report(self.about(failed, &keys).because(fault));
                errand.give_back_budget("doAuditLocationMetadataFailed");
                match fault.code {
                    AUDIT_MISMATCH | AUDIT_CANCELLED | AUDIT_OUTDATED => Err(fault),
                    _ if errand.is_exhausted() => Err(Fault::genuine(AUDIT_FAILED)),
                    _ => {
                        audit.count_retry();
                        audit.crew.add(self.clone().dispatch(keys));
                        Ok(())
                    }
                }
            }
        }
    }

    fn about(&self, event: Event, keys: &KeyRange) -> Event {
        event
            .detail(c"AuditId", self.0.audit.record.id)
            .detail(c"AuditRange", keys)
    }

    fn flaw(&self, keys: &KeyRange) -> Event {
        let event = Event::error(c"DDDoAuditLocationMetadataError").limited_to(Length::Unlimited);
        self.about(event, keys)
    }

    async fn compare_all(&self, keys: &KeyRange) -> Result<(), Fault> {
        let office = &self.0.office;
        let transaction = office.database().begin_untraced(Dialect::Native);
        let throttle = Throttle::new(office.clone(), office.rules().bytes_per_second);
        let mut inspection = Inspection {
            keys: keys.clone(),
            begin: keys.begin().clone(),
            read_bytes: 0,
            statistics: Statistics::default(),
        };
        while inspection.begin < keys.end() {
            match self.compare(&transaction, &mut inspection).await {
                Ok(()) => {}
                Err(fault) => transaction.recover(fault).await?,
            }
            if inspection.begin < keys.end() {
                let before = office.now();
                if let Some(wait) = throttle.spend(inspection.read_bytes) {
                    wait.await?;
                }
                let statistics = &mut inspection.statistics;
                statistics.last_wait = office.now() - before;
                statistics.waited += statistics.last_wait;
            }
        }
        Ok(())
    }

    async fn compare(
        &self,
        transaction: &TransactionOf<O>,
        inspection: &mut Inspection,
    ) -> Result<(), Fault> {
        let Self(errand) = self;
        let office = &errand.office;
        inspection.read_bytes = 0;
        let rest = inspection.keys.since(&inspection.begin);
        transaction.claim(Privilege::ReadSystemKeys);
        transaction.claim(Privilege::ChangeLockedDatabase);
        let view = self
            .view(transaction, &rest, &mut inspection.read_bytes)
            .await?;
        let complaints = view.complaints(office).inspect(|complaint| {
            let event = self
                .flaw(&inspection.keys)
                .detail(c"ClaimRange", &view.claimed)
                .detail(c"ErrorMessage", complaint.message.clone());
            office.report(match &complaint.sides {
                None => event,
                Some(sides) => event
                    .detail(c"MismatchedRangeByKeyServer", &sides.by_keys)
                    .detail(c"MismatchedRangeByServerKey", &sides.by_servers),
            });
        });
        let count = complaints.count();
        inspection.statistics.keys += count_ranges(&view.by_keys);
        inspection.statistics.servers += count_ranges(&view.by_servers);
        self.report_statistics(inspection, &view);
        match count {
            0 => self.approve(inspection, &view).await,
            count => self.object(inspection, &view, count).await,
        }
    }

    async fn view(
        &self,
        transaction: &TransactionOf<O>,
        keys: &KeyRange,
        read_bytes: &mut i64,
    ) -> Result<View, Fault> {
        let office = &self.0.office;
        let deeds = deeds(office, transaction);
        let Census { extent, holdings } = deeds.census(office.id(), keys).await?;
        *read_bytes += extent.bytes;
        let readings = holdings
            .iter()
            .map(|holding| deeds.property(holding.server, keys));
        let properties = try_join_all(readings.collect::<Vec<_>>()).await?;
        let mut claimed = extent.keys.clone();
        for Property {
            extent: seen,
            holding,
        } in &properties
        {
            let kind = c"DDDoAuditLocationMetadataGetClaimRange";
            office.mention(Event::new(Severity::Verbose, kind), |event| {
                event
                    .detail(c"ServerId", holding.server)
                    .detail(c"ServerKeyCompleteRange", &seen.keys)
                    .detail(c"CurrentClaimRange", &claimed)
            });
            let shared = overlap(&seen.keys, &claimed);
            let aligned = seen.keys.begin() == claimed.begin() && !shared.is_empty();
            match aligned && seen.version == extent.version {
                false => {
                    let severity = match office.setting() {
                        Setting::Simulated => Severity::Error,
                        Setting::Real => Severity::Alarm,
                    };
                    office.report(
                        Event::new(severity, c"DDDoAuditLocationMetadataReadCheckWrong")
                            .detail(c"ServerKeyCompleteRangeBegin", seen.keys.begin())
                            .detail(c"ClaimRangeBegin", claimed.begin())
                            .detail(c"OverlappingRange", &shared)
                            .detail(c"ReadAtVersion", extent.version.0)
                            .detail(c"ServerKeyResReadAtVersion", seen.version.0),
                    );
                    Err(Fault::genuine(AUDIT_CANCELLED))?;
                }
                true => claimed = shared,
            }
            *read_bytes += seen.bytes;
        }
        let by_servers = self.claims(
            c"DDDoAuditLocationMetadataAddToServerKeyMap",
            properties.into_iter().map(|property| property.holding),
            &claimed,
        );
        let merged = holdings.into_iter().map(|holding| Holding {
            keys: coalesced(holding.keys),
            ..holding
        });
        let by_keys = self.claims(
            c"DDDoAuditLocationMetadataAddToKeyServerMap",
            merged,
            &claimed,
        );
        Ok(View {
            by_keys,
            by_servers,
            version: extent.version,
            claimed,
        })
    }

    fn claims(
        &self,
        kind: &'static CStr,
        holdings: impl IntoIterator<Item = Holding>,
        claimed: &KeyRange,
    ) -> Claims {
        let share = |server: Id, raw: &KeyRange| {
            let shared = overlap(raw, claimed);
            (!shared.is_empty()).then(|| {
                self.0
                    .office
                    .mention(Event::new(Severity::Verbose, kind), |event| {
                        event
                            .detail(c"RawRange", raw)
                            .detail(c"ClaimRange", claimed)
                            .detail(c"Range", &shared)
                            .detail(c"SSID", server)
                    });
                shared
            })
        };
        holdings
            .into_iter()
            .map(|Holding { server, keys }| {
                let shared = keys.iter().filter_map(|raw| share(server, raw));
                (server, shared.collect::<Vec<_>>())
            })
            .filter(|(_, keys)| !keys.is_empty())
            .collect()
    }

    fn report_statistics(&self, inspection: &Inspection, view: &View) {
        let Inspection {
            keys, statistics, ..
        } = inspection;
        let current = count_ranges(&view.by_servers);
        let event = Event::info(c"DDDoAuditLocationMetadataStatistic")
            .repeated(Repetition::OncePerThirtySeconds);
        self.0.office.report(
            self.about(self.0.typed(event), keys)
                .detail(c"CurrentValidatedServerKeysNum", current)
                .detail(c"CurrentValidatedKeyServersNum", current)
                .detail(c"CurrentValidatedInclusiveRange", &view.claimed)
                .detail(c"CumulatedValidatedServerKeysNum", statistics.servers)
                .detail(c"CumulatedValidatedKeyServersNum", statistics.keys)
                .detail(
                    c"CumulatedValidatedInclusiveRange",
                    &span(keys.begin(), view.claimed.end()),
                ),
        );
    }

    async fn note(&self, keys: KeyRange, phase: Phase) -> Result<(), Fault> {
        let Errand { office, audit } = &self.0;
        let progress = Record {
            keys,
            phase,
            owner: office.id(),
            engine: Engine::ANY,
            ..audit.record.clone()
        };
        let progress = Stored::from(&progress);
        archive(office).note(&progress, Sphere::Everywhere).await
    }

    async fn object(
        &self,
        inspection: &Inspection,
        view: &View,
        count: usize,
    ) -> Result<(), Fault> {
        let office = &self.0.office;
        office.report(
            self.flaw(&inspection.keys)
                .detail(c"NumErrors", count)
                .detail(c"Version", view.version.0)
                .detail(c"ClaimRange", &view.claimed),
        );
        self.note(view.claimed.clone(), Phase::Mismatched).await?;
        Err(Fault::genuine(AUDIT_MISMATCH))
    }

    async fn approve(&self, inspection: &mut Inspection, view: &View) -> Result<(), Fault> {
        let office = &self.0.office;
        let keys = &inspection.keys;
        let seen = span(keys.begin(), view.claimed.end());
        self.note(seen.clone(), Phase::Complete).await?;
        let statistics = &inspection.statistics;
        let event = match seen.end() < keys.end() {
            true => {
                let event = Event::info(c"DDDoAuditLocationMetadataPartialDone")
                    .repeated(Repetition::OncePerTenSeconds);
                self.about(event, keys)
                    .detail(c"Version", view.version.0)
                    .detail(c"CompleteRange", &seen)
                    .detail(c"LastRateLimiterWaitTime", statistics.last_wait)
            }
            false => self
                .about(Event::info(c"DDDoAuditLocationMetadataComplete"), keys)
                .detail(c"CompleteRange", &seen)
                .detail(c"NumValidatedServerKeys", statistics.servers)
                .detail(c"NumValidatedKeyServers", statistics.keys),
        };
        office.report(event.detail(c"RateLimiterTotalWaitTime", statistics.waited));
        inspection.begin = seen.end().clone();
        Ok(())
    }
}
