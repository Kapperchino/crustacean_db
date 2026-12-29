use std::ffi::CStr;

use bytes::Bytes;
use crustacean_core::{chained::ChainedMap, key::KeyRange, version::Version};
use crustacean_runtime::{
    event::{Event, Severity},
    fault::Fault,
    host::{Host, Setting},
    witness::witnessed,
};
use futures::{FutureExt, try_join};

use crate::{
    database::{Isolation, Transaction},
    identity::Id,
    keyspace::SERVER_TAGS,
    mover::{everything, read_holding},
    partition::span,
    placement::{Naming, TagBook},
    reasons::AUDIT_CANCELLED,
    region_map::{Portion, Region, RegionMap, Rows, boundaries},
    scrub::office::{Census, Extent, Holding, Property},
};

pub struct Deeds<'a, H: Host, X: Transaction> {
    pub host: &'a H,
    pub transaction: &'a X,
    pub portion: Portion,
}

fn encoded_size(regions: &[Region]) -> i64 {
    let rows = boundaries(regions).into_iter();
    rows.map(|row| (row.key.len() + row.value.len()) as i64)
        .sum()
}

impl<H: Host, X: Transaction> Deeds<'_, H, X> {
    fn verbose(&self, server: Id, kind: &'static CStr, describe: impl FnOnce(Event) -> Event) {
        self.host
            .mention(Event::new(Severity::Verbose, kind).about(server), describe);
    }

    fn extent(
        &self,
        keys: &KeyRange,
        regions: &[Region],
        unversioned: Event,
    ) -> Result<Extent, Fault> {
        let version: Version =
            self.transaction
                .read_version()
                .now_or_never()
                .ok_or_else(|| {
                    self.host.report(unversioned);
                    Fault::genuine(AUDIT_CANCELLED)
                })??;
        let reached: &Bytes = regions
            .last()
            .map_or(keys.begin(), |region| region.keys.end());
        Ok(Extent {
            keys: span(keys.begin(), reached),
            version,
            bytes: encoded_size(regions),
        })
    }

    pub async fn property(&self, server: Id, keys: &KeyRange) -> Result<Property, Fault> {
        let failed = |fault| {
            let event = Event::new(Severity::Debug, c"AuditUtilGetThisServerKeysError");
            let event = event.about(server).because(fault);
            self.host.report(event.detail(c"AduitServerID", server));
        };
        witnessed(failed, self.assigned(server, keys)).await
    }

    async fn assigned(&self, server: Id, keys: &KeyRange) -> Result<Property, Fault> {
        let map = RegionMap::server_keys(server);
        let regions = map.read(self.transaction, keys, self.portion).await?;
        let unversioned = Event::new(Severity::Alarm, c"AuditUtilReadServerKeysGRVError");
        let extent = self.extent(keys, &regions, unversioned.about(server))?;
        let mut owned = Vec::new();
        for region in regions {
            let assignment = read_holding(self.host, &region.value)?;
            let kind = c"AuditUtilGetThisServerKeysFromServerKeysAddToResult";
            self.verbose(server, kind, |event| {
                let is_unassigned = i64::from(region.value.is_empty());
                event
                    .detail(c"ValueIsServerKeysFalse", is_unassigned)
                    .detail(c"ServerHasKey", i64::from(assignment.is_assigned()))
                    .detail(c"Range", &region.keys)
                    .detail(c"AduitServerID", server)
            });
            owned.extend(assignment.is_assigned().then_some(region.keys));
        }
        let kind = c"AuditUtilGetThisServerKeysFromServerKeysEnd";
        self.verbose(server, kind, |event| {
            event
                .detail(c"AduitServerID", server)
                .detail(c"Range", keys)
                .detail(c"ReadAtVersion", extent.version.0)
                .detail(c"CompleteRange", &extent.keys)
                .detail(c"ResultSize", owned.len())
        });
        Ok(Property {
            extent,
            holding: Holding {
                server,
                keys: owned,
            },
        })
    }

    pub async fn census(&self, observer: Id, keys: &KeyRange) -> Result<Census, Fault> {
        let failed = |fault| {
            let kind = c"AuditUtilGetThisServerKeysFromKeyServersError";
            let event = Event::new(Severity::Debug, kind).about(observer);
            let event = event.because(fault);
            self.host.report(event.detail(c"AuditServerId", observer));
        };
        witnessed(failed, self.placed(observer, keys)).await
    }

    async fn placed(&self, observer: Id, keys: &KeyRange) -> Result<Census, Fault> {
        let map = RegionMap::key_servers();
        let tags = everything(SERVER_TAGS, Isolation::Serializable);
        let (regions, tags) = try_join!(map.read(self.transaction, keys, self.portion), async {
            self.transaction.select(&tags).await
        },)?;
        let book = match tags {
            Rows::Complete(rows) => Ok(TagBook::new(Naming::Servers, &rows)),
            Rows::Limited(_) => {
                let severity = match self.host.setting() {
                    Setting::Simulated => Severity::Error,
                    Setting::Real => Severity::Alarm,
                };
                let kind = c"AuditUtilReadKeyServersReadTagError";
                self.host.report(Event::new(severity, kind).about(observer));
                Err(Fault::genuine(AUDIT_CANCELLED))
            }
        }?;
        let unversioned = Event::new(Severity::Alarm, c"AuditUtilReadKeyServersGRVError");
        let extent = self.extent(keys, &regions, unversioned.about(observer))?;
        let mut held: ChainedMap<Id, Vec<KeyRange>> = ChainedMap::default();
        let mut anonymous = 0_i64;
        for region in &regions {
            let placement = book.decode(&region.value)?;
            anonymous += i64::from(placement.source_move == Id::ANONYMOUS_MOVE);
            placement
                .servers()
                .into_iter()
                .for_each(|server| match held.get_mut(&server) {
                    Some(keys) => keys.push(region.keys.clone()),
                    None => {
                        held.insert(server, vec![region.keys.clone()]);
                    }
                });
        }
        self.host.report(
            Event::info(c"AuditUtilGetThisServerKeysFromKeyServersEnd")
                .about(observer)
                .detail(c"Range", keys)
                .detail(c"CompleteRange", &extent.keys)
                .detail(c"AtVersion", extent.version.0)
                .detail(c"ShardsInAnonymousPhysicalShardCount", anonymous)
                .detail(c"TotalShardsCount", regions.len()),
        );
        let holdings = held.iter().map(|(server, keys)| Holding {
            server: *server,
            keys: keys.clone(),
        });
        Ok(Census {
            extent,
            holdings: holdings.collect(),
        })
    }
}
