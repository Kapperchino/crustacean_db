use crustacean_core::{error::ErrorCode, key::KeyRange, version::Version};
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
};
use futures::{FutureExt, future::LocalBoxFuture};

use crate::audit::{
    Admission, Audit, Desk, Finding, Mismatch, Pace, Progress, inspect, joined, overlap, within,
};

const CATCH_UP: f64 = 30.0;
const BEFORE_REREAD: f64 = 0.5;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Holdings {
    pub complete: KeyRange,
    pub version: Version,
    pub ranges: Vec<KeyRange>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum Oddity {
    AlreadyRunning,
    LocalVersion,
    MetadataVersions,
    NoOverlap,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Tracking {
    Idle,
    Busy,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[repr(C)]
pub struct Count {
    pub local_shards: i64,
    pub server_keys: i64,
}

pub trait ShardDesk: Desk {
    fn tracking(&self) -> Tracking;
    fn start_tracking(&self, version: Version);
    fn stop_tracking(&self);
    fn version(&self) -> Version;
    fn caught_up(&self, version: Version, seconds: f64) -> Operation<()>;
    fn local_shards(&self, range: &KeyRange) -> Result<Holdings, Fault>;
    fn server_keys(&self) -> Holdings;
    fn key_servers(&self) -> Holdings;
    fn read_bytes(&self) -> i64;
    fn most_rereads(&self) -> i32;
    fn assignments(&self, since: Version, until: Version) -> usize;
    fn report_oddity(&self, oddity: Oddity);
    fn report_slow(&self, version: Version);
    fn report_read(&self, claim: &KeyRange, version: Version);
    fn report_count(&self, claim: &KeyRange, current: Count, total: Count);
    fn report_orphans(&self, claim: &KeyRange, ranges: &[KeyRange]);
    fn report_key_servers(&self, claim: &KeyRange, mismatch: &Mismatch);
    fn report_local(&self, claim: &KeyRange, mismatch: &Mismatch);
    fn report_shards_complete(&self, claim: &KeyRange, count: Count, pace: Pace, elapsed: f64);
}

struct ShardAudit<D> {
    desk: D,
    rest: KeyRange,
    rereads: i32,
    bytes: i64,
    count: Count,
    reason: &'static str,
}

struct Awaited<'a, D: ShardDesk> {
    desk: &'a D,
    version: Version,
    state: Waiting,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Waiting {
    Pending,
    Done,
}

impl<D: ShardDesk> Drop for Awaited<'_, D> {
    fn drop(&mut self) {
        if self.state == Waiting::Pending {
            self.desk.report_slow(self.version);
            self.desk.stop_tracking();
        }
    }
}

async fn caught_up<D: ShardDesk>(desk: &D, version: Version) -> Result<(), Fault> {
    let mut awaited = Awaited {
        desk,
        version,
        state: Waiting::Pending,
    };
    let outcome = desk.caught_up(version, CATCH_UP).await;
    awaited.state = Waiting::Done;
    outcome.inspect_err(|_| desk.report_slow(version))
}

impl<D: ShardDesk> ShardAudit<D> {
    fn failed(&mut self, reason: &'static str) -> Fault {
        self.reason = reason;
        Fault::genuine(ErrorCode::AUDIT_STORAGE_FAILED)
    }

    fn odd(&self, oddity: Oddity) -> Fault {
        self.desk.report_oddity(oddity);
        Fault::genuine(ErrorCode::AUDIT_STORAGE_CANCELLED)
    }

    async fn read(&mut self, local: &Holdings) -> Result<(Holdings, Holdings), Fault> {
        self.desk.read(&local.complete).await?;
        self.bytes = self.desk.read_bytes();
        while self.desk.server_keys().version < local.version {
            if self.rereads >= self.desk.most_rereads() {
                Err(self.failed("Read serverKeys retry count exceeds the max"))?;
            }
            self.desk.throttle(self.bytes).await?;
            self.rereads += 1;
            self.desk
                .host()
                .pause(BEFORE_REREAD, Priority::DEFAULT_DELAY)
                .await?;
            self.desk.restart();
            self.desk.read(&local.complete).await?;
            self.bytes = self.desk.read_bytes();
        }
        Ok((self.desk.server_keys(), self.desk.key_servers()))
    }

    fn compare(
        &self,
        claim: &KeyRange,
        server: &[KeyRange],
        shards: &[KeyRange],
        keys: Vec<KeyRange>,
    ) -> Finding {
        let foreign = match (keys.is_empty(), server.is_empty()) {
            (true, false) => {
                self.desk.report_orphans(claim, server);
                None
            }
            (true, true) => None,
            (false, _) => Mismatch::find(server.to_vec(), keys)
                .inspect(|mismatch| self.desk.report_key_servers(claim, mismatch)),
        };
        let local = Mismatch::find(server.to_vec(), shards.to_vec())
            .inspect(|mismatch| self.desk.report_local(claim, mismatch));
        foreign
            .or(local)
            .map_or(Finding::Agreement, |_| Finding::Corruption)
    }

    async fn settle(
        &mut self,
        claim: KeyRange,
        finding: Finding,
        pace: Pace,
        since: f64,
    ) -> Result<Progress, Fault> {
        match finding {
            Finding::Corruption => {
                self.desk.persist(finding, &claim).await?;
                self.desk.refuse(ErrorCode::AUDIT_STORAGE_ERROR);
                Ok(Progress::Finished)
            }
            Finding::Agreement => {
                let range = self.desk.range();
                self.desk
                    .persist(finding, &range.until(claim.end()))
                    .await?;
                if claim.end() < range.end() {
                    self.desk.report_partial(&claim, pace);
                    self.rest = range.since(claim.end());
                    Ok(Progress::Partial)
                } else {
                    self.desk.accept();
                    let elapsed = self.desk.host().now() - since;
                    self.desk
                        .report_shards_complete(&claim, self.count, pace, elapsed);
                    Ok(Progress::Finished)
                }
            }
        }
    }

    async fn try_round(&mut self, pace: Pace, since: f64) -> Result<Progress, Fault> {
        if self.desk.version() == Version(0) {
            Err(self.failed("SS version is 0"))?;
        }
        let local = self.desk.local_shards(&self.rest)?;
        if local.version != self.desk.version() {
            Err(self.odd(Oddity::LocalVersion))?;
        }
        self.desk.start_tracking(local.version);
        let (server, keys) = self.read(&local).await?;
        if keys.version != server.version {
            Err(self.odd(Oddity::MetadataVersions))?;
        }
        if caught_up(&self.desk, server.version).await.is_err() {
            Err(self.failed("SS version takes long time to catch up with serverKeyReadAtVersion"))?;
        }
        self.desk.stop_tracking();
        if self.desk.assignments(local.version, server.version) > 0 {
            Err(self.failed("Shard assignment history is not empty"))?;
        }
        let claim = overlap(&overlap(&self.rest, &server.complete), &keys.complete);
        if claim.is_empty() {
            Err(self.odd(Oddity::NoOverlap))?;
        }
        let shards = within(&local.ranges, &claim);
        let assigned = within(&server.ranges, &claim);
        let mapped = within(&joined(keys.ranges), &claim);
        self.desk.report_read(&claim, server.version);
        let current = Count {
            local_shards: shards.len() as i64,
            server_keys: assigned.len() as i64,
        };
        self.count.local_shards += current.local_shards;
        self.count.server_keys += current.server_keys;
        self.desk.report_count(&claim, current, self.count);
        let finding = self.compare(&claim, &assigned, &shards, mapped);
        self.settle(claim, finding, pace, since).await
    }
}

impl<D: ShardDesk> Audit for ShardAudit<D> {
    type Desk = D;

    fn desk(&self) -> &D {
        &self.desk
    }

    fn admit(&self) -> Admission {
        match self.desk.tracking() {
            Tracking::Idle => Admission::Admitted,
            Tracking::Busy => {
                self.desk.refuse(ErrorCode::AUDIT_STORAGE_CANCELLED);
                self.desk.report_oddity(Oddity::AlreadyRunning);
                Admission::Refused
            }
        }
    }

    fn round(&mut self, pace: Pace, since: f64) -> LocalBoxFuture<'_, Result<Progress, Fault>> {
        self.try_round(pace, since).boxed_local()
    }

    fn abandon_round(&mut self) {
        self.desk.stop_tracking();
    }

    fn bytes(&self) -> i64 {
        self.bytes
    }

    fn close_round(&mut self) {}

    fn reason(&self) -> &'static str {
        self.reason
    }

    fn close(&mut self) {
        self.desk.stop_tracking();
    }
}

pub async fn audit_shard(desk: impl ShardDesk) -> Result<(), Fault> {
    let rest = desk.range();
    inspect(ShardAudit {
        desk,
        rest,
        rereads: 0,
        bytes: 0,
        count: Count::default(),
        reason: "",
    })
    .await
}
