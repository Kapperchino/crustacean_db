use std::collections::BTreeSet;

use crustacean_core::{
    tag::{Locality, Tag},
    version::Version,
};
use crustacean_runtime::{
    event::Event,
    fault::Fault,
    host::{Host, Setting},
};

use crate::history::Uid;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
#[repr(transparent)]
pub struct Epoch(pub u64);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Era {
    pub epoch: Epoch,
    pub begin: Version,
    pub end: Version,
    pub recover_at: Version,
    pub backup_workers: usize,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Milestones {
    pub recovered: Version,
    pub remote_recovered: Version,
    pub oldest_backup: Epoch,
}

impl Milestones {
    fn oldest_recovery(&self) -> Version {
        self.recovered.min(self.remote_recovered)
    }

    fn passed(&self, era: &Era) -> bool {
        era.recover_at < self.oldest_recovery() && era.epoch < self.oldest_backup
    }

    pub fn needed(&self, host: &impl Host, eras: &[Era]) -> Result<usize, Fault> {
        host.report(
            Event::info(c"ToCoreStateOldestGenerationRecoverAtVersion")
                .unnamed()
                .detail(c"RecoveredVersion", self.recovered.0)
                .detail(c"RemoteRecoveredVersion", self.remote_recovered.0)
                .detail(c"OldestBackupEpoch", self.oldest_backup.0 as i64),
        );
        match eras.iter().position(|era| self.passed(era)) {
            None => Ok(eras.len()),
            Some(first) => {
                match host.setting() {
                    Setting::Real => {}
                    Setting::Simulated => self.examine(host, eras, first)?,
                }
                eras.iter()
                    .enumerate()
                    .skip(first)
                    .for_each(|(index, era)| host.report(era.farewell(index)));
                Ok(first)
            }
        }
    }

    fn examine(&self, host: &impl Host, eras: &[Era], first: usize) -> Result<(), Fault> {
        eras.iter().enumerate().for_each(|(index, era)| {
            host.report(
                Event::info(c"AllOldGenerations")
                    .unnamed()
                    .detail(c"Index", index)
                    .detail(c"Purge", first + 1)
                    .detail(c"Begin", era.begin.0)
                    .detail(c"RecoverAt", era.recover_at.0),
            );
        });
        let backed_up = eras[first].backup_workers > 0;
        let older = &eras[first + 1..];
        let recovered = older
            .iter()
            .all(|era| era.recover_at < self.oldest_recovery());
        let released = !backed_up || older.iter().all(|era| era.epoch < self.oldest_backup);
        match (recovered, released) {
            (true, true) => Ok(()),
            (false, _) => Err(Fault::violated(
                "generations before a recovered one are recovered",
            )),
            (true, false) => Err(Fault::violated(
                "generations before a released one are released",
            )),
        }
    }
}

impl Era {
    fn farewell(&self, index: usize) -> Event {
        Event::info(c"PurgeOldTLogGeneration")
            .unnamed()
            .detail(c"Begin", self.begin.0)
            .detail(c"End", self.end.0)
            .detail(c"Epoch", self.epoch.0 as i64)
            .detail(c"RecoverAt", self.recover_at.0)
            .detail(c"Index", index)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Recruit {
    pub worker: Uid,
    pub epoch: Epoch,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Muster {
    pub places: Vec<Option<Epoch>>,
    pub dismissed: BTreeSet<Uid>,
    pub oldest: Epoch,
}

pub fn muster_backup_workers(
    host: &impl Host,
    current: Epoch,
    recruits: &[Recruit],
    dismissed: BTreeSet<Uid>,
) -> Muster {
    let nobody = Muster {
        places: Vec::new(),
        dismissed,
        oldest: current,
    };
    let muster = recruits.iter().fold(nobody, |mut muster, recruit| {
        let place = match muster.dismissed.remove(&recruit.worker) {
            true => None,
            false => {
                host.report(
                    Event::info(c"AddBackupWorker")
                        .detail(c"Epoch", recruit.epoch.0 as i64)
                        .detail(c"BackupWorkerID", recruit.worker.abbreviated()),
                );
                muster.oldest = muster.oldest.min(recruit.epoch);
                Some(recruit.epoch)
            }
        };
        muster.places.push(place);
        muster
    });
    let event = Event::info(c"SetOldestBackupEpoch");
    host.report(event.detail(c"Epoch", muster.oldest.0 as i64));
    muster
}

pub fn oldest_backed_up(current: Epoch, eras: &[Era]) -> Epoch {
    eras.iter()
        .filter(|era| era.backup_workers > 0)
        .map(|era| era.epoch)
        .fold(current, Epoch::min)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Popper {
    LogRouter,
    BackupWorker,
    Other,
}

impl Popper {
    pub fn shared_tag(self, tag: Tag) -> Tag {
        let locality = match (tag.locality, self) {
            (Locality::LOG_ROUTER, Self::LogRouter) => Locality::LOG_ROUTER_MAPPED,
            (Locality::LOG_ROUTER, Self::BackupWorker) => Locality::BACKUP,
            (locality, _) => locality,
        };
        Tag { locality, ..tag }
    }
}
