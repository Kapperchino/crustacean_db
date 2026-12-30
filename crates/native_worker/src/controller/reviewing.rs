use std::rc::Rc;

use crustacean_cluster_controller::{
    failover::Failover,
    incumbents::{
        Incumbents, Judge, LogPlace, LogSet, MasterStanding, RemoteHealth, Stage, Verdict,
    },
    review::{Agenda, Duty, Review, Timing},
    scene::Patience,
    singletons::{Cabinet, Chair, Holder, Office},
    worker::WorkerId,
};
use crustacean_core::tag::Locality;
use crustacean_knobs::table;
use crustacean_runtime::{
    event::Event,
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
};
use crustacean_wire::{
    domain::Flag,
    interface::{
        database_info::{RecoveryState, ServerDbInfo},
        log_system::{KnownTLog, TLogSet},
    },
    uid::Uid,
};
use futures::{FutureExt, future::pending};

use super::{
    banishment::Banishment,
    cabinet::{
        chairs::{chair, staff},
        seats::Switch,
    },
    court::{Court, Process, attribute},
    hosting::{clear_blob_workers, clear_storage},
    scene::Picture,
};
use crate::voice::Voice;

struct Table {
    court: Rc<Court>,
    voice: Voice,
}

struct Company {
    place: LogPlace,
    logs: Vec<Process>,
    routers: Vec<Process>,
    backups: Vec<Process>,
}

struct Seated {
    office: Office,
    holder: Option<(Process, Uid)>,
    recruit: Option<Uid>,
}

fn known(id: Uid) -> WorkerId {
    WorkerId([id.first, id.second])
}

fn processes(known: &[KnownTLog]) -> Vec<Process> {
    let logs = known.iter().map(|known| known.interface.as_ref());
    logs.map(|log| attribute(&log?.locality, b"processid"))
        .collect()
}

fn company(set: &TLogSet) -> Company {
    let backups = set.backup_workers.iter();
    let backups = backups.map(|known| attribute(&known.interface.as_ref()?.locality, b"processid"));
    Company {
        place: match (set.is_local, set.locality) {
            (Flag::Off, _) => LogPlace::Remote,
            (Flag::On, Locality::SATELLITE) => LogPlace::Satellite,
            (Flag::On, _) => LogPlace::Primary,
        },
        logs: processes(&set.logs),
        routers: processes(&set.log_routers),
        backups: backups.collect(),
    }
}

fn labels(processes: &[Process]) -> Vec<Option<&[u8]>> {
    let processes = processes.iter();
    processes.map(|process| process.as_deref()).collect()
}

fn stage(news: &ServerDbInfo) -> Stage {
    Stage::from(news.recovery_state as i32)
}

impl Table {
    fn offices(&self) -> Vec<Office> {
        let court = &self.court;
        let granules = court.granules.get() == Switch::On;
        let restoring = granules && court.restoring.get() == Switch::On;
        let steady = [
            Office::Ratekeeper,
            Office::DataDistributor,
            Office::ConsistencyScan,
        ];
        let further = [
            granules.then_some(Office::BlobManager),
            restoring.then_some(Office::BlobMigrator),
            court.needs_keys().then_some(Office::EncryptKeyProxy),
        ];
        let further = further.into_iter().flatten();
        steady.into_iter().chain(further).collect()
    }

    fn reshuffle(&self) -> Result<(), Fault> {
        let court = &self.court;
        let news = court.news.get().0;
        let has_master = court.master.borrow().is_some();
        match has_master && news.recovery_state as i32 >= RecoveryState::AcceptingCommits as i32 {
            true => self.reshuffle_among(&news),
            false => Ok(()),
        }
    }

    fn reshuffle_among(&self, news: &ServerDbInfo) -> Result<(), Fault> {
        let court = &self.court;
        let seated = self.offices().into_iter().map(|office| Seated {
            office,
            holder: chair(office)
                .holder(news)
                .map(|holder| (attribute(&holder.locality, b"processid"), holder.id)),
            recruit: court.seats.at(office).recruit.get(),
        });
        let seated: Vec<Seated> = seated.collect();
        let staff = staff(news);
        let picture = Picture::of(court, court.plan.borrow().clone());
        let scene = picture.scene();
        let chairs = seated.iter().map(|seated| Chair {
            office: seated.office,
            holder: seated.holder.as_ref().map(|(process, id)| Holder {
                process: process.as_deref(),
                id: known(*id),
            }),
            recruit: seated.recruit.map(known),
        });
        let cabinet = Cabinet {
            scene: &scene,
            staff: labels(&staff),
            chairs: chairs.collect(),
        };
        cabinet.reshuffle(|office| chair(office).recall(court))?;
        Ok(())
    }

    fn relieve_stall(&self) -> Result<(), Fault> {
        let court = &self.court;
        match court.stalled.get() {
            Flag::Off => Ok(()),
            Flag::On => {
                let picture = Picture::of(court, court.plan.borrow().clone());
                let scene = picture.scene();
                let failover = Failover { scene: &scene };
                failover.relieve_stall(stage(&court.news.get().0), &[])?;
                Ok(())
            }
        }
    }

    fn verdict(&self) -> Result<Verdict, Fault> {
        let court = &self.court;
        let news = court.news.get().0;
        let plan = court.plan.borrow().clone();
        let banned = Banishment::declared(&self.voice, &plan);
        let master = attribute(&news.master.locality, b"processid");
        let contact = court.host().place(&news.master.wait_failure).contact;
        let companies: Vec<Company> = news.log_system.log_sets.iter().map(company).collect();
        let commit_proxies = news.client.commit_proxies.iter();
        let grv_proxies = news.client.grv_proxies.iter();
        let resolvers = news.resolvers.iter();
        let resolvers: Vec<Process> = resolvers
            .map(|resolver| attribute(&resolver.locality, b"processid"))
            .collect();
        let incumbents = Incumbents {
            stage: stage(&news),
            master: master.as_deref(),
            master_standing: match banned.names_worker(&contact, &news.master.locality) {
                true => MasterStanding::Excluded,
                false => MasterStanding::Welcome,
            },
            log_sets: companies
                .iter()
                .map(|company| LogSet {
                    place: company.place,
                    policy: None,
                    logs: labels(&company.logs),
                    routers: labels(&company.routers),
                    backups: labels(&company.backups),
                })
                .collect(),
            commit_proxies: commit_proxies
                .map(|proxy| proxy.process_id.as_deref())
                .collect(),
            grv_proxies: grv_proxies
                .map(|proxy| proxy.process_id.as_deref())
                .collect(),
            resolvers: labels(&resolvers),
            remote_health: RemoteHealth::Healthy,
        };
        let picture = Picture::of(court, plan);
        let scene = picture.scene();
        Ok(Judge { scene: &scene }.judge(&incumbents, &[])?)
    }

    fn judge(&self) -> Result<(), Fault> {
        if self.verdict()? == Verdict::Better {
            let master = self.court.news.get().0.master.get_commit_version();
            let killed = Event::info(c"MasterRegistrationKill");
            self.voice
                .report(killed.detail(c"MasterId", master.endpoint.token.abbreviated()));
            self.court.deposing.fire();
        }
        Ok(())
    }
}

impl Agenda for Table {
    type Host = Voice;

    fn host(&self) -> &Voice {
        &self.voice
    }

    fn last_recruitment(&self) -> f64 {
        self.court.last_recruitment.get()
    }

    fn patience(&self) -> Patience {
        self.court.patience()
    }

    fn good_time(&self) -> Operation<()> {
        let left = self.court.settles_in();
        left.map_or(pending().boxed_local(), |seconds| {
            self.voice.pause(seconds, Priority::LOW)
        })
    }

    fn perform(&self, duty: Duty) -> Result<(), Fault> {
        match (duty, self.court.granules.get()) {
            (Duty::Transactions, _) => {
                self.court.reviewing.fire();
                Ok(())
            }
            (Duty::Storage, _) => clear_storage(&self.court),
            (Duty::BlobWorkers, Switch::On) => clear_blob_workers(&self.court),
            (Duty::BlobWorkers, Switch::Off) | (Duty::Remote, _) => Ok(()),
            (Duty::Singletons, _) => self.reshuffle(),
            (Duty::Stall, _) => self.relieve_stall(),
            (Duty::Master, _) => self.judge(),
        }
    }
}

pub async fn review(court: Rc<Court>) -> Result<(), Fault> {
    let voice = court.voice();
    let knobs = court.household.knobs.clone();
    let review = Review {
        agenda: Table { court, voice },
        timing: Timing {
            interval: knobs.get(&table::CHECK_OUTSTANDING_INTERVAL),
            quiet: knobs.get(&table::SINGLETON_RECRUIT_BME_DELAY),
        },
        duties: Duty::LOCAL,
    };
    review.hold().await
}
