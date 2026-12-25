use std::{
    collections::{BTreeMap, BTreeSet},
    ffi::CStr,
};

use bytes::Bytes;
use crustacean_runtime::{
    assertion::asserting,
    event::{Event, Severity},
    fault::Fault,
    host::{Host, Operation, Setting},
    priority::Priority,
};
use futures::{
    StreamExt,
    future::{Either, select, try_join_all},
    stream::FuturesUnordered,
};

use crate::{
    database::{Database, Dialect, Isolation, Privilege, Transaction, persist},
    jobs::Job,
    keyspace::{COORDINATORS, SERVER_LIST, USABLE_REGIONS, WRITE_RECOVERY},
    mover::everything,
    reasons::{
        COORDINATOR_SNAPSHOT_FAILED, LOG_SNAPSHOT_FAILED, OPERATION_FAILED, POPS_NOT_HELD,
        POPS_NOT_RELEASED, REQUEST_MAYBE_DELIVERED, STORAGE_SNAPSHOT_FAILED,
    },
    snapshot::{
        cast::{Address, Billing, Cast, Part, Player},
        studio::{Depot, Pops, Snapshot, Staff, Studio, TransactionOf},
    },
};

pub fn about(kind: &'static CStr, snapshot: &Snapshot) -> Event {
    Event::info(kind)
        .detail(c"SnapPayload", &snapshot.payload)
        .detail(c"SnapUID", snapshot.id)
}

fn number_at_start(text: &Bytes) -> i32 {
    let digits = text.iter().take_while(|byte| byte.is_ascii_digit());
    digits.fold(0, |number: i32, digit| {
        number
            .wrapping_mul(10)
            .wrapping_add(i32::from(digit - b'0'))
    })
}

struct Casting<'a, S: Studio> {
    studio: &'a S,
    logs: &'a [S::Log],
    staffed: BTreeMap<Address, S::Worker>,
}

struct Troupe<W> {
    cast: Cast<W>,
    tolerated: i32,
}

impl<S: Studio> Casting<'_, S> {
    fn give_storage(&self, cast: &mut Cast<S::Worker>, depots: &[Depot], regions: i32) -> i32 {
        let home = self.studio.main_datacenter();

        let mut missing = 0;
        depots
            .iter()
            .inspect(|depot| {
                self.studio.report(
                    Event::new(Severity::Debug, c"StorageServerDcIdInfo")
                        .detail(c"Address", depot.address.to_string())
                        .detail(c"ServerLocalityID", datacenter(&depot.datacenter))
                        .detail(c"MasterDcID", datacenter(&home)),
                );
            })
            .filter(|depot| regions == 1 || depot.datacenter == home)
            .for_each(|depot| match self.staffed.get(&depot.address) {
                Some(worker) => cast.give(depot.address, worker, Part::Storage),
                None => {
                    missing += 1;
                    let reason = "Could not find worker for storage server";
                    self.studio.report(
                        Event::new(Severity::Warning, c"GetStorageWorkers")
                            .detail(c"Reason", reason)
                            .detail(c"SS", depot.id),
                    );
                }
            });
        missing
    }

    fn give_logs(&self, cast: &mut Cast<S::Worker>) -> Result<(), Fault> {
        self.logs.iter().try_for_each(|log| {
            let address = self.studio.log_address(log);
            self.studio.report(
                Event::new(Severity::Debug, c"GetStatefulWorkersTlog")
                    .detail(c"Addr", address.to_string()),
            );
            let worker = self.staffed.get(&address).ok_or_else(|| {
                self.studio.report(
                    Event::new(Severity::Warning, c"MissingTlogWorkerInterface")
                        .detail(c"TlogAddress", address.to_string()),
                );
                Fault::genuine(LOG_SNAPSHOT_FAILED)
            })?;
            cast.give(address, worker, Part::Log);
            Ok(())
        })
    }

    fn give_coordinators(
        &self,
        cast: &mut Cast<S::Worker>,
        staff: &[Staff<S::Worker>],
        coordinators: &BTreeSet<Address>,
    ) {
        staff
            .iter()
            .filter(|staff| {
                let mut addresses = [Some(staff.address), staff.other_address]
                    .into_iter()
                    .flatten();
                addresses.any(|address| coordinators.contains(&address))
            })
            .for_each(|staff| {
                let worker = &self.staffed[&staff.address];
                cast.give(staff.address, worker, Part::Coordinator);
            });
    }

    fn give_everyone(&self, cast: &mut Cast<S::Worker>, staff: &[Staff<S::Worker>]) {
        staff.iter().for_each(|staff| {
            let part = staff.calling.part();
            let idle = cast.billing(staff.address) == Billing::Joined;
            part.filter(|_| idle).into_iter().for_each(|part| {
                cast.give(staff.address, &staff.worker, part);
                let kind = match part {
                    Part::Storage => c"SnapUnRecruitedStorageProcess",
                    _ => c"SnapUnRecruitedLogProcess",
                };
                self.studio
                    .report(Event::info(kind).detail(c"ProcessAddress", staff.address.to_string()));
            });
        });
    }

    async fn attempt(
        &mut self,
        transaction: &TransactionOf<S>,
    ) -> Result<Troupe<S::Worker>, Fault> {
        let studio = self.studio;
        let rules = studio.rules();
        transaction.claim(Privilege::ChangeLockedDatabase);
        transaction.claim(Privilege::ReadSystemKeys);
        let team_size = studio.team_size(transaction).await?;
        let listed = transaction
            .select(&everything(SERVER_LIST, Isolation::Serializable))
            .await?;
        let depots: Vec<Depot> = listed
            .complete()
            .iter()
            .map(|row| studio.depot(&row.value))
            .collect::<Result<_, _>>()?;
        let staff = studio.staff().await?;
        let known = staff
            .iter()
            .map(|staff| (staff.address, staff.worker.clone()));
        self.staffed.extend(known);
        let regions = transaction
            .get(&Bytes::from_static(USABLE_REGIONS))
            .await?
            .map_or(1, |regions| number_at_start(&regions));
        let mut cast = Cast::default();
        let missing = self.give_storage(&mut cast, &depots, regions);
        let tolerated = rules.storage_tolerance.min(team_size - 1) - missing;
        match tolerated {
            ..0 => Err(Fault::genuine(STORAGE_SNAPSHOT_FAILED)),
            _ => self.give_logs(&mut cast),
        }?;
        let connection = transaction.get(&Bytes::from_static(COORDINATORS)).await?;
        let connection = connection.ok_or(Fault::genuine(OPERATION_FAILED))?;
        let coordinators = studio.coordinators(&connection).await?;
        self.give_coordinators(&mut cast, &staff, &coordinators.into_iter().collect());
        if rules.everyone.is_on() {
            self.give_everyone(&mut cast, &staff);
        }
        Ok(Troupe { cast, tolerated })
    }

    async fn run(mut self, database: &S::Database) -> Result<Troupe<S::Worker>, Fault> {
        let transaction = database.begin(Dialect::Native);
        let mut outcome = self.attempt(&transaction).await;
        while let Err(fault) = outcome {
            transaction.recover(fault).await?;
            outcome = self.attempt(&transaction).await;
        }
        outcome
    }
}

fn datacenter(name: &Option<Bytes>) -> String {
    let name = name.as_ref();
    name.map_or("[not set]".to_owned(), |name| {
        String::from_utf8_lossy(name).into_owned()
    })
}

async fn capture<S: Studio>(
    studio: S,
    player: Player<S::Worker>,
    part: Part,
    snapshot: Snapshot,
) -> Result<(), Fault> {
    let rules = *studio.rules();
    let mut backoff = rules.first_backoff;
    let mut retries: i64 = 0;
    let mut outcome = studio.capture(&player.worker, part, &snapshot).await;
    while let Err(fault) = outcome {
        studio.report(
            Event::info(c"SnapDataDistributor_ReqError")
                .because(fault)
                .detail(c"Peer", player.address.to_string())
                .detail(c"PeerAddress", player.address.to_string())
                .detail(c"Retry", retries),
        );
        retries += i64::from(fault.code == REQUEST_MAYBE_DELIVERED);
        match fault.code {
            REQUEST_MAYBE_DELIVERED if retries <= rules.retries => {}
            _ => Err(fault)?,
        }
        studio.pause(backoff, Priority::DEFAULT_DELAY).await?;
        backoff *= 2.0;
        outcome = studio.capture(&player.worker, part, &snapshot).await;
    }
    Ok(())
}

struct Shoot<'a, S: Studio> {
    studio: &'a S,
    snapshot: &'a Snapshot,
}

impl<S: Studio> Shoot<'_, S> {
    fn say(&self, kind: &'static CStr) {
        self.studio.report(about(kind, self.snapshot));
    }

    async fn most_of(
        &self,
        players: Vec<Player<S::Worker>>,
        part: Part,
        tolerated: usize,
        failure: Fault,
    ) -> Result<(), Fault> {
        let begun = self.studio.now();
        let jobs: Vec<Job> = players
            .into_iter()
            .map(|player| {
                let (studio, snapshot) = (self.studio.clone(), self.snapshot.clone());
                Job::start(capture(studio, player, part, snapshot))
            })
            .collect();
        let wanted = jobs.len().saturating_sub(tolerated);
        let mut pending: FuturesUnordered<_> = jobs.iter().map(Job::outcome).collect();
        let (mut captured, mut failed) = (0, 0);
        while captured < wanted && failed <= tolerated {
            match pending.next().await.expect("some captures are running") {
                Ok(()) => captured += 1,
                Err(_) => failed += 1,
            }
        }
        match captured >= wanted {
            true => {
                let taken = self.studio.now() - begun;
                let patience = self.studio.pause(taken, Priority::DEFAULT_DELAY);
                let rest = pending.for_each(|_| std::future::ready(()));
                match select(patience, rest).await {
                    Either::Left((waited, _)) => waited,
                    Either::Right(((), _)) => Ok(()),
                }
            }
            false => Err(failure),
        }
    }

    async fn set_pops(&self, logs: &[S::Log], wanted: Pops) -> Result<(), Fault> {
        let (code, meaning) = match wanted {
            Pops::Held => (POPS_NOT_HELD, "Failed to disable tlog pops"),
            Pops::Released => (POPS_NOT_RELEASED, "Failed to enable tlog pops"),
        };
        let changes = logs.iter().map(|log| {
            let change = self.studio.set_pops(log, wanted, self.snapshot.id);
            async move {
                change.await.map_err(|fault| {
                    let peer = self.studio.log_address(log).to_string();
                    self.studio.report(
                        Event::info(c"SnapDataDistributor_ReqError")
                            .because(fault)
                            .detail(c"ConvertedErrorType", meaning)
                            .detail(c"Peer", peer.clone())
                            .detail(c"PeerAddress", peer),
                    );
                    Fault::genuine(code)
                })
            }
        });
        try_join_all(changes).await.map(|_| ())
    }

    fn coordinator_tolerance(&self, coordinators: usize) -> usize {
        let half = coordinators.saturating_sub(1) / 2;
        match self.studio.setting() {
            Setting::Simulated => half,
            Setting::Real => half.min(self.studio.rules().coordinator_tolerance.max(0) as usize),
        }
    }

    async fn run(&self, database: &S::Database) -> Result<(), Fault> {
        let studio = self.studio;
        let logs = studio.logs();
        self.set_pops(&logs, Pops::Held).await?;
        self.say(c"SnapDataDistributor_AfterDisableTLogPop");
        let casting = Casting {
            studio,
            logs: &logs,
            staffed: BTreeMap::new(),
        };
        let storage_failure = Fault::genuine(STORAGE_SNAPSHOT_FAILED);
        let troupe = casting.run(database).await.map_err(|_| storage_failure)?;
        studio.report(
            about(c"SnapDataDistributor_GotStatefulWorkers", self.snapshot)
                .detail(c"StorageFaultTolerance", i64::from(troupe.tolerated)),
        );
        let playing = |part| troupe.cast.playing(part);
        self.most_of(
            playing(Part::Storage),
            Part::Storage,
            troupe.tolerated as usize,
            storage_failure,
        )
        .await?;
        self.say(c"SnapDataDistributor_AfterSnapStorage");
        let log_failure = Fault::genuine(LOG_SNAPSHOT_FAILED);
        self.most_of(playing(Part::Log), Part::Log, 0, log_failure)
            .await?;
        self.say(c"SnapDataDistributor_AfterTLogStorage");
        self.set_pops(&logs, Pops::Released).await?;
        self.say(c"SnapDataDistributor_AfterEnableTLogPops");
        let coordinators = playing(Part::Coordinator);
        let tolerated = self.coordinator_tolerance(coordinators.len());
        let coordinator_failure = Fault::genuine(COORDINATOR_SNAPSHOT_FAILED);
        self.most_of(
            coordinators,
            Part::Coordinator,
            tolerated,
            coordinator_failure,
        )
        .await?;
        self.say(c"SnapDataDistributor_AfterSnapCoords");
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Watch {
    Kept,
    Releasing,
    Over,
}

struct Vigil<S: Studio> {
    studio: S,
    snapshot: Snapshot,
    watch: Watch,
}

impl<S: Studio> Vigil<S> {
    fn exit(&self, fault: Fault) {
        self.studio
            .report(about(c"SnapDataDistributor_SnapReqExit", &self.snapshot).because(fault));
    }

    fn release(&self) -> Vec<Operation<()>> {
        let logs = self.studio.logs();
        logs.iter()
            .map(|log| self.studio.set_pops(log, Pops::Released, self.snapshot.id))
            .collect()
    }

    fn give_up(&self) {
        self.studio
            .report(Event::new(Severity::Debug, c"IgnoreEnableTLogPopFailure"));
    }

    async fn conclude(mut self, outcome: Result<(), Fault>) -> Result<(), Fault> {
        self.watch = Watch::Over;
        if let Err(fault) = outcome {
            self.exit(fault);
        }
        let code = outcome.map_err(|fault| fault.code);
        if let Err(STORAGE_SNAPSHOT_FAILED | LOG_SNAPSHOT_FAILED | POPS_NOT_HELD) = code {
            self.watch = Watch::Releasing;
            let released = try_join_all(self.release()).await;
            self.watch = released.map_or(Watch::Releasing, |_| Watch::Over);
        }
        outcome
    }
}

impl<S: Studio> Drop for Vigil<S> {
    fn drop(&mut self) {
        match self.watch {
            Watch::Over => {}
            Watch::Releasing => self.give_up(),
            Watch::Kept => {
                self.exit(Fault::CANCELLED);
                drop(self.release());
                self.give_up();
            }
        }
    }
}

async fn flag<S: Studio>(
    studio: &S,
    transaction: &TransactionOf<S>,
    snapshot: &Snapshot,
    marking: Marking,
) -> Result<(), Fault> {
    let (attempted, failed) = marking.events();
    persist(transaction, async |transaction| {
        transaction.claim(Privilege::ChangeSystemKeys);
        transaction.claim(Privilege::ChangeLockedDatabase);
        studio.report(about(attempted, snapshot));
        let key = Bytes::from_static(WRITE_RECOVERY);
        match marking {
            Marking::Raised => transaction.set(&key, &Bytes::from_static(b"1")),
            Marking::Lowered => transaction.clear(&crustacean_core::key::KeyRange::single(key)),
        }
        let committed = transaction.commit().await;
        committed.inspect_err(|fault| studio.report(Event::info(failed).because(*fault)))
    })
    .await
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Marking {
    Raised,
    Lowered,
}

impl Marking {
    fn events(self) -> (&'static CStr, &'static CStr) {
        match self {
            Self::Raised => (
                c"SnapDataDistributor_WriteFlagAttempt",
                c"SnapDataDistributor_WriteFlagError",
            ),
            Self::Lowered => (
                c"SnapDataDistributor_ClearFlagAttempt",
                c"SnapDataDistributor_ClearFlagError",
            ),
        }
    }
}

pub async fn shoot<S: Studio>(studio: S, snapshot: Snapshot) -> Result<(), Fault> {
    let database = studio.open_database();
    let transaction = database.begin(Dialect::ReadsItsWrites);
    flag(&studio, &transaction, &snapshot, Marking::Raised).await?;
    studio.report(about(c"SnapDataDistributor_SnapReqEnter", &snapshot));
    let vigil = Vigil {
        studio: studio.clone(),
        snapshot: snapshot.clone(),
        watch: Watch::Kept,
    };
    let work = Shoot {
        studio: &studio,
        snapshot: &snapshot,
    };
    let finished = async {
        work.run(&database).await?;
        transaction.reset();
        flag(&studio, &transaction, &snapshot, Marking::Lowered).await
    };
    let outcome = asserting(finished).await;
    vigil.conclude(outcome).await
}
