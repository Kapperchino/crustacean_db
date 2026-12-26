use std::{cell::Cell, rc::Rc, time::Duration};

use crustacean_core::{error::ErrorCode, version::Version};
use crustacean_runtime::{
    assertion::asserting,
    event::{Event, Repetition, Severity},
    eventual::Eventual,
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
};
use futures::{FutureExt, select_biased};

use crate::{
    fitness::{Ban, Calling, Case, Fate, Fitness, Recovery, Rivalry, Verdict},
    roster::ServerId,
    stores::{Clerk, keep_record},
    tracker::Answer,
    vitals::{Health, Vitals, monitor},
};

#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Neighbour {
    pub server: ServerId,
    pub shards: usize,
    pub failed: Answer,
    pub undesired: Answer,
}

#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Aptitude {
    pub fitness: i32,
    pub optimal_teams: i32,
    pub unfit: Answer,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Listing {
    pub ban: Ban,
    pub address: String,
}

#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Arrival {
    pub token: ServerId,
    pub last_token: ServerId,
    pub address_changed: Answer,
    pub locality_changed: Answer,
    pub zone_changed: Answer,
}

#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Prospects {
    pub teams: usize,
    pub last_build_failed: Answer,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Stores {
    pub held: String,
    pub configured: String,
}

pub trait Ward: 'static {
    type Host: Host;
    type Vitals: Vitals;
    type Clerk: Clerk;

    fn host(&self) -> &Self::Host;
    fn vitals(&self) -> Self::Vitals;
    fn clerk(&self) -> Self::Clerk;
    fn server(&self) -> ServerId;
    fn calling(&self) -> Calling;
    fn primary(&self) -> Answer;
    fn measured(&self) -> Operation<()>;
    fn desired_teams(&self) -> usize;
    fn is_lagging(&self) -> Answer;
    fn is_local(&self) -> Answer;
    fn is_well_placed(&self) -> Answer;
    fn is_store_due(&self) -> Answer;
    fn address(&self) -> String;
    fn process(&self) -> String;
    fn shards(&self) -> usize;
    fn neighbours(&self) -> Vec<Neighbour>;
    fn rouse(&self, servers: &[ServerId]);
    fn aptitude(&self) -> Aptitude;
    fn listings(&self) -> Vec<Listing>;
    fn wiggling(&self) -> Option<ServerId>;
    fn expect_nothing(&self);
    fn expect_neighbour(&self, server: ServerId);
    fn expect_optimal_teams(&self);
    fn expect_listings(&self);
    fn expected(&self) -> Operation<()>;
    fn is_enabled(&self) -> Answer;
    fn expel(&self);
    fn recruit_again(&self);
    fn want_teams(&self);
    fn build_again(&self);
    fn prospects(&self) -> Prospects;
    fn released(&self) -> Operation<()>;
    fn finish_update(&self);
    fn remove(&self) -> Operation<()>;
    fn depart(&self);
    fn moved(&self) -> Operation<()>;
    fn arrival(&self) -> Arrival;
    fn adopt(&self);
    fn residents(&self) -> usize;
    fn raze_machine(&self);
    fn leave_machine(&self);
    fn find_machine(&self);
    fn rehouse(&self, zone_changed: Answer) -> Answer;
    fn is_discarding(&self) -> Answer;
    fn discard(&self);
    fn follow_moves(&self);
    fn store_condemned(&self) -> Operation<()>;
    fn stores(&self) -> Stores;
    fn roused(&self) -> Operation<()>;
    fn rest(&self);
    fn lag_changed(&self) -> Operation<()>;
    fn lag_policy_changed(&self) -> Operation<()>;
    fn queue_changed(&self) -> Operation<()>;
    fn queue(&self) -> i64;
    fn queue_threshold(&self) -> i64;
    fn rebalance(&self);
    fn trace_teams(&self);
    fn hears_faults(&self) -> Answer;
    fn complain(&self, fault: Fault);
}

enum Happening {
    Released,
    Moved,
    SurroundingsChanged,
    StoreCondemned,
    Roused,
    Reconsidered,
    QueueChanged,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Post {
    Held,
    Vacated,
}

enum Stage {
    Watching,
    Finished,
}

struct Farewell<W: Ward> {
    ward: Rc<W>,
    stage: Stage,
}

impl<W: Ward> Farewell<W> {
    fn report(&self, fault: Fault) {
        self.ward.host().report(
            Event::info(c"StorageServerTrackerCancelled")
                .repeated(Repetition::OncePer(Duration::from_secs(1)))
                .because(fault)
                .detail(c"Primary", self.ward.primary() as i64)
                .detail(c"Server", self.ward.server().short()),
        );
    }
}

impl<W: Ward> Drop for Farewell<W> {
    fn drop(&mut self) {
        match self.stage {
            Stage::Watching => self.report(Fault::CANCELLED),
            Stage::Finished => {}
        }
    }
}

struct Guardian<W: Ward> {
    record: Eventual<()>,
    _metrics: Operation<()>,
    monitoring: Eventual<()>,
    health: Rc<Cell<Health>>,
    was_unhealthy: Answer,
    desired_teams: usize,
    added: Version,
    ward: Rc<W>,
}

impl<W: Ward> Guardian<W> {
    fn posted(ward: Rc<W>, added: Version) -> Self {
        let metrics = ward.measured();
        ward.follow_moves();
        Self {
            desired_teams: ward.desired_teams(),
            record: Eventual::launch(keep_record(ward.clerk())),
            _metrics: metrics,
            monitoring: Eventual::ready(()),
            health: Rc::new(Cell::new(Health::SOUND)),
            was_unhealthy: Answer::No,
            added,
            ward,
        }
    }

    fn report(&self, event: Event) {
        self.ward.host().report(event);
    }

    fn undesired(&self) -> Event {
        Event::new(Severity::Warning, c"UndesiredStorageServer")
            .detail(c"Server", self.ward.server().short())
    }

    fn meet(&self, neighbour: &Neighbour, address: &str) -> Rivalry {
        let ward = &self.ward;
        let own_shards = ward.shards();
        let healthy = match neighbour.failed.or(neighbour.undesired) {
            Answer::Yes => Answer::No,
            Answer::No => Answer::Yes,
        };
        self.report(
            Event::info(c"SameAddress")
                .detail(c"Failed", neighbour.failed as i64)
                .detail(c"Undesired", neighbour.undesired as i64)
                .detail(c"Server", ward.server().short())
                .detail(c"OtherServer", neighbour.server.short())
                .detail(c"Address", address.to_owned())
                .detail(c"NumShards", own_shards)
                .detail(c"OtherNumShards", neighbour.shards)
                .detail(c"OtherHealthy", healthy as i64),
        );
        ward.expect_neighbour(neighbour.server);
        let rivalry = Rivalry::between(healthy, neighbour.shards, own_shards);
        if rivalry == Rivalry::Prevailing {
            self.report(
                self.undesired()
                    .detail(c"Address", address.to_owned())
                    .detail(c"OtherServer", neighbour.server.short())
                    .detail(c"NumShards", own_shards)
                    .detail(c"OtherNumShards", neighbour.shards),
            );
        }
        rivalry
    }

    fn outranked(&self) -> Answer {
        let address = self.ward.address();
        let met: Vec<_> = self
            .ward
            .neighbours()
            .into_iter()
            .map(|neighbour| (neighbour.server, self.meet(&neighbour, &address)))
            .collect();
        let with = |wanted| {
            let matching = met.iter().filter(move |(_, rivalry)| *rivalry == wanted);
            matching.map(|(server, _)| *server).collect::<Vec<_>>()
        };
        self.ward.rouse(&with(Rivalry::Yielding));
        match with(Rivalry::Prevailing).is_empty() {
            true => Answer::No,
            false => Answer::Yes,
        }
    }

    fn misplaced(&self) -> Answer {
        let aptitude = self.ward.aptitude();
        let misplaced = match (aptitude.unfit, aptitude.optimal_teams) {
            (Answer::Yes, 1..) => {
                self.report(
                    self.undesired()
                        .detail(c"OptimalTeamCount", aptitude.optimal_teams as i64)
                        .detail(c"Fitness", aptitude.fitness as i64),
                );
                Answer::Yes
            }
            _ => Answer::No,
        };
        if aptitude.unfit == Answer::Yes {
            self.ward.expect_optimal_teams();
        }
        misplaced
    }

    fn standing(&self, listing: &Listing, own: &str) -> Ban {
        let ward = &self.ward;
        let wiggling = ward.wiggling();
        match listing.ban {
            Ban::Wiggling if wiggling != Some(ward.server()) => {
                let wiggling = wiggling.map(|server| server.to_string());
                self.report(
                    Event::info(c"InvalidWiggleServer")
                        .detail(c"Address", own.to_owned())
                        .detail(c"ServerId", ward.server().short())
                        .detail(c"WigglingId", wiggling.unwrap_or_default()),
                );
                Ban::None
            }
            ban => ban,
        }
    }

    fn ban(&self) -> (Ban, String) {
        let listings = self.ward.listings();
        let own = listings
            .first()
            .map(|listing| listing.address.clone())
            .unwrap_or_default();
        let bans: Vec<Ban> = listings
            .iter()
            .map(|listing| self.standing(listing, &own))
            .collect();
        self.ward.expect_listings();
        let Verdict { ban, address } = Verdict::worst_of(&bans);
        let worst = listings.into_iter().nth(address);
        (
            ban,
            worst.map(|listing| listing.address).unwrap_or_default(),
        )
    }

    fn misconfigured(&self) -> Answer {
        let ward = &self.ward;
        let (local, placed) = (ward.is_local(), ward.is_well_placed());
        if local.and(placed) == Answer::No {
            self.report(
                Event::new(Severity::Warning, c"UndesiredDCOrLocality")
                    .detail(c"Server", ward.server().short())
                    .detail(c"WrongDC", (local == Answer::No) as i64)
                    .detail(c"InvalidLocality", (placed == Answer::No) as i64),
            );
        }
        if ward.is_store_due() == Answer::Yes {
            self.report(
                Event::new(Severity::Warning, c"WrongStoreTypeToRemove")
                    .detail(c"Server", ward.server().short())
                    .detail(c"StoreType", "?"),
            );
        }
        self.needs_replacement()
    }

    fn needs_replacement(&self) -> Answer {
        let ward = &self.ward;
        match (ward.is_local(), ward.is_well_placed(), ward.is_store_due()) {
            (Answer::Yes, Answer::Yes, Answer::No) => Answer::No,
            _ => Answer::Yes,
        }
    }

    fn announce_ban(&self, fate: Fate, address: String) {
        let ward = &self.ward;
        self.report(self.undesired().detail(c"Excluded", address.clone()));
        match fate {
            Fate::Stays => {}
            Fate::Wiggles => self.report(
                Event::info(c"PerpetualStorageWiggleSS")
                    .detail(c"Primary", ward.primary() as i64)
                    .detail(c"Server", ward.server().short())
                    .detail(c"ProcessId", ward.process())
                    .detail(c"Address", address),
            ),
            Fate::Expelled => self.report(
                Event::new(Severity::Warning, c"FailedServerRemoveKeys")
                    .detail(c"Server", ward.server().short())
                    .detail(c"Excluded", address),
            ),
        }
    }

    fn inspect(&self) -> Fate {
        let ward = &self.ward;
        let lagging = ward.is_lagging();
        self.health.set(Health {
            failed: self.health.get().failed,
            undesired: lagging,
            misconfigured: Answer::No,
            wiggling: Answer::No,
        });
        ward.expect_nothing();
        let outranked = self.outranked();
        let misplaced = self.misplaced();
        let misconfigured = self.misconfigured();
        let (ban, address) = self.ban();
        let Fitness {
            undesired,
            misconfigured,
            fate,
        } = Case {
            lagging,
            outranked,
            misplaced,
            misconfigured,
            ban,
            calling: ward.calling(),
        }
        .judge();
        self.health.set(Health {
            failed: self.health.get().failed,
            undesired,
            misconfigured,
            wiggling: match fate {
                Fate::Wiggles => Answer::Yes,
                Fate::Stays | Fate::Expelled => Answer::No,
            },
        });
        if ban != Ban::None {
            self.announce_ban(fate, address);
        }
        fate
    }

    async fn expel(&self) -> Result<Post, Fault> {
        let host = self.ward.host();
        host.pause(0.0, Priority::DEFAULT_DELAY).await?;
        while self.ward.is_enabled() == Answer::No {
            host.pause(1.0, Priority::DEFAULT_DELAY).await?;
        }
        self.ward.expel();
        Err(Fault::genuine(ErrorCode::MOVE_KEYS_CONFLICT))
    }

    fn resume(&mut self) {
        let ward = &self.ward;
        self.monitoring = Eventual::launch(monitor(ward.vitals(), self.health.clone(), self.added));
        if self.needs_replacement() == Answer::Yes {
            ward.recruit_again();
        }
        let unhealthy = self.health.get().is_unhealthy();
        let prospects = ward.prospects();
        let recovery = Recovery {
            was_unhealthy: self.was_unhealthy,
            unhealthy,
            calling: ward.calling(),
            teams: prospects.teams,
            desired_teams: self.desired_teams,
            last_build_failed: prospects.last_build_failed,
        };
        if recovery.needs_teams() == Answer::Yes {
            ward.want_teams();
            ward.build_again();
        }
        self.was_unhealthy = unhealthy;
    }

    async fn await_happening(&self) -> Result<Happening, Fault> {
        let ward = &self.ward;
        let mut vacated = self.monitoring.clone().into_future().fuse();
        let mut released = ward.released().fuse();
        let mut moved = ward.moved().fuse();
        let mut expected = ward.expected().fuse();
        let mut condemned = ward.store_condemned().fuse();
        let mut roused = ward.roused().fuse();
        let mut recorded = self.record.clone().into_future().fuse();
        let mut lag = ward.lag_changed().fuse();
        let mut policy = ward.lag_policy_changed().fuse();
        let mut queue = ward.queue_changed().fuse();
        select_biased! {
            done = vacated => done.map(|()| Happening::Released),
            done = released => done.map(|()| Happening::Released),
            done = moved => done.map(|()| Happening::Moved),
            done = expected => done.map(|()| Happening::SurroundingsChanged),
            done = condemned => done.map(|()| Happening::StoreCondemned),
            done = roused => done.map(|()| Happening::Roused),
            done = recorded => done.map(|()| Happening::Reconsidered),
            done = lag => done.map(|()| Happening::Reconsidered),
            done = policy => done.map(|()| Happening::Reconsidered),
            done = queue => done.map(|()| Happening::QueueChanged),
        }
    }

    fn note_removal(&self, status: &'static str) {
        self.report(
            Event::info(c"StatusMapChange")
                .detail(c"ServerID", self.ward.server().short())
                .detail(c"Status", status),
        );
    }

    async fn remove(&self) -> Result<Post, Fault> {
        self.note_removal("Removing");
        self.ward.finish_update();
        self.record.cancel();
        self.ward.remove().await?;
        self.note_removal("Removed");
        self.ward.depart();
        Ok(Post::Vacated)
    }

    fn change_machine(&self) -> Result<(), Fault> {
        let ward = &self.ward;
        match ward.residents() {
            0 => Err(Fault::violated(
                "a machine holds the servers that live on it",
            ))?,
            1 => ward.raze_machine(),
            _ => ward.leave_machine(),
        }
        ward.find_machine();
        Ok(())
    }

    fn relocate(&self, zone_changed: Answer) -> Result<(), Fault> {
        let ward = &self.ward;
        if zone_changed == Answer::Yes {
            self.change_machine()?;
        }
        if (ward.rehouse(zone_changed), ward.is_discarding()) == (Answer::Yes, Answer::No) {
            ward.want_teams();
            ward.discard();
        }
        ward.want_teams();
        Ok(())
    }

    fn follow(&mut self) -> Result<(), Fault> {
        let ward = &self.ward;
        let arrival = ward.arrival();
        self.report(
            Event::info(c"StorageServerInterfaceChanged")
                .detail(c"ServerID", ward.server().short())
                .detail(c"NewWaitFailureToken", arrival.token.short())
                .detail(c"OldWaitFailureToken", arrival.last_token.short())
                .detail(c"LocalityChanged", arrival.locality_changed as i64)
                .detail(c"MachineLocalityChanged", arrival.zone_changed as i64),
        );
        ward.adopt();
        if (arrival.locality_changed, ward.calling()) == (Answer::Yes, Calling::Storage) {
            self.relocate(arrival.zone_changed)?;
        }
        ward.follow_moves();
        self.health.set(Health {
            misconfigured: Answer::No,
            ..self.health.get()
        });
        self.record = Eventual::launch(keep_record(ward.clerk()));
        ward.build_again();
        if arrival.address_changed == Answer::Yes {
            ward.recruit_again();
        }
        Ok(())
    }

    fn note_condemned(&self) {
        let ward = &self.ward;
        let stores = ward.stores();
        self.report(
            Event::info(c"UndesiredStorageServerTriggered")
                .detail(c"Server", ward.server().short())
                .detail(c"StoreType", stores.held)
                .detail(c"ConfigStoreType", stores.configured)
                .detail(c"WrongStoreTypeRemoved", ward.is_store_due() as i64),
        );
    }

    fn weigh_queue(&self) {
        let ward = &self.ward;
        let threshold = ward.queue_threshold();
        let about = |kind| Event::info(kind).detail(c"SSID", ward.server().short());
        match ward.queue() < threshold {
            true => self.report(about(c"TriggerStorageQueueRebalanceIgnored")),
            false => {
                self.report(about(c"TriggerStorageQueueRebalance"));
                ward.rebalance();
            }
        }
    }

    async fn turn(&mut self) -> Result<Post, Fault> {
        match self.inspect() {
            Fate::Expelled => self.expel().await,
            Fate::Stays | Fate::Wiggles => {
                self.resume();
                self.respond().await
            }
        }
    }

    async fn respond(&mut self) -> Result<Post, Fault> {
        let post = match self.await_happening().await? {
            Happening::Released => self.remove().await?,
            Happening::Moved => {
                self.follow()?;
                self.ward.trace_teams();
                Post::Held
            }
            Happening::SurroundingsChanged => {
                self.report(
                    Event::info(c"SameAddressChangedStatus")
                        .detail(c"ServerID", self.ward.server().short()),
                );
                Post::Held
            }
            Happening::StoreCondemned => {
                self.note_condemned();
                Post::Held
            }
            Happening::Roused => {
                self.ward.rest();
                Post::Held
            }
            Happening::Reconsidered => Post::Held,
            Happening::QueueChanged => {
                self.weigh_queue();
                Post::Held
            }
        };
        Ok(post)
    }

    async fn stand(&mut self) -> Result<(), Fault> {
        while self.turn().await? == Post::Held {}
        Ok(())
    }
}

pub async fn guard(ward: impl Ward, added: Version) -> Result<(), Fault> {
    let ward = Rc::new(ward);
    let mut guardian = Guardian::posted(ward.clone(), added);
    let mut farewell = Farewell {
        ward: ward.clone(),
        stage: Stage::Watching,
    };
    let outcome = asserting(guardian.stand()).await;
    farewell.stage = Stage::Finished;
    if let Err(fault) = outcome {
        farewell.report(fault);
        match (fault.code, ward.hears_faults()) {
            (ErrorCode::OPERATION_CANCELLED, _) | (_, Answer::No) => {}
            (_, Answer::Yes) => {
                ward.complain(fault);
                ward.host().pause(0.0, Priority::DEFAULT_DELAY).await?;
            }
        }
    }
    outcome
}
