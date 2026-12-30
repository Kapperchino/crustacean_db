use std::{
    cell::{Cell, RefCell},
    collections::{BTreeMap, BTreeSet},
    rc::{Rc, Weak},
};

use bytes::Bytes;
use crustacean_core::{key::KeyRange, version::Version};
use crustacean_management::{exclusion::Exclusion, ranges::Boundary};
use crustacean_runtime::{
    crew::Crew,
    event::{Event, Severity},
    eventual::Eventual,
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
    promise::{Promise, Promised},
    shared::Shared,
    trigger::{Trigger, Watched},
};
use crustacean_shard_movement::{
    identity::Id,
    lease::Lease,
    ownership::Ownership,
    partition::Partition,
    queue::whole,
    reasons::MOVE_CANCELLED,
    relocation::Order,
    team::{Side as Ground, Team},
};
use crustacean_shard_teams::{
    assembly::{
        Achievement, Foreman, Herald, Holdings, Quotas, Spread as Extent, Tally, Workshop,
        announce_tracking, assemble, check_teams, report_teams,
    },
    builder::{Builder, Shortage, Side, Yard},
    enlisting::Role,
    fitness::Ban,
    locality::ZONE,
    membership::{Newcomer, Rank},
    metering::Standing as Punctuality,
    placement::{Atlas, Entry},
    roster::{LastBuild, MachineId, Roster, ServerId, Spread, Standing},
    shelf::Key,
    stores::clear_outdated,
    tracker::{Answer, Duty, Holder},
    upkeep::{BuildPlan, Upkeep},
    vitals::Health,
};
use futures::{FutureExt, future::pending};

use super::{
    charter::Charter,
    desk::{Appraisal, Inquiry},
    guard::post,
    mover::NativeMover,
    resident::{Resident, class_name, server_id},
    settings::Settings,
    squad::Squad,
    stock::Tenant,
    stores::Warehouse,
    thinning::clear_misfits,
    tracking::Observatory,
    wiggling::Line,
};
use crate::{household::Household, tray::Tray, voice::Voice};

const TOPIC: &str = "TeamCollectionInfo";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Origin {
    Recorded,
    Built,
    Discarded,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Hiring {
    Settled,
    Awaited,
}

pub struct Premises {
    pub household: Rc<Household>,
    pub mover: NativeMover,
    pub charter: Rc<Charter>,
    pub side: Side,
    pub lease: Lease,
    pub included: Vec<Option<Bytes>>,
    pub others: Option<Vec<Option<Bytes>>>,
    pub ready: Promised<()>,
    pub none_healthy: Rc<Watched<Answer>>,
    pub busy_repairing: Rc<Watched<Answer>>,
    pub busy_wiggling: Rc<Watched<Answer>>,
    pub ownership: Rc<RefCell<Ownership>>,
    pub orders: Rc<Tray<Order>>,
    pub observatory: Weak<Observatory>,
    pub counts: Rc<Tray<Promise<i32>>>,
    pub expelled: Promise<ServerId>,
    pub customs: Rc<[Boundary]>,
}

pub struct Collection {
    pub settings: Rc<Settings>,
    pub household: Rc<Household>,
    pub mover: NativeMover,
    pub voice: Voice,
    pub side: Side,
    pub lease: Lease,
    pub charter: Rc<Charter>,
    pub included: Vec<Option<Bytes>>,
    pub others: Option<Vec<Option<Bytes>>>,
    pub ready: Promised<()>,
    pub none_healthy: Rc<Watched<Answer>>,
    pub none_optimal: Watched<Answer>,
    pub busy_repairing: Rc<Watched<Answer>>,
    pub busy_wiggling: Rc<Watched<Answer>>,
    pub ownership: Rc<RefCell<Ownership>>,
    pub orders: Rc<Tray<Order>>,
    pub line: Line,
    pub retiring: RefCell<Eventual<()>>,
    observatory: Weak<Observatory>,
    counts: Rc<Tray<Promise<i32>>>,
    pub expelled: Promise<ServerId>,
    pub patience: f64,
    pub roster: RefCell<Roster>,
    pub residents: RefCell<BTreeMap<ServerId, Rc<Resident>>>,
    pub twins: RefCell<BTreeMap<ServerId, Rc<Resident>>>,
    pub removed_twins: Tray<ServerId>,
    dissolved: Cell<Answer>,
    pub squads: RefCell<BTreeMap<u64, Rc<Squad>>>,
    pub misfits: RefCell<Vec<Rc<Squad>>>,
    pub giants: RefCell<Vec<Rc<Squad>>>,
    pub bans: RefCell<BTreeMap<Exclusion, Rc<Watched<Ban>>>>,
    pub misplaced: RefCell<BTreeSet<Exclusion>>,
    pub ranks: RefCell<BTreeMap<i32, i32>>,
    pub healthy_teams: Cell<i64>,
    pub optimal_teams: Cell<i64>,
    pub unhealthy: Cell<i64>,
    pub wiggling: Cell<Option<ServerId>>,
    pub settling: Eventual<()>,
    pub shelter: Watched<Option<Bytes>>,
    pub ending_shelter: RefCell<Option<Shared<()>>>,
    pub hiring: Watched<Hiring>,
    pub recruiting: Trigger,
    pub openings: Watched<i32>,
    pub sought: Cell<Role>,
    pub recruits: RefCell<BTreeSet<ServerId>>,
    pub lodgings: RefCell<BTreeSet<Exclusion>>,
    pub spares_laggards: Watched<Answer>,
    pub removed: Tray<ServerId>,
    pub removals: Trigger,
    pub tracking: Promise<()>,
    pub portrait_wanted: Trigger,
    pub discarding: RefCell<Eventual<()>>,
    pub inspecting: RefCell<Eventual<()>>,
    pub crew: Crew,
    pub inquiries: Tray<Inquiry>,
    pub customs: Rc<[Boundary]>,
    pub short: RefCell<Partition<Answer>>,
    pub shortages: RefCell<BTreeMap<i32, f64>>,
    pub appraisal: Cell<Appraisal>,
    pub stuck: Cell<i64>,
    pub rescued: Promise<()>,
    partner: RefCell<Weak<Collection>>,
    resting: Eventual<()>,
    building: RefCell<Eventual<()>>,
    rebuild: Trigger,
    names: Cell<u64>,
    wants_teams: Cell<Answer>,
    last_build: Cell<LastBuild>,
}

fn extent(Spread { least, most }: Spread) -> Extent {
    Extent { least, most }
}

impl Collection {
    pub fn open(premises: Premises) -> Rc<Self> {
        let voice = premises.mover.depot().voice().clone();
        let settings = premises.mover.depot().settings().clone();
        let delays = settings.delays;
        let (host, ready) = (voice.clone(), premises.ready.clone());
        let settling = Eventual::launch(async move {
            ready.await?;
            host.pause(delays.first_reaction, Priority::DATA_DISTRIBUTION)
                .await
        });
        let host = voice.clone();
        let resting =
            Eventual::launch(
                async move { host.pause(delays.check, Priority::DATA_DISTRIBUTION).await },
            );
        let collection = Rc::new(Self {
            appraisal: Cell::new(Appraisal::starting(&settings.choice)),
            settings,
            household: premises.household,
            mover: premises.mover,
            voice,
            side: premises.side,
            lease: premises.lease,
            charter: premises.charter,
            included: premises.included,
            others: premises.others,
            ready: premises.ready,
            none_healthy: premises.none_healthy,
            none_optimal: Watched::new(Answer::Yes),
            busy_repairing: premises.busy_repairing,
            busy_wiggling: premises.busy_wiggling,
            ownership: premises.ownership,
            orders: premises.orders,
            line: Line::default(),
            retiring: RefCell::new(Eventual::ready(())),
            observatory: premises.observatory,
            counts: premises.counts,
            expelled: premises.expelled,
            patience: delays.failure_reaction,
            roster: RefCell::default(),
            residents: RefCell::default(),
            twins: RefCell::default(),
            removed_twins: Tray::default(),
            dissolved: Cell::new(Answer::No),
            squads: RefCell::default(),
            misfits: RefCell::default(),
            giants: RefCell::default(),
            bans: RefCell::default(),
            misplaced: RefCell::default(),
            ranks: RefCell::default(),
            healthy_teams: Cell::new(0),
            optimal_teams: Cell::new(0),
            unhealthy: Cell::new(0),
            wiggling: Cell::new(None),
            settling,
            shelter: Watched::new(None),
            ending_shelter: RefCell::default(),
            hiring: Watched::new(Hiring::Settled),
            recruiting: Trigger::default(),
            openings: Watched::new(0),
            sought: Cell::new(Role::Server),
            recruits: RefCell::default(),
            lodgings: RefCell::default(),
            spares_laggards: Watched::new(Answer::No),
            removed: Tray::default(),
            removals: Trigger::default(),
            tracking: Promise::default(),
            portrait_wanted: Trigger::default(),
            discarding: RefCell::new(Eventual::ready(())),
            inspecting: RefCell::new(Eventual::ready(())),
            crew: Crew::default(),
            inquiries: Tray::default(),
            customs: premises.customs,
            short: RefCell::new(Partition::new(&whole(), Answer::No)),
            shortages: RefCell::default(),
            stuck: Cell::new(0),
            rescued: Promise::default(),
            partner: RefCell::default(),
            resting,
            building: RefCell::new(Eventual::ready(())),
            rebuild: Trigger::default(),
            names: Cell::new(0),
            wants_teams: Cell::new(Answer::Yes),
            last_build: Cell::new(LastBuild::Succeeded),
        });
        if collection.announces() == Answer::Yes {
            collection.voice.report(
                Event::info(c"DDTrackerStarting")
                    .detail(c"State", "Inactive")
                    .tracked("DDTrackerStarting".to_owned()),
            );
        }
        let settling = collection.settling.clone();
        let tidings = Tidings {
            voice: collection.voice.clone(),
            delay: delays.announcement,
            settling,
            announces: collection.announces(),
        };
        collection.crew.add(announce_tracking(tidings));
        collection
    }

    pub fn meet(&self, partner: &Rc<Self>) {
        self.partner.replace(Rc::downgrade(partner));
    }

    fn announces(&self) -> Answer {
        Answer::from(self.side == Side::Remote || !self.charter.is_remote())
    }

    pub fn primary(&self) -> Answer {
        Answer::from(self.side == Side::Primary)
    }

    pub fn ground(&self) -> Ground {
        match self.side {
            Side::Primary => Ground::Primary,
            Side::Remote => Ground::Remote,
        }
    }

    fn name(&self) -> u64 {
        self.names.set(self.names.get() + 1);
        self.names.get()
    }

    pub fn ban_of(&self, address: Exclusion) -> Rc<Watched<Ban>> {
        let mut bans = self.bans.borrow_mut();
        let ban = bans.entry(address);
        ban.or_insert_with(|| Rc::new(Watched::new(Ban::None)))
            .clone()
    }

    pub fn is_condemned(&self, resident: &Resident) -> bool {
        let mut covering = resident.exclusions().into_iter();
        covering.any(|address| self.ban_of(address).get() == Ban::Failed)
    }

    pub fn houses(&self, tenant: &Tenant) -> bool {
        let home = tenant.store.datacenter();
        let foreign = |others: &Vec<Option<Bytes>>| !others.contains(&home);
        self.included.is_empty()
            || self.included.contains(&home)
            || self.others.as_ref().is_some_and(foreign)
    }

    pub fn is_local(&self, resident: &Resident) -> bool {
        self.included.is_empty() || self.included.contains(&resident.store().datacenter())
    }

    pub fn admit(self: &Rc<Self>, tenant: Tenant, added: Version) {
        if self.houses(&tenant) {
            let interface = tenant.store.interface.clone();
            let class = tenant.class;
            let resident = Rc::new(Resident::from(tenant));
            let id = resident.id;
            let kind = match resident.pair {
                None => c"AddedStorageServer",
                Some(_) => c"AddedTSS",
            };
            self.voice.report(
                Event::info(kind)
                    .detail(c"ServerID", id.short())
                    .detail(c"ProcessID", resident.process())
                    .detail(c"ProcessClass", class_name(class))
                    .detail(
                        c"WaitFailureToken",
                        interface.wait_failure().endpoint.token.abbreviated(),
                    )
                    .detail(c"Address", resident.address().to_string()),
            );
            match resident.pair {
                None => self.admit_server(&resident, added),
                Some(pair) => self.admit_twin(&resident, pair, added),
            }
        }
    }

    fn admit_server(self: &Rc<Self>, resident: &Rc<Resident>, added: Version) {
        let id = resident.id;
        self.roster.borrow_mut().admit(id, resident.locality());
        self.roster.borrow_mut().house(id);
        self.residents.borrow_mut().insert(id, resident.clone());
        post(self, resident, added);
        let twin = self.twins.borrow().get(&id).cloned();
        twin.iter().for_each(|twin| {
            twin.follow_pair(resident);
            twin.rouse();
        });
        self.wants_teams.set(Answer::Yes);
        self.rebuild.fire();
    }

    fn admit_twin(self: &Rc<Self>, resident: &Rc<Resident>, pair: ServerId, added: Version) {
        self.twins.borrow_mut().insert(pair, resident.clone());
        let paired = self.residents.borrow().get(&pair).cloned();
        paired
            .iter()
            .for_each(|paired| resident.follow_pair(paired));
        post(self, resident, added);
    }

    pub fn remove_twin(&self, id: ServerId) {
        self.voice
            .report(Event::info(c"RemovedTSS").detail(c"ServerID", id.short()));
        let gone: Vec<Rc<Resident>> = {
            let mut twins = self.twins.borrow_mut();
            let (gone, staying): (BTreeMap<_, _>, BTreeMap<_, _>) = std::mem::take(&mut *twins)
                .into_iter()
                .partition(|(_, twin)| twin.id == id);
            *twins = staying;
            gone.into_values().collect()
        };
        gone.iter().for_each(|twin| twin.health.renew(None));
    }

    pub fn everyone(&self) -> Vec<Rc<Resident>> {
        let (residents, twins) = (self.residents.borrow(), self.twins.borrow());
        residents.values().chain(twins.values()).cloned().collect()
    }

    pub fn find(&self, id: ServerId) -> Option<Rc<Resident>> {
        let mut everyone = self.everyone().into_iter();
        everyone.find(|resident| resident.id == id)
    }

    pub fn is_dissolved(&self) -> bool {
        self.dissolved.get() == Answer::Yes
    }

    pub fn has_enough_twins(&self) -> Answer {
        let existing = self.twins.borrow().len() as i32;
        Answer::from(existing >= self.charter.twins_in(self.side))
    }

    pub fn assess(&self, resident: &Resident, health: Health) {
        let standing = match health.is_unhealthy() {
            Answer::Yes => Standing::Unhealthy,
            Answer::No => Standing::Healthy,
        };
        self.roster.borrow_mut().assess(resident.id, standing);
        resident.health.set(Some(health));
    }

    pub fn weigh_shard(&self, keys: KeyRange) -> Operation<i64> {
        let observatory = self.observatory.upgrade();
        observatory.map_or_else(
            || pending().boxed_local(),
            |observatory| observatory.bytes(keys),
        )
    }

    pub fn average_shard(&self) -> Operation<i64> {
        let observatory = self.observatory.upgrade();
        observatory.map_or_else(
            || pending().boxed_local(),
            |observatory| observatory.average(),
        )
    }

    pub fn unhealthy_moves(&self) -> Operation<i32> {
        let count = Promise::default();
        let counted = count.promised();
        self.counts.put(count);
        counted.boxed_local()
    }

    pub fn clear_wrong_stores(self: &Rc<Self>) {
        let clearing = Eventual::launch(clear_outdated(Warehouse(self.clone())));
        self.retiring.replace(clearing.clone());
        self.crew.add(clearing.into_future());
    }

    pub fn want_teams(&self) {
        self.wants_teams.set(Answer::Yes);
    }

    pub fn build_again(&self) {
        self.rebuild.fire();
    }

    pub fn has_failed_build(&self) -> Answer {
        Answer::from(self.last_build.get() == LastBuild::Failed)
    }

    pub fn weigh(&self, resident: &Resident) {
        let figures = resident.figures();
        self.roster.borrow_mut().measure(resident.id, figures);
    }

    pub fn note_lag(&self, resident: &Resident, punctuality: Punctuality) {
        let zone = resident
            .attribute(ZONE)
            .expect("every server names its zone");
        let spares = {
            let lagging = &mut self.roster.borrow_mut().lagging;
            match punctuality {
                Punctuality::Lagging => lagging.add(zone),
                Punctuality::Timely => lagging.remove(&zone),
            }
            lagging.outnumber_a_team(self.charter.team_size)
        };
        self.spares_laggards.set(spares);
    }

    pub fn portrait(&self, squad: &Squad) -> String {
        let residents = self.residents.borrow();
        let members = squad.servers.iter().map(|id| {
            let address = residents.get(id).map(|member| member.address().to_string());
            format!("{} {}", address.unwrap_or_default(), id.short())
        });
        let members: Vec<String> = members.collect();
        let (label, size) = (squad.label(), members.len());
        format!("TeamID {label}; Size {size}; {}", members.join(", "))
    }

    pub fn holder(&self, team: &Team) -> Result<Holder, Fault> {
        let own = team.side() == self.ground();
        let servers: Vec<ServerId> = team.servers().iter().copied().map(server_id_of).collect();
        match (servers.is_empty(), own) {
            (true, _) => Ok(Holder::Nobody),
            (false, true) => Ok(self.roster.borrow().holder(&servers)),
            (false, false) => {
                let partner = self.partner.borrow().upgrade();
                let partner = partner.ok_or(Fault::genuine(MOVE_CANCELLED))?;
                Ok(partner.roster.borrow().holder(&servers))
            }
        }
    }

    pub fn add_team(self: &Rc<Self>, servers: &[ServerId], origin: Origin) {
        let known = |id: &ServerId| self.residents.borrow().contains_key(id);
        let servers: Rc<[ServerId]> = servers.iter().copied().filter(known).collect();
        let duty = match origin {
            Origin::Recorded | Origin::Built => Duty::Serving,
            Origin::Discarded => Duty::Redundant,
        };
        let rank = Newcomer {
            duty,
            fits_policy: match duty {
                Duty::Serving => self.satisfies(&servers),
                Duty::Redundant | Duty::Discarded => Answer::No,
            },
            large_teams: Answer::Yes,
            size: servers.len(),
            usual_size: self.charter.team_size,
        }
        .rank();
        let duty = match (rank, duty) {
            (Rank::Bad, Duty::Serving) => Duty::Discarded,
            (_, duty) => duty,
        };
        let healthy = self.settings.priorities.healthy;
        let squad = Rc::new(Squad::new(self.name(), servers, duty, healthy));
        match rank {
            Rank::Bad => self.misfits.borrow_mut().push(squad.clone()),
            Rank::Large => self.giants.borrow_mut().push(squad.clone()),
            Rank::Usual => self.house_team(&squad, origin),
        }
        squad.follow(self);
    }

    pub fn large_team(self: &Rc<Self>, servers: &[ServerId]) -> Rc<Squad> {
        let known = {
            let giants = self.giants.borrow();
            let known = giants.iter().find(|squad| *squad.servers == *servers);
            known.cloned()
        };
        known.unwrap_or_else(|| {
            let squad = Rc::new(Squad::new(
                self.name(),
                servers.into(),
                Duty::Serving,
                self.settings.priorities.healthy,
            ));
            squad.follow(self);
            self.giants.borrow_mut().push(squad.clone());
            squad
        })
    }

    pub fn wanted_replicas(&self, keys: &KeyRange) -> i32 {
        let ends = self.customs.iter().skip(1).map(|next| &next.key);
        let ranges = self.customs.iter().zip(ends);
        let touched = ranges.filter(|(begin, end)| begin.key < *keys.end() && keys.begin() < *end);
        let wanted = touched.filter_map(|(begin, _)| begin.settings.replication);
        let usual = self.charter.team_size as i32;
        wanted.fold(usual, i32::max)
    }

    fn house_team(&self, squad: &Rc<Squad>, origin: Origin) {
        let team = Key::from(squad.name);
        self.squads.borrow_mut().insert(squad.name, squad.clone());
        let mut roster = self.roster.borrow_mut();
        roster.raise_team(team, squad.servers.to_vec(), squad.condition.clone());
        drop(roster);
        self.settle_team(squad, origin);
    }

    pub fn settle_team(&self, squad: &Squad, origin: Origin) {
        let mut roster = self.roster.borrow_mut();
        let machines = squad.servers.iter();
        let machines = machines.filter_map(|id| roster.residence(*id));
        let mut machines: Vec<MachineId> = machines.cloned().collect();
        machines.sort();
        let home = roster.machine_team_of(&machines);
        assert!(
            origin != Origin::Built || home.is_some(),
            "a team is built on a machine team"
        );
        let home = home.unwrap_or_else(|| {
            let home = Key::from(self.name());
            roster.raise_machine_team(home, machines);
            home
        });
        roster.settle(Key::from(squad.name), home);
    }

    pub fn squad_at(&self, position: usize) -> Rc<Squad> {
        let name: u64 = self.roster.borrow().team_keys()[position].into();
        self.squads.borrow()[&name].clone()
    }

    pub fn squads_of(&self, server: ServerId) -> Vec<Rc<Squad>> {
        let (roster, squads) = (self.roster.borrow(), self.squads.borrow());
        let names = roster.teams_of(server).iter();
        names
            .map(|name| squads[&u64::from(*name)].clone())
            .collect()
    }

    pub fn remove_team(&self, squad: &Rc<Squad>) {
        self.voice
            .report(Event::info(c"RemovedServerTeam").detail(c"Team", self.portrait(squad)));
        self.roster.borrow_mut().remove_team(Key::from(squad.name));
        self.squads.borrow_mut().remove(&squad.name);
        squad.dismiss();
        squad.condition.assess(Standing::Unhealthy);
    }

    pub fn discard_team(self: &Rc<Self>, squad: &Rc<Squad>) {
        self.remove_team(squad);
        self.add_team(&squad.servers, Origin::Discarded);
    }

    pub fn remove_machine(&self, id: ServerId) {
        let mut roster = self.roster.borrow_mut();
        let machine = roster.residence(id).cloned();
        machine.iter().for_each(|machine| {
            roster.remove_machine(machine);
            self.voice.report(
                Event::info(c"MachineLocalityMapUpdate")
                    .unnamed()
                    .detail(c"MachineUIDRemoved", machine.to_string()),
            );
        });
    }

    pub fn neighbours_on_machine(&self, id: ServerId) -> usize {
        let roster = self.roster.borrow();
        let machine = roster.residence(id);
        machine.map_or(0, |machine| roster.residents(machine).len())
    }

    pub fn remove_server(self: &Rc<Self>, id: ServerId) {
        self.voice
            .report(Event::info(c"RemovedStorageServer").detail(c"ServerID", id.short()));
        self.roster.borrow_mut().part(id);
        let leaving: Vec<Rc<Squad>> = {
            let squads = self.squads.borrow();
            let leaving = squads.values().filter(|squad| squad.servers.contains(&id));
            leaving.cloned().collect()
        };
        leaving.iter().for_each(|squad| {
            self.voice.report(
                Event::info(c"ServerTeamRemoved")
                    .unnamed()
                    .detail(c"Primary", self.primary())
                    .detail(c"TeamServerIDs", listed(&squad.servers))
                    .detail(c"TeamID", squad.label()),
            );
            self.remove_team(squad);
        });
        if leaving.is_empty() {
            self.voice.report(
                Event::info(c"NoTeamsRemovedWhenServerRemoved")
                    .unnamed()
                    .detail(c"Primary", self.primary())
                    .detail(c"Debug", "ThisShouldRarelyHappen_CheckInfoBelow"),
            );
        }
        [&self.misfits, &self.giants].iter().for_each(|squads| {
            let (gone, staying): (Vec<_>, Vec<_>) = squads
                .take()
                .into_iter()
                .partition(|squad| squad.servers.contains(&id));
            squads.replace(staying);
            gone.iter().for_each(|squad| squad.dismiss());
        });
        let is_alone = self.neighbours_on_machine(id) <= 1;
        if is_alone {
            self.remove_machine(id);
        }
        self.roster.borrow_mut().leave(id);
        self.roster.borrow_mut().remove_server(id);
        self.line.waiting.borrow_mut().remove(id);
        let resident = self.residents.borrow_mut().remove(&id);
        resident.iter().for_each(|resident| {
            if resident.health.get().map(Health::is_unhealthy) == Some(Answer::Yes) {
                self.unhealthy.set(self.unhealthy.get() - 1);
            }
            if resident.lag.get() == Punctuality::Lagging {
                self.note_lag(resident, Punctuality::Timely);
            }
            resident.health.renew(None);
        });
        self.roster.borrow_mut().redraw();
        self.wants_teams.set(Answer::Yes);
        self.rebuild.fire();
        let holdings = Site(self.clone()).holdings();
        self.voice.report(
            Event::info(c"DataDistributionTeamCollectionUpdate")
                .detail(c"ServerTeams", holdings.teams)
                .detail(c"BadServerTeams", holdings.bad_teams)
                .detail(c"Servers", holdings.servers)
                .detail(c"Machines", holdings.machines)
                .detail(c"MachineTeams", holdings.machine_teams)
                .detail(
                    c"DesiredTeamsPerServer",
                    self.charter.goals().desired_per_server,
                ),
        );
    }

    fn is_healthy(&self, id: &ServerId) -> bool {
        let residents = self.residents.borrow();
        let resident = residents.get(id);
        resident.is_some_and(|resident| resident.standing() == Standing::Healthy)
    }

    pub fn machines(&self) -> usize {
        let (roster, residents) = (self.roster.borrow(), self.residents.borrow());
        let machines = residents.keys().filter_map(|id| roster.residence(*id));
        machines.collect::<BTreeSet<_>>().len()
    }

    pub fn satisfies(&self, servers: &[ServerId]) -> Answer {
        let mut roster = self.roster.borrow_mut();
        Answer::from(roster.satisfies(&self.charter.goals(), &self.voice, servers))
    }

    pub fn report_teams(self: &Rc<Self>) {
        report_teams(&Site(self.clone()));
    }

    pub fn check_teams(self: &Rc<Self>) -> Operation<()> {
        check_teams(Site(self.clone())).boxed_local()
    }

    pub fn clear_misfits(self: &Rc<Self>) {
        let clearing = Eventual::launch(clear_misfits(self.clone()));
        self.discarding.replace(clearing.clone());
        self.crew.add(clearing.into_future());
    }

    pub fn dissolve(&self) {
        self.dissolved.set(Answer::Yes);
        self.voice
            .report(Event::info(c"DDTeamCollectionDestructed").detail(c"Primary", self.primary()));
        self.building.borrow().cancel();
        self.crew.dismiss();
        let squads = self.squads.take();
        squads.values().for_each(|squad| squad.dismiss());
        let (misfits, giants) = (self.misfits.take(), self.giants.take());
        misfits
            .iter()
            .chain(&giants)
            .for_each(|squad| squad.dismiss());
        let residents = self.residents.take();
        residents.values().for_each(|resident| resident.dismiss());
        let twins = self.twins.take();
        twins.values().for_each(|twin| twin.dismiss());
        self.discarding.borrow().cancel();
        self.inspecting.borrow().cancel();
        self.retiring.borrow().cancel();
    }
}

pub fn server_id_of(Id([high, low]): Id) -> ServerId {
    ServerId { high, low }
}

pub fn listed(servers: &[ServerId]) -> String {
    let mut servers = servers.to_vec();
    servers.sort();
    let shown = servers.iter().map(|server| format!("{server} "));
    match servers.is_empty() {
        true => "[unset]".to_owned(),
        false => shown.collect(),
    }
}

struct Tidings {
    voice: Voice,
    delay: f64,
    settling: Eventual<()>,
    announces: Answer,
}

impl Herald for Tidings {
    type Host = Voice;

    fn host(&self) -> &Voice {
        &self.voice
    }

    fn delay(&self) -> f64 {
        self.delay
    }

    fn signalled(&self) -> Operation<()> {
        self.settling.clone().into_future().boxed_local()
    }

    fn announces(&self) -> Answer {
        self.announces
    }

    fn distributor(&self) -> ServerId {
        server_id(self.voice.id)
    }

    fn topic(&self) -> String {
        "DDTrackerStarting".to_owned()
    }
}

#[derive(Clone)]
pub struct Site(pub Rc<Collection>);

impl Site {
    fn gathered(&self) -> Vec<Rc<[ServerId]>> {
        let (misfits, giants) = (self.0.misfits.borrow(), self.0.giants.borrow());
        let squads = misfits.iter().chain(giants.iter());
        squads.map(|squad| squad.servers.clone()).collect()
    }
}

impl Foreman for Site {
    fn rested(&self) -> Operation<()> {
        self.0.resting.clone().into_future().boxed_local()
    }

    fn is_building(&self) -> Answer {
        Answer::from(!self.0.building.borrow().is_settled())
    }

    fn built(&self) -> Operation<()> {
        self.0.building.borrow().clone().into_future().boxed_local()
    }

    fn takes_order(&self) -> Answer {
        let is_ready = Answer::from(self.0.ready.outcome().is_some());
        let ordered = self.0.wants_teams.get().and(is_ready);
        if ordered == Answer::Yes {
            self.0.wants_teams.set(Answer::No);
        }
        ordered
    }

    fn start(&self) {
        let building = Eventual::launch(assemble(self.clone()));
        self.0.building.replace(building);
    }
}

impl Yard for Site {
    fn raise_machine_team(&self, machines: &[MachineId]) {
        let team = Key::from(self.0.name());
        let mut roster = self.0.roster.borrow_mut();
        roster.raise_machine_team(team, machines.to_vec());
    }

    fn raise_team(&self, servers: &[ServerId]) {
        self.0.add_team(servers, Origin::Built);
    }

    fn survey_machines(&self) {}

    fn found_no_server(&self) {
        self.0.voice.report(
            Event::info(c"NoHealthyAndValidLocalityServers")
                .unnamed()
                .detail(c"Servers", self.0.residents.borrow().len())
                .detail(c"UnhealthyServers", self.0.unhealthy.get()),
        );
    }

    fn fell_short(&self, shortage: Shortage) {
        let failed = Event::new(Severity::Warning, c"BuildTeamsLastBuildTeamsFailed");
        let primary = self.0.primary();
        self.0.voice.report(match shortage {
            Shortage::ServerTeams => failed
                .detail(c"Reason", "Unable to find any valid serverTeam")
                .detail(c"Primary", primary)
                .detail(c"BestServerTeam", "[no items]")
                .detail(c"ConfigStorageTeamSize", self.0.charter.team_size),
            Shortage::MachineTeams => failed
                .detail(c"Primary", primary)
                .detail(c"Reason", "Unable to make desired machineTeams")
                .detail(c"Hint", "Check TraceAllInfo event"),
        });
        self.0.last_build.set(LastBuild::Failed);
    }
}

impl Workshop for Site {
    type Host = Voice;

    fn host(&self) -> &Voice {
        &self.0.voice
    }

    fn primary(&self) -> Answer {
        self.0.primary()
    }

    fn quotas(&self) -> Quotas {
        let goals = self.0.charter.goals();
        Quotas {
            team_size: goals.team_size as i32,
            relief: self.0.settings.goals.relief,
            desired_per_member: goals.desired_per_server as i32,
            most_per_member: goals.most_per_server as i32,
            absence_limit: self.0.settings.delays.absence,
        }
    }

    fn topic(&self) -> String {
        TOPIC.to_owned()
    }

    fn holdings(&self) -> Holdings {
        let roster = self.0.roster.borrow();
        Holdings {
            servers: self.0.residents.borrow().len(),
            teams: roster.team_keys().len(),
            bad_teams: self.0.misfits.borrow().len(),
            machines: self.0.machines(),
            machine_teams: roster.machine_team_keys().len(),
        }
    }

    fn tally(&self) -> Tally {
        let roster = self.0.roster.borrow();
        let census = roster.census();
        Tally {
            healthy_servers: census.healthy_servers as i32,
            healthy_machines: census.healthy_machines as i32,
            healthy_machine_teams: roster.healthy_machine_teams(&self.0.charter.goals()) as i32,
            per_server: extent(census.teams_on_server),
            per_machine: extent(census.machine_teams_on_machine),
            awaits_building: self.0.wants_teams.get(),
        }
    }

    fn is_rescued(&self) -> Answer {
        Answer::from(self.0.rescued.is_settled())
    }

    fn gather(&self) -> usize {
        self.gathered().len()
    }

    fn able_members(&self, team: usize) -> Vec<ServerId> {
        let members = self.gathered()[team].to_vec().into_iter();
        members.filter(|id| self.0.is_healthy(id)).collect()
    }

    fn teams_of(&self, server: ServerId) -> usize {
        self.0.roster.borrow().teams_of(server).len()
    }

    fn members(&self, server: ServerId, team: usize) -> Vec<ServerId> {
        let roster = self.0.roster.borrow();
        roster.members(roster.teams_of(server)[team]).to_vec()
    }

    fn satisfies(&self, servers: &[ServerId]) -> Answer {
        self.0.satisfies(servers)
    }

    fn select(&self, servers: &[ServerId]) -> Vec<ServerId> {
        let residents = self.0.residents.borrow();
        let mut atlas = Atlas::default();
        let entries = servers
            .iter()
            .map(|id| atlas.add(&residents[id].locality()));
        let entries: Vec<Entry> = entries.collect();
        let chosen = atlas.select(&self.0.charter.policy, &self.0.voice, &[]);
        let chosen = chosen.unwrap_or_default().into_iter();
        let places = chosen.filter_map(|one| entries.iter().position(|entry| *entry == one));
        places.map(|place| servers[place]).collect()
    }

    fn adopt(&self, servers: &[ServerId]) {
        self.0.add_team(servers, Origin::Recorded);
    }

    fn end_rescue(&self) {
        self.0.rescued.settle(Ok(()));
    }

    fn restarted(&self) -> Operation<()> {
        self.0.rebuild.next().boxed_local()
    }

    fn awaits_recruit(&self) -> Answer {
        Answer::from(self.0.hiring.get() == Hiring::Awaited)
    }

    fn absence_changed(&self) -> Operation<()> {
        self.0.hiring.next_change().boxed_local()
    }

    fn plan(&self) -> BuildPlan {
        let roster = self.0.roster.borrow();
        Upkeep(&roster).plan(
            &self.0.charter.goals(),
            i64::from(self.0.settings.goals.relief),
            self.0.settings.priorities.wiggling,
        )
    }

    fn mark(&self, achievement: Achievement) {
        self.0.last_build.set(match achievement {
            Achievement::Succeeded => LastBuild::Succeeded,
            Achievement::Failed => LastBuild::Failed,
        });
    }

    fn lacks_teams(&self) -> Answer {
        let roster = self.0.roster.borrow();
        Answer::from(roster.lacks_teams(&self.0.charter.goals()))
    }

    fn build(&self, wanted: i64, desired: i64, most: i64) -> i32 {
        let collection = &self.0;
        let builder = Builder {
            roster: &collection.roster,
            goals: collection.charter.goals(),
            side: collection.side,
            host: &collection.voice,
            yard: self,
        };
        let built = builder.raise_teams(wanted.max(0) as usize);
        let (holdings, tally) = (self.holdings(), self.tally());
        collection.voice.report(
            Event::info(c"TeamCollectionInfo")
                .detail(c"Primary", self.primary() as i64)
                .detail(c"AddedTeams", built.teams)
                .detail(c"TeamsToBuild", wanted)
                .detail(c"CurrentServerTeams", holdings.teams)
                .detail(c"DesiredTeams", desired)
                .detail(c"MaxTeams", most)
                .detail(c"StorageTeamSize", collection.charter.team_size)
                .detail(c"CurrentMachineTeams", holdings.machine_teams)
                .detail(
                    c"CurrentHealthyMachineTeams",
                    i64::from(tally.healthy_machine_teams),
                )
                .detail(c"DesiredMachineTeams", built.desired_machine_teams)
                .detail(c"MaxMachineTeams", built.most_machine_teams)
                .detail(c"TotalHealthyMachines", built.healthy_machines)
                .detail(c"MinTeamsOnServer", tally.per_server.least)
                .detail(c"MaxTeamsOnServer", tally.per_server.most)
                .detail(c"MinMachineTeamsOnMachine", tally.per_machine.least)
                .detail(c"MaxMachineTeamsOnMachine", tally.per_machine.most)
                .detail(c"DoBuildTeams", tally.awaits_building as i64)
                .tracked(self.topic()),
        );
        built.teams as i32
    }

    fn judge_quality(&self) {
        let collection = &self.0;
        let roster = collection.roster.borrow();
        let last_build = collection.last_build.get();
        roster.report_quality(&collection.charter.goals(), last_build, &collection.voice);
    }
}
