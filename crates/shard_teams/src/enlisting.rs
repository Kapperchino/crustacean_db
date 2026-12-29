use std::{
    cell::Cell,
    collections::{BTreeMap, BTreeSet},
    rc::Rc,
};

use crustacean_core::error::ErrorCode;
use crustacean_runtime::{
    crew::Crew,
    event::{Event, Severity},
    eventual::Eventual,
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
};
use futures::{
    FutureExt,
    future::{pending, ready},
    select_biased,
};

use crate::{
    pairing::{Pairing, Partner, Success, Zone},
    recruiting::{Address, Assignment, Exclusions, Occupation, Resident, Response, Twins},
    roster::ServerId,
    tracker::Answer,
    wiggle::Migration,
};

const MOST_SERVERS: usize = 2;

#[repr(i32)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Role {
    Server,
    Twin,
}

impl Role {
    fn title(self) -> &'static str {
        match self {
            Self::Server => "false",
            Self::Twin => "true",
        }
    }

    fn headline(self) -> &'static str {
        match self {
            Self::Server => "False",
            Self::Twin => "True",
        }
    }
}

#[repr(i32)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Store {
    Usual,
    Twin,
    Perpetual,
}

#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Preference {
    pub migration: Migration,
    pub has_perpetual: Answer,
    pub suits: Answer,
}

impl Preference {
    pub fn store(self, role: Role) -> Store {
        match (role, self.migration, self.has_perpetual, self.suits) {
            (Role::Twin, ..) => Store::Twin,
            (Role::Server, Migration::Gradual, Answer::Yes, Answer::Yes) => Store::Perpetual,
            (Role::Server, ..) => Store::Usual,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Worker {
    pub id: String,
    pub home: Address,
    pub address: String,
    pub locality: String,
    pub zone: Zone,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Order {
    pub request: ServerId,
    pub interface: ServerId,
    pub store: Store,
    pub partner: Option<Partner>,
}

pub trait Hired {
    fn outcome(&self) -> Result<Partner, Fault>;
}

pub trait Candidate: 'static {
    fn worker(&self) -> Worker;
}

#[derive(Clone, Copy, Debug)]
pub struct Patience {
    pub retry: f64,
    pub twin: f64,
}

pub trait Office: 'static {
    type Host: Host;
    type Candidate: Candidate;
    type Hired: Hired;

    fn host(&self) -> &Self::Host;
    fn primary(&self) -> Answer;
    fn patience(&self) -> Patience;
    fn candidate(&self) -> &Self::Candidate;
    fn openings(&self) -> i32;
    fn set_openings(&self, openings: i32);
    fn admits(&self) -> Answer;
    fn unique_id(&self) -> ServerId;
    fn reserve(&self, interface: ServerId);
    fn release(&self, interface: ServerId);
    fn preference(&self) -> Preference;
    fn store_name(&self, store: Store) -> String;
    fn hire(&self, order: Order) -> Operation<Self::Hired>;
    fn knows(&self, server: ServerId) -> Answer;
    fn add(&self, hired: &Self::Hired);
    fn stop_waiting(&self);
    fn recruit_again(&self);
}

struct Hiring<'a, O> {
    office: &'a O,
    role: Role,
    pairing: &'a Pairing,
    worker: Worker,
    order: Order,
}

enum Permit {
    Granted,
    Denied,
}

impl<O: Office> Hiring<'_, O> {
    fn report(&self, event: Event) {
        self.office.host().report(event);
    }

    fn describe_twin(&self, event: Event) -> Event {
        event
            .detail(c"TSSAddr", self.worker.address.clone())
            .detail(c"TSSLocality", self.worker.locality.clone())
            .detail(c"Primary", self.office.primary() as i64)
    }

    fn describe_server(&self, event: Event) -> Event {
        event
            .detail(c"SSAddr", self.worker.address.clone())
            .detail(c"SSLocality", self.worker.locality.clone())
            .detail(c"Primary", self.office.primary() as i64)
    }

    fn announce(&self, state: &'static str) -> Event {
        Event::info(c"DDRecruiting")
            .unnamed()
            .detail(c"ReqID", self.order.request.short())
            .detail(c"Primary", self.office.primary() as i64)
            .detail(c"State", state)
            .detail(c"WorkerID", self.worker.id.clone())
            .detail(c"WorkerLocality", self.worker.locality.clone())
            .detail(c"Interf", self.order.interface.short())
            .detail(c"Addr", self.worker.address.clone())
    }

    fn openings(&self, event: Event) -> Event {
        event.detail(c"RecruitingStream", i64::from(self.office.openings()))
    }

    fn title(&self, event: Event) -> Event {
        event.detail(c"TSS", self.role.title())
    }

    fn store(&self, event: Event) -> Event {
        event.detail(c"StoreType", self.office.store_name(self.order.store))
    }

    async fn find_partner(&mut self) -> Result<Permit, Fault> {
        let (request, interface) = (self.order.request.short(), self.order.interface.short());
        let waiting = Event::info(c"TSS_Recruit")
            .detail(c"ReqID", request.clone())
            .detail(c"TSSID", interface.clone())
            .detail(c"Stage", "TSSWaitingPair");
        self.report(self.describe_twin(waiting));
        self.order.partner = self.pairing.partner().await?;
        match self.order.partner {
            Some(partner) => {
                self.report(
                    Event::info(c"TSS_Recruit")
                        .detail(c"ReqID", request)
                        .detail(c"SSID", partner.server.short())
                        .detail(c"TSSID", interface)
                        .detail(c"Stage", "TSSGotPair")
                        .detail(c"TSSAddr", self.worker.address.clone())
                        .detail(c"SSVersion", partner.version)
                        .detail(c"TSSLocality", self.worker.locality.clone())
                        .detail(c"Primary", self.office.primary() as i64),
                );
                Ok(Permit::Granted)
            }
            None => {
                let failed = Event::new(Severity::Alarm, c"TSS_RecruitError")
                    .detail(c"ReqID", request)
                    .detail(c"TSSID", interface)
                    .detail(c"Reason", "TSS failed to get SS pair for some reason");
                self.report(self.describe_twin(failed));
                Ok(Permit::Denied)
            }
        }
    }

    async fn excuse(&self, fault: Fault) -> Result<(), Fault> {
        let event = Event::new(Severity::Warning, c"DDRecruitmentError").unnamed();
        self.report(event.because(fault));
        match fault.code {
            ErrorCode::RECRUITMENT_FAILED | ErrorCode::REQUEST_MAYBE_DELIVERED => {
                let retry = self.office.patience().retry;
                let host = self.office.host();
                host.pause(retry, Priority::DATA_DISTRIBUTION).await
            }
            _ => {
                self.pairing.finish();
                Err(fault)
            }
        }
    }

    async fn await_twin(&self) {
        let (request, interface) = (self.order.request.short(), self.order.interface.short());
        let signaling = Event::info(c"TSS_Recruit")
            .detail(c"ReqID", request.clone())
            .detail(c"SSID", interface.clone())
            .detail(c"Stage", "SSSignaling");
        self.report(self.describe_server(signaling));
        let (host, patience) = (self.office.host(), self.office.patience());
        let failed = |reason: &'static str| {
            Event::new(Severity::Warning, c"TSS_RecruitError")
                .detail(c"ReqID", request.clone())
                .detail(c"SSID", interface.clone())
                .detail(c"Reason", reason)
        };
        let event = match self.pairing.twin_within(host, patience.twin).await {
            Success::Reached => Event::info(c"TSS_Recruit")
                .detail(c"ReqID", request.clone())
                .detail(c"SSID", interface.clone())
                .detail(c"Stage", "SSGotPair"),
            Success::Failed => failed("TSS recruitment failed for some reason"),
            Success::TimedOut => failed("TSS recruitment timed out"),
        };
        self.report(self.describe_server(event));
    }

    fn install(&self, hired: &O::Hired, server: ServerId) {
        let paired = || match self.role {
            Role::Server => Answer::Yes,
            Role::Twin => self.pairing.settle_twin(Answer::Yes),
        };
        match self.office.knows(server) {
            Answer::Yes => self.report(
                Event::new(Severity::Warning, c"DDRecruitmentError")
                    .unnamed()
                    .detail(c"ReqID", self.order.request.short())
                    .detail(c"Reason", "Server ID already recruited")
                    .detail(c"ServerID", server.short())
                    .detail(c"Primary", self.office.primary() as i64),
            ),
            Answer::No => {
                if paired() == Answer::Yes {
                    self.office.add(hired);
                    let added = self.openings(self.announce("Add new SS to DD"));
                    self.report(self.store(self.title(added)));
                    self.office.stop_waiting();
                    self.pairing.finish();
                }
            }
        }
    }

    async fn hire(&mut self) -> Result<(), Fault> {
        let permit = match self.role {
            Role::Server => Permit::Granted,
            Role::Twin => self.find_partner().await?,
        };
        let sending = self.title(self.announce("Sending request to worker"));
        self.report(self.store(self.openings(sending)));
        let hired = match permit {
            Permit::Denied => None,
            Permit::Granted => Some(self.office.hire(self.order).await?),
        };
        let partner = match hired.as_ref().map(Hired::outcome) {
            None => None,
            Some(Ok(partner)) => Some(partner),
            Some(Err(fault)) => {
                self.excuse(fault).await?;
                None
            }
        };
        let signaled = match (self.role, partner) {
            (Role::Server, Some(partner)) => self.pairing.settle_server(Some(Partner {
                server: self.order.interface,
                version: partner.version,
            })),
            (Role::Server, None) | (Role::Twin, _) => Answer::No,
        };
        if signaled == Answer::Yes {
            self.await_twin().await;
        }
        self.office.release(self.order.interface);
        let finished = self.openings(self.announce("Finished request"));
        self.report(self.store(self.title(finished)));
        hired
            .iter()
            .zip(partner)
            .for_each(|(hired, partner)| self.install(hired, partner.server));
        Ok(())
    }
}

pub async fn enlist(office: impl Office, role: Role, pairing: Rc<Pairing>) -> Result<(), Fault> {
    office.set_openings(office.openings() + 1);
    if office.admits() == Answer::Yes {
        let interface = office.unique_id();
        office.reserve(interface);
        let store = office.preference().store(role);
        let mut hiring = Hiring {
            office: &office,
            role,
            pairing: &pairing,
            worker: office.candidate().worker(),
            order: Order {
                request: office.unique_id(),
                interface,
                store,
                partner: None,
            },
        };
        hiring.hire().await?;
    }
    match role {
        Role::Twin => {
            if pairing.settle_twin(Answer::No) == Answer::Yes {
                pairing.finish();
            }
        }
        Role::Server => {
            pairing.settle_server(None);
        }
    }
    office.set_openings(office.openings() - 1);
    office.recruit_again();
    Ok(())
}

pub trait Board: 'static {
    type Host: Host;

    fn host(&self) -> &Self::Host;
    fn primary(&self) -> Answer;
    fn topic(&self) -> String;
    fn idle_delay(&self) -> f64;
    fn openings(&self) -> i32;
    fn openings_changed(&self) -> Operation<()>;
    fn role(&self) -> Role;
}

enum Notice {
    Idle,
    Started(Role),
    Switched(Role),
}

fn notify(board: &impl Board, notice: Notice) {
    let primary = board.primary() as i64;
    let event = Event::info(c"StorageServerRecruitment");
    let event = match notice {
        Notice::Idle => event.detail(c"State", "Idle").detail(c"Primary", primary),
        Notice::Started(role) => event
            .detail(c"State", "Recruiting")
            .detail(c"IsTSS", role.headline())
            .detail(c"Primary", primary),
        Notice::Switched(role) => event
            .detail(c"State", "Recruiting")
            .detail(c"Primary", primary)
            .detail(c"IsTSS", role.headline()),
    };
    board.host().report(event.tracked(board.topic()));
}

enum Activity {
    Recruiting(Role),
    Idle,
}

async fn follow_activity(board: &impl Board, last: Role) -> Result<Activity, Fault> {
    let mut changed = board.openings_changed().fuse();
    let mut idle = match board.openings() {
        0 => board
            .host()
            .pause(board.idle_delay(), Priority::DATA_DISTRIBUTION),
        _ => pending().boxed_local(),
    }
    .fuse();
    select_biased! {
        changed = changed => {
            changed?;
            let role = board.role();
            if role != last {
                notify(board, Notice::Switched(role));
            }
            Ok(Activity::Recruiting(role))
        }
        idle = idle => idle.map(|()| Activity::Idle),
    }
}

pub async fn keep_posted(board: impl Board) -> Result<(), Fault> {
    loop {
        notify(&board, Notice::Idle);
        while board.openings() == 0 {
            board.openings_changed().await?;
        }
        let role = board.role();
        notify(&board, Notice::Started(role));
        let mut activity = Activity::Recruiting(role);
        while let Activity::Recruiting(role) = activity {
            activity = follow_activity(&board, role).await?;
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Tenant {
    pub resident: Resident,
    pub address: String,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Survey {
    pub tenants: Vec<Tenant>,
    pub recruiting: Vec<Address>,
    pub excluded: Vec<Address>,
    pub invalid: Vec<Address>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Call {
    pub excluded: BTreeSet<Address>,
    pub critical: Answer,
}

#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Muster {
    pub twin_target: i32,
    pub healthy_teams: i32,
    pub datacenters: usize,
}

#[repr(i32)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Aftermath {
    Continuing,
    Destroyed,
}

pub trait Agency: 'static {
    type Host: Host;
    type Candidate: Candidate;

    fn host(&self) -> &Self::Host;
    fn primary(&self) -> Answer;
    fn check_interval(&self) -> f64;
    fn spin_delay(&self) -> f64;
    fn survey(&self) -> Survey;
    fn name(&self, address: Address) -> String;
    fn muster(&self) -> Muster;
    fn twins(&self, missing: i32) -> Twins;
    fn set_role(&self, role: Role);
    fn ready(&self) -> Operation<()>;
    fn call(&self, call: &Call) -> Operation<Rc<Self::Candidate>>;
    fn controller_changed(&self) -> Operation<()>;
    fn health_changed(&self) -> Operation<()>;
    fn restarted(&self) -> Operation<()>;
    fn enlist(&self, candidate: &Self::Candidate, role: Role, pairing: Rc<Pairing>);
    fn doomed_twin(&self, place: usize) -> Option<ServerId>;
    fn kill_twin(&self, place: usize) -> Aftermath;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Check {
    Settled,
    Pending,
}

enum Step<C> {
    Found(Rc<C>),
    ControllerChanged,
    HealthChanged,
    Checked,
    Restarted,
}

struct Pending<C> {
    call: Call,
    answer: Eventual<Rc<C>>,
}

enum Alarm {
    Reaction,
    Later(Eventual<()>),
    Silent,
}

struct Recruiter<A: Agency> {
    agency: A,
    missing: i32,
    underway: Rc<Cell<i32>>,
    pairs: Crew,
    pairing: Rc<Pairing>,
    check: Check,
    alarm: Alarm,
    pending: Option<Pending<A::Candidate>>,
    crowds: BTreeMap<Address, usize>,
}

impl<A: Agency> Recruiter<A> {
    fn new(agency: A) -> Self {
        Self {
            alarm: Alarm::Reaction,
            agency,
            missing: 0,
            underway: Rc::default(),
            pairs: Crew::default(),
            pairing: Rc::default(),
            check: Check::Settled,
            pending: None,
            crowds: BTreeMap::new(),
        }
    }

    fn report(&self, event: Event) {
        self.agency.host().report(event);
    }

    fn primary(&self) -> i64 {
        self.agency.primary() as i64
    }

    fn twins(&self) -> Twins {
        self.agency.twins(self.missing)
    }

    fn check_if(&mut self, needed: Answer) {
        if (self.check, needed) == (Check::Settled, Answer::Yes) {
            self.alarm = Alarm::Reaction;
        }
    }

    fn count_twins(&mut self, target: i32) {
        let existing = self.twins().existing;
        let missing = target - existing as i32 - self.underway.get();
        if missing != self.missing {
            self.report(
                Event::info(c"TSS_RecruitUpdated")
                    .detail(c"Desired", i64::from(target))
                    .detail(c"Existing", existing)
                    .detail(c"InProgress", i64::from(self.underway.get()))
                    .detail(c"NotStarted", i64::from(missing))
                    .detail(c"Primary", self.primary()),
            );
            self.missing = missing;
            self.check_if(self.twins().needs_audit());
        }
    }

    fn exclude(&mut self) -> BTreeSet<Address> {
        let survey = self.agency.survey();
        let primary = self.primary();
        let debug = |kind| Event::new(Severity::Debug, kind).unnamed();
        self.crowds.clear();
        let blocking = survey
            .tenants
            .iter()
            .filter(|tenant| tenant.resident.occupation == Occupation::Blocking);
        for tenant in blocking {
            self.report(
                debug(c"DDRecruitExcl1")
                    .detail(c"Primary", primary)
                    .detail(c"Excluding", tenant.address.clone()),
            );
            *self.crowds.entry(tenant.resident.address).or_default() += 1;
        }
        for address in &survey.excluded {
            self.report(
                debug(c"DDRecruitExcl2")
                    .detail(c"Primary", primary)
                    .detail(c"Excluding", self.agency.name(*address)),
            );
        }
        for address in &survey.invalid {
            let event = debug(c"DDRecruitExclInvalidAddr");
            self.report(event.detail(c"Excluding", self.agency.name(*address)));
        }
        let residents: Vec<_> = survey
            .tenants
            .iter()
            .map(|tenant| tenant.resident)
            .collect();
        let barred = [survey.recruiting, survey.excluded, survey.invalid].concat();
        let exclusions = Exclusions::new(&residents, &barred);
        for crowd in &exclusions.crowded {
            self.report(
                debug(c"DDRecruitExcl3")
                    .detail(c"Primary", primary)
                    .detail(c"Excluding", self.agency.name(crowd.address))
                    .detail(c"IgnoredCount", crowd.ignored),
            );
        }
        exclusions.addresses
    }

    fn call(&mut self, muster: Muster) {
        let excluded = self.exclude();
        let (critical, severity) = match muster.healthy_teams {
            0 => (Answer::Yes, Severity::Warning),
            _ => (Answer::No, Severity::Info),
        };
        self.report(
            Event::new(severity, c"DDRecruiting")
                .unnamed()
                .detail(c"Primary", self.primary())
                .detail(c"State", "Sending request to CC")
                .detail(c"Exclusions", excluded.len())
                .detail(c"Critical", critical as i64)
                .detail(c"IncludedDCsSize", muster.datacenters),
        );
        if critical == Answer::Yes {
            let emergency = Event::new(Severity::Warning, c"DDRecruitingEmergency");
            self.report(emergency.detail(c"Primary", self.primary()));
        }
        let call = Call { excluded, critical };
        let stands = self
            .pending
            .as_ref()
            .is_some_and(|kept| kept.call == call && !kept.answer.is_settled());
        if !stands {
            let answer = Eventual::launch(self.agency.call(&call));
            self.pending = Some(Pending { call, answer });
        }
    }

    fn alarmed(&self) -> Operation<()> {
        match &self.alarm {
            Alarm::Reaction => self.agency.ready(),
            Alarm::Later(later) => later.clone().into_future().boxed_local(),
            Alarm::Silent => pending().boxed_local(),
        }
    }

    async fn step(&self) -> Result<Step<A::Candidate>, Fault> {
        let mut found = match &self.pending {
            Some(pending) => pending.answer.clone().into_future().boxed_local(),
            None => pending().boxed_local(),
        }
        .fuse();
        select_biased! {
            candidate = found => candidate.map(Step::Found),
            changed = self.agency.controller_changed().fuse() => {
                changed.map(|()| Step::ControllerChanged)
            }
            changed = self.agency.health_changed().fuse() => changed.map(|()| Step::HealthChanged),
            checked = self.alarmed().fuse() => checked.map(|()| Step::Checked),
            restarted = self.agency.restarted().fuse() => restarted.map(|()| Step::Restarted),
        }
    }

    fn report_stage(&self, stage: &'static str, worker: &Worker) {
        self.report(
            Event::info(c"TSS_Recruit")
                .detail(c"Stage", stage)
                .detail(c"Addr", self.agency.name(worker.home))
                .detail(c"Locality", worker.locality.clone())
                .detail(c"Primary", self.primary()),
        );
    }

    fn hold(&mut self, candidate: &A::Candidate, zone: Zone) {
        self.agency.set_role(Role::Twin);
        self.pairing = Rc::new(Pairing::within(zone));
        let (completed, underway) = (self.pairing.completed(), self.underway.clone());
        underway.set(underway.get() + 1);
        self.pairs.add(async move {
            completed.await?;
            underway.set(underway.get() - 1);
            Ok(())
        });
        self.agency
            .enlist(candidate, Role::Twin, self.pairing.clone());
        self.alarm = Alarm::Reaction;
    }

    fn assign(&mut self, candidate: &A::Candidate, team_exists: Answer) {
        let worker = candidate.worker();
        let crowd = self.crowds.get(&worker.home).copied().unwrap_or_default();
        if crowd >= MOST_SERVERS {
            self.report(
                Event::new(Severity::Alarm, c"StorageRecruiterTooManySSOnSameAddr")
                    .detail(c"Primary", self.primary())
                    .detail(c"Addr", self.agency.name(worker.home))
                    .detail(c"NumExistingSS", crowd),
            );
        }
        let held = self.pairing.held(&worker.zone);
        match self.twins().assign(team_exists, held) {
            Assignment::Hold => {
                self.report_stage("HoldTSS", &worker);
                self.hold(candidate, worker.zone);
            }
            Assignment::Pair => {
                self.agency.set_role(Role::Server);
                self.report_stage("PairSS", &worker);
                let pairing = std::mem::take(&mut self.pairing);
                self.agency.enlist(candidate, Role::Server, pairing);
            }
            Assignment::Alone => self.agency.enlist(candidate, Role::Server, Rc::default()),
        }
    }

    fn check_later(&mut self) {
        let interval = self.agency.check_interval();
        let later = self.agency.host().pause(interval, Priority::DEFAULT_DELAY);
        self.check = Check::Pending;
        self.alarm = Alarm::Later(Eventual::launch(later));
    }

    fn cancel(&mut self) {
        let reason = match self.missing {
            ..=0 => "TooMany",
            _ => "ZeroHealthyTeams",
        };
        let event = Event::new(Severity::Warning, c"TSS_RecruitCancelled");
        self.report(event.detail(c"Reason", reason));
        self.pairing.cancel();
        self.pairing = Rc::default();
        self.agency.set_role(Role::Server);
    }

    fn kill(&self, place: usize) -> Aftermath {
        let doomed = self.agency.doomed_twin(place);
        doomed.map_or(Aftermath::Continuing, |twin| {
            let reason = match self.twins().none_healthy {
                Answer::Yes => "ZeroHealthyTeams",
                Answer::No => "TooMany",
            };
            self.report(
                Event::new(Severity::Warning, c"TSS_DDKill")
                    .detail(c"TSSID", twin.short())
                    .detail(c"Reason", reason),
            );
            self.agency.kill_twin(place)
        })
    }

    fn audit(&mut self) -> Aftermath {
        let audit = self.twins().audit();
        match audit.response {
            Response::Cancel => {
                self.cancel();
                self.check_later();
                Aftermath::Continuing
            }
            Response::Kill => {
                let destroyed = (0..audit.kills)
                    .map(|place| self.kill(place))
                    .find(|aftermath| *aftermath == Aftermath::Destroyed);
                match destroyed {
                    Some(destroyed) => destroyed,
                    None => {
                        self.check_later();
                        Aftermath::Continuing
                    }
                }
            }
            Response::Recheck => {
                self.check_later();
                Aftermath::Continuing
            }
            Response::Rest => {
                self.check = Check::Settled;
                self.alarm = Alarm::Silent;
                Aftermath::Continuing
            }
        }
    }

    async fn turn(&mut self) -> Result<Aftermath, Fault> {
        let muster = self.agency.muster();
        self.count_twins(muster.twin_target);
        self.call(muster);
        let team_exists = match muster.healthy_teams {
            0 => Answer::No,
            _ => Answer::Yes,
        };
        let aftermath = match self.step().await? {
            Step::Found(candidate) => {
                self.assign(&candidate, team_exists);
                Aftermath::Continuing
            }
            Step::ControllerChanged => {
                self.pending = None;
                Aftermath::Continuing
            }
            Step::HealthChanged => {
                self.check_if(self.twins().needs_audit_when_unhealthy());
                Aftermath::Continuing
            }
            Step::Checked => self.audit(),
            Step::Restarted => Aftermath::Continuing,
        };
        let paused = match aftermath {
            Aftermath::Destroyed => ready(Ok(())).boxed_local(),
            Aftermath::Continuing => {
                let host = self.agency.host();
                host.pause(self.agency.spin_delay(), Priority::DATA_DISTRIBUTION)
            }
        };
        paused.await.map(|()| aftermath)
    }
}

pub async fn recruit(agency: impl Agency) -> Result<(), Fault> {
    let mut recruiter = Recruiter::new(agency);
    recruiter.report(Event::new(Severity::Debug, c"TSS_RecruitUpdated").detail(c"Count", 0i64));
    let mut aftermath = Aftermath::Continuing;
    while aftermath == Aftermath::Continuing {
        aftermath = match recruiter.turn().await {
            Err(fault) if fault.code == ErrorCode::TIMED_OUT => Aftermath::Continuing,
            settled => settled?,
        };
    }
    Ok(())
}
