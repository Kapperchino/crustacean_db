use std::{
    cell::{Cell, RefCell},
    collections::{BTreeMap, VecDeque},
    rc::Rc,
};

use crustacean_core::{error::ErrorCode, tag::Tag};
use crustacean_log::{
    founding::Notes,
    generation::Settings,
    identity::LogId,
    keys::ENCRYPTION_MODE,
    office::{Activity, Beginning, Call, Fate, IdleLog, SharedLogOffice, spill_when_idle},
    queue_commit::Committing,
    reception::{Encryption, EncryptionDesk, check_encryption},
    rejoining::{Primacy, rejoin},
    replay::EmptyCheck,
    restoration::{Heir, Remnant, Restoration},
    service::Reach,
    upkeep::Upkeep,
};
use crustacean_native_files::disk::Disk;
use crustacean_native_network::service::Asked;
use crustacean_redwood_tree::foundation::Mode;
use crustacean_runtime::{
    event::Event,
    fault::Fault,
    host::{Host, Operation},
    promise::{Promise, Promised},
    trigger::{Trigger, Watched},
};
use crustacean_storage::{ring::Disposal, table::Row};
use crustacean_wire::{
    interface::{
        log::TLogInterface, recruitment::InitializeTLogRequest, settings::EncryptionKind,
        worker::EncryptionModeRequest,
    },
    uid::Uid,
};
use crustacean_worker::role::Role;
use futures::{
    FutureExt,
    future::{join_all, pending, try_join},
};

use crate::{
    doors::Doors,
    employment::refresh,
    insistence::{insist, unless_gone},
    voice::Voice,
};

use super::{
    cellar::Cellar,
    deadline::{Limit, within},
    desks::{Desks, Opened},
    era::{Era, House, Terms},
    lineage::{Returner, news_of},
    recruit::{Draft, Hired, hire, settle_in, show_doors},
    service::Service,
};

const CREATION: Limit = Limit {
    seconds: 10.0,
    activity: c"TLogInit",
};
const IDLE_VOLATILE_BYTES: i64 = 40_000_000;
const ABANDONED: Fault = Fault::genuine(ErrorCode::END_OF_STREAM);

#[derive(Default)]
pub struct Requests {
    waiting: RefCell<VecDeque<Asked<InitializeTLogRequest>>>,
    arrived: Trigger,
}

impl Requests {
    pub fn push(&self, asked: Asked<InitializeTLogRequest>) {
        self.waiting.borrow_mut().push_back(asked);
        self.arrived.fire();
    }

    fn take(&self) -> Option<Asked<InitializeTLogRequest>> {
        self.waiting.borrow_mut().pop_front()
    }

    async fn heard(self: Rc<Self>) -> Result<(), Fault> {
        while self.waiting.borrow().is_empty() {
            self.arrived.next().await?;
        }
        Ok(())
    }

    pub fn refuse(&self) {
        let waiting = self.waiting.take();
        waiting.into_iter().for_each(|asked| {
            asked.caller.answer(Err(ErrorCode::RECRUITMENT_FAILED));
        });
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Stage {
    Opening,
    Working,
}

pub struct Office {
    pub stage: Cell<Stage>,
    pub house: Rc<House>,
    pub doors: Doors,
    pub cellar: Rc<Cellar<Disk>>,
    pub requests: Rc<Requests>,
    pub active: Rc<Watched<Uid>>,
    pub beginning: Beginning,
    pub recovered: Promise<()>,
    pub closed: Promise<()>,
    pub change: RefCell<Promised<()>>,
    pub hires: RefCell<BTreeMap<Uid, Promised<Result<TLogInterface, ErrorCode>>>>,
}

impl Office {
    fn voice(&self) -> Voice {
        self.house.voice()
    }
}

struct Successor {
    house: Rc<House>,
    doors: Doors,
    desks: RefCell<BTreeMap<LogId, Rc<Desks>>>,
    removals: RefCell<Vec<Promised<()>>>,
    registered: Promise<()>,
}

impl Successor {
    fn era(&self, id: LogId) -> Rc<Era> {
        self.house.eras.borrow()[&id].clone()
    }
}

impl Heir for Successor {
    fn adopt_encryption(&self, mode: &[u8]) {
        let text = String::from_utf8_lossy(mode).into_owned();
        let known = text.parse().ok().and_then(Mode::parse);
        self.house.encryption.set(known);
        let read = Event::info(c"PersistEncryptionAtRestModeRead").unnamed();
        self.house.voice().report(read.detail(c"Mode", text));
    }

    fn quit_simulation(&self) {}

    fn revive(&self, remnant: &Remnant) {
        let LogId([first, second]) = remnant.id;
        let id = Uid { first, second };
        let Opened { interface, desks } = Desks::open(&self.doors, id, self.house.id);
        show_doors(&self.doors, Role::TransactionLog, &interface);
        self.desks.borrow_mut().insert(remnant.id, desks);
        let draft = Draft {
            terms: Terms {
                remote_tag: Tag::INVALID,
                primacy: Primacy::Primary,
                recruitment: Uid::default(),
            },
            settings: Settings {
                id: remnant.id,
                router_tags: remnant.router_tags,
                state_tags: remnant.state_tags,
                tags: Default::default(),
                spill_type: remnant.spill_type,
                protocol: remnant.protocol,
            },
            origination: "Restored",
        };
        let era = settle_in(&self.house, interface, draft);
        era.berth.locality.set(remnant.locality);
    }

    fn rejoin(&self, id: LogId) {
        let era = self.era(id);
        let returner = Returner::new(
            &self.house,
            &era,
            self.registered.promised(),
            Primacy::Remote,
        );
        let removed = Promised::launch(self.house.household.host(), rejoin(returner));
        self.removals.borrow_mut().push(removed.clone());
        era.berth.follow_removal(removed);
    }

    fn abandoned(&self) -> Operation<()> {
        let removals = self.removals.borrow().clone();
        async move {
            join_all(removals).await;
            Ok(())
        }
        .boxed_local()
    }

    fn resume(&self, id: LogId) {
        let desks = self.desks.borrow()[&id].clone();
        let service = Service::new(&self.house, &self.era(id), &desks);
        self.house.crew.add(service.serve(Reach::Unrecovered));
    }

    fn register(&self) {
        if !self.registered.is_settled() {
            self.registered.settle(Ok(()));
        }
    }
}

struct Inquiry {
    house: Rc<House>,
    known: Rc<Cell<Option<Mode>>>,
}

impl EncryptionDesk for Inquiry {
    fn prepare(&self) {}

    fn news(&self) -> Operation<()> {
        self.house.household.news.next_change().boxed_local()
    }

    fn ask(&self) -> Operation<()> {
        let news = news_of(&self.house);
        let (network, log) = (self.house.household.network.clone(), self.house.id);
        let station = network.station();
        let place = news.map(|news| station.place(&news.controller.get_encryption_mode));
        let known = self.known.clone();
        async move {
            let place = match place {
                Some(place) => place,
                None => pending().await,
            };
            let request = |reply| EncryptionModeRequest { log, reply };
            let reply = unless_gone(insist(network, place, request).await).await?;
            known.set(Some(match reply.kind {
                EncryptionKind::Disabled => Mode::Disabled,
                EncryptionKind::DomainAware => Mode::DomainAware,
                EncryptionKind::ClusterAware => Mode::ClusterAware,
            }));
            Ok(())
        }
        .boxed_local()
    }

    fn report_answer(&self) {
        let mode = self.known.get().map_or(-1, |mode| mode as i64);
        let answered = Event::info(c"GetEncryptionAtRestMode");
        self.house.voice().report(answered.detail(c"Mode", mode));
    }

    fn report_failure(&self, fault: &Fault) {
        let failed = Event::info(c"GetEncryptionAtRestError").because(*fault);
        self.house.voice().report(failed);
    }

    fn encryption(&self) -> Encryption {
        match self.house.encryption.get() {
            None => Encryption::Unknown,
            held if held == self.known.get() => Encryption::Agreed,
            Some(_) => Encryption::Contradicted,
        }
    }

    fn report_contradiction(&self) {
        let mode = |mode: Option<Mode>| mode.map_or(-1, |mode| mode as i64);
        self.house.voice().report(
            Event::info(c"EncryptionAtRestMismatch")
                .detail(c"Expected", mode(self.known.get()))
                .detail(c"Present", mode(self.house.encryption.get())),
        );
    }

    fn adopt(&self) -> Operation<()> {
        let mode = self.known.get();
        self.house.encryption.set(mode);
        let code = mode.map_or(0, |mode| mode as u32);
        let row = Row {
            key: ENCRYPTION_MODE.into(),
            value: code.to_string().into(),
        };
        Notes(self.house.shared.clone()).write(row).boxed_local()
    }

    fn report_adopted(&self) {
        let mode = self.house.encryption.get().map_or(-1, |mode| mode as i64);
        let adopted = Event::info(c"PersistEncryptionAtRestMode");
        self.house.voice().report(adopted.detail(c"Mode", mode));
    }
}

struct Idle {
    house: Rc<House>,
    active: Rc<Watched<Uid>>,
    voice: Voice,
}

fn activity(active: &Watched<Uid>, own: Uid) -> Activity {
    match active.get() == own {
        true => Activity::Active,
        false => Activity::Superseded,
    }
}

impl IdleLog for Idle {
    type Host = Voice;

    fn host(&self) -> &Voice {
        &self.voice
    }

    fn activity(&self) -> Activity {
        activity(&self.active, self.house.id)
    }

    fn spill(&self) {
        let spilling = Event::info(c"SharedTLogBeginSpilling");
        let now_active = self.active.get().abbreviated();
        self.voice.report(spilling.detail(c"NowActive", now_active));
        self.house.shared.volatile_bytes.set(IDLE_VOLATILE_BYTES);
    }

    fn report_active(&self) {
        let skipped = Event::info(c"SharedTLogSkipSpilling");
        let now_active = self.active.get().abbreviated();
        self.voice.report(skipped.detail(c"NowActive", now_active));
    }
}

pub struct Bureau {
    pub office: Rc<Office>,
    pub voice: Voice,
}

impl SharedLogOffice for Bureau {
    type Host = Voice;

    fn host(&self) -> &Voice {
        &self.voice
    }

    fn open_storage(&self) -> Operation<()> {
        let opened = self.office.house.engine.opened();
        within(self.voice.clone(), CREATION, opened).boxed_local()
    }

    fn beginning(&self) -> Beginning {
        self.office.beginning
    }

    fn restore(&self) -> Operation<()> {
        let house = &self.office.house;
        let restoration = Restoration {
            shared: house.shared.clone(),
            heir: Box::new(Successor {
                house: house.clone(),
                doors: self.office.doors.clone(),
                desks: RefCell::default(),
                removals: RefCell::default(),
                registered: Promise::default(),
            }),
        };
        restoration.run().boxed_local()
    }

    fn found(&self) -> Operation<()> {
        let shared = &self.office.house.shared;
        let checked = EmptyCheck(shared.clone()).run();
        let founded = Notes(shared.clone()).found();
        let both = try_join(checked, founded).map(|both| both.map(drop));
        within(self.voice.clone(), CREATION, both.boxed_local()).boxed_local()
    }

    fn announce_recovery(&self) {
        let recovered = &self.office.recovered;
        if !recovered.is_settled() {
            recovered.settle(Ok(()));
        }
    }

    fn begin_work(&self) {
        self.office.stage.set(Stage::Working);
        let house = &self.office.house;
        house.crew.add(Committing::new(house.shared.clone()).run());
        house.crew.add(Upkeep(house.shared.clone()).run());
        house.crew.add(check_encryption(Inquiry {
            house: house.clone(),
            known: Rc::default(),
        }));
        let host = house.household.host().clone();
        house
            .crew
            .add(refresh(host, Role::SharedTransactionLog, house.id));
    }

    fn listen(&self, call: Call) -> Operation<()> {
        match call {
            Call::Recruitment => self.office.requests.clone().heard().boxed_local(),
            Call::Failure => self.office.house.crew.failure().boxed_local(),
            Call::Activity => self.office.change.borrow().clone().boxed_local(),
        }
    }

    fn recruit(&self) -> Result<(), Fault> {
        let office = &self.office;
        let asked = office.requests.take();
        let Asked { request, caller } =
            asked.ok_or_else(|| Fault::violated("a recruitment was heard"))?;
        let recruitment = request.recruitment;
        let known = office.hires.borrow().get(&recruitment).cloned();
        let answer = known.unwrap_or_else(|| {
            let hired = Hired::default();
            let answer = hired.promised();
            office
                .hires
                .borrow_mut()
                .insert(recruitment, answer.clone());
            hire(&office.house, &office.doors, request, hired);
            answer
        });
        office.house.crew.add(async move {
            caller.answer(answer.await?);
            Ok(())
        });
        Ok(())
    }

    fn activity(&self) -> Activity {
        activity(&self.office.active, self.office.house.id)
    }

    fn take_over(&self) {
        let now_active = self.office.active.get().abbreviated();
        let active = Event::info(c"SharedTLogNowActive").detail(c"NowActive", now_active);
        self.voice.report(active);
        let shared = &self.office.house.shared;
        shared.volatile_bytes.set(shared.tuning.spill_threshold);
    }

    fn step_back(&self) {
        let house = &self.office.house;
        house.stop_every_log(house.id);
        let now_active = self.office.active.get().abbreviated();
        let queued = Event::info(c"SharedTLogQueueSpilling").detail(c"NowActive", now_active);
        self.voice.report(queued);
        house.crew.add(spill_when_idle(Idle {
            house: house.clone(),
            active: self.office.active.clone(),
            voice: self.voice.clone(),
        }));
    }

    fn follow_activity(&self) {
        self.office.change.replace(self.office.active.next_change());
    }

    fn terminate(&self, fault: &Fault) {
        self.office.house.shared.terminated.set(true);
        let failed = Event::info(c"TLogError").because(*fault);
        self.voice.report(failed);
    }

    fn refuse_recruits(&self) {
        self.office.requests.refuse();
    }

    fn abandon_recoveries(&self) {
        self.office.house.every_era().iter().for_each(|era| {
            let complete = &era.generation.recovery.complete;
            if !complete.is_settled() {
                complete.settle(Err(ABANDONED));
            }
        });
    }

    fn close_storage(&self, fate: Fate) {
        let house = &self.office.house;
        house.crew.dismiss();
        let eras = house.eras.take();
        eras.values().for_each(|era| era.berth.crew.dismiss());
        drop(eras);
        house.shared.registry.clear();
        let closing = self.office.cellar.close(match fate {
            Fate::Kept => Disposal::Keep,
            Fate::Destroyed => Disposal::Delete,
        });
        let closed = self.office.closed.clone();
        let settled = closing.map(move |outcome| closed.settle(outcome));
        house.household.host().spawn(settled.boxed_local());
    }

    fn report_end(&self, fault: &Fault) {
        let ended = Event::info(c"TLogTerminated").because(*fault);
        self.voice.report(ended);
    }
}

impl Bureau {
    pub fn abandon(&self, fault: Fault) {
        self.terminate(&fault);
        self.announce_recovery();
        self.refuse_recruits();
        self.abandon_recoveries();
        self.close_storage(Fate::Kept);
    }

    pub fn new(office: &Rc<Office>) -> Self {
        Self {
            voice: office.voice(),
            office: office.clone(),
        }
    }
}
