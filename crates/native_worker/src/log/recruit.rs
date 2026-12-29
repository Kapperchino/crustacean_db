use std::{
    cell::{OnceCell, RefCell},
    rc::Rc,
};

use crustacean_core::{error::ErrorCode, tag::Locality, version::Version};
use crustacean_log::{
    following::follow_log_system,
    founding::Founding,
    generation::{Generation, Inheritance as Legacy, Readiness, Settings, SpillType},
    pull::{Knowledge, Pull},
    recruit::{Commission, Completion, Inheritance, LogRecruit, Origin, Place, Route, recruit},
    rejoining::{Primacy, rejoin},
    service::Reach,
};
use crustacean_runtime::{
    crew::Crew,
    event::Event,
    fault::Fault,
    host::{Host, Operation},
    promise::{Promise, Promised},
};
use crustacean_wire::{
    domain::Flag,
    interface::{
        log::TLogInterface, log_system::LogSystemKind, recruitment::InitializeTLogRequest,
        settings::SpillKind,
    },
    uid::Uid,
};
use crustacean_worker::role::{Beginning, Role, Trait};
use futures::{
    FutureExt, TryFutureExt,
    future::{Either, select},
};

use crate::{doors::Doors, employment::Post, voice::Voice};

use super::{
    deadline::{Limit, within},
    desks::{Desks, Opened},
    era::{Berth, Era, House, Mooring, Terms, log_id},
    lineage::{Descendant, Predecessors, Returner},
    service::{Service, answer_recovery},
};

const CREATION: Limit = Limit {
    seconds: 10.0,
    activity: c"TLogInit",
};
pub const PROTOCOL: u64 = 0x0FDB_00B0_7300_0000;

pub type Hired = Promise<Result<TLogInterface, ErrorCode>>;

pub fn primacy(is_primary: Flag) -> Primacy {
    match is_primary {
        Flag::On => Primacy::Primary,
        Flag::Off => Primacy::Remote,
    }
}

pub fn show_doors(doors: &Doors, role: Role, interface: &TLogInterface) {
    let post = Post {
        role,
        id: interface.id,
    };
    let host = doors.0.host();
    let streams = [
        ("recruited.peekMessages", interface.peek.clone()),
        ("recruited.peekStreamMessages", interface.peek_stream()),
        ("recruited.popMessages", interface.pop()),
        ("recruited.commit", interface.commit()),
        ("recruited.lock", interface.lock()),
        (
            "recruited.getQueuingMetrics",
            interface.get_queuing_metrics(),
        ),
        ("recruited.confirmRunning", interface.confirm_running()),
        ("recruited.waitFailure", interface.wait_failure()),
        ("recruited.recoveryFinished", interface.recovery_finished()),
        ("recruited.disablePopRequest", interface.disable_pop()),
        ("recruited.enablePopRequest", interface.enable_pop()),
        ("recruited.snapRequest", interface.snapshot()),
    ];
    streams
        .into_iter()
        .for_each(|(name, stream)| post.show(host, name, &stream));
}

pub struct Draft {
    pub terms: Terms,
    pub settings: Settings,
    pub origination: &'static str,
}

pub fn settle_in(house: &Rc<House>, interface: TLogInterface, draft: Draft) -> Rc<Era> {
    let household = &house.household;
    let berth = Berth::new(household, interface.id, draft.terms);
    household.begin(Beginning {
        role: Role::TransactionLog,
        id: interface.id,
        worker: household.worker.get().copied().unwrap_or_default(),
        origination: draft.origination.to_owned(),
        traits: vec![Trait {
            name: c"SharedTLog".to_owned(),
            value: house.id.abbreviated().into(),
        }],
    });
    let generation = Generation::new(
        berth.voice(),
        house.shared.clone(),
        Box::new(Mooring(berth.clone())),
        draft.settings,
    );
    let era = Rc::new(Era {
        generation: Rc::new(generation),
        berth,
        interface,
    });
    house.enroll(&era);
    era
}

struct Candidate {
    house: Rc<House>,
    doors: Doors,
    request: InitializeTLogRequest,
    interface: TLogInterface,
    desks: Rc<Desks>,
    hired: Hired,
    voice: Voice,
    era: OnceCell<Rc<Era>>,
    updater: RefCell<Option<Crew>>,
}

impl Candidate {
    fn era(&self) -> &Rc<Era> {
        self.era.get().expect("a recruited log has begun")
    }

    fn is_inherited(&self) -> bool {
        self.request.recover_from.kind == LogSystemKind::TagPartitioned
    }
}

pub fn hire(house: &Rc<House>, doors: &Doors, request: InitializeTLogRequest, hired: Hired) {
    let id = Uid::random();
    let Opened { interface, desks } = Desks::open(doors, id, house.id);
    let candidate = Candidate {
        voice: Voice {
            host: house.household.host().clone(),
            id,
        },
        house: house.clone(),
        doors: doors.clone(),
        request,
        interface,
        desks,
        hired,
        era: OnceCell::new(),
        updater: RefCell::default(),
    };
    house.crew.add(recruit(candidate));
}

impl LogRecruit for Candidate {
    type Host = Voice;

    fn host(&self) -> &Voice {
        &self.voice
    }

    fn begin(&self) {
        let (house, request) = (&self.house, &self.request);
        show_doors(&self.doors, Role::TransactionLog, &self.interface);
        house.stop_every_log(self.interface.id);
        let settings = Settings {
            id: log_id(self.interface.id),
            router_tags: request.log_router_tags,
            state_tags: request.transaction_state_tags,
            tags: request.all_tags.iter().copied().collect(),
            spill_type: match request.spill_type.kind {
                SpillKind::Value => SpillType::Value,
                SpillKind::Unset | SpillKind::Reference => SpillType::Reference,
            },
            protocol: PROTOCOL,
        };
        let draft = Draft {
            terms: Terms {
                remote_tag: request.remote_tag,
                primacy: primacy(request.is_primary),
                recruitment: request.recruitment,
            },
            settings,
            origination: match self.is_inherited() {
                true => "Recovered",
                false => "Recruited",
            },
        };
        let era = settle_in(house, self.interface.clone(), draft);
        let marks = &era.generation.marks;
        marks.locality.set(request.locality);
        era.berth.locality.set(request.locality);
        marks.recovery_count.set(request.epoch);
        marks
            .recovery_transaction
            .set(request.recovery_transaction_version);
        let returner = Returner::new(
            house,
            &era,
            Promised::settled(Ok(())),
            era.berth.terms.primacy,
        );
        let removed = Promised::launch(house.household.host(), rejoin(returner));
        era.berth.follow_removal(removed);
        house
            .shared
            .registry
            .append_to_pop(era.generation.settings.id);
        house
            .shared
            .registry
            .append_to_spill(era.generation.settings.id);
        self.voice.report(
            Event::info(c"TLogStart")
                .detail(c"RecoveryCount", request.epoch as i64)
                .detail(
                    c"RecoveryTxnVersion",
                    request.recovery_transaction_version.0,
                )
                .detail(c"IsPrimary", i64::from(request.is_primary == Flag::On)),
        );
        self.era.get_or_init(|| era);
    }

    fn origin(&self) -> Origin {
        match self.is_inherited() {
            true => Origin::Inherited,
            false => Origin::Founded,
        }
    }

    fn check_removal(&self) -> Result<(), Fault> {
        match self.era().berth.removed().outcome() {
            None => Ok(()),
            Some(outcome) => Err(outcome.err().unwrap_or(Fault::INTERNAL)),
        }
    }

    fn inherit(&self) {
        let request = &self.request;
        self.era().generation.inherit(Legacy {
            start: request.start_version,
            recover_at: request.recover_at,
            tags: request.all_tags.clone(),
            older_generations: request.old_generation_recover_at.clone(),
        });
    }

    fn found(&self) -> Operation<()> {
        let era = self.era();
        let founding = Founding(era.generation.clone()).run().boxed_local();
        let either = select(founding, era.berth.removed());
        let founded = either.map(|ended| ended.factor_first().0).boxed_local();
        within(self.voice.clone(), CREATION, founded).boxed_local()
    }

    fn report_recovery(&self) {
        let request = &self.request;
        self.house.voice().report(
            Event::info(c"TLogRecover")
                .detail(c"LogId", self.era().generation.settings.id)
                .detail(c"At", request.recover_at.0)
                .detail(c"Known", request.known_committed.0)
                .detail(
                    c"Unrecovered",
                    self.era().generation.marks.unrecovered_before.get().0,
                )
                .detail(c"Locality", i64::from(request.locality.0))
                .detail(c"LogRouterTags", i64::from(request.log_router_tags)),
        );
    }

    fn completion(&self) -> Completion {
        match self.era().generation.recovery.complete.is_settled() {
            true => Completion::Announced,
            false => Completion::Awaited,
        }
    }

    fn follow_log_system(&self) {
        let crew = Crew::default();
        let descendant = Descendant {
            house: self.house.clone(),
            era: self.era().clone(),
            source: self.request.recover_from.clone(),
        };
        crew.add(follow_log_system(descendant).map_ok(|never| match never {}));
        self.updater.replace(Some(crew));
    }

    fn open(&self) {
        let marks = &self.era().generation.marks;
        marks.readiness.set(Readiness::Initialized);
        self.house.shared.enrolled.fire();
    }

    fn inheritance(&self) -> Inheritance {
        let (request, generation) = (&self.request, &self.era().generation);
        Inheritance {
            primacy: primacy(request.is_primary),
            place: match request.locality {
                Locality::SATELLITE => Place::Satellite,
                _ => Place::Region,
            },
            commission: match generation.stopped.is_settled() {
                true => Commission::Stopped,
                false => Commission::Open,
            },
            source_routers: request.recover_from.log_router_tags as usize,
            wanted_tags: request.recover_tags.len(),
            unrecovered_before: generation.marks.unrecovered_before.get(),
            recover_at: request.recover_at,
            known_committed: request.known_committed,
        }
    }

    fn demand_health_checks(&self) {}

    fn release_health_checks(&self) {}

    fn pull(&self, route: Route) -> Operation<()> {
        let (request, era) = (&self.request, self.era());
        let (tags, begin, knowledge) = match route {
            Route::Routers => {
                era.berth.pop_routers_to.set(request.recover_at);
                (
                    vec![era.berth.terms.remote_tag],
                    era.generation.marks.unrecovered_before.get(),
                    Knowledge::FromPops,
                )
            }
            Route::Logs | Route::Nothing => (
                request.recover_tags.clone(),
                Version(request.known_committed.0 + 1),
                Knowledge::Untold,
            ),
        };
        let pull = Pull {
            generation: era.generation.clone(),
            source: Box::new(Predecessors::new(era, tags)),
            begin,
            end: Some(request.recover_at),
            knowledge,
        };
        let ends = select(era.berth.removed(), era.berth.halted.next());
        let interrupted = ends.map(|ended| ended.factor_first().0);
        select(pull.run().boxed_local(), interrupted)
            .map(|ended| match ended {
                Either::Left((pulled, _)) => pulled,
                Either::Right((interrupted, _)) => interrupted,
            })
            .boxed_local()
    }

    fn adopt_recovery_version(&self) {
        let marks = &self.era().generation.marks;
        marks.known_committed.set(self.request.recover_at);
    }

    fn catch_up(&self) {
        self.era().generation.catch_up(self.request.recover_at);
    }

    fn answer_recovery(&self) {
        answer_recovery(self.era(), &self.desks);
    }

    fn complete(&self) {
        self.era().generation.recovery.complete.settle(Ok(()));
    }

    fn duty(&self) -> Operation<()> {
        let era = self.era();
        select(era.generation.committing.promised(), era.berth.removed())
            .map(|ended| ended.factor_first().0)
            .boxed_local()
    }

    fn refuse(&self) {
        self.hired.settle(Ok(Err(ErrorCode::RECRUITMENT_FAILED)));
    }

    fn accept(&self) {
        self.hired.settle(Ok(Ok(self.interface.clone())));
        self.voice.report(
            Event::info(c"TLogReady").detail(c"Locality", i64::from(self.request.locality.0)),
        );
        drop(self.updater.take());
    }

    fn remove(&self) -> Result<(), Fault> {
        self.house.remove(self.era())
    }

    fn serve(&self, reach: Reach) -> Operation<()> {
        Service::new(&self.house, self.era(), &self.desks).serve(reach)
    }
}
