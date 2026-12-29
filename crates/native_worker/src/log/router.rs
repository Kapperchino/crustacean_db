use std::{
    cell::{Cell, RefCell},
    rc::Rc,
};

use crustacean_core::{
    error::ErrorCode,
    tag::{Locality, Tag},
    version::Version,
};
use crustacean_log_cursor::{
    cursor::Shared,
    ledger::{Popped, Shape},
    network::{Emptiness, Identity, Request, Signal, Turn},
    post::StreamCall,
    post::{Appointment, Listing, Office, PeekCall, PopCall, Post as Watch, Receipt, Reign, Stage},
    reader::{Reply, Spill},
    router::{Answer, Batching, Epoch, Fetching, Limits, Outlet, Router, Source, Upstream},
};
use crustacean_log_system::{
    history::Uid as LogId,
    peek::Source as Origin,
    placement::{Placement, Realm as Region},
    pops::Goal,
    satellite::SatelliteTeams,
};
use crustacean_native_network::service::{Asked, Caller};
use crustacean_runtime::{
    event::Event,
    fault::Fault,
    host::{Host, Operation},
    promise::Promised,
};
use crustacean_wire::{
    domain::Flag,
    interface::{
        common::Void,
        database_info::RecoveryState,
        log::{TLogPeekReply, TLogPeekRequest},
        log_system::{LogSystemConfig, LogSystemKind, TLogSet},
        recruitment::InitializeLogRouterRequest,
    },
    uid::Uid,
};
use crustacean_worker::role::Role;
use futures::FutureExt;

use crate::{
    counters::{Counters, Ledger},
    doors::Doors,
    employment::Post,
    epoch::{attributes, policy},
    household::Household,
    voice::Voice,
};

use super::{
    desks::{Desks, Opened},
    era::Outlook,
    keeper::{Rails, Sheet},
    realm::{Realm, Scope},
    recruit::show_doors,
};

const GOT_MORE: usize = 0;
const GOT_BLOCKED: usize = 1;
const COUNTED: [&std::ffi::CStr; 2] = [c"GetMoreCount", c"GetMoreBlockedCount"];
const SHAPE: Shape = Shape {
    block_bytes: 10_000_000,
    largest_message: 120_009,
    full_reply_bytes: 150_000,
};
const REFRESH: f64 = 60.0;

type Relay = Router<Rails, Headwaters>;

#[derive(Default)]
struct Waits {
    total: Cell<f64>,
    longest: Cell<f64>,
}

impl Waits {
    fn add(&self, seconds: f64) {
        self.total.set(self.total.get() + seconds);
        self.longest.set(self.longest.get().max(seconds));
    }

    fn noted(
        &self,
        event: Event,
        total: &'static std::ffi::CStr,
        longest: &'static std::ffi::CStr,
    ) -> Event {
        let milliseconds = |seconds: &Cell<f64>| (1000.0 * seconds.take()) as i64;
        event
            .detail(total, milliseconds(&self.total))
            .detail(longest, milliseconds(&self.longest))
    }
}

struct Station {
    household: Rc<Household>,
    rails: Rails,
    id: Uid,
    tag: Tag,
    realm: Outlook,
    remote_logs: RefCell<Placement>,
    location: Cell<Option<Identity>>,
    counters: Rc<Counters>,
    held_back: Waits,
    fetched: Waits,
}

struct Change(Promised<()>);

impl Signal for Change {
    fn wait(&self) -> Operation<()> {
        self.0.clone().boxed_local()
    }
}

struct Headwaters(Rc<Station>);

fn draw(count: usize) -> usize {
    Uid::random().first as usize % count
}

impl Upstream for Headwaters {
    type Page = Sheet;
    type Signal = Change;

    fn next_change(&self) -> Change {
        Change(self.0.realm.next_change())
    }

    fn peek(&self, begin: Version, source: Source) -> Result<Option<Shared<Sheet>>, Fault> {
        let origin = match source {
            Source::Primary => Origin::Primary,
            Source::Satellite => Origin::Satellite,
        };
        let Station { id, tag, realm, .. } = self.0.as_ref();
        let worker = LogId([id.first, id.second]);
        let realm = realm.get();
        Ok(realm.map(|realm| realm.peek_for_worker(worker, *tag, begin, origin)))
    }

    fn pop(&self, to: Version) -> Result<(), Fault> {
        let tag = Tag {
            locality: match self.0.tag.locality {
                Locality::LOG_ROUTER => Locality::LOG_ROUTER_MAPPED,
                other => other,
            },
            ..self.0.tag
        };
        let goal = Goal {
            up_to: to,
            known_committed: Version(0),
        };
        let realm = self.0.realm.get();
        realm
            .into_iter()
            .for_each(|realm| realm.pop(tag, goal, Locality::INVALID));
        Ok(())
    }

    fn destinations(&self, tags: &[[u8; Tag::ENCODED_SIZE]]) -> Result<Vec<u16>, Fault> {
        let tags = tags.iter().copied().map(Tag::from);
        let mut placement = self.0.remote_logs.borrow_mut();
        let servers = placement.servers_for(tags, &mut draw);
        Ok(servers.into_iter().map(|server| server as u16).collect())
    }

    fn note_location(&self, location: Option<Identity>) {
        self.0.location.set(location);
        let known = Event::info(c"LogRouterPeekLocation").detail(c"LogID", located(location));
        let topic = format!("{}.PeekLocation", self.0.id.abbreviated());
        self.0.rails.voice.report(known.tracked(topic));
    }

    fn note_fetch(&self, fetching: Fetching) {
        let now = self.0.rails.voice.now();
        self.0.counters.add(now, GOT_MORE, 1);
        let blocked = i64::from(fetching == Fetching::Blocked);
        self.0.counters.add(now, GOT_BLOCKED, blocked);
    }

    fn note_fetched(&self, seconds: f64) {
        self.0.fetched.add(seconds);
    }

    fn note_held_back(&self, seconds: f64) {
        self.0.held_back.add(seconds);
    }
}

fn located(location: Option<Identity>) -> String {
    location.map_or_else(|| "[not set]".to_owned(), |location| location.to_string())
}

struct Letter(RefCell<Option<Caller<TLogPeekReply>>>);

impl Letter {
    fn conclude(&self, reply: Result<TLogPeekReply, ErrorCode>) {
        let caller = self.0.take().into_iter();
        caller.for_each(|caller| caller.answer(reply.clone()));
    }
}

impl Answer for Letter {
    fn send(&self, reply: Reply<Vec<u8>>) -> Result<(), Fault> {
        self.conclude(Ok(TLogPeekReply {
            messages: reply.page.into(),
            end: reply.end,
            popped: reply.popped,
            max_known: reply.known.latest,
            minimum_known_committed: reply.known.committed,
            begin: reply.begin,
            only_spilled: match reply.spill {
                Spill::Partial => Flag::Off,
                Spill::Only => Flag::On,
            },
        }));
        Ok(())
    }

    fn fail(&self, fault: Fault) {
        self.conclude(Err(fault.code));
    }
}

enum NoOutlet {}

impl Answer for NoOutlet {
    fn send(&self, _reply: Reply<Vec<u8>>) -> Result<(), Fault> {
        match *self {}
    }

    fn fail(&self, _fault: Fault) {
        match *self {}
    }
}

impl Outlet for NoOutlet {
    fn ready(&self) -> Operation<()> {
        match *self {}
    }

    fn peer(&self) -> String {
        match *self {}
    }
}

struct Thanks(RefCell<Option<Caller<Void>>>);

impl Receipt for Thanks {
    fn acknowledge(&self) {
        let caller = self.0.take().into_iter();
        caller.for_each(|caller| caller.answer(Ok(Void {})));
    }
}

struct Counterpart {
    station: Rc<Station>,
    desks: Rc<Desks>,
}

fn has_router(sets: &[TLogSet], id: Uid) -> bool {
    let mut routers = sets.iter().flat_map(|set| &set.log_routers);
    routers.any(|router| router.id == id)
}

fn lists(config: &LogSystemConfig, id: Uid) -> bool {
    let mut old = config.old_logs.iter();
    has_router(&config.log_sets, id) || old.any(|old| has_router(&old.log_sets, id))
}

fn asked(request: &TLogPeekRequest) -> Request {
    Request {
        begin: request.begin,
        tag: request.tag,
        emptiness: match request.return_if_blocked {
            Flag::On => Emptiness::Reported,
            Flag::Off => Emptiness::Awaited,
        },
        spill: match request.only_spilled {
            Flag::On => Spill::Only,
            Flag::Off => Spill::Partial,
        },
        turn: request.sequence.as_ref().map(|sequence| Turn {
            cursor: Identity([sequence.peeker.first, sequence.peeker.second]),
            sequence: sequence.number,
        }),
    }
}

impl Office for Counterpart {
    type Answer = Letter;
    type Outlet = NoOutlet;
    type Receipt = Thanks;

    fn reign(&self) -> Reign {
        let unknown = Reign {
            recovery_count: 0,
            stage: Stage::Uninitialized,
            listing: Listing::Unlisted,
        };
        let news = self.station.household.news.get();
        news.map_or(unknown, |news| Reign {
            recovery_count: news.0.recovery_count,
            stage: match news.0.recovery_state {
                RecoveryState::Uninitialized => Stage::Uninitialized,
                RecoveryState::FullyRecovered => Stage::FullyRecovered,
                _ => Stage::Recovering,
            },
            listing: match lists(&news.0.log_system, self.station.id) {
                true => Listing::Listed,
                false => Listing::Unlisted,
            },
        })
    }

    fn next_reign(&self) -> Operation<()> {
        self.station.household.news.next_change().boxed_local()
    }

    fn reconnect(&self) -> Result<(), Fault> {
        let news = self.station.household.news.get();
        let known = news.filter(|news| news.0.log_system.kind == LogSystemKind::TagPartitioned);
        let rails = || self.station.rails.clone();
        let realm = known.map(|news| Realm::current(rails(), &news.0.log_system, Scope::Source));
        self.station.realm.set(realm.transpose()?);
        Ok(())
    }

    fn next_peek(&self) -> Operation<PeekCall<Letter>> {
        let desks = self.desks.clone();
        async move {
            desks.peeks.listen().await?;
            let Asked { request, caller } = desks.peeks.take();
            Ok(PeekCall {
                request: asked(&request),
                answer: Letter(RefCell::new(Some(caller))),
            })
        }
        .boxed_local()
    }

    fn next_stream(&self) -> Operation<StreamCall<NoOutlet>> {
        let desks = self.desks.clone();
        async move {
            loop {
                desks.streams.listen().await?;
                let caller = desks.streams.take().caller;
                caller.answer(Err(ErrorCode::OPERATION_FAILED));
            }
        }
        .boxed_local()
    }

    fn next_pop(&self) -> Operation<PopCall<Thanks>> {
        let desks = self.desks.clone();
        async move {
            desks.pops.listen().await?;
            let Asked { request, caller } = desks.pops.take();
            Ok(PopCall {
                tag: request.tag,
                popped: Popped {
                    version: request.to,
                    durable: request.durable_known_committed,
                },
                receipt: Thanks(RefCell::new(Some(caller))),
            })
        }
        .boxed_local()
    }
}

fn report_metrics(station: &Rc<Station>, router: &Rc<Relay>, recruited: u64) -> Operation<()> {
    let ledger = Ledger {
        kind: c"LogRouterMetrics",
        topic: "LogRouterMetrics".into(),
        id: station.id,
    };
    let readable = station.household.tuning.longest_version_step;
    let (described, router) = (station.clone(), router.clone());
    let further = move |event: Event| {
        let status = router.status();
        let fetched = status.version.0 - status.min_popped.0;
        let event = event
            .detail(c"Version", status.version.0)
            .detail(c"MinPopped", status.min_popped.0)
            .detail(c"FetchedVersions", fetched.clamp(0, readable))
            .detail(c"MinKnownCommittedVersion", status.known_committed.0)
            .detail(c"PoppedVersion", status.popped.0)
            .detail(c"FoundEpochEnd", i64::from(status.epoch == Epoch::Ended));
        let event = described
            .held_back
            .noted(event, c"WaitForVersionMS", c"WaitForVersionMaxMS");
        described
            .fetched
            .noted(event, c"GetMoreMS", c"GetMoreMaxMS")
            .detail(c"Generation", recruited as i64)
            .detail(c"ActivePeekStreams", status.streams as i64)
            .detail(c"PrimaryPeekLocation", located(described.location.get()))
            .detail(c"RouterTag", described.tag.to_string())
    };
    let counters = station.counters.clone();
    counters
        .log(station.rails.voice.clone(), ledger, further)
        .boxed_local()
}

fn appointed(
    household: &Rc<Household>,
    request: &InitializeLogRouterRequest,
    desks: Rc<Desks>,
    id: Uid,
) -> Result<Operation<()>, Fault> {
    let homes: Vec<_> = request.log_localities.iter().map(attributes).collect();
    let policy = policy(&request.log_policy)
        .ok_or_else(|| Fault::violated("a set of log servers has a policy"))?;
    let teams = SatelliteTeams::from(Vec::<Vec<usize>>::new());
    let region = Region::new(request.locality, teams);
    let voice = Voice {
        host: household.host().clone(),
        id,
    };
    let rails = Rails {
        voice: voice.clone(),
        network: household.network.clone(),
    };
    let station = Rc::new(Station {
        household: household.clone(),
        rails: rails.clone(),
        id,
        tag: request.router_tag,
        realm: Outlook::default(),
        remote_logs: RefCell::new(Placement::new(region, policy, &homes)),
        location: Cell::default(),
        counters: Rc::new(Counters::named(&COUNTED)),
        held_back: Waits::default(),
        fetched: Waits::default(),
    });
    let limits = Limits {
        shape: SHAPE,
        readable_versions: household.tuning.longest_version_step,
        versions_in_flight: 100_000_000,
        parallel_requests: 32,
        tracker_expiration: 600.0,
        peek_delay: 0.0005,
        switch_patience: 60.0,
        batching: Batching::Within(0.005),
        source: Source::Satellite,
    };
    let router = Router::new(
        rails.clone(),
        Headwaters(station.clone()),
        limits,
        request.start_version,
        homes.len() as u16,
    );
    let appointment = Appointment {
        tag: request.router_tag,
        localities: homes.len(),
        locality: request.locality,
        start: request.start_version,
        recovery_count: request.recovery_count,
        refresh_interval: REFRESH,
    };
    let metrics = report_metrics(&station, &router, request.recovery_count);
    let office = Counterpart { station, desks };
    let watch = Watch::new(rails, router, office, appointment);
    let holding = futures::future::select(watch.hold().boxed_local(), metrics);
    Ok(holding.map(|ended| ended.factor_first().0).boxed_local())
}

pub fn recruit(doors: &Doors, asked: Asked<InitializeLogRouterRequest>) {
    let Asked { request, caller } = asked;
    let id = Uid::random();
    let Opened { interface, desks } = Desks::open(doors, id, id);
    match appointed(&doors.0, &request, desks, id) {
        Ok(holding) => {
            let role = Role::LogRouter;
            Post { role, id }.begin(&doors.0);
            show_doors(doors, role, &interface);
            Post { role, id }.employ(&doors.0, holding);
            caller.answer(Ok(interface));
        }
        Err(fault) => {
            let refused = Event::error(c"RecruitmentRefused")
                .unnamed()
                .detail(c"Role", Role::LogRouter.name());
            doors.0.host().report(refused.because(fault));
            caller.answer(Err(ErrorCode::RECRUITMENT_FAILED));
        }
    }
}
