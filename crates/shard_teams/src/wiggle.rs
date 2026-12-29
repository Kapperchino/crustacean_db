use std::{cell::Cell, future::pending, rc::Rc, time::Duration};

use crustacean_backup::database::{Database, Dialect, Privilege, Row, Transaction, persevere};
use crustacean_core::error::ErrorCode;
use crustacean_runtime::{
    event::{Event, Repetition, Severity},
    eventual::Eventual,
    fault::Fault,
    host::{Host, Operation, Setting},
    priority::Priority,
};
use futures::{FutureExt, future::Fuse, select_biased};

use crate::{
    roster::{Pause, ServerId},
    tracker::Answer,
    upkeep::{Caution, Strain, Tolerance},
};

const SPEED: &[u8] = b"\xff/conf/perpetual_storage_wiggle";
const DELAY_STEP: f64 = 60.0;
const CHECKED_DELAY: f64 = 300.0;

#[repr(i32)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Standing {
    Unknown,
    Unsuited,
    Suited,
}

pub trait Queue {
    fn next(&self) -> Option<ServerId>;
    fn rest(&self) -> Operation<()>;
    fn standing(&self, server: ServerId) -> Standing;
    fn is_empty(&self) -> Answer;
    fn report_unsuited(&self);
}

pub async fn next_server(queue: &impl Queue) -> Result<ServerId, Fault> {
    let mut found = None;
    while found.is_none() {
        found = match queue.next() {
            None => {
                queue.rest().await?;
                None
            }
            Some(server) => suited(queue, server)?,
        };
    }
    found.ok_or_else(|| Fault::violated("a search ends with a server"))
}

fn suited(queue: &impl Queue, server: ServerId) -> Result<Option<ServerId>, Fault> {
    match (queue.standing(server), queue.is_empty()) {
        (Standing::Suited, _) => Ok(Some(server)),
        (Standing::Unsuited, Answer::No) => Ok(None),
        (Standing::Unsuited, Answer::Yes) => {
            queue.report_unsuited();
            Ok(None)
        }
        (Standing::Unknown, _) => Err(Fault::genuine(ErrorCode::UNKNOWN_ERROR)),
    }
}

#[repr(i32)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Migration {
    Unset,
    Disabled,
    Aggressive,
    Gradual,
}

#[repr(C)]
#[derive(Clone, Copy, Debug)]
pub struct Tempo {
    pub delay: f64,
    pub check_delay: f64,
    pub small_load: f64,
    pub least_balance: f64,
    pub most_light_servers: i64,
    pub twins_come_first: Answer,
    pub tolerance: Tolerance,
}

#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Census {
    pub servers: usize,
    pub machines: usize,
    pub team_size: i32,
    pub twin_target: i32,
    pub twins_complete: Answer,
}

impl Census {
    fn is_too_small(&self) -> bool {
        self.servers as i64 <= i64::from(self.team_size)
            || (self.machines as i64) < i64::from(self.team_size)
    }

    fn awaits_twins(&self) -> bool {
        self.twin_target > 0 && self.twins_complete == Answer::Yes
    }
}

#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Teams {
    pub healthy: i32,
    pub stuck: i32,
    pub count: i32,
}

#[repr(i32)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Course {
    Stopped,
    Underway,
}

pub trait Garden: 'static {
    type Host: Host;
    type Database: Database;
    type Queue: Queue;

    fn host(&self) -> &Self::Host;
    fn database(&self) -> Self::Database;
    fn primary(&self) -> Answer;
    fn tempo(&self) -> Tempo;
    fn migration(&self) -> Migration;
    fn is_checked(&self) -> Answer;

    fn wiggling(&self) -> Option<ServerId>;
    fn set_wiggling(&self, server: Option<ServerId>);
    fn pause(&self) -> Pause;
    fn set_pause(&self, pause: Pause);
    fn pause_changed(&self) -> Operation<()>;
    fn course(&self) -> Course;
    fn course_changed(&self) -> Operation<()>;
    fn mark(&self, pause: Pause);

    fn census(&self) -> Census;
    fn teams(&self) -> Teams;
    fn unhealthy_moves(&self) -> Operation<i32>;
    fn average_shard(&self) -> Operation<i64>;
    fn light_servers(&self, small: i64) -> i32;
    fn balance(&self, small: i64) -> f64;
    fn has_room(&self) -> Answer;

    fn queue(&self) -> Self::Queue;
    fn row(&self, server: ServerId) -> Row;
    fn announce(&self, server: ServerId);
    fn announced(&self) -> Operation<ServerId>;
    fn request_next(&self);
    fn next_requested(&self) -> Operation<()>;

    fn add_delay(&self, seconds: f64) -> Operation<f64>;
    fn clear_delay(&self) -> Operation<()>;
    fn stored(&self) -> Operation<Option<ServerId>>;
    fn standing(&self, server: ServerId) -> Standing;
    fn erase(&self, server: ServerId) -> Operation<()>;

    fn calm(&self) -> Operation<()>;
    fn begin(&self) -> Operation<()>;
    fn exclude(&self, server: ServerId) -> Operation<()>;
    fn include_all(&self);
    fn recruit_again(&self);
    fn conclude(&self, server: ServerId) -> Operation<()>;
}

fn never<T: 'static>() -> Operation<T> {
    pending().boxed_local()
}

fn report(garden: &impl Garden, event: Event) {
    garden.host().report(event);
}

async fn publish_next(garden: &impl Garden) -> Result<(), Fault> {
    let server = next_server(&garden.queue()).await?;
    let transaction = garden.database().begin(Dialect::ReadsItsWrites);
    persevere(
        &transaction,
        &[Privilege::SystemKeys],
        async |transaction| {
            let row = garden.row(server);
            transaction.set(&row.key, &row.value)?;
            transaction.commit().await
        },
    )
    .await?;
    garden.announce(server);
    report(
        garden,
        Event::new(Severity::Debug, c"PerpetualStorageWiggleNextID")
            .detail(c"Primary", garden.primary() as i64)
            .detail(c"WriteID", server.short()),
    );
    Ok(())
}

async fn wait_turn(garden: &impl Garden) -> Result<(), Fault> {
    let host = garden.host();
    let delay = garden.tempo().delay;
    let checked = host.setting() == Setting::Simulated && garden.is_checked() == Answer::Yes;
    match (checked, delay <= DELAY_STEP) {
        (true, _) => host.pause(CHECKED_DELAY, Priority::DEFAULT_DELAY).await,
        (false, true) => host.pause(delay, Priority::DEFAULT_DELAY).await,
        (false, false) => wait_long(garden, delay).await,
    }
}

async fn wait_long(garden: &impl Garden, delay: f64) -> Result<(), Fault> {
    let mut step = DELAY_STEP;
    let mut waited = 0.0;
    while waited < delay {
        garden.host().pause(step, Priority::DEFAULT_DELAY).await?;
        waited = garden.add_delay(step).await?;
        step = (delay - waited).min(DELAY_STEP);
    }
    garden.clear_delay().await
}

struct Imbalance {
    factor: f64,
    is_present: bool,
}

fn imbalance(garden: &impl Garden, average: i64) -> Imbalance {
    let tempo = garden.tempo();
    let small = (average as f64 * tempo.small_load) as i64;
    match tempo.most_light_servers {
        0 => {
            let ratio = garden.balance(small);
            Imbalance {
                factor: ratio,
                is_present: ratio < tempo.least_balance,
            }
        }
        most => {
            let light = garden.light_servers(small);
            Imbalance {
                factor: f64::from(light),
                is_present: i64::from(light) > most,
            }
        }
    }
}

enum Rest {
    Needed(Event),
    Over,
}

fn assess(garden: &impl Garden, average: i64) -> Rest {
    let tempo = garden.tempo();
    let imbalance = imbalance(garden, average);
    let lacks_room = garden.has_room() == Answer::No;
    let census = garden.census();
    let migration = garden.migration();
    let twins_first = tempo.twins_come_first == Answer::Yes && migration == Migration::Disabled;
    let reasons = [
        census.is_too_small(),
        imbalance.is_present,
        lacks_room,
        twins_first && census.awaits_twins(),
    ];
    match reasons.contains(&true) {
        false => Rest::Over,
        true => {
            let severity = match migration {
                Migration::Gradual => Severity::Warning,
                _ => Severity::Info,
            };
            let quiet = Duration::from_secs_f64(tempo.delay * 4.0);
            Rest::Needed(
                Event::new(severity, c"PerpetualStorageWiggleSleep")
                    .repeated(Repetition::OncePer(quiet))
                    .detail(c"Primary", garden.primary() as i64)
                    .detail(c"ImbalanceFactor", imbalance.factor)
                    .detail(c"ServerSize", census.servers)
                    .detail(c"MachineSize", census.machines)
                    .detail(c"StorageTeamSize", i64::from(census.team_size))
                    .detail(c"TargetTSSInDC", i64::from(census.twin_target))
                    .detail(c"ReachTSSPairTarget", census.twins_complete as i64)
                    .detail(c"NoMinAvailableSpace", i64::from(lacks_room))
                    .detail(c"MigrationType", migration.name()),
            )
        }
    }
}

impl Migration {
    fn name(self) -> &'static str {
        match self {
            Self::Unset => "unset",
            Self::Disabled => "disabled",
            Self::Aggressive => "aggressive",
            Self::Gradual => "gradual",
        }
    }
}

async fn rest(garden: &impl Garden) -> Result<(), Fault> {
    let mut resting = true;
    while resting {
        wait_turn(garden).await?;
        let average = garden.average_shard().await?;
        resting = match assess(garden, average) {
            Rest::Over => false,
            Rest::Needed(event) => {
                garden.mark(Pause::Paused);
                report(garden, event);
                true
            }
        };
    }
    Ok(())
}

pub async fn choose_servers(garden: impl Garden) -> Result<(), Fault> {
    let mut course = Course::Underway;
    while course == Course::Underway {
        select_biased! {
            changed = garden.course_changed().fuse() => changed?,
            requested = garden.next_requested().fuse() => {
                requested?;
                rest(&garden).await?;
                publish_next(&garden).await?;
            }
        }
        course = garden.course();
    }
    Ok(())
}

async fn watch_health<G: Garden>(garden: Rc<G>, reserve: Rc<Cell<i32>>) -> Result<(), Fault> {
    let mut penalty = 1;
    loop {
        let relocations = garden.unhealthy_moves().await?;
        let (teams, tempo) = (garden.teams(), garden.tempo());
        let mut caution = Caution {
            reserve: reserve.get(),
            penalty,
        };
        let strain = Strain {
            relocations,
            healthy_teams: teams.healthy,
            stuck: teams.stuck,
            teams: teams.count,
        };
        let pause = caution.judge(strain, tempo.tolerance, garden.pause());
        reserve.set(caution.reserve);
        penalty = caution.penalty;
        garden.set_pause(pause);
        if pause == Pause::Paused {
            report(
                &*garden,
                Event::info(c"PerpetualWigglePausedDueToClusterHealth")
                    .unnamed()
                    .detail(c"UnhealthyRelocation", i64::from(relocations))
                    .detail(c"HealthyTeamCount", i64::from(teams.healthy))
                    .detail(c"BestTeamStuckCount", i64::from(teams.stuck))
                    .detail(c"PausePenalty", i64::from(penalty))
                    .detail(c"Primary", garden.primary() as i64),
            );
        }
        garden
            .host()
            .pause(tempo.check_delay, Priority::DATA_DISTRIBUTION_LOW)
            .await?;
    }
}

async fn restore(garden: &impl Garden) -> Result<(), Fault> {
    let stored = garden.stored().await?;
    match (&stored, garden.wiggling()) {
        (Some(_), Some(_)) => Err(Fault::violated("one server wiggles at a time")),
        _ => Ok(()),
    }?;
    match stored.map(|server| (server, garden.standing(server))) {
        None | Some((_, Standing::Unknown)) => Ok(()),
        Some((server, Standing::Suited)) => {
            garden.set_wiggling(Some(server));
            Ok(())
        }
        Some((server, Standing::Unsuited)) => garden.erase(server).await,
    }
}

enum Turn {
    Interrupted,
    Settled,
}

struct Changes {
    pause: Fuse<Operation<()>>,
    course: Fuse<Operation<()>>,
}

struct Wiggler<G> {
    garden: Rc<G>,
    reserve: Rc<Cell<i32>>,
    health: Eventual<()>,
    next: Fuse<Operation<ServerId>>,
    moved: Fuse<Operation<()>>,
}

impl<G: Garden> Wiggler<G> {
    fn new(garden: G) -> Self {
        let (garden, reserve) = (Rc::new(garden), Rc::new(Cell::new(0)));
        let health = watch_health(garden.clone(), reserve.clone());
        Self {
            health: Eventual::launch(health),
            garden,
            reserve,
            next: never().fuse(),
            moved: never().fuse(),
        }
    }

    fn ask_for_next(&mut self) {
        self.next = self.garden.announced().fuse();
        self.garden.request_next();
    }

    fn report(&self, event: Event, server: ServerId) {
        report(
            &*self.garden,
            event
                .detail(c"Primary", self.garden.primary() as i64)
                .detail(c"ServerId", server.short()),
        );
    }

    fn hold(&mut self, server: ServerId) {
        self.moved = never().fuse();
        self.garden.include_all();
        self.garden.mark(Pause::Paused);
        let severity = match self.garden.migration() {
            Migration::Aggressive => Severity::Info,
            _ => Severity::Warning,
        };
        let teams = self.garden.teams();
        report(
            &*self.garden,
            Event::new(severity, c"PerpetualStorageWigglePause")
                .detail(c"Primary", self.garden.primary() as i64)
                .detail(c"ServerId", server.short())
                .detail(c"BestTeamKeepStuckCount", i64::from(teams.stuck))
                .detail(c"ExtraHealthyTeamCount", i64::from(self.reserve.get()))
                .detail(c"HealthyTeamCount", i64::from(teams.healthy)),
        );
    }

    async fn await_calm(&mut self, changes: &mut Changes) -> Result<Turn, Fault> {
        select_biased! {
            calm = self.garden.calm().fuse() => calm.map(|()| Turn::Settled),
            changed = &mut changes.pause => changed.map(|()| Turn::Interrupted),
        }
    }

    async fn uproot(&mut self, server: ServerId) -> Result<(), Fault> {
        self.garden.begin().await?;
        self.moved = self.garden.exclude(server).fuse();
        self.garden.mark(Pause::Running);
        let healthy = self.garden.teams().healthy;
        report(
            &*self.garden,
            Event::info(c"PerpetualStorageWiggleStart")
                .detail(c"Primary", self.garden.primary() as i64)
                .detail(c"ServerId", server.short())
                .detail(c"ExtraHealthyTeamCount", i64::from(self.reserve.get()))
                .detail(c"HealthyTeamCount", i64::from(healthy)),
        );
        Ok(())
    }

    async fn conclude(&mut self) -> Result<(), Fault> {
        let server = self
            .garden
            .wiggling()
            .ok_or_else(|| Fault::violated("a finished wiggle has a server"))?;
        self.garden.recruit_again();
        self.moved = never().fuse();
        self.garden.include_all();
        self.report(Event::info(c"PerpetualStorageWiggleFinish"), server);
        self.garden.conclude(server).await?;
        self.garden.set_wiggling(None);
        self.ask_for_next();
        self.reserve.set((self.reserve.get() - 1).max(0));
        Ok(())
    }

    async fn accept(&mut self, server: ServerId) -> Result<(), Fault> {
        self.garden.wiggling().map_or(Ok(()), |_| {
            Err(Fault::violated("wiggles follow each other"))
        })?;
        self.next = never().fuse();
        self.garden.set_wiggling(Some(server));
        self.garden
            .host()
            .pause_about(5.0, Priority::DATA_DISTRIBUTION_LOW)
            .await
    }

    async fn wait(&mut self, changes: &mut Changes) -> Result<(), Fault> {
        select_biased! {
            server = &mut self.next => self.accept(server?).await,
            moved = &mut self.moved => {
                moved?;
                self.conclude().await
            }
            alarm = self.health.clone().into_future().fuse() => alarm,
            changed = &mut changes.pause => changed,
            changed = &mut changes.course => changed,
        }
    }

    async fn turn(&mut self) -> Result<Course, Fault> {
        let mut changes = Changes {
            pause: self.garden.pause_changed().fuse(),
            course: self.garden.course_changed().fuse(),
        };
        let turn = match (self.garden.wiggling(), self.garden.pause()) {
            (None, _) => Turn::Settled,
            (Some(server), Pause::Paused) => {
                self.hold(server);
                Turn::Settled
            }
            (Some(server), Pause::Running) => self.start(server, &mut changes).await?,
        };
        match turn {
            Turn::Interrupted => Ok(Course::Underway),
            Turn::Settled => {
                self.wait(&mut changes).await?;
                Ok(self.garden.course())
            }
        }
    }

    async fn start(&mut self, server: ServerId, changes: &mut Changes) -> Result<Turn, Fault> {
        let turn = self.await_calm(changes).await?;
        if let Turn::Settled = turn {
            self.uproot(server).await?;
        }
        Ok(turn)
    }

    fn leave(&self) {
        self.garden.wiggling().into_iter().for_each(|server| {
            self.garden.include_all();
            let event = Event::info(c"PerpetualStorageWiggleExitingPause");
            self.report(event, server);
            self.garden.set_wiggling(None);
        });
    }
}

pub async fn wiggle(garden: impl Garden) -> Result<(), Fault> {
    let mut wiggler = Wiggler::new(garden);
    restore(&*wiggler.garden).await?;
    if wiggler.garden.wiggling().is_none() {
        wiggler.ask_for_next();
    }
    let mut course = Course::Underway;
    while course == Course::Underway {
        course = wiggler.turn().await?;
    }
    wiggler.leave();
    Ok(())
}

pub trait Gardener: 'static {
    type Host: Host;
    type Database: Database;

    fn host(&self) -> &Self::Host;
    fn database(&self) -> Self::Database;
    fn primary(&self) -> Answer;
    fn open(&self);
    fn course(&self) -> Course;
    fn set_course(&self, course: Course);
    fn restore_stats(&self) -> Operation<()>;
    fn reset_stats(&self) -> Operation<()>;
    fn launch(&self);
    fn dismiss(&self) -> Operation<()>;
    fn stand_down(&self);
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Speed {
    Still,
    Moving,
}

impl TryFrom<i32> for Speed {
    type Error = Fault;

    fn try_from(speed: i32) -> Result<Self, Fault> {
        match speed {
            0 => Ok(Self::Still),
            1 => Ok(Self::Moving),
            _ => Err(Fault::violated("a wiggle has speed zero or one")),
        }
    }
}

fn parsed(value: &[u8]) -> Result<i32, Fault> {
    std::str::from_utf8(value)
        .ok()
        .and_then(|text| text.parse().ok())
        .ok_or_else(|| Fault::genuine(ErrorCode::UNKNOWN_ERROR))
}

async fn obey(
    gardener: &impl Gardener,
    transaction: &impl Transaction,
    speed: &Cell<i32>,
) -> Result<(), Fault> {
    let wanted = transaction.get(SPEED).await?;
    let wanted = wanted.map(|value| parsed(&value)).transpose()?;
    speed.set(wanted.unwrap_or(speed.get()));
    let changed = transaction.watch(SPEED);
    transaction.commit().await?;
    let announce = |kind| {
        let event = Event::info(kind).detail(c"Primary", gardener.primary() as i64);
        gardener.host().report(event);
    };
    match (Speed::try_from(speed.get())?, gardener.course()) {
        (Speed::Moving, Course::Underway) => {}
        (Speed::Moving, Course::Stopped) => {
            gardener.set_course(Course::Underway);
            gardener.restore_stats().await?;
            gardener.launch();
            announce(c"PerpetualStorageWiggleOpen");
        }
        (Speed::Still, course) => {
            if course == Course::Underway {
                gardener.set_course(Course::Stopped);
                gardener.dismiss().await?;
                gardener.stand_down();
            }
            gardener.reset_stats().await?;
            announce(c"PerpetualStorageWiggleClose");
        }
    }
    changed.await
}

pub async fn follow_speed(gardener: impl Gardener) -> Result<(), Fault> {
    let database = gardener.database();
    database.discard_unbound(Dialect::ReadsItsWrites);
    gardener.open();
    let speed = Cell::new(0);
    let mut transaction = database.begin_untraced(Dialect::ReadsItsWrites);
    loop {
        persevere(
            &transaction,
            &[Privilege::SystemKeys],
            async |transaction| obey(&gardener, transaction, &speed).await,
        )
        .await?;
        transaction = database.begin_untraced(Dialect::ReadsItsWrites);
    }
}
