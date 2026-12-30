use std::{
    cell::{Cell, RefCell},
    ffi::CStr,
    rc::Rc,
};

use bytes::Bytes;
use crustacean_backup::database::{Privilege, Row, Transaction, transact};
use crustacean_core::{key::KeyRange, tuple};
use crustacean_management::exclusion::Exclusion;
use crustacean_native_database::{database::NativeDatabase, transaction::NativeTransaction};
use crustacean_runtime::{
    event::{Event, Severity},
    eventual::Eventual,
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
    trigger::Watched,
};
use crustacean_shard_teams::{
    fitness::Ban,
    roster::{Pause, ServerId},
    tracker::Answer,
    upkeep::{Balance, Room, Upkeep},
    wiggle::{
        Census, Course, Garden, Gardener, Migration, Queue, Standing, Teams, Tempo, choose_servers,
        wiggle,
    },
    wiggle_queue::{Candidate, Demand, Period, Progress, Round, WiggleQueue},
};
use crustacean_wire::{
    interface::{
        distributor::WigglerState,
        management::{WiggleDelay, WiggleMetrics, WiggleTurn},
    },
    uid::Uid,
};
use futures::{FutureExt, TryFutureExt, future::try_join};

use super::{
    collection::{Collection, Hiring},
    mover::{recorded, versioned},
    resident::{Resident, moved_id, server_id},
    thinning::calm,
};
use crate::{tray::Tray, voice::Voice};

const SPEED: &[u8] = b"\xff/conf/perpetual_storage_wiggle";
const REST: f64 = 5.0;

const TOO_MANY: usize = 1_000_000;

pub struct Line {
    pub waiting: RefCell<WiggleQueue>,
    pub pause: Watched<Pause>,
    pub state: Cell<WigglerState>,
    metrics: RefCell<WiggleMetrics>,
    next: Tray<ServerId>,
    course: Watched<Course>,
    swayed: RefCell<Vec<Exclusion>>,
}

const NOTHING: WiggleMetrics = WiggleMetrics {
    last_wiggle_start: 0.0,
    last_wiggle_finish: 0.0,
    wiggle_duration: 0.0,
    finished_wiggle: 0,
    last_round_start: 0.0,
    last_round_finish: 0.0,
    round_duration: 0.0,
    finished_round: 0,
};

impl Default for Line {
    fn default() -> Self {
        Self {
            waiting: RefCell::default(),
            pause: Watched::new(Pause::Running),
            state: Cell::new(WigglerState::Invalid),
            metrics: RefCell::new(NOTHING),
            next: Tray::default(),
            course: Watched::new(Course::Stopped),
            swayed: RefCell::default(),
        }
    }
}

impl Line {
    pub fn enqueue(&self, server: ServerId, candidate: Candidate) {
        let mut waiting = self.waiting.borrow_mut();
        match waiting.contains(server) {
            true => waiting.update(server, candidate),
            false => waiting.add(server, candidate),
        }
    }

    fn progress(&self) -> Progress {
        let metrics = self.metrics.borrow();
        Progress {
            round: Period {
                start: metrics.last_round_start,
                finish: metrics.last_round_finish,
            },
            wiggle: Period {
                start: metrics.last_wiggle_start,
                finish: metrics.last_wiggle_finish,
            },
        }
    }

    fn adopt(&self, Progress { round, wiggle }: Progress) {
        let mut metrics = self.metrics.borrow_mut();
        metrics.last_round_start = round.start;
        metrics.last_round_finish = round.finish;
        metrics.last_wiggle_start = wiggle.start;
        metrics.last_wiggle_finish = wiggle.finish;
    }

    fn begin(&self, now: f64) {
        let mut progress = self.progress();
        progress.begin(now);
        self.adopt(progress);
    }

    fn finish(&self, now: f64) {
        let mut progress = self.progress();
        let round = progress.finish(now, &self.waiting.borrow());
        self.adopt(progress);
        let mut metrics = self.metrics.borrow_mut();
        metrics.finished_wiggle += 1;
        metrics.wiggle_duration = progress.wiggle.finish - progress.wiggle.start;
        match round {
            Round::Ongoing => {}
            Round::Complete => {
                metrics.finished_round += 1;
                metrics.round_duration = progress.round.finish - progress.round.start;
            }
        }
    }

    fn reset(&self) {
        let mut metrics = self.metrics.borrow_mut();
        *metrics = WiggleMetrics {
            wiggle_duration: metrics.wiggle_duration,
            round_duration: metrics.round_duration,
            ..NOTHING
        };
    }
}

fn region(primary: Answer) -> &'static [u8] {
    match primary {
        Answer::Yes => b"primary",
        Answer::No => b"remote",
    }
}

fn turns(primary: Answer) -> Bytes {
    [b"\xff/storageWiggleID/", region(primary), b"/"]
        .concat()
        .into()
}

fn turn_of(primary: Answer, server: ServerId) -> Bytes {
    let server = tuple::bytes(&moved_id(server).encoded());
    [&turns(primary)[..], &server].concat().into()
}

fn stats(primary: Answer) -> Bytes {
    [&b"\xff/storageWiggleStats/"[..], region(primary)]
        .concat()
        .into()
}

fn delay(primary: Answer) -> Bytes {
    let field = tuple::bytes(b"storageWiggleDelay");
    [&b"\xff/storageWiggle/"[..], region(primary), b"/", &field]
        .concat()
        .into()
}

async fn changing<T>(
    database: NativeDatabase,
    change: impl AsyncFn(&NativeTransaction) -> Result<T, Fault>,
) -> Result<T, Fault> {
    transact(&database, async |transaction| {
        transaction.claim(Privilege::SystemKeys)?;
        transaction.claim(Privilege::LockAware)?;
        change(transaction).await
    })
    .await
}

async fn erase(database: NativeDatabase, key: Bytes) -> Result<(), Fault> {
    changing(database, async |transaction| {
        transaction.clear(&KeyRange::single(key.clone()))
    })
    .await
}

async fn record(database: NativeDatabase, key: Bytes, metrics: WiggleMetrics) -> Result<(), Fault> {
    changing(database, async |transaction| {
        match transaction.get(SPEED).await? {
            Some(speed) if speed == "1" => transaction.set(&key, &versioned(&metrics)),
            _ => Ok(()),
        }
    })
    .await
}

async fn add_delay(database: NativeDatabase, key: Bytes, seconds: f64) -> Result<f64, Fault> {
    changing(database, async |transaction| {
        let stored = transaction.get(&key).await?;
        let stored: Option<WiggleDelay> = stored.map(|value| recorded(&value)).transpose()?;
        let seconds = stored.map_or(0.0, |stored| stored.seconds) + seconds;
        transaction.set(&key, &versioned(&WiggleDelay { seconds }))?;
        Ok(seconds)
    })
    .await
}

fn database_of(collection: &Collection) -> NativeDatabase {
    collection.mover.depot().database().0.clone()
}

fn standing(collection: &Collection, server: ServerId) -> Standing {
    let residents = collection.residents.borrow();
    let resident = residents.get(&server);
    match (collection.charter.wiggles_everywhere(), resident) {
        (true, _) => Standing::Suited,
        (false, None) => Standing::Unknown,
        (false, Some(resident)) => match collection.charter.wiggles(&resident.locality()) {
            true => Standing::Suited,
            false => Standing::Unsuited,
        },
    }
}

pub struct Waiting(Rc<Collection>);

impl Queue for Waiting {
    fn next(&self) -> Option<ServerId> {
        let demand = match self.0.has_enough_twins() {
            Answer::Yes => Demand::Necessary {
                now: self.0.voice.now(),
                least_age: self.0.settings.least_wiggle_age,
            },
            Answer::No => Demand::Anyone,
        };
        self.0.line.waiting.borrow_mut().next(demand)
    }

    fn rest(&self) -> Operation<()> {
        self.0.voice.pause(REST, Priority::DEFAULT_DELAY)
    }

    fn standing(&self, server: ServerId) -> Standing {
        standing(&self.0, server)
    }

    fn is_empty(&self) -> Answer {
        Answer::from(self.0.line.waiting.borrow().is_empty())
    }

    fn report_unsuited(&self) {
        self.0.voice.report(
            Event::info(c"PerpetualStorageWiggleEmptyQueue")
                .detail(
                    c"WriteValue",
                    "No process matched the given perpetualStorageWiggleLocality",
                )
                .detail(
                    c"PerpetualStorageWiggleLocality",
                    self.0.charter.wiggle_locality(),
                ),
        );
    }
}

#[derive(Clone)]
struct Plot {
    collection: Rc<Collection>,
    finished: Rc<Tray<()>>,
}

impl Plot {
    fn recorded(&self) -> Operation<()> {
        let metrics = self.collection.line.metrics.borrow().clone();
        record(self.database(), stats(self.primary()), metrics).boxed_local()
    }

    fn report_unmeasured(&self, kind: &'static CStr, server: ServerId) {
        let event = Event::new(Severity::Debug, kind);
        self.collection
            .voice
            .report(event.detail(c"Server", server.short()));
    }

    fn ban(&self, resident: &Resident) -> Option<Rc<Watched<Ban>>> {
        let exclusions = resident.exclusions();
        let mut processes = exclusions.iter().filter(|exclusion| exclusion.port != 0);
        let is_free = processes
            .clone()
            .all(|process| self.collection.ban_of(*process).get() == Ban::None);
        let first = processes.next().filter(|_| is_free).copied();
        first.map(|process| {
            self.collection.line.swayed.borrow_mut().push(process);
            self.collection.ban_of(process)
        })
    }
}

impl Garden for Plot {
    type Host = Voice;
    type Database = NativeDatabase;
    type Queue = Waiting;

    fn host(&self) -> &Voice {
        &self.collection.voice
    }

    fn database(&self) -> NativeDatabase {
        database_of(&self.collection)
    }

    fn primary(&self) -> Answer {
        self.collection.primary()
    }

    fn tempo(&self) -> Tempo {
        self.collection.settings.tempo
    }

    fn migration(&self) -> Migration {
        self.collection.charter.migration
    }

    fn is_checked(&self) -> Answer {
        Answer::No
    }

    fn wiggling(&self) -> Option<ServerId> {
        self.collection.wiggling.get()
    }

    fn set_wiggling(&self, server: Option<ServerId>) {
        self.collection.wiggling.set(server);
    }

    fn pause(&self) -> Pause {
        self.collection.line.pause.get()
    }

    fn set_pause(&self, pause: Pause) {
        self.collection.line.pause.set(pause);
    }

    fn pause_changed(&self) -> Operation<()> {
        self.collection.line.pause.next_change().boxed_local()
    }

    fn course(&self) -> Course {
        self.collection.line.course.get()
    }

    fn course_changed(&self) -> Operation<()> {
        self.collection.line.course.next_change().boxed_local()
    }

    fn mark(&self, pause: Pause) {
        self.collection.line.state.set(match pause {
            Pause::Paused => WigglerState::Paused,
            Pause::Running => WigglerState::Running,
        });
    }

    fn census(&self) -> Census {
        Census {
            servers: self.collection.residents.borrow().len(),
            machines: self.collection.machines(),
            team_size: self.collection.charter.team_size as i32,
            twin_target: self.collection.charter.twins_in(self.collection.side),
            twins_complete: self.collection.has_enough_twins(),
        }
    }

    fn teams(&self) -> Teams {
        Teams {
            healthy: self.collection.healthy_teams.get() as i32,
            stuck: self.collection.stuck.get() as i32,
            count: self.collection.squads.borrow().len() as i32,
        }
    }

    fn unhealthy_moves(&self) -> Operation<i32> {
        self.collection.unhealthy_moves()
    }

    fn average_shard(&self) -> Operation<i64> {
        self.collection.average_shard()
    }

    fn light_servers(&self, small: i64) -> i32 {
        let roster = self.collection.roster.borrow();
        match Upkeep(&roster).balance(small, self.tempo().least_balance) {
            Balance::Unmeasured(server) => {
                self.report_unmeasured(c"NumSSToBeLoadBytesBalancedNoMetrics", server);
                i32::MAX
            }
            Balance::Loaded(loads) => {
                self.host().report(
                    Event::new(Severity::Debug, c"NumSSToBeLoadBytesBalancedMetrics")
                        .detail(c"NumSSToBeLoadBytesBalanced", loads.light)
                        .detail(c"TotalLoad", loads.total)
                        .detail(c"AvgLoad", loads.average)
                        .detail(c"SmallLoadThreshold", small)
                        .detail(c"Count", loads.servers),
                );
                loads.light as i32
            }
            Balance::Idle(loads) if loads.servers > 0 => 0,
            Balance::Idle(_) => i32::MAX,
        }
    }

    fn balance(&self, small: i64) -> f64 {
        let roster = self.collection.roster.borrow();
        match Upkeep(&roster).balance(small, 0.0) {
            Balance::Unmeasured(server) => {
                self.report_unmeasured(c"LoadBytesBalanceRatioNoMetrics", server);
                0.0
            }
            Balance::Idle(_) => 1.0,
            Balance::Loaded(loads) => loads.least / loads.average,
        }
    }

    fn has_room(&self) -> Answer {
        let roster = self.collection.roster.borrow();
        match Upkeep(&roster).room(self.collection.settings.least_wiggle_room) {
            Room::Everywhere => Answer::Yes,
            Room::Unmeasured(server) => {
                self.report_unmeasured(c"AllServersHaveMinAvailableSpaceNoMetrics", server);
                Answer::No
            }
            Room::Lacking(server) => {
                self.report_unmeasured(c"AllServersHaveMinAvailableSpaceNotTrue", server);
                Answer::No
            }
        }
    }

    fn queue(&self) -> Waiting {
        Waiting(self.collection.clone())
    }

    fn row(&self, server: ServerId) -> Row {
        let ServerId { high, low } = server;
        Row {
            key: turn_of(self.primary(), server),
            value: versioned(&WiggleTurn {
                server: Uid {
                    first: high,
                    second: low,
                },
            }),
        }
    }

    fn announce(&self, server: ServerId) {
        self.collection.line.next.put(server);
    }

    fn announced(&self) -> Operation<ServerId> {
        let collection = self.collection.clone();
        async move { collection.line.next.next().await }.boxed_local()
    }

    fn request_next(&self) {
        self.finished.put(());
    }

    fn next_requested(&self) -> Operation<()> {
        let finished = self.finished.clone();
        async move { finished.next().await }.boxed_local()
    }

    fn add_delay(&self, seconds: f64) -> Operation<f64> {
        add_delay(self.database(), delay(self.primary()), seconds).boxed_local()
    }

    fn clear_delay(&self) -> Operation<()> {
        erase(self.database(), delay(self.primary())).boxed_local()
    }

    fn stored(&self) -> Operation<Option<ServerId>> {
        let range = KeyRange::starting_with(turns(self.primary()));
        let database = self.database();
        async move {
            let rows = changing(database, async |transaction| {
                transaction.scan(&range, TOO_MANY).await?.complete()
            });
            let first = rows.await?.into_iter().next();
            let first: Option<WiggleTurn> = first.map(|row| recorded(&row.value)).transpose()?;
            Ok(first.map(|turn| server_id(turn.server)))
        }
        .boxed_local()
    }

    fn standing(&self, server: ServerId) -> Standing {
        standing(&self.collection, server)
    }

    fn erase(&self, server: ServerId) -> Operation<()> {
        erase(self.database(), turn_of(self.primary(), server)).boxed_local()
    }

    fn calm(&self) -> Operation<()> {
        calm(self.collection.clone()).boxed_local()
    }

    fn begin(&self) -> Operation<()> {
        self.collection.line.begin(self.host().timer());
        self.recorded()
    }

    fn exclude(&self, server: ServerId) -> Operation<()> {
        let resident = self.collection.residents.borrow().get(&server).cloned();
        let ban = resident.as_ref().and_then(|resident| self.ban(resident));
        match (resident, ban) {
            (Some(resident), Some(ban)) => {
                let removed = resident.removed.promised();
                ban.set(Ban::Wiggling);
                self.collection.recruiting.fire();
                removed.boxed_local()
            }
            _ => async { Ok(()) }.boxed_local(),
        }
    }

    fn include_all(&self) {
        let swayed = self.collection.line.swayed.take();
        let bans = swayed
            .into_iter()
            .map(|process| self.collection.ban_of(process));
        let bans: Vec<_> = bans.filter(|ban| ban.get() == Ban::Wiggling).collect();
        bans.iter().for_each(|ban| ban.set(Ban::None));
        if !bans.is_empty() {
            self.collection.recruiting.fire();
        }
    }

    fn recruit_again(&self) {
        self.collection.hiring.set(Hiring::Awaited);
        self.collection.build_again();
    }

    fn conclude(&self, server: ServerId) -> Operation<()> {
        self.collection.line.finish(self.host().timer());
        try_join(self.erase(server), self.recorded())
            .map_ok(drop)
            .boxed_local()
    }
}

pub struct Keeper {
    collection: Rc<Collection>,
    wiggles: RefCell<Vec<Eventual<()>>>,
}

impl Keeper {
    pub fn new(collection: &Rc<Collection>) -> Self {
        Self {
            collection: collection.clone(),
            wiggles: RefCell::default(),
        }
    }
}

impl Gardener for Keeper {
    type Host = Voice;
    type Database = NativeDatabase;

    fn host(&self) -> &Voice {
        &self.collection.voice
    }

    fn database(&self) -> NativeDatabase {
        database_of(&self.collection)
    }

    fn primary(&self) -> Answer {
        self.collection.primary()
    }

    fn open(&self) {
        self.collection.line.pause.set(Pause::Paused);
    }

    fn course(&self) -> Course {
        self.collection.line.course.get()
    }

    fn set_course(&self, course: Course) {
        self.collection.line.course.set(course);
    }

    fn restore_stats(&self) -> Operation<()> {
        let (collection, key) = (self.collection.clone(), stats(self.primary()));
        let database = self.database();
        async move {
            let stored = changing(database, async |transaction| transaction.get(&key).await);
            let stored: Option<WiggleMetrics> =
                stored.await?.map(|value| recorded(&value)).transpose()?;
            stored.into_iter().for_each(|stored| {
                collection.line.metrics.replace(stored);
            });
            Ok(())
        }
        .boxed_local()
    }

    fn reset_stats(&self) -> Operation<()> {
        self.collection.line.reset();
        let (key, database) = (stats(self.primary()), self.database());
        let metrics = self.collection.line.metrics.borrow().clone();
        async move {
            changing(database, async |transaction| {
                transaction.set(&key, &versioned(&metrics))
            })
            .await
        }
        .boxed_local()
    }

    fn launch(&self) {
        let plot = Plot {
            collection: self.collection.clone(),
            finished: Rc::default(),
        };
        self.wiggles.replace(vec![
            Eventual::launch(choose_servers(plot.clone())),
            Eventual::launch(wiggle(plot)),
        ]);
    }

    fn dismiss(&self) -> Operation<()> {
        let wiggles = Eventual::all(self.wiggles.take());
        wiggles.into_future().boxed_local()
    }

    fn stand_down(&self) {
        self.collection.line.pause.set(Pause::Paused);
    }
}
