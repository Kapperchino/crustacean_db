mod bench;

use std::{
    cell::{Cell, RefCell},
    collections::VecDeque,
    rc::Rc,
    task::Poll,
};

use bench::Bench;
use bytes::Bytes;
use crustacean_backup::database::{
    Database, Dialect, Isolation, Privilege, Row, Rows, Selection, Transaction,
};
use crustacean_core::{error::ErrorCode, key::KeyRange, selector::KeySelector, version::Version};
use crustacean_runtime::{fault::Fault, host::Operation};
use crustacean_shard_teams::{
    roster::{Pause, ServerId},
    tracker::Answer,
    upkeep::Tolerance,
    wiggle::{
        Census, Course, Garden, Gardener, Migration, Queue, Standing, Teams, Tempo, choose_servers,
        follow_speed, next_server, wiggle,
    },
};
use futures::{
    FutureExt,
    executor::block_on,
    future::{lazy, pending, poll_fn, ready},
};

const FIRST: ServerId = ServerId { high: 1, low: 10 };
const SECOND: ServerId = ServerId { high: 2, low: 20 };

const TEMPO: Tempo = Tempo {
    delay: 60.0,
    check_delay: 0.1,
    small_load: 10.0,
    least_balance: 0.7,
    most_light_servers: 0,
    twins_come_first: Answer::No,
    tolerance: Tolerance {
        relocations: 10,
        stuck: 50,
    },
};

const CENSUS: Census = Census {
    servers: 5,
    machines: 5,
    team_size: 3,
    twin_target: 0,
    twins_complete: Answer::Yes,
};

#[derive(Clone, Debug, PartialEq)]
enum Act {
    Asked,
    Began,
    Excluded(ServerId),
    Included,
    Concluded(ServerId),
    Recruited,
    Marked(Pause),
    Announced(ServerId),
    Erased(ServerId),
    Delayed(f64),
    Undelayed,
    Set(Bytes, Bytes),
    Steered(Course),
    Restored,
    Reset,
    Launched,
    Dismissed,
    StoodDown,
    Opened,
    Rested,
    Unsuited,
    Listened,
}

#[derive(Clone, Copy)]
enum Haste {
    Instant,
    Slow,
}

struct Field {
    bench: Bench,
    acts: RefCell<Vec<Act>>,
    queue: RefCell<VecDeque<ServerId>>,
    standings: Vec<(ServerId, Standing)>,
    announced: RefCell<VecDeque<ServerId>>,
    speeds: RefCell<VecDeque<&'static [u8]>>,
    wiggling: Cell<Option<ServerId>>,
    stored: Option<ServerId>,
    healthy: i32,
    pause: Cell<Pause>,
    turns: Cell<usize>,
    course: Cell<Course>,
    delayed: Cell<f64>,
    checks: Cell<u32>,
    tempo: Tempo,
    censuses: RefCell<VecDeque<Census>>,
    haste: Haste,
}

impl Default for Field {
    fn default() -> Self {
        Self {
            bench: Bench::seeded(1),
            acts: RefCell::default(),
            queue: RefCell::default(),
            standings: vec![(FIRST, Standing::Suited), (SECOND, Standing::Suited)],
            announced: RefCell::default(),
            speeds: RefCell::default(),
            wiggling: Cell::default(),
            stored: None,
            healthy: 20,
            pause: Cell::new(Pause::Paused),
            turns: Cell::new(0),
            course: Cell::new(Course::Stopped),
            delayed: Cell::default(),
            checks: Cell::default(),
            tempo: TEMPO,
            censuses: RefCell::default(),
            haste: Haste::Instant,
        }
    }
}

#[derive(Clone)]
struct Plot(Rc<Field>);

impl Plot {
    fn act(&self, act: Act) {
        self.0.acts.borrow_mut().push(act);
    }

    fn paced(&self, work: Operation<()>) -> Operation<()> {
        match self.0.haste {
            Haste::Instant => work,
            Haste::Slow => {
                let mut turns = 0..1;
                poll_fn(move |context| match turns.next() {
                    Some(_) => {
                        context.waker().wake_by_ref();
                        Poll::Pending
                    }
                    None => Poll::Ready(()),
                })
                .then(|()| work)
                .boxed_local()
            }
        }
    }

    fn done(&self, act: Act) -> Operation<()> {
        self.act(act);
        ready(Ok(())).boxed_local()
    }

    fn acts(&self) -> Vec<Act> {
        self.0.acts.borrow().clone()
    }

    fn events(&self) -> Vec<String> {
        let events = self.0.bench.events.borrow();
        events
            .iter()
            .map(|event| event.kind.to_string_lossy().into_owned())
            .collect()
    }
}

impl Queue for Plot {
    fn next(&self) -> Option<ServerId> {
        self.0.queue.borrow_mut().pop_front()
    }

    fn rest(&self) -> Operation<()> {
        self.0.queue.borrow_mut().push_back(SECOND);
        self.done(Act::Rested)
    }

    fn standing(&self, server: ServerId) -> Standing {
        let known = self.0.standings.iter().find(|(known, _)| *known == server);
        known.map_or(Standing::Unknown, |(_, standing)| *standing)
    }

    fn is_empty(&self) -> Answer {
        match self.0.queue.borrow().is_empty() {
            true => Answer::Yes,
            false => Answer::No,
        }
    }

    fn report_unsuited(&self) {
        self.act(Act::Unsuited);
    }
}

impl Database for Plot {
    type Transaction = Self;

    fn begin(&self, _dialect: Dialect) -> Self {
        self.clone()
    }

    fn discard_unbound(&self, _dialect: Dialect) {}
}

impl Transaction for Plot {
    fn claim(&self, _privilege: Privilege) -> Result<(), Fault> {
        Ok(())
    }
    fn get(&self, _key: &[u8]) -> Operation<Option<Bytes>> {
        let speed = self.0.speeds.borrow().front().copied();
        ready(Ok(speed.map(Bytes::from_static))).boxed_local()
    }
    fn property(&self, _key: &[u8]) -> Operation<Option<Bytes>> {
        unimplemented!()
    }
    fn glance(&self, _key: &[u8]) -> Operation<Option<Bytes>> {
        unimplemented!()
    }
    fn scan(&self, _range: &KeyRange, _rows: usize) -> Operation<Rows> {
        unimplemented!()
    }
    fn select(&self, _selection: &Selection) -> Operation<Rows> {
        unimplemented!()
    }
    fn resolve(&self, _selector: &KeySelector, _isolation: Isolation) -> Operation<Bytes> {
        unimplemented!()
    }
    fn read_version(&self) -> Operation<Version> {
        unimplemented!()
    }
    fn watch(&self, _key: &[u8]) -> Operation<()> {
        self.0.speeds.borrow_mut().pop_front();
        let outcome = match self.0.speeds.borrow().is_empty() {
            true => Err(Fault::CANCELLED),
            false => Ok(()),
        };
        ready(outcome).boxed_local()
    }
    fn set(&self, key: &[u8], value: &[u8]) -> Result<(), Fault> {
        let (key, value) = (Bytes::copy_from_slice(key), Bytes::copy_from_slice(value));
        self.act(Act::Set(key, value));
        Ok(())
    }
    fn add(&self, _key: &[u8], _amount: i64) -> Result<(), Fault> {
        unimplemented!()
    }
    fn stamp(&self, _key: &[u8], _value: &[u8]) -> Result<(), Fault> {
        unimplemented!()
    }
    fn clear(&self, _range: &KeyRange) -> Result<(), Fault> {
        unimplemented!()
    }
    fn guard_reads(&self, _range: &KeyRange) -> Result<(), Fault> {
        unimplemented!()
    }
    fn guard_writes(&self, _range: &KeyRange) -> Result<(), Fault> {
        unimplemented!()
    }
    fn commit(&self) -> Operation<()> {
        ready(Ok(())).boxed_local()
    }
    fn committed_version(&self) -> Version {
        unimplemented!()
    }
    fn recover(&self, fault: Fault) -> Operation<()> {
        ready(Err(fault)).boxed_local()
    }
    fn reset(&self) -> Result<(), Fault> {
        Ok(())
    }
    fn renew(&self) -> Result<(), Fault> {
        Ok(())
    }
}

impl Garden for Plot {
    type Host = Bench;
    type Database = Self;
    type Queue = Self;

    fn host(&self) -> &Bench {
        &self.0.bench
    }
    fn database(&self) -> Self {
        self.clone()
    }
    fn primary(&self) -> Answer {
        Answer::Yes
    }
    fn tempo(&self) -> Tempo {
        self.0.tempo
    }
    fn migration(&self) -> Migration {
        Migration::Disabled
    }
    fn is_checked(&self) -> Answer {
        Answer::No
    }
    fn wiggling(&self) -> Option<ServerId> {
        self.0.wiggling.get()
    }
    fn set_wiggling(&self, server: Option<ServerId>) {
        self.0.wiggling.set(server);
    }
    fn pause(&self) -> Pause {
        self.0.pause.get()
    }
    fn set_pause(&self, pause: Pause) {
        self.0.pause.set(pause);
    }
    fn pause_changed(&self) -> Operation<()> {
        match self.0.haste {
            Haste::Instant => pending().boxed_local(),
            Haste::Slow => {
                let plot = self.clone();
                lazy(move |_| plot.act(Act::Listened))
                    .then(|()| pending())
                    .boxed_local()
            }
        }
    }
    fn course(&self) -> Course {
        let left = self.0.turns.get();
        self.0.turns.set(left.saturating_sub(1));
        match left {
            0 => Course::Stopped,
            _ => Course::Underway,
        }
    }
    fn course_changed(&self) -> Operation<()> {
        match self.0.queue.borrow().is_empty() {
            true => ready(Ok(())).boxed_local(),
            false => pending().boxed_local(),
        }
    }
    fn mark(&self, pause: Pause) {
        self.act(Act::Marked(pause));
    }
    fn census(&self) -> Census {
        let next = self.0.censuses.borrow_mut().pop_front();
        next.unwrap_or(CENSUS)
    }
    fn teams(&self) -> Teams {
        Teams {
            healthy: self.0.healthy,
            stuck: 0,
            count: 20,
        }
    }
    fn unhealthy_moves(&self) -> Operation<i32> {
        match self.0.checks.replace(1) {
            0 => ready(Ok(0)).boxed_local(),
            _ => pending().boxed_local(),
        }
    }
    fn average_shard(&self) -> Operation<i64> {
        ready(Ok(100)).boxed_local()
    }
    fn light_servers(&self, _small: i64) -> i32 {
        0
    }
    fn balance(&self, small: i64) -> f64 {
        assert_eq!(small, 1000);
        1.0
    }
    fn has_room(&self) -> Answer {
        Answer::Yes
    }
    fn queue(&self) -> Self {
        self.clone()
    }
    fn row(&self, server: ServerId) -> Row {
        Row {
            key: Bytes::from(server.to_string()),
            value: Bytes::from_static(b"value"),
        }
    }
    fn announce(&self, server: ServerId) {
        self.act(Act::Announced(server));
    }
    fn announced(&self) -> Operation<ServerId> {
        let next = self.0.announced.borrow_mut().pop_front();
        next.map_or(pending().boxed_local(), |server| {
            ready(Ok(server)).boxed_local()
        })
    }
    fn request_next(&self) {
        self.act(Act::Asked);
    }
    fn next_requested(&self) -> Operation<()> {
        ready(Ok(())).boxed_local()
    }
    fn add_delay(&self, seconds: f64) -> Operation<f64> {
        let total = self.0.delayed.get() + seconds;
        self.0.delayed.set(total);
        self.act(Act::Delayed(seconds));
        ready(Ok(total)).boxed_local()
    }
    fn clear_delay(&self) -> Operation<()> {
        self.done(Act::Undelayed)
    }
    fn stored(&self) -> Operation<Option<ServerId>> {
        ready(Ok(self.0.stored)).boxed_local()
    }
    fn standing(&self, server: ServerId) -> Standing {
        Queue::standing(self, server)
    }
    fn erase(&self, server: ServerId) -> Operation<()> {
        self.done(Act::Erased(server))
    }
    fn calm(&self) -> Operation<()> {
        self.paced(ready(Ok(())).boxed_local())
    }
    fn begin(&self) -> Operation<()> {
        self.done(Act::Began)
    }
    fn exclude(&self, server: ServerId) -> Operation<()> {
        self.paced(self.done(Act::Excluded(server)))
    }
    fn include_all(&self) {
        self.act(Act::Included);
    }
    fn recruit_again(&self) {
        self.act(Act::Recruited);
    }
    fn conclude(&self, server: ServerId) -> Operation<()> {
        self.done(Act::Concluded(server))
    }
}

impl Gardener for Plot {
    type Host = Bench;
    type Database = Self;

    fn host(&self) -> &Bench {
        &self.0.bench
    }
    fn database(&self) -> Self {
        self.clone()
    }
    fn primary(&self) -> Answer {
        Answer::No
    }
    fn open(&self) {
        self.act(Act::Opened);
    }
    fn course(&self) -> Course {
        self.0.course.get()
    }
    fn set_course(&self, course: Course) {
        self.0.course.set(course);
        self.act(Act::Steered(course));
    }
    fn restore_stats(&self) -> Operation<()> {
        self.done(Act::Restored)
    }
    fn reset_stats(&self) -> Operation<()> {
        self.done(Act::Reset)
    }
    fn launch(&self) {
        self.act(Act::Launched);
    }
    fn dismiss(&self) -> Operation<()> {
        self.done(Act::Dismissed)
    }
    fn stand_down(&self) {
        self.act(Act::StoodDown);
    }
}

fn plot(field: Field) -> Plot {
    Plot(Rc::new(field))
}

#[test]
fn the_search_rests_and_skips_unsuited_servers() {
    let plot = plot(Field {
        queue: RefCell::new(VecDeque::from([FIRST])),
        standings: vec![(FIRST, Standing::Unsuited), (SECOND, Standing::Suited)],
        ..Field::default()
    });
    assert_eq!(block_on(next_server(&plot)), Ok(SECOND));
    assert_eq!(plot.acts(), [Act::Unsuited, Act::Rested]);
}

#[test]
fn the_search_fails_on_a_server_that_left() {
    let plot = plot(Field {
        queue: RefCell::new(VecDeque::from([FIRST])),
        standings: Vec::new(),
        ..Field::default()
    });
    let fault = block_on(next_server(&plot)).unwrap_err();
    assert_eq!(fault.code, ErrorCode::UNKNOWN_ERROR);
}

#[test]
fn a_server_is_emptied_and_the_next_one_requested() {
    let plot = plot(Field {
        announced: RefCell::new(VecDeque::from([FIRST])),
        turns: Cell::new(1),
        ..Field::default()
    });
    assert_eq!(block_on(wiggle(plot.clone())), Ok(()));
    let expected = [
        Act::Asked,
        Act::Began,
        Act::Excluded(FIRST),
        Act::Marked(Pause::Running),
        Act::Recruited,
        Act::Included,
        Act::Concluded(FIRST),
        Act::Asked,
    ];
    assert_eq!(plot.acts(), expected);
    assert_eq!(plot.0.wiggling.get(), None);
    assert_eq!(
        plot.events(),
        [
            "PerpetualStorageWiggleStart",
            "PerpetualStorageWiggleFinish"
        ]
    );
}

#[test]
fn the_pause_is_listened_to_anew_once_the_wiggle_began() {
    let plot = plot(Field {
        announced: RefCell::new(VecDeque::from([FIRST])),
        turns: Cell::new(1),
        haste: Haste::Slow,
        ..Field::default()
    });
    assert_eq!(block_on(wiggle(plot.clone())), Ok(()));
    let expected = [
        Act::Asked,
        Act::Listened,
        Act::Began,
        Act::Excluded(FIRST),
        Act::Marked(Pause::Running),
        Act::Listened,
        Act::Included,
    ];
    assert_eq!(plot.acts(), expected);
}

#[test]
fn too_few_healthy_teams_hold_the_wiggle() {
    let plot = plot(Field {
        stored: Some(FIRST),
        healthy: 0,
        ..Field::default()
    });
    assert_eq!(block_on(wiggle(plot.clone())), Ok(()));
    assert_eq!(
        plot.acts(),
        [Act::Included, Act::Marked(Pause::Paused), Act::Included]
    );
    assert_eq!(plot.0.wiggling.get(), None);
    assert_eq!(
        plot.events(),
        [
            "PerpetualWigglePausedDueToClusterHealth",
            "PerpetualStorageWigglePause",
            "PerpetualStorageWiggleExitingPause"
        ]
    );
}

#[test]
fn a_stored_server_of_another_locality_is_erased() {
    let plot = plot(Field {
        stored: Some(FIRST),
        standings: vec![(FIRST, Standing::Unsuited)],
        ..Field::default()
    });
    assert_eq!(block_on(wiggle(plot.clone())), Ok(()));
    assert_eq!(plot.acts(), [Act::Erased(FIRST), Act::Asked]);
}

#[test]
fn a_choice_waits_for_enough_servers_and_the_whole_delay() {
    let plot = plot(Field {
        queue: RefCell::new(VecDeque::from([FIRST])),
        tempo: Tempo {
            delay: 90.0,
            ..TEMPO
        },
        censuses: RefCell::new(VecDeque::from([Census {
            servers: 3,
            ..CENSUS
        }])),
        ..Field::default()
    });
    assert_eq!(block_on(choose_servers(plot.clone())), Ok(()));
    let expected = [
        Act::Delayed(60.0),
        Act::Delayed(30.0),
        Act::Undelayed,
        Act::Marked(Pause::Paused),
        Act::Delayed(60.0),
        Act::Undelayed,
        Act::Set(Bytes::from(FIRST.to_string()), Bytes::from_static(b"value")),
        Act::Announced(FIRST),
    ];
    assert_eq!(plot.acts(), expected);
    assert_eq!(
        plot.events(),
        [
            "PerpetualStorageWiggleSleep",
            "PerpetualStorageWiggleNextID"
        ]
    );
}

#[test]
fn the_configured_speed_opens_and_closes_the_wiggle() {
    let plot = plot(Field {
        speeds: RefCell::new(VecDeque::from([&b"1"[..], b"1", b"0"])),
        ..Field::default()
    });
    assert_eq!(block_on(follow_speed(plot.clone())), Err(Fault::CANCELLED));
    let expected = [
        Act::Opened,
        Act::Steered(Course::Underway),
        Act::Restored,
        Act::Launched,
        Act::Steered(Course::Stopped),
        Act::Dismissed,
        Act::StoodDown,
        Act::Reset,
    ];
    assert_eq!(plot.acts(), expected);
    assert_eq!(
        plot.events(),
        ["PerpetualStorageWiggleOpen", "PerpetualStorageWiggleClose"]
    );
}
