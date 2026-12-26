use std::{ffi::c_void, ptr::NonNull};

use crustacean_backup::database::Row;
use crustacean_exported::exported;
use crustacean_runtime::{fault::Fault, host::Operation};
use crustacean_shard_teams::{
    roster::{Pause, ServerId},
    tracker::Answer,
    wiggle::{
        Census, Course, Garden, Gardener, Migration, Queue, Standing, Teams, Tempo, choose_servers,
        follow_speed, next_server, wiggle,
    },
};
use futures::TryFutureExt;

use crate::{
    database::{FlowDatabase, RawDatabase},
    flow::{Delivery, RawCompletion, RawOperation, fetched, finished, sought, started},
    host::FlowHost,
    memory::{Collector, Copied, Items, collected},
};

type Context = *mut c_void;

#[repr(C)]
#[derive(Clone, Copy)]
pub struct RawFound {
    server: ServerId,
    is_present: Answer,
}

impl From<RawFound> for Option<ServerId> {
    fn from(raw: RawFound) -> Self {
        match raw.is_present {
            Answer::Yes => Some(raw.server),
            Answer::No => None,
        }
    }
}

impl From<Option<ServerId>> for RawFound {
    fn from(server: Option<ServerId>) -> Self {
        Self {
            server: server.unwrap_or(ServerId { high: 0, low: 0 }),
            is_present: match server {
                Some(_) => Answer::Yes,
                None => Answer::No,
            },
        }
    }
}

fn server(text: Vec<u8>) -> Result<ServerId, Fault> {
    let half = |place: usize| {
        text.get(place..place + 8)
            .and_then(|half| half.try_into().ok())
            .map(u64::from_ne_bytes)
            .ok_or_else(|| Fault::violated("a server id has sixteen bytes"))
    };
    Ok(ServerId {
        high: half(0)?,
        low: half(8)?,
    })
}

impl Delivery for ServerId {
    fn deliver(self, completion: &RawCompletion) -> u64 {
        let halves = [self.high.to_ne_bytes(), self.low.to_ne_bytes()];
        completion.copy_out(16, halves.iter().map(|half| half.as_slice()));
        0
    }
}

#[repr(C)]
pub struct RawQueue {
    context: Context,
    release: extern "C-unwind" fn(Context),
    next: extern "C-unwind" fn(Context) -> RawFound,
    rest: extern "C-unwind" fn(Context) -> *mut RawOperation,
    standing: extern "C-unwind" fn(Context, ServerId) -> Standing,
    is_empty: extern "C-unwind" fn(Context) -> Answer,
    report_unsuited: extern "C-unwind" fn(Context),
}

impl Drop for RawQueue {
    fn drop(&mut self) {
        (self.release)(self.context);
    }
}

impl Queue for RawQueue {
    fn next(&self) -> Option<ServerId> {
        (self.next)(self.context).into()
    }

    fn rest(&self) -> Operation<()> {
        finished((self.rest)(self.context))
    }

    fn standing(&self, server: ServerId) -> Standing {
        (self.standing)(self.context, server)
    }

    fn is_empty(&self) -> Answer {
        (self.is_empty)(self.context)
    }

    fn report_unsuited(&self) {
        (self.report_unsuited)(self.context);
    }
}

#[repr(C)]
pub struct RawGarden {
    context: Context,
    distributor: [u64; 2],
    database: NonNull<RawDatabase>,
    primary: Answer,
    release: extern "C-unwind" fn(Context),
    tempo: extern "C-unwind" fn() -> Tempo,
    migration: extern "C-unwind" fn(Context) -> Migration,
    is_checked: extern "C-unwind" fn() -> Answer,
    wiggling: extern "C-unwind" fn(Context) -> RawFound,
    set_wiggling: extern "C-unwind" fn(Context, RawFound),
    pause: extern "C-unwind" fn(Context) -> Pause,
    set_pause: extern "C-unwind" fn(Context, Pause),
    pause_changed: extern "C-unwind" fn(Context) -> *mut RawOperation,
    course: extern "C-unwind" fn(Context) -> Course,
    course_changed: extern "C-unwind" fn(Context) -> *mut RawOperation,
    mark: extern "C-unwind" fn(Context, Pause),
    census: extern "C-unwind" fn(Context) -> Census,
    teams: extern "C-unwind" fn(Context) -> Teams,
    unhealthy_moves: extern "C-unwind" fn(Context) -> *mut RawOperation,
    average_shard: extern "C-unwind" fn(Context) -> *mut RawOperation,
    light_servers: extern "C-unwind" fn(Context, i64) -> i32,
    balance: extern "C-unwind" fn(Context, i64) -> f64,
    has_room: extern "C-unwind" fn(Context) -> Answer,
    queue: extern "C-unwind" fn(Context) -> RawQueue,
    row: extern "C-unwind" fn(Context, ServerId, Collector<Items<u8>>),
    announce: extern "C-unwind" fn(Context, ServerId),
    announced: extern "C-unwind" fn(Context) -> *mut RawOperation,
    request_next: extern "C-unwind" fn(Context),
    next_requested: extern "C-unwind" fn(Context) -> *mut RawOperation,
    add_delay: extern "C-unwind" fn(Context, f64) -> *mut RawOperation,
    clear_delay: extern "C-unwind" fn(Context) -> *mut RawOperation,
    stored: extern "C-unwind" fn(Context) -> *mut RawOperation,
    standing: extern "C-unwind" fn(Context, ServerId) -> Standing,
    erase: extern "C-unwind" fn(Context, ServerId) -> *mut RawOperation,
    calm: extern "C-unwind" fn(Context) -> *mut RawOperation,
    begin: extern "C-unwind" fn(Context) -> *mut RawOperation,
    exclude: extern "C-unwind" fn(Context, ServerId) -> *mut RawOperation,
    include_all: extern "C-unwind" fn(Context),
    recruit_again: extern "C-unwind" fn(Context),
    conclude: extern "C-unwind" fn(Context, ServerId) -> *mut RawOperation,
}

impl Drop for RawGarden {
    fn drop(&mut self) {
        (self.release)(self.context);
    }
}

struct FlowGarden {
    host: FlowHost,
    raw: RawGarden,
}

impl From<RawGarden> for FlowGarden {
    fn from(raw: RawGarden) -> Self {
        Self {
            host: FlowHost {
                id: raw.distributor,
            },
            raw,
        }
    }
}

impl Garden for FlowGarden {
    type Host = FlowHost;
    type Database = FlowDatabase;
    type Queue = RawQueue;

    fn host(&self) -> &FlowHost {
        &self.host
    }

    fn database(&self) -> FlowDatabase {
        unsafe { FlowDatabase::retained(self.raw.database) }
    }

    fn primary(&self) -> Answer {
        self.raw.primary
    }

    fn tempo(&self) -> Tempo {
        (self.raw.tempo)()
    }

    fn migration(&self) -> Migration {
        (self.raw.migration)(self.raw.context)
    }

    fn is_checked(&self) -> Answer {
        (self.raw.is_checked)()
    }

    fn wiggling(&self) -> Option<ServerId> {
        (self.raw.wiggling)(self.raw.context).into()
    }

    fn set_wiggling(&self, server: Option<ServerId>) {
        (self.raw.set_wiggling)(self.raw.context, server.into());
    }

    fn pause(&self) -> Pause {
        (self.raw.pause)(self.raw.context)
    }

    fn set_pause(&self, pause: Pause) {
        (self.raw.set_pause)(self.raw.context, pause);
    }

    fn pause_changed(&self) -> Operation<()> {
        finished((self.raw.pause_changed)(self.raw.context))
    }

    fn course(&self) -> Course {
        (self.raw.course)(self.raw.context)
    }

    fn course_changed(&self) -> Operation<()> {
        finished((self.raw.course_changed)(self.raw.context))
    }

    fn mark(&self, pause: Pause) {
        (self.raw.mark)(self.raw.context, pause);
    }

    fn census(&self) -> Census {
        (self.raw.census)(self.raw.context)
    }

    fn teams(&self) -> Teams {
        (self.raw.teams)(self.raw.context)
    }

    fn unhealthy_moves(&self) -> Operation<i32> {
        let moves = started((self.raw.unhealthy_moves)(self.raw.context));
        Box::pin(moves.map_ok(|moves| moves as i32))
    }

    fn average_shard(&self) -> Operation<i64> {
        let average = started((self.raw.average_shard)(self.raw.context));
        Box::pin(average.map_ok(|bytes| bytes as i64))
    }

    fn light_servers(&self, small: i64) -> i32 {
        (self.raw.light_servers)(self.raw.context, small)
    }

    fn balance(&self, small: i64) -> f64 {
        (self.raw.balance)(self.raw.context, small)
    }

    fn has_room(&self) -> Answer {
        (self.raw.has_room)(self.raw.context)
    }

    fn queue(&self) -> RawQueue {
        (self.raw.queue)(self.raw.context)
    }

    fn row(&self, server: ServerId) -> Row {
        let mut parts = collected::<Items<u8>, Copied>(|parts| {
            (self.raw.row)(self.raw.context, server, parts);
        })
        .into_iter()
        .map(|part| part.0);
        Row {
            key: parts.next().unwrap_or_default(),
            value: parts.next().unwrap_or_default(),
        }
    }

    fn announce(&self, server: ServerId) {
        (self.raw.announce)(self.raw.context, server);
    }

    fn announced(&self) -> Operation<ServerId> {
        let announced = fetched((self.raw.announced)(self.raw.context));
        Box::pin(async move { server(announced.await?) })
    }

    fn request_next(&self) {
        (self.raw.request_next)(self.raw.context);
    }

    fn next_requested(&self) -> Operation<()> {
        finished((self.raw.next_requested)(self.raw.context))
    }

    fn add_delay(&self, seconds: f64) -> Operation<f64> {
        let total = started((self.raw.add_delay)(self.raw.context, seconds));
        Box::pin(total.map_ok(f64::from_bits))
    }

    fn clear_delay(&self) -> Operation<()> {
        finished((self.raw.clear_delay)(self.raw.context))
    }

    fn stored(&self) -> Operation<Option<ServerId>> {
        let stored = sought((self.raw.stored)(self.raw.context));
        Box::pin(async move { stored.await?.map(server).transpose() })
    }

    fn standing(&self, server: ServerId) -> Standing {
        (self.raw.standing)(self.raw.context, server)
    }

    fn erase(&self, server: ServerId) -> Operation<()> {
        finished((self.raw.erase)(self.raw.context, server))
    }

    fn calm(&self) -> Operation<()> {
        finished((self.raw.calm)(self.raw.context))
    }

    fn begin(&self) -> Operation<()> {
        finished((self.raw.begin)(self.raw.context))
    }

    fn exclude(&self, server: ServerId) -> Operation<()> {
        finished((self.raw.exclude)(self.raw.context, server))
    }

    fn include_all(&self) {
        (self.raw.include_all)(self.raw.context);
    }

    fn recruit_again(&self) {
        (self.raw.recruit_again)(self.raw.context);
    }

    fn conclude(&self, server: ServerId) -> Operation<()> {
        finished((self.raw.conclude)(self.raw.context, server))
    }
}

#[repr(C)]
pub struct RawGardener {
    context: Context,
    distributor: [u64; 2],
    database: NonNull<RawDatabase>,
    primary: Answer,
    release: extern "C-unwind" fn(Context),
    open: extern "C-unwind" fn(Context),
    course: extern "C-unwind" fn(Context) -> Course,
    set_course: extern "C-unwind" fn(Context, Course),
    restore_stats: extern "C-unwind" fn(Context) -> *mut RawOperation,
    reset_stats: extern "C-unwind" fn(Context) -> *mut RawOperation,
    launch: extern "C-unwind" fn(Context),
    dismiss: extern "C-unwind" fn(Context) -> *mut RawOperation,
    stand_down: extern "C-unwind" fn(Context),
}

impl Drop for RawGardener {
    fn drop(&mut self) {
        (self.release)(self.context);
    }
}

struct FlowGardener {
    host: FlowHost,
    raw: RawGardener,
}

impl From<RawGardener> for FlowGardener {
    fn from(raw: RawGardener) -> Self {
        Self {
            host: FlowHost {
                id: raw.distributor,
            },
            raw,
        }
    }
}

impl Gardener for FlowGardener {
    type Host = FlowHost;
    type Database = FlowDatabase;

    fn host(&self) -> &FlowHost {
        &self.host
    }

    fn database(&self) -> FlowDatabase {
        unsafe { FlowDatabase::retained(self.raw.database) }
    }

    fn primary(&self) -> Answer {
        self.raw.primary
    }

    fn open(&self) {
        (self.raw.open)(self.raw.context);
    }

    fn course(&self) -> Course {
        (self.raw.course)(self.raw.context)
    }

    fn set_course(&self, course: Course) {
        (self.raw.set_course)(self.raw.context, course);
    }

    fn restore_stats(&self) -> Operation<()> {
        finished((self.raw.restore_stats)(self.raw.context))
    }

    fn reset_stats(&self) -> Operation<()> {
        finished((self.raw.reset_stats)(self.raw.context))
    }

    fn launch(&self) {
        (self.raw.launch)(self.raw.context);
    }

    fn dismiss(&self) -> Operation<()> {
        finished((self.raw.dismiss)(self.raw.context))
    }

    fn stand_down(&self) {
        (self.raw.stand_down)(self.raw.context);
    }
}

#[exported]
pub extern "C-unwind" fn crustacean_wiggle_next(queue: RawQueue, completion: RawCompletion) -> u64 {
    completion.run(async move { next_server(&queue).await })
}

#[exported]
pub extern "C-unwind" fn crustacean_wiggle_choose(
    garden: RawGarden,
    completion: RawCompletion,
) -> u64 {
    completion.run(choose_servers(FlowGarden::from(garden)))
}

#[exported]
pub extern "C-unwind" fn crustacean_wiggle_run(
    garden: RawGarden,
    completion: RawCompletion,
) -> u64 {
    completion.run(wiggle(FlowGarden::from(garden)))
}

#[exported]
pub extern "C-unwind" fn crustacean_wiggle_follow(
    gardener: RawGardener,
    completion: RawCompletion,
) -> u64 {
    completion.run(follow_speed(FlowGardener::from(gardener)))
}
