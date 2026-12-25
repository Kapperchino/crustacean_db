use std::ffi::CStr;

use crustacean_core::{error::ErrorCode, version::Version};
use crustacean_runtime::{
    assertion::asserting,
    event::{Event, Severity},
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
};

const BRAKE_REPORTS: f64 = 1.0;
const BRAKE_PAUSE: f64 = 0.005;
const SLOW_STEP: f64 = 0.1;
const STUCK_REPLICAS: f64 = 0.01;
const LONGEST_INJECTED_DELAY: f64 = 10.0;
const NOTHING: Version = Version(-1);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Limits {
    pub queue_bytes: i64,
    pub spare_bytes: i64,
    pub spare_versions: i64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Brake {
    pub input: i64,
    pub durable: Version,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Queue {
    pub bytes: i64,
    pub input: i64,
    pub version: Version,
    pub durable: Version,
    pub desired: Version,
    pub braked: Brake,
}

impl Queue {
    fn is_over(&self, limits: &Limits) -> bool {
        self.bytes >= limits.queue_bytes && self.durable < self.desired
    }

    fn used_its_spare(&self, limits: &Limits) -> bool {
        self.desired.0 - limits.spare_versions > self.braked.durable.0
            || self.input - limits.spare_bytes > self.braked.input
    }

    fn lag(&self) -> Event {
        Event::new(Severity::Warning, c"StorageServerUpdateLag")
            .detail(c"Version", self.version.0)
            .detail(c"DurableVersion", self.durable.0)
            .detail(c"DesiredOldestVersion", self.desired.0)
            .detail(c"QueueSize", self.bytes)
            .detail(c"LastBytesInputEBrake", self.braked.input)
            .detail(c"LastDurableVersionEBrake", self.braked.durable.0)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Trouble {
    None,
    Delays,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Contents {
    Encrypted,
    Settled,
    Ordinary,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reach {
    Local,
    Primary,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Horizon {
    pub oldest: Version,
    pub desired: Version,
    pub first: Version,
    pub committed: Version,
    pub logged: Version,
    pub reach: Reach,
    pub kept_versions: i64,
}

impl Horizon {
    pub fn proposed(&self, version: Version) -> Version {
        let newest = version.max(self.committed);
        let followed = match self.reach {
            Reach::Local => newest,
            Reach::Primary => newest.max(self.logged),
        };
        Version((followed.0 - self.kept_versions).min(version.0 - 1))
            .max(self.oldest)
            .max(self.desired)
            .max(self.first)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Registration {
    Open,
    Done,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum Step {
    Peek,
    Lock,
    EagerReads,
    FetchedChanges,
    Messages,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Portion {
    pub bytes: i64,
    pub pause: f64,
}

pub trait Intake {
    type Host: Host;
    fn host(&self) -> &Self::Host;
    fn limits(&self) -> Limits;
    fn queue(&self) -> Queue;
    fn fall_behind(&self);
    fn release_brake(&self, brake: Brake);
    fn trouble(&self) -> Trouble;
    fn stay_stuck(&self) -> Operation<()>;
    fn is_held_up(&self) -> bool;
    fn sample_fits(&self) -> Option<Operation<()>>;

    fn open_cursor(&self);
    fn more(&self) -> Operation<()>;
    fn is_exhausted(&self) -> bool;
    fn popped(&self) -> Version;
    fn acknowledge(&self) -> Result<(), Fault>;
    fn took(&self, step: Step, seconds: f64);
    fn lock(&self) -> Operation<()>;
    fn hold(&self);
    fn last_balanced(&self) -> u64;

    fn prepare(&self);
    fn epoch(&self) -> u64;
    fn collect(&self) -> Result<Contents, Fault>;
    fn find_keys(&self) -> Operation<()>;
    fn adopt_keys(&self);
    fn finish_fetches(&self);
    fn read_eagerly(&self) -> Operation<()>;
    fn start_over(&self);

    fn start_applying(&self) -> Result<(), Fault>;
    fn portion(&self) -> Portion;
    fn changes(&self) -> usize;
    fn mutations(&self, change: usize) -> usize;
    fn apply_fetched(&self, change: usize, mutation: usize) -> Result<i64, Fault>;
    fn start_messages(&self);
    fn message(&self) -> Option<Version>;
    fn open_version(&self);
    fn apply_message(&self, version: Version) -> Result<i64, Fault>;
    fn skip_message(&self);
    fn apply_generated(&self, version: Version) -> Result<(), Fault>;
    fn close_feeds(&self, version: Version);
    fn last_with_data(&self, version: Version);
    fn end_of_messages(&self) -> Version;
    fn applied(&self) -> Version;
    fn finish_applying(&self);

    fn publish(&self, version: Version) -> Result<(), Fault>;
    fn horizon(&self) -> Horizon;
    fn retain_from(&self, version: Version);
    fn check(&self) -> Result<(), Fault>;
    fn registration(&self) -> Registration;
    fn register(&self) -> Operation<()>;
    fn finish(&self) -> Result<(), Fault>;
    fn succeeded(&self, seconds: f64);
    fn failed(&self, fault: Fault, severity: Severity);
    fn became_durable(&self) -> Operation<()>;
}

pub async fn take_update(server: impl Intake) -> Result<(), Fault> {
    let since = server.host().timer();
    match asserting(update(&server)).await {
        Ok(()) => {
            server.succeeded(server.host().timer() - since);
            Ok(())
        }
        Err(fault) => {
            match fault.code {
                ErrorCode::ENCRYPT_KEYS_FETCH_FAILED => server.failed(fault, Severity::Warning),
                ErrorCode::WORKER_REMOVED => {}
                ErrorCode::PLEASE_REBOOT => server.became_durable().await?,
                _ => server.failed(fault, Severity::Error),
            }
            Err(fault)
        }
    }
}

async fn update(server: &impl Intake) -> Result<(), Fault> {
    let host = server.host();
    brake(server).await?;
    suffer(server).await?;
    if server.is_held_up() {
        host.pause(
            host.uniform() * LONGEST_INJECTED_DELAY,
            Priority::DEFAULT_DELAY,
        )
        .await?;
    }
    while let Some(change) = server.sample_fits() {
        change.await?;
    }
    peek(server).await?;
    server.acknowledge()?;
    lock(server).await?;
    read_ahead(server).await?;
    server.start_applying()?;
    let mut portion = 0;
    let fetched = apply_fetched(server, &mut portion).await?;
    let newest = apply_messages(server, &mut portion).await?;
    publish(server, conclude(server, fetched, newest))?;
    server.check()?;
    if server.registration() == Registration::Open {
        server.register().await.inspect_err(|fault| {
            host.report(
                Event::new(Severity::Warning, c"StorageInterfaceRegistrationFailed")
                    .because(*fault),
            );
        })?;
    }
    server.finish()
}

async fn brake(server: &impl Intake) -> Result<(), Fault> {
    let host = server.host();
    let limits = server.limits();
    let queue = server.queue();
    if queue.is_over(&limits) && queue.used_its_spare(&limits) {
        let mut reported = 0.0;
        let mut queue = queue;
        while queue.is_over(&limits) {
            if host.now() - reported >= BRAKE_REPORTS {
                host.report(queue.lag());
                reported = host.now();
            }
            server.fall_behind();
            host.pause_about(BRAKE_PAUSE, Priority::TLOG_PEEK_REPLY)
                .await?;
            queue = server.queue();
        }
        server.release_brake(Brake {
            input: queue.input,
            durable: queue.durable,
        });
    }
    Ok(())
}

async fn suffer(server: &impl Intake) -> Result<(), Fault> {
    let host = server.host();
    match server.trouble() {
        Trouble::None => Ok(()),
        Trouble::Delays if host.uniform() < STUCK_REPLICAS => {
            host.report(Event::new(Severity::Alarm, c"TSSInjectDelayForever"));
            server.stay_stuck().await
        }
        Trouble::Delays => {
            let seconds = host.uniform();
            host.report(Event::new(Severity::Alarm, c"TSSInjectDelay").detail(c"Delay", seconds));
            host.pause(seconds, Priority::DEFAULT_DELAY).await
        }
    }
}

async fn peek(server: &impl Intake) -> Result<(), Fault> {
    let host = server.host();
    server.open_cursor();
    let since = host.now();
    server.more().await?;
    while server.is_exhausted() {
        server.more().await?;
    }
    server.took(Step::Peek, host.now() - since);
    match server.popped() {
        Version(..=0) => Ok(()),
        popped => {
            host.report(
                Event::info(c"StorageServerWorkerRemoved")
                    .detail(c"Reason", "PeekPoppedTLogData")
                    .detail(c"Version", popped.0),
            );
            Err(Fault::genuine(ErrorCode::WORKER_REMOVED))
        }
    }
}

fn report_slow(server: &impl Intake, kind: &'static CStr, seconds: f64) {
    if seconds > SLOW_STEP {
        server.host().report(
            Event::info(kind)
                .detail(c"From", format!("{:016x}", server.last_balanced()))
                .detail(c"Duration", seconds)
                .detail(c"Version", server.queue().version.0),
        );
    }
}

async fn lock(server: &impl Intake) -> Result<(), Fault> {
    let since = server.host().now();
    server.lock().await?;
    server.hold();
    let seconds = server.host().now() - since;
    report_slow(server, c"SSSlowTakeLock1", seconds);
    server.took(Step::Lock, seconds);
    Ok(())
}

enum Reading {
    Outdated,
    Current,
}

async fn read_ahead(server: &impl Intake) -> Result<(), Fault> {
    let since = server.host().now();
    server.prepare();
    let mut reading = Reading::Outdated;
    while let Reading::Outdated = reading {
        reading = attempt_reading(server).await?;
    }
    let seconds = server.host().now() - since;
    server.took(Step::EagerReads, seconds);
    report_slow(server, c"SSSlowTakeLock2", seconds);
    Ok(())
}

async fn attempt_reading(server: &impl Intake) -> Result<Reading, Fault> {
    let epoch = server.epoch();
    match server.collect()? {
        Contents::Encrypted => {
            server.find_keys().await?;
            server.adopt_keys();
            Ok(Reading::Outdated)
        }
        contents => {
            if contents == Contents::Ordinary {
                server.finish_fetches();
            }
            server.read_eagerly().await?;
            match server.epoch() == epoch {
                true => Ok(Reading::Current),
                false => {
                    server.start_over();
                    Ok(Reading::Outdated)
                }
            }
        }
    }
}

async fn breathe(server: &impl Intake, portion: &mut i64) -> Result<(), Fault> {
    let limit = server.portion();
    if *portion > limit.bytes {
        *portion = 0;
        server
            .host()
            .pause(limit.pause, Priority::DEFAULT_DELAY)
            .await?;
    }
    Ok(())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Fetched {
    Nothing,
    Changes,
    Mutations,
}

async fn apply_fetched(server: &impl Intake, portion: &mut i64) -> Result<Fetched, Fault> {
    let since = server.host().now();
    let mut fetched = Fetched::Nothing;
    let mut change = 0;
    while change < server.changes() {
        fetched = fetched.max(Fetched::Changes);
        let mut mutation = 0;
        while mutation < server.mutations(change) {
            *portion += server.apply_fetched(change, mutation)?;
            fetched = Fetched::Mutations;
            breathe(server, portion).await?;
            mutation += 1;
        }
        change += 1;
    }
    server.took(Step::FetchedChanges, server.host().now() - since);
    Ok(fetched)
}

async fn apply_messages(server: &impl Intake, portion: &mut i64) -> Result<Version, Fault> {
    server.start_messages();
    let since = server.host().now();
    let mut version = NOTHING;
    while let Some(next) = server.message() {
        breathe(server, portion).await?;
        if next > version {
            (next > server.queue().version)
                .then_some(())
                .ok_or_else(|| Fault::violated("a message is newer than the applied version"))?;
            server.open_version();
            server.close_feeds(version);
            version = next;
        }
        *portion += server.apply_message(version)?;
        server.skip_message();
    }
    server.apply_generated(version)?;
    server.took(Step::Messages, server.host().now() - since);
    server.close_feeds(version);
    Ok(version)
}

fn conclude(server: &impl Intake, fetched: Fetched, newest: Version) -> Version {
    if newest != NOTHING {
        server.last_with_data(newest);
    }
    let end = Version(server.end_of_messages().0 - 1);
    if fetched == Fetched::Mutations {
        server.last_with_data(end);
    }
    server.finish_applying();
    match (end, fetched) {
        (NOTHING, Fetched::Changes | Fetched::Mutations) => server.applied(),
        _ => end,
    }
}

fn publish(server: &impl Intake, version: Version) -> Result<(), Fault> {
    if version != NOTHING && version > server.queue().version {
        server.publish(version)?;
        server.retain_from(server.horizon().proposed(version));
    }
    Ok(())
}
