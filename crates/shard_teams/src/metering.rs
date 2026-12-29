use crustacean_runtime::{
    calls::next_call,
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum Call {
    Metrics,
    Interface,
    Removal,
    Reset,
}

const CALLS: [Call; 4] = [Call::Metrics, Call::Interface, Call::Removal, Call::Reset];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reply {
    Missing,
    Arrived,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reach {
    Failed,
    Available,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum Standing {
    Timely,
    Lagging,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum Change {
    Stuck,
    FellBehind,
    CaughtUp,
}

#[derive(Clone, Copy, Debug, PartialEq)]
#[repr(C)]
pub struct Lag {
    pub last_update: f64,
    pub versions: i64,
}

#[derive(Clone, Copy, Debug, PartialEq)]
#[repr(C)]
pub struct LagRule {
    pub stuck_after: f64,
    pub failing: i64,
    pub allowed: i64,
}

impl LagRule {
    pub fn change(&self, now: f64, lag: Lag, standing: Standing) -> Option<Change> {
        let is_stuck = lag.last_update < now - self.stuck_after;
        let is_behind = lag.versions > self.failing;
        let is_close = lag.versions < self.allowed;
        match (is_stuck, is_behind, is_close, standing) {
            (true, _, _, Standing::Timely) => Some(Change::Stuck),
            (false, true, _, Standing::Timely) => Some(Change::FellBehind),
            (false, false, true, Standing::Lagging) => Some(Change::CaughtUp),
            _ => None,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
#[repr(C)]
pub struct QueueRule {
    pub long: i64,
    pub short: i64,
    pub patience: f64,
    pub interval: f64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum QueueNews {
    BecameLong,
    RemainsLong,
    BecameShort,
}

#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct QueueWatch {
    pub long_since: Option<f64>,
    pub notified: Option<f64>,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct QueueReport {
    pub news: QueueNews,
    pub duration: f64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Alarm {
    Silent,
    Due,
}

impl QueueWatch {
    pub fn note(&mut self, rule: &QueueRule, size: i64, now: f64) -> Option<QueueReport> {
        let lasting = |since: f64| QueueReport {
            news: QueueNews::RemainsLong,
            duration: now - since,
        };
        match (size > rule.long, size < rule.short, self.long_since) {
            (true, _, None) => {
                self.long_since = Some(now);
                Some(QueueReport {
                    news: QueueNews::BecameLong,
                    duration: 0.0,
                })
            }
            (false, true, Some(_)) => {
                self.long_since = None;
                Some(QueueReport {
                    news: QueueNews::BecameShort,
                    duration: 0.0,
                })
            }
            (_, _, Some(since)) => Some(lasting(since)),
            (false, _, None) => None,
        }
    }

    pub fn alarm(&mut self, rule: &QueueRule, now: f64) -> Alarm {
        let is_lasting = self
            .long_since
            .is_some_and(|since| now - since > rule.patience);
        let is_silent = self.notified.is_none_or(|last| now - last > rule.interval);
        match is_lasting && is_silent {
            false => Alarm::Silent,
            true => {
                self.notified = Some(now);
                Alarm::Due
            }
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum QueueRelief {
    Disabled,
    Enabled,
}

pub trait Meter: 'static {
    type Host: Host;

    fn host(&self) -> &Self::Host;
    fn listen(&self, call: Call) -> Operation<()>;
    fn reply(&self) -> Reply;
    fn keep_metrics(&self);
    fn ask_later(&self);
    fn follow_interface(&self);
    fn reach(&self) -> Reach;
    fn await_availability(&self);
    fn ask_again(&self);
    fn lag(&self) -> Lag;
    fn lag_rule(&self) -> LagRule;
    fn standing(&self) -> Standing;
    fn change_standing(&self, change: Change);
    fn relief(&self) -> QueueRelief;
    fn queue_size(&self) -> i64;
    fn queue_rule(&self) -> QueueRule;
    fn queue_watch(&self) -> QueueWatch;
    fn keep_queue_watch(&self, watch: QueueWatch);
    fn report_queue(&self, report: QueueReport, size: i64);
    fn raise_alarm(&self, size: i64);
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Survey {
    Asking,
    Measured,
    Removed,
}

pub async fn measure(meter: impl Meter) -> Result<(), Fault> {
    let mut survey = Survey::Asking;
    while survey == Survey::Asking {
        let (call, heard) = next_call(&CALLS, |call| meter.listen(call)).await;
        heard?;
        survey = proceed(&meter, call);
    }
    match survey {
        Survey::Asking | Survey::Removed => {}
        Survey::Measured => judge(&meter),
    }
    Ok(())
}

fn proceed(meter: &impl Meter, call: Call) -> Survey {
    match call {
        Call::Removal => Survey::Removed,
        Call::Metrics => match meter.reply() {
            Reply::Arrived => {
                meter.keep_metrics();
                Survey::Measured
            }
            Reply::Missing => {
                meter.ask_later();
                Survey::Asking
            }
        },
        Call::Interface => {
            meter.follow_interface();
            Survey::Asking
        }
        Call::Reset => {
            match meter.reach() {
                Reach::Failed => meter.await_availability(),
                Reach::Available => meter.ask_again(),
            }
            Survey::Asking
        }
    }
}

fn judge(meter: &impl Meter) {
    let now = meter.host().now();
    let change = meter.lag_rule().change(now, meter.lag(), meter.standing());
    if let Some(change) = change {
        meter.change_standing(change);
    }
    match meter.relief() {
        QueueRelief::Disabled => {}
        QueueRelief::Enabled => watch_queue(meter, now),
    }
}

fn watch_queue(meter: &impl Meter, now: f64) {
    let (rule, size) = (meter.queue_rule(), meter.queue_size());
    let mut watch = meter.queue_watch();
    if let Some(report) = watch.note(&rule, size, now) {
        meter.report_queue(report, size);
    }
    let alarm = watch.alarm(&rule, now);
    meter.keep_queue_watch(watch);
    match alarm {
        Alarm::Silent => {}
        Alarm::Due => meter.raise_alarm(size),
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
#[repr(C)]
pub struct Rhythm {
    pub steady: f64,
    pub random: f64,
}

pub trait Rounds: 'static {
    type Host: Host;

    fn host(&self) -> &Self::Host;
    fn rhythm(&self) -> Rhythm;
    fn refresh(&self) -> Operation<()>;
}

pub async fn keep_measuring(rounds: impl Rounds) -> Result<(), Fault> {
    let host = rounds.host();
    let mut last = host.now();
    loop {
        rounds.refresh().await?;
        let Rhythm { steady, random } = rounds.rhythm();
        let next = random.mul_add(host.uniform(), last + steady);
        host.pause(
            (next - host.now()).max(0.0),
            Priority::DATA_DISTRIBUTION_LAUNCH,
        )
        .await?;
        last = host.now();
    }
}
