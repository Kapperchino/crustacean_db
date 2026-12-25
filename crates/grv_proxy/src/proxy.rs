use std::{
    cell::{Cell, RefCell},
    rc::Rc,
};

use crustacean_core::{error::ErrorCode, version::Version};
use crustacean_ratekeeper::{
    allowance::{Backlog, Release},
    gate::{Dismissal, TagGate, Verdict},
};
use crustacean_runtime::{
    event::{Event, Reporter, Severity},
    fault::Fault,
    host::{Host, Operation, Setting},
    priority::Priority,
    shared::Shared,
};
use futures::{
    FutureExt, Stream, StreamExt, TryStreamExt,
    channel::mpsc::{UnboundedSender, unbounded},
    future::Fuse,
    select_biased,
};

use crate::{
    allowance::{Allowances, Backlogs, Limits},
    lease::{EpochLease, LeasePolicy, Step},
    queues::{Queues, Shed},
    ratekeeper::{Detail, Ratekeeper, Ruling, Usage},
    recent::{RecentRequests, Span},
    request::{
        Causality, Facts, Freshness, Label, Mark, Refusal, Request, Tagging, Ticket, Urgency,
    },
    rhythm::{Rhythm, Tempo},
    start::{Group, Start, Tally, Tickets},
    station::{Enrolment, Inquiry, Live, Metric, Reading, Stage, Station, Timing},
    strain::{Strain, Throttling},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CausalityPolicy {
    AsRequested,
    AlwaysRisky,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TagThrottling {
    ByClients,
    ByProxy,
}

#[derive(Clone, Copy, Debug)]
pub struct Settings {
    pub queue_limit: i64,
    pub most_requests: usize,
    pub recheck: f64,
    pub tempo: Tempo,
    pub lease: LeasePolicy,
    pub causality: CausalityPolicy,
    pub tag_throttling: TagThrottling,
    pub release: Release,
    pub longest_throttling: f64,
    pub tolerated_strain: f64,
    pub detail_interval: f64,
    pub recent: Span,
    pub busyness_scale: i32,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Gauges {
    pub queued: Tally,
    pub processed_normal: f64,
    pub processed_batch: f64,
    pub limits: Limits,
}

struct Grant<I> {
    version: Version,
    busyness: i32,
    inquiry: I,
}

#[derive(Clone)]
struct Alarm(UnboundedSender<()>);

impl Alarm {
    fn set<H: Host>(&self, host: &H, seconds: f64) {
        let pause = host.pause_about(seconds, Priority::PROXY_GRV_TIMER);
        let bell = self.0.clone();
        host.spawn(Box::pin(async move {
            if pause.await.is_ok() {
                bell.unbounded_send(()).unwrap_or_default();
            }
        }));
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Room {
    Available,
    Exhausted,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Placement {
    Queue,
    Throttler,
    Nowhere,
}

struct Following {
    due: Fuse<Operation<()>>,
    ruling: Fuse<Operation<Ruling>>,
    lease: Fuse<Operation<()>>,
    detail: Detail,
    detailed_at: f64,
}

struct Shift<'a, R>(&'a RefCell<Queues<R>>);

impl<R> Drop for Shift<'_, R> {
    fn drop(&mut self) {
        drop(self.0.take());
    }
}

pub struct Proxy<H, S: Station, K> {
    host: H,
    station: S,
    ratekeeper: K,
    allowances: RefCell<Allowances>,
    settings: Settings,
    gate: RefCell<TagGate<Ticket<S::Request>>>,
    queues: RefCell<Queues<S::Request>>,
    recent: RefCell<RecentRequests>,
    rhythm: Rhythm,
    lease: EpochLease,
    normal_strain: Strain,
    batch_strain: Strain,
    open: Cell<i64>,
    gauges: Cell<Gauges>,
    started: Cell<Tally>,
    live: Cell<Live>,
}

impl<H: Host, S: Station, K: Ratekeeper> Proxy<H, S, K> {
    pub fn new(host: H, station: S, ratekeeper: K, settings: Settings) -> Rc<Self> {
        Rc::new(Self {
            recent: RefCell::new(RecentRequests::starting_at(host.now(), settings.recent)),
            rhythm: Rhythm::new(settings.tempo),
            lease: EpochLease::new(settings.lease),
            allowances: RefCell::new(Allowances::starting_at(host.now(), settings.release)),
            gate: RefCell::new(TagGate::new(settings.release, settings.longest_throttling)),
            host,
            station,
            ratekeeper,
            settings,
            queues: RefCell::default(),
            normal_strain: Strain::default(),
            batch_strain: Strain::default(),
            open: Cell::new(0),
            gauges: Cell::new(Gauges {
                queued: Tally::default(),
                processed_normal: 0.0,
                processed_batch: 0.0,
                limits: Limits::default(),
            }),
            started: Cell::default(),
            live: Cell::new(Live {
                version: Version(0),
                known_committed: Version(-1),
            }),
        })
    }

    pub fn gauges(&self) -> Gauges {
        self.gauges.get()
    }

    pub async fn serve(
        self: Rc<Self>,
        requests: impl Stream<Item = Result<S::Request, Fault>> + Unpin + 'static,
    ) -> Result<(), Fault> {
        let _shift = Shift(&self.queues);
        self.allowances.replace(Allowances::starting_at(
            self.host.now(),
            self.settings.release,
        ));
        let (bell, mut rung) = unbounded();
        let alarm = Alarm(bell);
        self.employ(self.clone().follow_ratekeeper());
        self.employ(self.clone().admit_all(requests, alarm.clone()));
        while self.station.enrolment() == Enrolment::Pending {
            self.station.next_change().await?;
        }
        self.host.report(Event::info(c"GrvProxyReadyForTxnStarts"));
        while let Some(()) = rung.next().await {
            self.start(&alarm);
        }
        Ok(())
    }

    fn employ(&self, work: impl Future<Output = Result<(), Fault>> + 'static) {
        self.station.employ(work.boxed_local());
    }

    pub async fn keep_lease(self: Rc<Self>) -> Result<(), Fault> {
        loop {
            match self.lease.next_step(self.host.now()) {
                Step::Rest(seconds) => {
                    self.host.pause(seconds, Priority::DEFAULT_DELAY).await?;
                }
                Step::Confirm => {
                    let proxy = self.clone();
                    self.employ(async move { proxy.confirm_epoch(None).await });
                }
                Step::Postpone => {
                    let severity = match self.host.setting() {
                        Setting::Simulated => Severity::Info,
                        Setting::Real => Severity::Alarm,
                    };
                    self.host.report(
                        Event::new(severity, c"TooManyLastCommitUpdates")
                            .by(Reporter::Nobody)
                            .once_per_second(),
                    );
                    self.lease.postpone(self.host.now());
                }
            }
        }
    }

    async fn follow_ratekeeper(self: Rc<Self>) -> Result<(), Fault> {
        let mut following = Following {
            due: match self.ratekeeper.name() {
                Some(_) => at_once(),
                None => Fuse::terminated(),
            },
            ruling: Fuse::terminated(),
            lease: Fuse::terminated(),
            detail: Detail::Summary,
            detailed_at: 0.0,
        };
        loop {
            let mut change = self.station.next_change().fuse();
            select_biased! {
                changed = change => {
                    changed?;
                    self.meet_ratekeeper(&mut following);
                }
                due = &mut following.due => {
                    due?;
                    self.ask_ratekeeper(&mut following);
                }
                ruling = &mut following.ruling => {
                    let ruling = ruling?;
                    self.obey(&mut following, ruling);
                }
                expired = &mut following.lease => {
                    expired?;
                    self.allowances.borrow_mut().disable(self.host.now());
                    self.ratekeeper.expire();
                }
            }
        }
    }

    fn meet_ratekeeper(&self, following: &mut Following) {
        match self.ratekeeper.name() {
            Some(name) => {
                self.host
                    .report(Event::info(c"ProxyRatekeeperChanged").detail(c"RKID", name));
                following.due = at_once();
            }
            None => {
                self.host.report(Event::info(c"ProxyRatekeeperDied"));
                following.due = Fuse::terminated();
                following.ruling = Fuse::terminated();
            }
        }
    }

    fn ask_ratekeeper(&self, following: &mut Following) {
        let age = self.host.now() - following.detailed_at;
        following.detail = match age > self.settings.detail_interval {
            true => Detail::Everything,
            false => Detail::Summary,
        };
        let started = self.started.get();
        let usage = Usage {
            transactions: started.total(),
            batch_transactions: started.batch,
            version: self.live.get().version,
            detail: following.detail,
        };
        following.ruling = self.ratekeeper.ask(usage).fuse();
    }

    fn obey(&self, following: &mut Following, ruling: Ruling) {
        self.allowances
            .borrow_mut()
            .set_rates(ruling.rates, self.host.now());
        following.lease = self
            .host
            .pause(ruling.lease, Priority::DEFAULT_DELAY)
            .fuse();
        following.due = self
            .host
            .pause_about(ruling.lease / 2.0, Priority::DEFAULT_DELAY)
            .fuse();
        if let Some(quotas) = self.ratekeeper.adopt(following.detail) {
            self.gate
                .borrow_mut()
                .update_rates(&quotas, self.host.now());
        }
        if following.detail == Detail::Everything {
            following.detailed_at = self.host.now();
        }
    }

    async fn admit_all(
        self: Rc<Self>,
        mut requests: impl Stream<Item = Result<S::Request, Fault>> + Unpin,
        alarm: Alarm,
    ) -> Result<(), Fault> {
        while let Some(request) = requests.try_next().await? {
            self.admit(Ticket::from(request), &alarm);
        }
        Ok(())
    }

    fn admit(&self, ticket: Ticket<S::Request>, alarm: &Alarm) {
        match self.make_room(ticket.facts.urgency) {
            Room::Exhausted => self.turn_away(ticket),
            Room::Available => {
                let now = self.host.now();
                self.recent.borrow_mut().add(now, ticket.facts.transactions);
                ticket.request.enter();
                if let Backlog::Empty = self.queues.borrow().backlog(Urgency::Batch) {
                    alarm.set(&self.host, self.rhythm.until_next(now));
                }
                self.place(ticket);
            }
        }
    }

    fn make_room(&self, urgency: Urgency) -> Room {
        match self.is_crowded() {
            false => Room::Available,
            true => {
                let shed = self.queues.borrow_mut().shed_for(urgency);
                shed.map_or(Room::Exhausted, |Shed { lane, ticket }| {
                    self.turn_away(ticket);
                    self.close_request();
                    self.leave_queue(lane);
                    Room::Available
                })
            }
        }
    }

    fn is_crowded(&self) -> bool {
        self.open.get() > self.settings.queue_limit
            || (self.host.setting() == Setting::Simulated
                && !self.station.is_hurried()
                && self.host.uniform() < 0.01)
    }

    fn turn_away(&self, ticket: Ticket<S::Request>) {
        self.station.count(Metric::Refused, 1);
        ticket.request.refuse(Refusal::NoRoom);
    }

    fn place(&self, ticket: Ticket<S::Request>) {
        let facts = ticket.facts;
        match self.placement(&facts) {
            Placement::Nowhere => {
                ticket.request.refuse(Refusal::BatchThrottled);
                self.station.count(Metric::Throttled, facts.transactions);
            }
            Placement::Throttler => {
                self.enter_queue(&facts);
                self.throttle(ticket);
            }
            Placement::Queue => {
                self.enter_queue(&facts);
                self.queues.borrow_mut().push(facts.urgency, ticket);
            }
        }
    }

    fn placement(&self, facts: &Facts) -> Placement {
        match (facts.urgency, facts.tagging, self.settings.tag_throttling) {
            (Urgency::Immediate, _, _) => Placement::Queue,
            (Urgency::Batch, _, _) if !self.serves_batches() => Placement::Nowhere,
            (_, Tagging::Tagged, TagThrottling::ByProxy) => Placement::Throttler,
            _ => Placement::Queue,
        }
    }

    fn serves_batches(&self) -> bool {
        self.allowances.borrow().batch_rate() > 1.0 / self.station.proxies().max(1) as f64
    }

    fn enter_queue(&self, facts: &Facts) {
        self.open.set(self.open.get() + 1);
        self.station.count(Metric::Asked, 1);
        self.station
            .count(Metric::Entered(facts.urgency), facts.transactions);
        self.change_queue(facts.urgency, 1);
    }

    fn leave_queue(&self, urgency: Urgency) {
        self.change_queue(urgency, -1);
    }

    fn change_queue(&self, urgency: Urgency, amount: i64) {
        let gauges = self.gauges.get();
        self.gauges.set(Gauges {
            queued: gauges.queued.with(urgency, amount),
            ..gauges
        });
    }

    fn close_request(&self) {
        self.station.count(Metric::Answered, 1);
        self.open.set(self.open.get() - 1);
    }

    fn start(self: &Rc<Self>, alarm: &Alarm) {
        let elapsed = self.rhythm.restart(self.host.now());
        self.requeue_released(elapsed);
        let limits = self.allowances.borrow_mut().open(self.host.now());
        let waiting = self.sizes();
        let (start, mark) = self.select();
        let backlogs = self.backlogs();
        let now = self.host.now();
        self.batch_strain
            .observe(now, self.lane_backlog(Urgency::Batch));
        self.normal_strain
            .observe(now, self.lane_backlog(Urgency::Normal));
        if let Backlog::Waiting = backlogs.batch {
            alarm.set(&self.host, self.settings.recheck);
        }
        let tally = start.tally();
        self.started.set(self.started.get().plus(tally));
        self.allowances
            .borrow_mut()
            .close(tally, backlogs, elapsed, now);
        if let Some(mark) = mark {
            self.station.trace(mark, Stage::Asking);
        }
        start.groups().for_each(|group| self.grant(group, mark));
        self.gauges.set(Gauges {
            processed_normal: fraction(tally.normal, waiting.normal),
            processed_batch: fraction(tally.batch, waiting.batch),
            limits,
            ..self.gauges.get()
        });
    }

    fn throttle(&self, ticket: Ticket<S::Request>) {
        let Label { tag, count } = ticket.request.label();
        self.gate
            .borrow_mut()
            .admit(&tag, count, ticket, self.host.now());
    }

    fn requeue_released(&self, elapsed: f64) {
        let dismissed = self.gate.borrow_mut().release(elapsed, self.host.now());
        dismissed.into_iter().for_each(
            |Dismissal {
                 request,
                 waited,
                 verdict,
             }| {
                let ticket = request.throttled(waited);
                match verdict {
                    Verdict::Rejected => ticket.request.refuse(Refusal::TagThrottled),
                    Verdict::Released => {
                        let lane = traded_lane(ticket.facts.urgency);
                        self.queues.borrow_mut().push(lane, ticket);
                    }
                }
            },
        );
    }

    fn sizes(&self) -> Tally {
        let queues = self.queues.borrow();
        Tally {
            immediate: queues.waiting(Urgency::Immediate) as i64,
            normal: queues.waiting(Urgency::Normal) as i64,
            batch: queues.waiting(Urgency::Batch) as i64,
        }
    }

    fn lane_backlog(&self, lane: Urgency) -> Backlog {
        match self.queues.borrow().waiting(lane) {
            0 => Backlog::Empty,
            _ => Backlog::Waiting,
        }
    }

    fn backlogs(&self) -> Backlogs {
        let queues = self.queues.borrow();
        Backlogs {
            normal: queues.backlog(Urgency::Normal),
            batch: queues.backlog(Urgency::Batch),
        }
    }

    fn select(&self) -> (Start<S::Request>, Option<Mark>) {
        let mut start = Start::default();
        let mut mark = None;
        while let Some(ticket) = self.next_permitted(&start) {
            let facts = ticket.facts;
            mark = ticket.request.attach(mark);
            let waited = self.host.timer() - facts.asked_at;
            self.station.time(Timing::Queue(facts.urgency), waited);
            self.leave_queue(facts.urgency);
            start.take(ticket);
        }
        (start, mark)
    }

    fn next_permitted(&self, start: &Start<S::Request>) -> Option<Ticket<S::Request>> {
        let mut queues = self.queues.borrow_mut();
        let started = start.tally().total();
        let permitted = start.requests() < self.settings.most_requests
            && queues.front().is_some_and(|ticket| {
                let facts = ticket.facts;
                self.allowances
                    .borrow()
                    .permit(facts.urgency, started, facts.transactions)
            });
        permitted.then(|| queues.pop()).flatten()
    }

    fn grant(self: &Rc<Self>, group: Group<S::Request>, mark: Option<Mark>) {
        let Group {
            causality,
            tickets,
            tally,
        } = group;
        let inquiry = self.station.inquire(tickets.as_slice(), mark);
        let known_committed = self.live.get().known_committed;
        let granted = Shared::launch(self.clone().consult(inquiry, causality, tally, mark));
        self.employ(
            self.clone()
                .answer(granted.clone(), known_committed, tickets),
        );
        if causality == Causality::Strict {
            self.employ(self.clone().learn_latency(granted));
        }
    }

    async fn consult(
        self: Rc<Self>,
        inquiry: S::Inquiry,
        causality: Causality,
        tally: Tally,
        mark: Option<Mark>,
    ) -> Result<Rc<Grant<S::Inquiry>>, Fault> {
        self.station.count(Metric::Batches, 1);
        let asked = self.host.now();
        match (causality, self.settings.causality) {
            (Causality::Strict, CausalityPolicy::AsRequested) => self
                .confirm_epoch(mark)
                .await
                .map_err(|fault| blamed_on(fault, ErrorCode::TLOG_FAILED))?,
            _ => self.lease.holds(self.host.now()).await?,
        }
        let confirmed = self.host.now();
        self.station
            .time(Timing::EpochConfirmation, confirmed - asked);
        self.trace(mark, Stage::EpochConfirmed);
        let live = inquiry
            .live()
            .await
            .map_err(|fault| blamed_on(fault, ErrorCode::MASTER_FAILED))?;
        let known = self.live.get();
        self.live.set(Live {
            version: known.version.max(live.version),
            known_committed: known.known_committed.max(live.known_committed),
        });
        self.station
            .time(Timing::VersionReply, self.host.now() - confirmed);
        let busyness = self.busyness();
        self.trace(mark, Stage::Answered);
        [
            (Urgency::Immediate, tally.immediate),
            (Urgency::Normal, tally.normal),
            (Urgency::Batch, tally.batch),
        ]
        .into_iter()
        .for_each(|(urgency, amount)| self.station.count(Metric::Left(urgency), amount));
        Ok(Rc::new(Grant {
            version: live.version,
            busyness,
            inquiry,
        }))
    }

    fn trace(&self, mark: Option<Mark>, stage: Stage) {
        if let Some(mark) = mark {
            self.station.trace(mark, stage);
        }
    }

    fn busyness(&self) -> i32 {
        let scale = self.settings.busyness_scale;
        let rate = self.recent.borrow_mut().rate(self.host.now());
        let requests = rate.min(i64::from(i32::MAX / scale - 1)) as i32;
        let load = match self.host.setting() {
            Setting::Simulated => self.host.uniform(),
            Setting::Real => self.station.load(),
        };
        f64::from(scale).mul_add(load, f64::from(scale * requests)) as i32
    }

    async fn answer(
        self: Rc<Self>,
        granted: Shared<Rc<Grant<S::Inquiry>>>,
        known_committed: Version,
        tickets: Tickets<S::Request>,
    ) -> Result<(), Fault> {
        let grant = granted.promised().await?;
        let end = self.host.timer();
        tickets
            .redeem()
            .into_iter()
            .for_each(|Ticket { facts, request }| {
                let latency = end - facts.asked_at - facts.held_for;
                self.station.time(Timing::Answer(facts.urgency), latency);
                let reading = Reading {
                    version: match facts.freshness {
                        Freshness::Latest => grant.version,
                        Freshness::KnownCommitted => known_committed,
                    },
                    busyness: grant.busyness,
                    throttling: self.throttling(),
                };
                grant.inquiry.reply(request, reading);
                self.close_request();
            });
        Ok(())
    }

    fn throttling(&self) -> Throttling {
        let (now, tolerated) = (self.host.now(), self.settings.tolerated_strain);
        match (
            self.normal_strain.lasts(now, tolerated),
            self.batch_strain.lasts(now, tolerated),
        ) {
            (true, _) => Throttling::Everything,
            (false, true) => Throttling::Batch,
            (false, false) => Throttling::Unthrottled,
        }
    }

    async fn learn_latency(
        self: Rc<Self>,
        granted: Shared<Rc<Grant<S::Inquiry>>>,
    ) -> Result<(), Fault> {
        let asked = self.host.now();
        match granted.promised().await {
            Ok(_) => {
                self.host.pause(0.0, Priority::DEFAULT_DELAY).await?;
                self.rhythm.learn(self.host.now() - asked);
                Ok(())
            }
            Err(fault) if fault.code == ErrorCode::BROKEN_PROMISE => Ok(()),
            Err(fault) => Err(fault),
        }
    }

    async fn confirm_epoch(&self, mark: Option<Mark>) -> Result<(), Fault> {
        let asked = self.host.now();
        self.lease.ask(asked);
        self.station.confirm_epoch(mark).await?;
        self.lease.confirm(asked, self.host.now());
        Ok(())
    }
}

fn traded_lane(urgency: Urgency) -> Urgency {
    match urgency {
        Urgency::Batch => Urgency::Normal,
        Urgency::Normal => Urgency::Batch,
        Urgency::Immediate => panic!("immediate requests are never throttled"),
    }
}

fn at_once() -> Fuse<Operation<()>> {
    std::future::ready(Ok(())).boxed_local().fuse()
}

fn blamed_on(fault: Fault, culprit: ErrorCode) -> Fault {
    match fault.code {
        ErrorCode::BROKEN_PROMISE => Fault::genuine(culprit),
        _ => fault,
    }
}

fn fraction(processed: i64, waiting: i64) -> f64 {
    match waiting {
        0 => 1.0,
        _ => processed as f64 / waiting as f64,
    }
}
