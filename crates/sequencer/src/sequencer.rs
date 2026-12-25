use std::{cell::Cell, rc::Rc};

use crustacean_core::version::Version;
use crustacean_runtime::{
    call::{Answer, Arrival, Call},
    crew::Crew,
    event::Event,
    fault::Fault,
    host::{Host, Odds, Site},
};
use futures::{
    Stream, TryStreamExt,
    future::{Either, select},
};

use crate::{
    assignment::{
        Assignment, AssignmentRequest, Changes, Frontier, Issued, ProxyId, Sequences, Standing,
    },
    balancer::{Balance, Balancer, Resolver},
    committed::{Committed, Report, Snapshot},
    pace::{Pace, Reading},
};

const STOPPED_CLOCK: Site = Site {
    component: "masterserver",
    number: 198,
};
const INVENTED_EPOCH: Site = Site {
    component: "masterserver",
    number: 356,
};

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Metric {
    AssignmentRequest,
    SnapshotRequest,
    Report,
    PromptReport,
    DelayedReport { seconds: f64 },
}

pub trait Meter: 'static {
    fn count(&self, metric: Metric);
}

pub trait ReportAnswer: Answer<()> {
    fn supersede(&self, version: Version);
}

pub struct Recovery<R> {
    pub first_version: Version,
    pub last_epoch_end: Version,
    pub epoch: Option<Version>,
    pub primary_locality: i8,
    pub proxies: Vec<ProxyId>,
    pub resolvers: Vec<R>,
}

#[derive(Clone, Copy)]
struct Boundary {
    first_version: Version,
    last_epoch_end: Version,
}

pub struct Settings {
    pub pace: Pace,
    pub balance: Balance,
}

pub struct Sequencer<H, M, R> {
    host: H,
    meter: M,
    pace: Pace,
    boundary: Cell<Boundary>,
    epoch: Cell<Option<Version>>,
    frontier: Frontier,
    sequences: Sequences,
    committed: Committed,
    balancer: Balancer<R>,
}

impl<H: Host, M: Meter, R: Resolver> Sequencer<H, M, R> {
    pub fn new(host: H, meter: M, settings: Settings) -> Rc<Self> {
        Rc::new(Self {
            host,
            meter,
            pace: settings.pace,
            boundary: Cell::new(Boundary {
                first_version: Version(-1),
                last_epoch_end: Version(-1),
            }),
            epoch: Cell::new(None),
            frontier: Frontier::default(),
            sequences: Sequences::default(),
            committed: Committed::default(),
            balancer: Balancer::new(settings.balance),
        })
    }

    pub async fn assign_versions<A: Answer<Assignment>>(
        self: Rc<Self>,
        mut calls: impl Stream<Item = Arrival<AssignmentRequest, A>> + Unpin,
    ) -> Result<(), Fault> {
        let crew = Crew::default();
        while let Some(call) = calls.try_next().await? {
            crew.add(self.clone().assign(call));
        }
        Ok(())
    }

    pub async fn track_committed<S: Answer<Snapshot>, A: ReportAnswer>(
        self: Rc<Self>,
        mut reads: impl Stream<Item = Arrival<(), S>> + Unpin,
        mut reports: impl Stream<Item = Arrival<Report, A>> + Unpin,
    ) -> Result<(), Fault> {
        let crew = Crew::default();
        let mut open = Some(());
        while open.is_some() {
            open = match select(reads.try_next(), reports.try_next()).await {
                Either::Left((read, _)) => read?.map(|call| self.read(call)),
                Either::Right((report, _)) => report?.map(|call| self.receive(&crew, call)),
            };
        }
        Ok(())
    }

    pub async fn recover<A: Answer<()>>(
        self: Rc<Self>,
        mut calls: impl Stream<Item = Arrival<Recovery<R>, A>> + Unpin,
    ) -> Result<(), Fault> {
        while let Some(call) = calls.try_next().await? {
            self.begin(call.question);
            call.answer.send(());
        }
        Ok(())
    }

    pub async fn balance(self: Rc<Self>) -> Result<(), Fault> {
        let mut layout = self.balancer.start().await?;
        loop {
            let moves = self.balancer.next_moves(&self.host, &mut layout).await?;
            if let Some(moves) = moves {
                self.balancer.announce(moves, self.frontier.next_version());
            }
        }
    }

    async fn assign<A: Answer<Assignment>>(
        self: Rc<Self>,
        call: Call<AssignmentRequest, A>,
    ) -> Result<(), Fault> {
        let Call { question, answer } = call;
        self.meter.count(Metric::AssignmentRequest);
        match self.sequences.of(question.proxy) {
            None => answer.withhold(),
            Some(sequence) => {
                sequence.turn(question.number).await?;
                match sequence.standing(question.number) {
                    Standing::Answered(assignment) => answer.send(assignment),
                    Standing::Forgotten => answer.withhold(),
                    Standing::Due => {
                        let assignment = self.issue(&question);
                        sequence.remember(&question, assignment.clone());
                        answer.send(assignment);
                        sequence.complete(question.number);
                    }
                }
            }
        }
        Ok(())
    }

    fn issue(&self, request: &AssignmentRequest) -> Assignment {
        let assignment = match self.frontier.last() {
            None => {
                let boundary = self.boundary.get();
                self.frontier.advance(Issued {
                    version: boundary.first_version,
                    at: self.host.now(),
                });
                Assignment {
                    number: request.number,
                    previous: boundary.last_epoch_end,
                    version: boundary.first_version,
                    changes: Changes::default(),
                }
            }
            Some(last) => {
                let at = match self.host.misbehaves(STOPPED_CLOCK, Odds::Usual) {
                    true => last.at,
                    false => self.host.now(),
                };
                let version = self.version_after(last.version, self.pace.step(at - last.at));
                assert!(version > last.version, "versions strictly increase");
                self.frontier.advance(Issued { version, at });
                Assignment {
                    number: request.number,
                    previous: last.version,
                    version,
                    changes: self.balancer.inform(request.proxy).unwrap_or_default(),
                }
            }
        };
        assert!(
            assignment.previous.0 >= 0,
            "every version follows a recovered one"
        );
        assignment
    }

    fn version_after(&self, current: Version, step: i64) -> Version {
        match self.epoch.get() {
            None => Version(current.0 + step),
            Some(epoch) => {
                let reading = Reading {
                    time: self.host.timer(),
                    epoch,
                };
                self.pace.steer(current, step, reading)
            }
        }
    }

    fn read<S: Answer<Snapshot>>(&self, call: Call<(), S>) {
        let snapshot = self.committed.snapshot(self.boundary.get().first_version);
        self.meter.count(Metric::SnapshotRequest);
        call.answer.send(snapshot);
    }

    fn receive<A: ReportAnswer>(self: &Rc<Self>, crew: &Crew, call: Call<Report, A>) {
        match self.committed.missing(&call.question) {
            None => {
                self.adopt(call.question, &call.answer);
                self.meter.count(Metric::PromptReport);
                call.answer.send(());
            }
            Some(earlier) => {
                let sequencer = self.clone();
                let asked = self.host.now();
                crew.add(async move {
                    earlier.await?;
                    let seconds = sequencer.host.now() - asked;
                    sequencer.meter.count(Metric::DelayedReport { seconds });
                    sequencer.adopt(call.question, &call.answer);
                    call.answer.send(());
                    Ok(())
                });
            }
        }
    }

    fn adopt(&self, report: Report, answer: &impl ReportAnswer) {
        self.committed
            .adopt(report, |latest| answer.supersede(latest));
        self.meter.count(Metric::Report);
    }

    fn begin(&self, recovery: Recovery<R>) {
        let current = self.boundary.get();
        self.host.report(
            Event::info(c"UpdateRecoveryData")
                .detail(c"ReceivedRecoveryTxnVersion", recovery.first_version.0)
                .detail(c"ReceivedLastEpochEnd", recovery.last_epoch_end.0)
                .detail(c"CurrentRecoveryTxnVersion", current.first_version.0)
                .detail(c"CurrentLastEpochEnd", current.last_epoch_end.0)
                .detail(c"NumCommitProxies", recovery.proxies.len())
                .detail(c"VersionEpoch", recovery.epoch.map(|epoch| epoch.0))
                .detail(c"PrimaryLocality", i64::from(recovery.primary_locality)),
        );
        self.boundary.set(Boundary {
            first_version: recovery.first_version,
            last_epoch_end: recovery.last_epoch_end,
        });
        if !recovery.proxies.is_empty() {
            self.sequences.restart(&recovery.proxies);
        }
        if let Some(epoch) = recovery.epoch.or_else(|| self.invented_epoch()) {
            self.epoch.set(Some(epoch));
        }
        self.balancer.employ(recovery.proxies, recovery.resolvers);
    }

    fn invented_epoch(&self) -> Option<Version> {
        self.host
            .misbehaves(INVENTED_EPOCH, Odds::Usual)
            .then(|| Version(self.host.between(-1_000_000..0)))
    }
}
