use std::{cell::Cell, convert::Infallible, rc::Rc};

use crustacean_core::error::ErrorCode;
use crustacean_runtime::{
    alternatives::Alternatives,
    event::{Event, Repetition, Severity},
    eventual::Eventual,
    fault::Fault,
    host::Setting,
    priority::Priority,
};
use futures::{
    FutureExt,
    future::{Either, pending, select},
};

use crate::{
    network::{Network, Peer},
    reader::Reader,
    station::{Availability, Correspondent, Counter, Latency, Link, LinkId, Role, Station},
    vitals::{Monitor, Writer},
};

pub const FAILED: Fault = Fault::genuine(ErrorCode::CONNECTION_FAILED);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Phase {
    Waiting,
    Connecting,
    Established,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Stage {
    Running,
    Settled,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Outlook {
    Unknown,
    Failing,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Crowding {
    Calm,
    Crowded,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Need {
    Wanted,
    Idle,
}

pub struct Arrival<S: Station> {
    pub link: S::Link,
    pub reader: Eventual<()>,
}

pub struct Keeper<S: Station> {
    network: Network<S>,
    peer: Rc<Peer<S>>,
    link: Option<S::Link>,
    reader: Option<Eventual<()>>,
    health: Option<Eventual<()>>,
    failing_since: Option<f64>,
    outlook: Outlook,
    crowding: Rc<Cell<Crowding>>,
    phase: Phase,
    stage: Stage,
}

impl<S: Station> Keeper<S> {
    pub fn employ(network: &Network<S>, peer: &Rc<Peer<S>>, arrival: Option<Arrival<S>>) {
        let (link, reader) = arrival
            .map(|arrival| (arrival.link, arrival.reader))
            .unzip();
        let keeper = Self {
            network: network.clone(),
            peer: peer.clone(),
            link,
            reader,
            health: None,
            failing_since: None,
            outlook: Outlook::Unknown,
            crowding: Rc::new(Cell::new(Crowding::Calm)),
            phase: Phase::Waiting,
            stage: Stage::Running,
        };
        peer.employ(Eventual::launch(keeper.keep()));
    }

    fn station(&self) -> &S {
        self.network.station()
    }

    fn link_id(&self) -> LinkId {
        self.link.as_ref().map(Link::id).unwrap_or_default()
    }

    fn event(&self, severity: Severity, kind: &'static std::ffi::CStr) -> Event {
        Event::new(severity, kind).about(self.link_id())
    }

    async fn keep(mut self) -> Result<(), Fault> {
        let opened = self
            .peer
            .describe(self.event(Severity::Debug, c"ConnectionKeeper"));
        let has_link = i64::from(self.link.is_some());
        self.station().report(opened.detail(c"ConnSet", has_link));
        while self.stage == Stage::Running {
            let Err(fault) = self.serve().await;
            self.conclude(fault);
        }
        Ok(())
    }

    async fn serve(&mut self) -> Result<Infallible, Fault> {
        self.health = None;
        if self.link.is_some() {
            let standing = self.peer.raw.standing();
            standing.idle.set(false);
            standing.connected_at.set(self.station().now());
        }
        while self.link.is_none() {
            self.health = None;
            self.connect().await?;
        }
        self.failing_since = None;
        self.phase = Phase::Established;
        self.station().count(Counter::Established, 1);
        if self.health.is_none() {
            self.health = Some(self.watch_health());
        }
        self.peer.raw.standing().connected.set(true);
        self.exchange().await?;
        let reset = self
            .event(Severity::Info, c"ConnectionReset")
            .once_per_second();
        self.station().report(self.peer.describe(reset));
        Err(FAILED)
    }

    async fn exchange(&self) -> Result<(), Fault> {
        let writer = Eventual::launch(Writer::on(&self.network, &self.peer, &self.link).write());
        let monitor = Eventual::launch(Monitor::on(&self.network, &self.peer).watch());
        let reset = self.peer.reset.next();
        let reader = self.reader.clone();
        let reader = async { reader.ok_or(FAILED)?.await };
        let writing = Alternatives::of(writer.into_future().boxed_local(), reader.boxed_local());
        let watched = Alternatives::of(writing.boxed_local(), monitor.into_future().boxed_local());
        Alternatives::of(watched.boxed_local(), reset.boxed_local()).await
    }

    async fn wait_for_data(&self) -> Result<(), Fault> {
        let (station, rules) = (self.station(), self.network.rules());
        let mut need = Need::Idle;
        while !self.peer.raw.has_unsent() && need == Need::Idle {
            let retry = match (
                self.outlook,
                self.network.failures().of_address(self.peer.address),
            ) {
                (Outlook::Unknown, _) => pending().boxed_local(),
                (Outlook::Failing, Availability::Available) => {
                    station.pause(rules.failure_detection_delay, Priority::DEFAULT_DELAY)
                }
                (Outlook::Failing, Availability::Failed) => {
                    station.pause(rules.server_request_interval, Priority::DEFAULT_DELAY)
                }
            };
            need = match select(self.peer.data.next(), retry).await {
                Either::Left((triggered, _)) => triggered.map(|()| Need::Idle)?,
                Either::Right((elapsed, _)) => elapsed.map(|()| Need::Wanted)?,
            };
        }
        Ok(())
    }

    async fn connect(&mut self) -> Result<(), Fault> {
        let (station, peer) = (self.station().clone(), self.peer.clone());
        let standing = peer.raw.standing();
        self.phase = Phase::Waiting;
        standing.idle.set(true);
        self.wait_for_data().await?;
        peer.address
            .is_public()
            .then_some(())
            .ok_or_else(|| Fault::violated("only a public address is dialled"))?;
        standing.idle.set(false);
        let earliest = standing.connected_at.get() + standing.reconnection_delay.get();
        let patience = (earliest - station.now()).max(0.0);
        station
            .pause_about(patience, Priority::DEFAULT_DELAY)
            .await?;
        standing.connected_at.set(station.now());
        let dialled = self
            .event(Severity::Info, c"ConnectingTo")
            .once_per_second();
        let availability = match self.network.failures().of_address(peer.address) {
            Availability::Available => "OK",
            Availability::Failed => "FAILED",
        };
        station.report(
            peer.describe(dialled)
                .detail(c"PeerReferences", i64::from(standing.references.get()))
                .detail(c"FailureStatus", availability),
        );
        let outgoing = &peer.raw.attempts().outgoing;
        outgoing.set(outgoing.get() + 1);
        self.phase = Phase::Connecting;
        let dialling = station.connect(peer.address);
        let patience = self.network.rules().monitor_timeout;
        let expiry = async { station.pause(patience, Priority::DEFAULT_DELAY).await };
        let link = match select(dialling, expiry.boxed_local()).await {
            Either::Left((link, _)) => link?,
            Either::Right((elapsed, _)) => elapsed.and(Err(FAILED))?,
        };
        self.link = Some(link.clone());
        link.connect_handshake().await?;
        let taken = station.now() - standing.connected_at.get();
        peer.raw.note_latency(Latency::Connect, taken);
        self.network.mark_available(peer.address);
        let need = match peer.raw.has_unsent() {
            true => Need::Wanted,
            false => self.wait_for_need().await?,
        };
        match need {
            Need::Wanted => self.introduce(&link),
            Need::Idle => {
                link.close();
                self.link = None;
                self.outlook = Outlook::Unknown;
            }
        }
        Ok(())
    }

    async fn wait_for_need(&mut self) -> Result<Need, Fault> {
        let health = self.watch_health();
        self.health = Some(health.clone());
        match select(health.into_future(), self.peer.data.next()).await {
            Either::Left((healthy, _)) => healthy.map(|()| Need::Idle),
            Either::Right((triggered, _)) => triggered.map(|()| Need::Wanted),
        }
    }

    fn introduce(&mut self, link: &S::Link) {
        let kind = c"ConnectionExchangingConnectPacket";
        let exchanging = self.event(Severity::Info, kind).once_per_second();
        self.station().report(self.peer.describe(exchanging));
        self.network.introduce(&self.peer);
        let reader = Reader::outgoing(&self.network, link.clone(), self.peer.clone());
        self.reader = Some(Eventual::launch(reader.read()));
    }

    fn watch_health(&self) -> Eventual<()> {
        let (network, peer) = (self.network.clone(), self.peer.clone());
        let crowding = self.crowding.clone();
        Eventual::launch(async move {
            let (station, address) = (network.station(), peer.address);
            let since = station.now();
            while network.rules().marks_unstable != 0
                && network.parts_too_often(address)
                && address.is_public()
            {
                let patience = network.rules().longest_reconnection * 2.0;
                station
                    .pause_about(patience, Priority::DEFAULT_DELAY)
                    .await?;
            }
            if crowding.replace(Crowding::Calm) == Crowding::Crowded {
                station.report(
                    Event::info(c"TooManyConnectionsClosedMarkAvailable")
                        .unnamed()
                        .detail(c"Dest", address.to_string())
                        .detail(c"StartTime", since)
                        .detail(c"TimeElapsed", station.now() - since)
                        .detail(c"ClosedCount", network.partings(address)),
                );
            }
            network.failures().learn(address, Availability::Available);
            Ok(())
        })
    }

    fn is_expected(&self, fault: Fault) -> bool {
        match fault.code {
            ErrorCode::CONNECTION_FAILED
            | ErrorCode::OPERATION_CANCELLED
            | ErrorCode::CONNECTION_UNREFERENCED => true,
            ErrorCode::CHECKSUM_FAILED => self.station().setting() == Setting::Simulated,
            _ => false,
        }
    }

    fn note_phase(&self, fault: Fault) {
        match self.phase {
            Phase::Waiting => {}
            Phase::Connecting => {
                let failed = &self.peer.raw.attempts().failed;
                failed.set(failed.get() + 1);
                if fault.code == ErrorCode::CONNECTION_FAILED {
                    let expired = self.event(Severity::Info, c"ConnectionTimedOut");
                    self.station()
                        .report(self.peer.describe(expired.once_per_second()));
                }
            }
            Phase::Established => self.station().count(
                match self.is_expected(fault) {
                    true => Counter::ClosedWithoutError,
                    false => Counter::ClosedWithError,
                },
                1,
            ),
        }
    }

    fn slow_down(&self) {
        let (standing, rules) = (self.peer.raw.standing(), self.network.rules());
        let lasted = self.station().now() - standing.connected_at.get();
        standing
            .reconnection_delay
            .set(match lasted > rules.reconnection_reset {
                true => rules.first_reconnection,
                false => rules
                    .longest_reconnection
                    .min(standing.reconnection_delay.get() * rules.reconnection_growth),
            });
    }

    fn note_failure(&mut self, fault: Fault) {
        let (now, rules) = (self.station().now(), *self.network.rules());
        let since = match self.failing_since {
            None => now,
            Some(since) if now - since > rules.unavailable_timeout => {
                let kind = c"PeerUnavailableForLongTime";
                let lost = self.event(Severity::Alarm, kind).once_per_second();
                self.station().report(self.peer.describe(lost));
                now - rules.unavailable_timeout / 2.0
            }
            Some(since) => since,
        };
        self.failing_since = Some(since);
        self.outlook = Outlook::Failing;
        let address = self.peer.address;
        let is_lost = !address.is_public() || now - since > rules.failure_detection_delay;
        if fault.code == ErrorCode::CONNECTION_FAILED && is_lost {
            self.network.failures().learn(address, Availability::Failed);
        }
    }

    fn report_closing(&self, fault: Fault) {
        let is_idle = fault.code == ErrorCode::CONNECTION_IDLE;
        let severity = match self.is_expected(fault) || is_idle {
            true => Severity::Info,
            false => Severity::Alarm,
        };
        let compatible = &self.peer.raw.standing().compatible;
        let kind = match compatible.replace(true) {
            true => c"ConnectionClosed",
            false => c"IncompatibleConnectionClosed",
        };
        let closed = self.event(severity, kind).because(fault).once_per_second();
        self.station().report(self.peer.describe(closed));
    }

    fn note_closure(&self) {
        let (station, address) = (self.station(), self.peer.address);
        let is_available = self.network.failures().of_address(address) == Availability::Available;
        if address.is_public() && is_available && station.role() == Role::Server {
            self.network.note_closure(&self.peer, || {
                let crowded = self.event(Severity::Alarm, c"TooManyConnectionsClosed");
                let crowded = crowded.repeated(Repetition::OncePerFiveSeconds);
                station.report(self.peer.describe(crowded));
                station.degrade();
            });
        }
    }

    fn close(&mut self, link: &S::Link, fault: Fault) {
        let (station, address) = (self.station().clone(), self.peer.address);
        if address.is_public() && fault.code == ErrorCode::CONNECTION_FAILED {
            self.network.note_parting(address);
            if self.network.rules().marks_unstable != 0 && self.network.parts_too_often(address) {
                station.report(
                    Event::info(c"TooManyConnectionsClosedMarkFailed")
                        .unnamed()
                        .detail(c"Dest", address.to_string())
                        .detail(c"ClosedCount", self.network.partings(address)),
                );
                self.crowding.set(Crowding::Crowded);
                self.network.failures().learn(address, Availability::Failed);
            }
        }
        link.close();
        self.link = None;
        if fault.code != ErrorCode::INCOMPATIBLE_PROTOCOL_VERSION {
            self.peer.raw.learn_protocol(None);
        }
    }

    fn conclude(&mut self, fault: Fault) {
        self.note_phase(fault);
        self.peer.raw.standing().connected.set(false);
        self.health.take().iter().for_each(Eventual::cancel);
        self.slow_down();
        self.note_failure(fault);
        self.peer.raw.discard_unreliable();
        self.reader = None;
        self.report_closing(fault);
        self.note_closure();
        if let Some(link) = self.link.clone() {
            self.close(&link, fault);
        }
        self.network.failures().note_disconnect(self.peer.address);
        self.peer.raw.depart();
        let is_forgotten = fault.code != ErrorCode::OPERATION_CANCELLED
            && self.peer.raw.standing().references.get() <= 0
            && self.peer.has_nothing_to_do();
        if is_forgotten {
            let destroyed = Event::info(c"PeerDestroy").unnamed().because(fault);
            self.station()
                .report(self.peer.describe(destroyed.once_per_second()));
            self.network.forget(&self.peer);
            self.stage = Stage::Settled;
        }
        self.phase = Phase::Waiting;
    }
}

impl<S: Station> Drop for Keeper<S> {
    fn drop(&mut self) {
        match self.stage {
            Stage::Running => self.conclude(Fault::CANCELLED),
            Stage::Settled => {}
        }
    }
}
