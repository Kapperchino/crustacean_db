use std::rc::Rc;

use crustacean_core::error::ErrorCode;
use crustacean_runtime::{
    event::{Event, Severity},
    fault::Fault,
    priority::Priority,
};
use futures::{FutureExt, TryFutureExt, future::select_all};

use crate::{
    keeper::FAILED,
    network::{Network, Peer},
    station::{Correspondent, Counter, Latency, Link, Ping, Role, Station},
};

const UNREFERENCED: Fault = Fault::genuine(ErrorCode::CONNECTION_UNREFERENCED);
const IDLE: Fault = Fault::genuine(ErrorCode::CONNECTION_IDLE);

pub struct Writer<S: Station> {
    network: Network<S>,
    peer: Rc<Peer<S>>,
    link: Option<S::Link>,
}

impl<S: Station> Writer<S> {
    pub fn on(network: &Network<S>, peer: &Rc<Peer<S>>, link: &Option<S::Link>) -> Self {
        Self {
            network: network.clone(),
            peer: peer.clone(),
            link: link.clone(),
        }
    }

    pub async fn write(self) -> Result<(), Fault> {
        let (station, rules) = (self.network.station(), self.network.rules());
        let link = self.link.as_ref().ok_or(FAILED)?;
        let mut written_at = station.now();
        loop {
            let waited = station.now() - written_at;
            let coalescing = rules
                .shortest_coalescing
                .max(rules.longest_coalescing - waited);
            station
                .pause_about(coalescing, Priority::WRITE_SOCKET)
                .await?;
            written_at = station.now();
            self.flush(link)?;
            while self.peer.raw.has_unsent() {
                link.writable().await?;
                if let Some(turn) = station.give_way(Priority::WRITE_SOCKET) {
                    turn.await?;
                }
                written_at = station.now();
                self.flush(link)?;
            }
            while !self.peer.raw.has_unsent() {
                self.peer.data.next().await?;
            }
        }
    }

    fn flush(&self, link: &S::Link) -> Result<(), Fault> {
        let raw = &self.peer.raw;
        let sent = raw.write(link, self.network.rules().largest_send as usize)?;
        if sent > 0 {
            let total = &raw.standing().sent;
            total.set(total.get() + sent as i64);
            self.network
                .station()
                .count(Counter::BytesSent, sent as i64);
            raw.forget_sent(sent);
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Sign {
    Overdue,
    Alive,
    Reset,
}

struct Pulse {
    received: i64,
    since: f64,
    timeouts: i32,
}

pub struct Monitor<S: Station> {
    network: Network<S>,
    peer: Rc<Peer<S>>,
    ping: Option<S::Ping>,
}

impl<S: Station> Monitor<S> {
    pub fn on(network: &Network<S>, peer: &Rc<Peer<S>>) -> Self {
        Self {
            network: network.clone(),
            peer: peer.clone(),
            ping: None,
        }
    }

    fn received(&self) -> i64 {
        self.peer.raw.standing().received.get()
    }

    pub async fn watch(mut self) -> Result<(), Fault> {
        let network = self.network.clone();
        let (station, rules) = (network.station(), network.rules());
        loop {
            let compatible = &self.peer.raw.standing().compatible;
            let is_visitor = station.role() == Role::Server && !self.peer.address.is_public();
            if is_visitor && compatible.get() {
                self.listen().await?;
            }
            station.pause(0.0, Priority::READ_SOCKET).await?;
            self.justify()?;
            station
                .pause_about(rules.monitor_interval, Priority::READ_SOCKET)
                .await?;
            drop(self.ping.take());
            self.ping = Some(station.ping(self.peer.address));
            self.check_pulse().await?;
        }
    }

    async fn listen(&self) -> Result<(), Fault> {
        let (station, rules) = (self.network.station(), self.network.rules());
        let quiet_since = |now: f64| (-rules.idle_timeout).mul_add(rules.incoming_idle_factor, now);
        let (mut heard_at, mut received) = (station.now(), self.received());
        let mut is_silent = false;
        while !is_silent {
            station
                .pause(rules.monitor_interval, Priority::READ_SOCKET)
                .await?;
            match received < self.received() {
                true => {
                    heard_at = station.now();
                    received = self.received();
                }
                false => is_silent = heard_at < quiet_since(station.now()),
            }
        }
        Ok(())
    }

    fn justify(&self) -> Result<(), Fault> {
        let (station, rules) = (self.network.station(), self.network.rules());
        let (standing, now) = (self.peer.raw.standing(), station.now());
        let sent_at = standing.data_sent_at.get();
        let is_unreferenced =
            standing.references.get() == 0 && sent_at < now - rules.unreferenced_delay;
        let is_client = station.role() == Role::Client && standing.compatible.get();
        let quiet_since = now - rules.idle_timeout;
        let is_idle = is_client
            && self.peer.address.is_public()
            && standing.connected_at.get() < quiet_since
            && sent_at < quiet_since;
        match (self.peer.has_nothing_to_do(), is_unreferenced, is_idle) {
            (true, true, _) => Err(UNREFERENCED),
            (true, false, true) => Err(IDLE),
            _ => Ok(()),
        }
    }

    async fn check_pulse(&self) -> Result<(), Fault> {
        let (station, rules) = (self.network.station(), self.network.rules());
        let ping = self.ping.as_ref().ok_or(FAILED)?;
        let mut pulse = Pulse {
            received: self.received(),
            since: station.now(),
            timeouts: 0,
        };
        let mut sign = Sign::Overdue;
        while sign == Sign::Overdue {
            let expiry = station.pause(rules.monitor_timeout, Priority::DEFAULT_DELAY);
            let signs = [
                expiry.map_ok(|()| Sign::Overdue).boxed_local(),
                ping.answer().map_ok(|()| Sign::Alive).boxed_local(),
                self.peer
                    .pulse
                    .next()
                    .map_ok(|()| Sign::Reset)
                    .boxed_local(),
            ];
            let (first, _, _) = select_all(signs).await;
            sign = first?;
            match sign {
                Sign::Overdue => self.miss(&mut pulse)?,
                Sign::Alive => self.note_ping(&pulse),
                Sign::Reset => {}
            }
        }
        Ok(())
    }

    fn note_ping(&self, pulse: &Pulse) {
        if self.peer.address.is_public() {
            let taken = self.network.station().now() - pulse.since;
            self.peer.raw.note_latency(Latency::Ping, taken);
        }
    }

    fn miss(&self, pulse: &mut Pulse) -> Result<(), Fault> {
        let station = self.network.station();
        let timeouts = &self.peer.raw.logged().timeouts;
        timeouts.set(timeouts.get() + 1);
        let address = self.peer.address.to_string();
        if pulse.received == self.received() {
            self.note_ping(pulse);
            let silent = Event::info(c"ConnectionTimeout").unnamed();
            station.report(silent.once_per_second().detail(c"WithAddr", address));
            Err(FAILED)
        } else {
            if pulse.timeouts > 1 {
                let slow = Event::new(Severity::Alarm, c"ConnectionSlowPing").unnamed();
                station.report(
                    slow.once_per_second()
                        .detail(c"WithAddr", address)
                        .detail(c"Timeouts", i64::from(pulse.timeouts)),
                );
            }
            pulse.received = self.received();
            pulse.timeouts += 1;
            Ok(())
        }
    }
}
