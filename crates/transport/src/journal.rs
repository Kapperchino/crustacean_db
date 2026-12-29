use crustacean_core::address::{Address, UNKNOWN};
use crustacean_runtime::{event::Event, fault::Fault, priority::Priority};

use crate::{
    network::{Network, Peer},
    station::{Correspondent, Latency, Station},
};

const FEW: u64 = 10;
const SETTLING: f64 = 1.0;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Outcome {
    Success,
    Failure,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Encounter {
    pub time: f64,
    pub address: Address,
    pub outcome: Outcome,
}

impl Encounter {
    pub fn line(&self, local: Address) -> String {
        let outcome = match self.outcome {
            Outcome::Success => "success",
            Outcome::Failure => "failed",
        };
        format!("{:.6},{local},{outcome},{}\n", self.time, self.address)
    }
}

pub struct Journal<S: Station>(pub Network<S>);

impl<S: Station> Clone for Journal<S> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}

impl<S: Station> Journal<S> {
    pub async fn note_latencies(self) -> Result<(), Fault> {
        let interval = self.0.rules().ping_logging_interval;
        let mut latest = UNKNOWN;
        loop {
            let next = self.0.after(latest);
            latest = next.unwrap_or(latest);
            let peer = next.and_then(|address| self.0.peer(address));
            let is_noted = peer.is_some_and(|peer| self.note(&peer));
            let is_round = next.is_none_or(|address| self.0.is_first(address));
            if is_noted || is_round {
                self.0
                    .station()
                    .pause(interval, Priority::DEFAULT_DELAY)
                    .await?;
            }
        }
    }

    fn note(&self, peer: &Peer<S>) -> bool {
        let (raw, now) = (&peer.raw, self.0.station().now());
        let (standing, logged, attempts) = (raw.standing(), raw.logged(), raw.attempts());
        if logged.at.get() <= 0.0 {
            logged.at.set(standing.connected_at.get());
        }
        let pings = raw.latencies(Latency::Ping);
        let is_notable =
            pings.population >= FEW || attempts.failed.get() > 0 || logged.timeouts.get() > 0;
        if is_notable {
            let connects = raw.latencies(Latency::Connect);
            let received = standing.received.get();
            let sent = standing.sent.get();
            let noted = Event::info(c"PingLatency")
                .unnamed()
                .detail(c"Elapsed", now - logged.at.get());
            self.0.station().report(
                peer.describe(noted)
                    .detail(c"MinLatency", pings.shortest)
                    .detail(c"MaxLatency", pings.longest)
                    .detail(c"MeanLatency", pings.mean)
                    .detail(c"MedianLatency", pings.median)
                    .detail(c"P90Latency", pings.ninetieth)
                    .detail(c"Count", pings.population as i64)
                    .detail(c"BytesReceived", received - logged.received.get())
                    .detail(c"BytesSent", sent - logged.sent.get())
                    .detail(c"TimeoutCount", i64::from(logged.timeouts.get()))
                    .detail(c"ConnectOutgoingCount", i64::from(attempts.outgoing.get()))
                    .detail(c"ConnectIncomingCount", i64::from(attempts.incoming.get()))
                    .detail(c"ConnectFailedCount", i64::from(attempts.failed.get()))
                    .detail(c"ConnectMinLatency", connects.shortest)
                    .detail(c"ConnectMaxLatency", connects.longest)
                    .detail(c"ConnectMeanLatency", connects.mean)
                    .detail(c"ConnectMedianLatency", connects.median)
                    .detail(c"ConnectP90Latency", connects.ninetieth),
            );
            logged.at.set(now);
            [&attempts.outgoing, &attempts.incoming, &attempts.failed]
                .into_iter()
                .for_each(|count| count.set(0));
            raw.clear_latencies();
            logged.received.set(received);
            logged.sent.set(sent);
            logged.timeouts.set(0);
        }
        is_notable
    }

    pub async fn note_encounters(self) -> Result<(), Fault> {
        let (station, rules) = (self.0.station(), self.0.rules());
        if rules.logs_history != 0 {
            loop {
                let next = station.pause(rules.history_interval, Priority::DEFAULT_DELAY);
                let encounters = self.0.take_encounters();
                if !encounters.is_empty() {
                    let local = station.contact().primary;
                    let lines = encounters.iter().map(|encounter| encounter.line(local));
                    station.append_history(lines.collect());
                    station.pause(SETTLING, Priority::DEFAULT_DELAY).await?;
                }
                next.await?;
            }
        }
        Ok(())
    }
}
