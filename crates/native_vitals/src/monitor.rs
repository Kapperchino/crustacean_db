use std::{cell::Cell, net::IpAddr, path::PathBuf, rc::Rc};

use bytes::Bytes;
use crustacean_core::address::Ip;
use crustacean_native_network::station::Native;
use crustacean_runtime::{
    event::{Event, Severity, Value},
    fault::Fault,
    host::Host,
    priority::Priority,
};
use crustacean_transport::station::{Counter, Station};
use crustacean_wire::interface::common::LocalityData;

use crate::{drive::Drive, machine::Machine, process::Process};

const MEGABITS: f64 = 8e-6;
const NANOSECOND: f64 = 1e-9;
const NO_TLS_YET: i64 = 0;
const NO_OWN_ALLOCATOR: i64 = 0;
const UNTOLD_BY_THE_SYSTEM: i64 = 0;

pub struct Subject {
    pub version: &'static str,
    pub locality: LocalityData,
    pub folder: PathBuf,
}

#[derive(Clone, Copy, Debug, PartialEq)]
struct Connections {
    sent_bytes: i64,
    received_bytes: i64,
    received_packets: i64,
    generated_packets: i64,
    established: i64,
    closed: i64,
    failed: i64,
}

impl Connections {
    fn so_far(network: &Native) -> Self {
        Self {
            sent_bytes: network.tally(Counter::BytesSent),
            received_bytes: network.received_bytes(),
            received_packets: network.tally(Counter::PacketsReceived),
            generated_packets: network.tally(Counter::PacketsGenerated),
            established: network.tally(Counter::Established),
            closed: network.tally(Counter::ClosedWithoutError),
            failed: network.tally(Counter::ClosedWithError),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
struct Reading {
    at: f64,
    busy_seconds: f64,
    connections: Connections,
    process: Process,
    machine: Machine,
    drive: Drive,
}

pub struct Monitor {
    network: Native,
    subject: Subject,
    busyness: Rc<Cell<f64>>,
    began: f64,
    last: Option<Reading>,
}

fn ip(ip: Ip) -> IpAddr {
    match ip {
        Ip::Four(bits) => IpAddr::V4(bits.into()),
        Ip::Six(octets) => IpAddr::V6(octets.into()),
    }
}

fn gained(now: u64, earlier: u64) -> i64 {
    now.wrapping_sub(earlier) as i64
}

fn worked(now: u64, earlier: u64, elapsed: f64) -> f64 {
    (gained(now, earlier) as f64 * NANOSECOND).min(elapsed)
}

impl Monitor {
    pub fn new(network: &Native, subject: Subject, busyness: Rc<Cell<f64>>) -> Self {
        Self {
            began: network.now(),
            network: network.clone(),
            subject,
            busyness,
            last: None,
        }
    }

    fn reading(&self) -> Option<Reading> {
        Some(Reading {
            at: self.network.timer(),
            busy_seconds: self.network.busy_seconds(),
            connections: Connections::so_far(&self.network),
            process: Process::own()?,
            machine: Machine::seen_from(ip(self.network.contact().primary.ip))?,
            drive: Drive::under(&self.subject.folder)?,
        })
    }

    fn place(&self, name: &str) -> Value {
        let places = self.subject.locality.entries.iter();
        let named = places.filter(|entry| entry.key == name.as_bytes());
        let known: Option<Bytes> = named.filter_map(|entry| entry.value.clone()).next();
        known.into()
    }

    fn placed(&self, event: Event) -> Event {
        event
            .detail(c"DCID", self.place("dcid"))
            .detail(c"ZoneID", self.place("zoneid"))
            .detail(c"MachineID", self.place("machineid"))
    }

    fn process(&self, now: &Reading, last: &Reading) -> Event {
        let elapsed = now.at - last.at;
        let rate = |count: i64| count as f64 / elapsed;
        let (process, earlier) = (now.process, last.process);
        let measured = Event::info(c"ProcessMetrics")
            .unnamed()
            .detail(c"Elapsed", elapsed)
            .detail(c"CPUSeconds", process.cpu_seconds - earlier.cpu_seconds)
            .detail(
                c"MainThreadCPUSeconds",
                process.main_thread_seconds - earlier.main_thread_seconds,
            )
            .detail(c"UptimeSeconds", self.network.now() - self.began)
            .detail(c"Memory", process.virtual_bytes as i64)
            .detail(c"ResidentMemory", process.resident_bytes as i64)
            .detail(c"UnusedAllocatedMemory", NO_OWN_ALLOCATOR);
        let (connections, before) = (now.connections, last.connections);
        let connected = measured
            .detail(
                c"MbpsSent",
                rate(connections.sent_bytes - before.sent_bytes) * MEGABITS,
            )
            .detail(
                c"MbpsReceived",
                rate(connections.received_bytes - before.received_bytes) * MEGABITS,
            );
        let (space, activity) = (now.drive.space, now.drive.activity);
        let quieter = last.drive.activity;
        let reading = worked(activity.read_nanoseconds, quieter.read_nanoseconds, elapsed);
        let writing = worked(
            activity.write_nanoseconds,
            quieter.write_nanoseconds,
            elapsed,
        );
        let stored = connected
            .detail(c"DiskTotalBytes", space.total as i64)
            .detail(c"DiskFreeBytes", space.free as i64)
            .detail(c"DiskQueueDepth", UNTOLD_BY_THE_SYSTEM)
            .detail(c"DiskIdleSeconds", (elapsed - reading - writing).max(0.0))
            .detail(c"DiskReads", gained(activity.reads, quieter.reads))
            .detail(c"DiskReadSeconds", reading)
            .detail(c"DiskWrites", gained(activity.writes, quieter.writes))
            .detail(c"DiskWriteSeconds", writing)
            .detail(c"DiskReadsCount", activity.reads as i64)
            .detail(c"DiskWritesCount", activity.writes as i64)
            .detail(c"DiskWriteSectors", UNTOLD_BY_THE_SYSTEM)
            .detail(c"DiskReadSectors", UNTOLD_BY_THE_SYSTEM);
        let closed = connections.closed - before.closed;
        let failed = connections.failed - before.failed;
        self.placed(stored)
            .detail(c"Version", self.subject.version)
            .detail(
                c"CurrentConnections",
                connections.established - connections.failed - connections.closed,
            )
            .detail(
                c"ConnectionsEstablished",
                rate(connections.established - before.established),
            )
            .detail(c"ConnectionsClosed", rate(closed + failed))
            .detail(c"ConnectionErrors", rate(failed))
            .detail(c"TLSPolicyFailures", NO_TLS_YET)
            .tracked("ProcessMetrics".to_owned())
    }

    fn network(&self, now: &Reading, last: &Reading) -> Event {
        let (connections, before) = (now.connections, last.connections);
        let measured = Event::info(c"NetworkMetrics")
            .unnamed()
            .detail(c"Elapsed", now.at - last.at)
            .detail(
                c"PacketsRead",
                connections.received_packets - before.received_packets,
            )
            .detail(
                c"PacketsGenerated",
                connections.generated_packets - before.generated_packets,
            );
        self.placed(measured)
            .detail(
                c"PriorityStarvedBelow1",
                (now.busy_seconds - last.busy_seconds).min(now.at - last.at),
            )
            .tracked("NetworkMetrics".to_owned())
    }

    fn machine(&self, now: &Reading, last: &Reading) -> Event {
        let elapsed = now.at - last.at;
        let (machine, earlier) = (now.machine, last.machine);
        let (traffic, before) = (machine.traffic, earlier.traffic);
        let megabits = |now, earlier| gained(now, earlier) as f64 * MEGABITS / elapsed;
        let measured = Event::info(c"MachineMetrics")
            .unnamed()
            .detail(c"Elapsed", elapsed)
            .detail(c"MbpsSent", megabits(traffic.sent_bytes, before.sent_bytes))
            .detail(
                c"MbpsReceived",
                megabits(traffic.received_bytes, before.received_bytes),
            )
            .detail(
                c"OutSegs",
                gained(traffic.sent_packets, before.sent_packets),
            )
            .detail(c"RetransSegs", UNTOLD_BY_THE_SYSTEM)
            .detail(
                c"CPUSeconds",
                machine.load.busy_since(earlier.load) * elapsed,
            )
            .detail(c"TotalMemory", machine.memory.total as i64)
            .detail(
                c"CommittedMemory",
                (machine.memory.total - machine.memory.available) as i64,
            )
            .detail(c"AvailableMemory", machine.memory.available as i64);
        self.placed(measured)
            .detail(c"DatahallID", self.place("data_hall"))
            .tracked("MachineMetrics".to_owned())
    }

    pub fn take(&mut self) {
        let now = self.reading();
        match (&now, &self.last) {
            (Some(now), Some(last)) => {
                let elapsed = now.at - last.at;
                let busy = now.busy_seconds - last.busy_seconds;
                self.busyness.set(busy.min(elapsed) / elapsed);
                self.network.report(self.process(now, last));
                self.network.report(self.network(now, last));
                self.network.report(self.machine(now, last));
            }
            (Some(_), None) => {}
            (None, _) => self.network.report(
                Event::new(Severity::Alarm, c"SystemStatisticsUnavailable")
                    .unnamed()
                    .detail(c"Folder", self.subject.folder.display().to_string()),
            ),
        }
        self.last = now;
    }

    pub async fn repeat(mut self, interval: impl Fn() -> f64) -> Result<(), Fault> {
        let host = self.network.clone();
        loop {
            self.take();
            host.pause(interval(), Priority::FLUSH_TRACE).await?;
        }
    }
}
