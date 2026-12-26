use bytes::Bytes;
use crustacean_runtime::{
    codec::Coded,
    coded,
    event::{Event, Reporter, Severity},
    fault::Fault,
};

use crate::{
    json::{Array, Object},
    reading::{Field, Fields, Unreadable},
    recovery::until_nul,
    scan::decimal,
};

const LAGGING: f64 = 60.0;

struct Rate {
    name: &'static str,
    field: &'static str,
}

const CONNECTIONS: [Rate; 6] = [
    Rate {
        name: "connections_established",
        field: "ConnectionsEstablished",
    },
    Rate {
        name: "connections_closed",
        field: "ConnectionsClosed",
    },
    Rate {
        name: "connection_errors",
        field: "ConnectionErrors",
    },
    Rate {
        name: "megabits_sent",
        field: "MbpsSent",
    },
    Rate {
        name: "megabits_received",
        field: "MbpsReceived",
    },
    Rate {
        name: "tls_policy_failures",
        field: "TLSPolicyFailures",
    },
];

pub fn describe_locality(tags: &[Field]) -> Object {
    tags.iter().fold(Object::default(), |locality, tag| {
        locality.with(&tag.name, &tag.value)
    })
}

pub fn describe_open_error(event: &Fields) -> Result<Object, Unreadable> {
    let name = event.text("Filename")?;
    let cause = event.text("Error")?;
    let description = [
        b"Could not open file '",
        until_nul(name),
        b"' (",
        until_nul(cause),
        b").",
    ]
    .concat();
    Ok(Object::default()
        .with("name", "file_open_error")
        .with("description", description.as_slice())
        .with("file_name", name))
}

#[derive(Clone, Debug, PartialEq)]
pub struct Failure {
    pub event: Fields,
    pub moment: Bytes,
}

coded!(Failure { event, moment });

pub fn moment(event: &Fields) -> f64 {
    event
        .find("Time")
        .and_then(|time| decimal(time))
        .map_or(0.0, |scanned| scanned.value)
}

impl Failure {
    fn quoted(&self) -> Vec<u8> {
        let quoted = self.event.iter().map(|field| {
            [
                b"\"",
                until_nul(&field.name),
                b"\"=\"",
                until_nul(&field.value),
                b"\"",
            ]
            .concat()
        });
        quoted.collect::<Vec<_>>().join(b", ".as_slice())
    }

    fn describe(&self, notices: &mut Vec<Event>) -> Object {
        let mut document = Object::default();
        if let Err(unreadable) = self.write(&mut document) {
            let code = unreadable.code();
            notices.extend(unreadable.into_notice());
            notices.push(
                Event::new(Severity::Error, c"StatusGetErrorError")
                    .by(Reporter::Nobody)
                    .because(Fault::genuine(code))
                    .detail(c"RawError", Bytes::from(self.quoted())),
            );
        }
        document
    }

    fn write(&self, document: &mut Object) -> Result<(), Unreadable> {
        if !self.event.is_empty() {
            self.event.text("Time")?;
            document.put("time", moment(&self.event));
            document.put("raw_log_message", self.quoted().as_slice());
            let kind = self.event.text("Type")?;
            document.put("type", kind);
            let named = self.event.find("Error");
            let name = named.map_or(b"process_error".as_slice(), |name| name);
            document.put("name", name);
            let description = match named {
                Some(name) => [kind, b": ".as_slice(), name].concat(),
                None => kind.to_vec(),
            };
            let description = [&description, b" at ".as_slice(), until_nul(&self.moment)].concat();
            document.put("description", description.as_slice());
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Upkeep {
    Normal,
    UnderMaintenance,
}

impl Coded for Upkeep {
    fn write(&self, output: &mut Vec<u8>) {
        (*self == Self::UnderMaintenance).write(output);
    }

    fn read(input: &mut Bytes) -> Result<Self, Fault> {
        bool::read(input).map(|maintained| match maintained {
            true => Self::UnderMaintenance,
            false => Self::Normal,
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Condition {
    Sound,
    Degraded,
}

impl Coded for Condition {
    fn write(&self, output: &mut Vec<u8>) {
        (*self == Self::Degraded).write(output);
    }

    fn read(input: &mut Bytes) -> Result<Self, Fault> {
        bool::read(input).map(|degraded| match degraded {
            true => Self::Degraded,
            false => Self::Sound,
        })
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct Consumption {
    used: f64,
    resident: f64,
    limit: f64,
}

impl Consumption {
    fn read(metrics: &Fields, start: &Fields) -> Result<Self, Unreadable> {
        Ok(Self {
            used: metrics.number("Memory")?,
            resident: metrics.number("ResidentMemory")?,
            limit: start.number("MemoryLimit")?,
        })
    }

    fn plus(self, other: Self) -> Memory {
        let sum = Self {
            used: self.used + other.used,
            resident: self.resident + other.resident,
            limit: self.limit + other.limit,
        };
        match sum.used >= 0.0 {
            true => Memory::Known(sum),
            false => Memory::Unknown,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Memory {
    Known(Consumption),
    Unknown,
}

impl Default for Memory {
    fn default() -> Self {
        Self::Known(Consumption::default())
    }
}

pub struct Usage {
    pub memory: Memory,
    pub notice: Option<Event>,
}

impl From<Memory> for Usage {
    fn from(memory: Memory) -> Self {
        Self {
            memory,
            notice: None,
        }
    }
}

impl Memory {
    pub fn with(self, metrics: &Fields, start: &Fields) -> Usage {
        match self {
            Self::Known(consumed) if !metrics.is_empty() && !start.is_empty() => {
                match Consumption::read(metrics, start) {
                    Ok(added) => consumed.plus(added).into(),
                    Err(unreadable) => Usage {
                        memory: Self::Unknown,
                        notice: unreadable.into_notice(),
                    },
                }
            }
            _ => Self::Unknown.into(),
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct Process {
    pub address: Bytes,
    pub upkeep: Upkeep,
    pub locality: Vec<Field>,
    pub metrics: Fields,
    pub start: Fields,
    pub machine: Fields,
    pub network: Fields,
    pub failure: Option<Failure>,
    pub excluded: Option<bool>,
    pub class: Bytes,
    pub class_source: Bytes,
    pub condition: Condition,
}

coded!(Process {
    address,
    upkeep,
    locality,
    metrics,
    start,
    machine,
    network,
    failure,
    excluded,
    class,
    class_source,
    condition
});

pub struct Findings<'a> {
    pub memory: Memory,
    pub issues: &'a [Bytes],
    pub open_error: Option<&'a Object>,
    pub lag: Option<f64>,
    pub roles: &'a [Object],
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Gap {
    Process,
    RunLoop,
}

impl Gap {
    pub fn reason(self) -> &'static str {
        match self {
            Self::Process => "Cannot retrieve all process status information.",
            Self::RunLoop => "Cannot retrieve run loop busyness.",
        }
    }
}

pub struct Portrait {
    pub document: Object,
    pub gap: Option<Gap>,
    pub notices: Vec<Event>,
}

impl Process {
    pub fn describe(&self, findings: &Findings<'_>) -> Portrait {
        let mut portrait = Portrait {
            document: Object::default(),
            gap: None,
            notices: Vec::new(),
        };
        if let Err(unreadable) = self.write(findings, &mut portrait) {
            portrait.notices.extend(unreadable.into_notice());
            portrait.gap = Some(Gap::Process);
        }
        portrait
    }

    fn write(&self, findings: &Findings<'_>, portrait: &mut Portrait) -> Result<(), Unreadable> {
        portrait.document.put("address", &self.address);
        let mut memory = Object::default();
        if !self.metrics.is_empty() {
            self.write_metrics(&mut portrait.document)?;
            memory.put("used_bytes", self.metrics.verbatim("Memory")?);
            memory.put("rss_bytes", self.metrics.verbatim("ResidentMemory")?);
            memory.put(
                "unused_allocated_memory",
                self.metrics.verbatim("UnusedAllocatedMemory")?,
            );
        }
        let limit = self.write_start(&mut portrait.document, &mut memory)?;
        self.write_available(findings.memory, limit, &mut memory)?;
        portrait.document.put("memory", memory);
        let messages = self.messages(findings, &mut portrait.notices);
        let document = &mut portrait.document;
        document.put("messages", messages);
        document.put("roles", findings.roles.iter().collect::<Array>());
        if let Some(excluded) = self.excluded {
            document.put("excluded", excluded);
        }
        document.put("class_type", &self.class);
        document.put("class_source", &self.class_source);
        if self.condition == Condition::Degraded {
            document.put("degraded", true);
        }
        let elapsed: f64 = self.network.number("Elapsed")?;
        match self.network.number::<f64>("PriorityStarvedBelow1") {
            Ok(busy) => document.put("run_loop_busy", busy / elapsed),
            Err(unreadable) => {
                portrait.notices.extend(unreadable.into_notice());
                portrait.gap = Some(Gap::RunLoop);
            }
        }
        Ok(())
    }

    fn write_metrics(&self, document: &mut Object) -> Result<(), Unreadable> {
        let metrics = &self.metrics;
        document.put("fault_domain", metrics.text("ZoneID")?);
        if self.upkeep == Upkeep::UnderMaintenance {
            document.put("under_maintenance", true);
        }
        document.put("machine_id", metrics.text("MachineID")?);
        document.put("locality", describe_locality(&self.locality));
        document.put("uptime_seconds", metrics.verbatim("UptimeSeconds")?);
        let elapsed: f64 = metrics.number("Elapsed")?;
        let busy: f64 = metrics.number("CPUSeconds")?;
        let idle: f64 = metrics.number("DiskIdleSeconds")?;
        let reads: f64 = metrics.number("DiskReads")?;
        let writes: f64 = metrics.number("DiskWrites")?;
        let mut disk = Object::default();
        if elapsed > 0.0 {
            let cores = Object::default().with("usage_cores", larger(0.0, busy / elapsed));
            document.put("cpu", cores);
            disk.put("busy", share((elapsed - idle) / elapsed));
            let reads = Object::default()
                .with("counter", metrics.verbatim("DiskReadsCount")?)
                .with("hz", reads / elapsed)
                .with("sectors", metrics.verbatim("DiskReadSectors")?);
            let writes = Object::default()
                .with("counter", metrics.verbatim("DiskWritesCount")?)
                .with("hz", writes / elapsed)
                .with("sectors", metrics.verbatim("DiskWriteSectors")?);
            disk.put("reads", reads);
            disk.put("writes", writes);
        }
        disk.put("total_bytes", metrics.verbatim("DiskTotalBytes")?);
        disk.put("free_bytes", metrics.verbatim("DiskFreeBytes")?);
        document.put("disk", disk);
        let mut network = Object::default().with(
            "current_connections",
            metrics.verbatim("CurrentConnections")?,
        );
        CONNECTIONS.iter().try_for_each(|Rate { name, field }| {
            let rate = Object::default().with("hz", metrics.verbatim(field)?);
            network.put(name, rate);
            Ok(())
        })?;
        document.put("network", network);
        Ok(())
    }

    fn write_start(&self, document: &mut Object, memory: &mut Object) -> Result<i64, Unreadable> {
        match self.start.is_empty() {
            true => Ok(0),
            false => {
                let limit: i64 = self.start.number("MemoryLimit")?;
                memory.put("limit_bytes", limit);
                if let Some(version) = self.start.find("Version") {
                    document.put("version", version);
                }
                if let Some(command) = self.start.find("CommandLine") {
                    document.put("command_line", command);
                }
                Ok(limit)
            }
        }
    }

    fn write_available(
        &self,
        used: Memory,
        limit: i64,
        memory: &mut Object,
    ) -> Result<(), Unreadable> {
        if !self.machine.is_empty() {
            let available: f64 = self.machine.number("AvailableMemory")?;
            if let (Memory::Known(together), 1..) = (used, limit) {
                let share =
                    (available + together.resident) * limit as f64 / positive(together.limit)?;
                memory.put("available_bytes", (share as i64).max(0).min(limit));
            }
        }
        Ok(())
    }

    fn messages(&self, findings: &Findings<'_>, notices: &mut Vec<Event>) -> Array {
        let mut messages = Array::default();
        let failure = self
            .failure
            .iter()
            .filter(|failure| !failure.event.is_empty());
        failure.for_each(|failure| messages.push(failure.describe(notices)));
        let issues = findings.issues.iter();
        issues.for_each(|issue| messages.push(crate::clients::describe_issue(issue)));
        if let Some(error) = findings.open_error {
            messages.push(error);
        }
        if let Some(lag) = findings.lag.filter(|lag| *lag >= LAGGING) {
            let description = format!("Storage server lagging by {} seconds.", lag as i64);
            messages.push(Object::message("storage_server_lagging", &description));
        }
        messages
    }
}

fn positive(limit: f64) -> Result<f64, Unreadable> {
    (limit > 0.0).then_some(limit).ok_or_else(|| {
        Unreadable::silent(Fault::violated("the memory limits add up to something").code)
    })
}

pub(crate) fn larger(first: f64, second: f64) -> f64 {
    match first < second {
        true => second,
        false => first,
    }
}

fn smaller(first: f64, second: f64) -> f64 {
    match second < first {
        true => second,
        false => first,
    }
}

pub(crate) fn share(value: f64) -> f64 {
    larger(0.0, smaller(value, 1.0))
}

pub const UNREADABLE_OPEN_ERROR: &str = "file_open_error details could not be retrieved";
