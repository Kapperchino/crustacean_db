use std::collections::BTreeMap;

use bytes::Bytes;
use crustacean_runtime::{codec::Coded, coded, event::Event, fault::Fault};

use crate::{
    json::Object,
    process::{describe_locality, share},
    reading::{Field, Fields, Unreadable},
};

pub const INCOMPLETE: &str = "Cannot retrieve all machine status information.";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Containment {
    Reported,
    Unsupported,
}

impl Coded for Containment {
    fn write(&self, output: &mut Vec<u8>) {
        (*self == Self::Reported).write(output);
    }

    fn read(input: &mut Bytes) -> Result<Self, Fault> {
        bool::read(input).map(|reported| match reported {
            true => Self::Reported,
            false => Self::Unsupported,
        })
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct Resident {
    pub host: Bytes,
    pub datacenter: Option<Bytes>,
    pub locality: Option<Vec<Field>>,
    pub excluded: Option<bool>,
    pub event: Fields,
}

coded!(Resident {
    host,
    datacenter,
    locality,
    excluded,
    event
});

struct Machine {
    document: Object,
    excluded: bool,
    workers: i32,
}

#[derive(Default)]
pub struct Machines {
    pub document: Object,
    pub failures: usize,
    pub notices: Vec<Event>,
}

const CPU_LIMITS: [Copied; 3] = [
    Copied {
        name: "nr_periods",
        field: "NrPeriods",
    },
    Copied {
        name: "nr_throttled",
        field: "NrThrottled",
    },
    Copied {
        name: "throttled_time",
        field: "ThrottledTime",
    },
];

struct Copied {
    name: &'static str,
    field: &'static str,
}

fn cpu_limits(event: &Fields) -> Object {
    let mut document = Object::default();
    CPU_LIMITS.iter().for_each(|Copied { name, field }| {
        if let Ok(value) = event.verbatim(field) {
            document.put(name, value);
        }
    });
    document
}

impl Resident {
    fn describe(&self, id: &Bytes, containment: Containment) -> Result<Object, Unreadable> {
        let event = &self.event;
        let memory = Object::default()
            .with("total_bytes", event.verbatim("TotalMemory")?)
            .with("committed_bytes", event.verbatim("CommittedMemory")?)
            .with("free_bytes", event.verbatim("AvailableMemory")?);
        let limits = Some(cpu_limits(event))
            .filter(|limits| containment == Containment::Reported && !limits.is_empty());
        let busy: f64 = event.number("CPUSeconds")?;
        let elapsed: f64 = event.number("Elapsed")?;
        let has_passed = elapsed > 0.0;
        let utilization = has_passed.then(|| share(busy / elapsed));
        let sent = Object::default().with("hz", event.verbatim("MbpsSent")?);
        let received = Object::default().with("hz", event.verbatim("MbpsReceived")?);
        let segments: f64 = event.number("RetransSegs")?;
        let resent = has_passed.then(|| segments / elapsed);
        let network = Object::default()
            .with("megabits_sent", sent)
            .with("megabits_received", received)
            .with(
                "tcp_segments_retransmitted",
                Object::default().with_some("hz", resent),
            );
        Ok(Object::default()
            .with("machine_id", id)
            .with_some("datacenter_id", self.datacenter.as_ref())
            .with_some("locality", self.locality.as_deref().map(describe_locality))
            .with("address", &self.host)
            .with("memory", memory)
            .with_some("cgroup_cpu_stat", limits)
            .with(
                "cpu",
                Object::default().with_some("logical_core_utilization", utilization),
            )
            .with("network", network))
    }

    fn join(
        &self,
        machines: &mut BTreeMap<Bytes, Machine>,
        containment: Containment,
    ) -> Result<(), Unreadable> {
        let id = self.event.text("MachineID")?;
        if !machines.contains_key(id) {
            let machine = Machine {
                document: self.describe(id, containment)?,
                excluded: self.excluded.is_some(),
                workers: 0,
            };
            machines.insert(id.clone(), machine);
        }
        if let Some(machine) = machines.get_mut(id) {
            machine.excluded &= self.excluded.unwrap_or(true);
            machine.workers += 1;
        }
        Ok(())
    }
}

impl Machines {
    pub fn of(residents: &[Resident], containment: Containment) -> Self {
        let mut machines = BTreeMap::new();
        let failures: Vec<Unreadable> = residents
            .iter()
            .filter(|resident| !resident.event.is_empty())
            .filter_map(|resident| resident.join(&mut machines, containment).err())
            .collect();
        let document = machines
            .into_iter()
            .fold(Object::default(), |document, (id, machine)| {
                let described = machine
                    .document
                    .with("excluded", machine.excluded)
                    .with("contributing_workers", machine.workers);
                document.with(id, described)
            });
        Self {
            document,
            failures: failures.len(),
            notices: failures
                .into_iter()
                .filter_map(Unreadable::into_notice)
                .collect(),
        }
    }
}
