use std::collections::BTreeMap;

use crustacean_backup::local_time::LocalTime;

use super::{Document, Mismatch, document::Items, section};

const GIGABYTE: f64 = 1024.0 * 1024.0 * 1024.0;
const RECOMMENDED_MEMORY: i64 = 4 << 30;
const LOST: i32 = -1;
const DATE: &std::ffi::CStr = c"%m/%d/%y %H:%M:%S";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Use {
    Excluded,
    Working,
}

impl Use {
    fn of(member: Document<'_>) -> Result<Self, Mismatch> {
        Ok(match member.get("excluded")? {
            Some(true) => Self::Excluded,
            Some(false) | None => Self::Working,
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Fault {
    Machine,
    Zone,
}

struct Census {
    excluded: usize,
    failing: usize,
    zones: BTreeMap<String, Use>,
    fault: Fault,
}

impl Census {
    fn of(processes: Document<'_>) -> Result<Self, Mismatch> {
        let nobody = Self {
            excluded: 0,
            failing: 0,
            zones: BTreeMap::new(),
            fault: Fault::Machine,
        };
        processes.documents().try_fold(nobody, Self::with)
    }

    fn with(mut self, process: Document<'_>) -> Result<Self, Mismatch> {
        let state = Use::of(process)?;
        let messages: Items = process.get("messages")?.unwrap_or_default();
        self.excluded += usize::from(state == Use::Excluded);
        self.failing += usize::from(!messages.is_empty());
        if let Some(zone) = process.get::<String>("locality.zoneid")? {
            let machine: Option<String> = process.get("locality.machineid")?;
            if machine.as_ref() != Some(&zone) {
                self.fault = Fault::Zone;
            }
            let known = self.zones.entry(zone).or_insert(state);
            if state == Use::Working {
                *known = state;
            }
        }
        Ok(self)
    }
}

#[derive(Clone, Copy, Default)]
pub struct Fleet<'a> {
    pub processes: Document<'a>,
    pub machines: Document<'a>,
}

impl<'a> Fleet<'a> {
    pub fn of(cluster: Document<'a>) -> Self {
        let processes: Result<Document, Mismatch> = cluster
            .get("processes")
            .map(|processes| processes.unwrap_or_default());
        let machines = processes.and_then(|processes| {
            Census::of(processes)?;
            cluster.get("machines")
        });
        Self {
            processes: processes.unwrap_or_default(),
            machines: machines.ok().flatten().unwrap_or_default(),
        }
    }
}

pub fn date(document: Document<'_>, path: &str) -> Result<Option<String>, Mismatch> {
    let time = document.get::<i64>(path)?;
    Ok(time.and_then(|time| LocalTime(time).formatted(DATE)))
}

pub fn write(out: &mut String, cluster: Document<'_>, fleet: Fleet<'_>) {
    *out += "\n\nCluster:";
    section(out, "\n  Unable to retrieve cluster status", |out| {
        let census = count_processes(out, cluster)?;
        count_zones(out, &census);
        *out += "\n  Machines               - ";
        match cluster.get::<Document>("machines")? {
            Some(machines) => describe_machines(out, fleet.processes, machines)?,
            None => *out += "\n  Machines               - unknown",
        }
        if let Some(tolerance) = cluster.get("fault_tolerance")? {
            describe_tolerance(out, cluster, tolerance, census.fault)?;
        }
        *out += &date(cluster, "cluster_controller_timestamp")?.map_or_else(String::new, |date| {
            format!("\n  Server time            - {date}")
        });
        Ok(())
    });
}

fn count_processes(out: &mut String, cluster: Document<'_>) -> Result<Census, Mismatch> {
    let processes: Option<Document> = cluster.get("processes")?;
    let census = Census::of(processes.unwrap_or_default())?;
    *out += "\n  FoundationDB processes - ";
    *out += &processes.map_or_else(|| "unknown".into(), |processes| processes.len().to_string());
    if census.failing > 0 || census.excluded > 0 {
        *out += &format!(
            " (less {} excluded; {} with errors)",
            census.excluded, census.failing
        );
    }
    Ok(census)
}

fn excluding(count: usize) -> String {
    match count {
        0 => String::new(),
        count => format!(" (less {count} excluded)"),
    }
}

fn count_zones(out: &mut String, census: &Census) {
    let states = census.zones.values();
    let excluded = states.filter(|state| **state == Use::Excluded).count();
    *out += &match census.zones.len() {
        0 => "\n  Zones                  - unknown".into(),
        count => format!(
            "\n  Zones                  - {count}{}",
            excluding(excluded)
        ),
    };
}

fn describe_machines(
    out: &mut String,
    processes: Document<'_>,
    machines: Document<'_>,
) -> Result<(), Mismatch> {
    let states = machines
        .documents()
        .map(Use::of)
        .collect::<Result<Vec<_>, _>>()?;
    let excluded = states.iter().filter(|state| **state == Use::Excluded);
    *out += &format!("{}{}", machines.len(), excluding(excluded.count()));
    let available = processes
        .documents()
        .map(|process| process.get::<i64>("memory.available_bytes"))
        .collect::<Result<Vec<_>, _>>()?;
    let least = available.into_iter().flatten().min();
    if let Some(least) = least.filter(|least| *least < i64::MAX) {
        *out += &format!(
            "\n  Memory availability    - {:.1} GB per process on machine with least available",
            least as f64 / GIGABYTE
        );
        if least < RECOMMENDED_MEMORY {
            *out += "\n                           >>>>> (WARNING: 4.0 GB recommended) <<<<<";
        }
    }
    let resent = machines
        .documents()
        .map(|machine| machine.get::<f64>("network.tcp_segments_retransmitted.hz"))
        .try_fold(0.0, |sum, rate| Ok(sum + rate?.unwrap_or_default()))?;
    if resent > 0.0 {
        *out += &format!("\n  Retransmissions rate   - {} Hz", resent.round() as i32);
    }
    Ok(())
}

fn describe_tolerance(
    out: &mut String,
    cluster: Document<'_>,
    tolerance: Document<'_>,
    fault: Fault,
) -> Result<(), Mismatch> {
    let availability: Option<i32> =
        tolerance.get("max_zone_failures_without_losing_availability")?;
    let limits = availability.map(|availability| {
        let data: Option<i32> = tolerance.get("max_zone_failures_without_losing_data")?;
        Ok(data.map(|data| (availability, data)))
    });
    if let Some((availability, data)) = limits.transpose()?.flatten() {
        let domain = match fault {
            Fault::Machine => "machine",
            Fault::Zone => "zone",
        };
        *out += &format!(
            "\n  Fault Tolerance        - {} {domain}s",
            availability.min(data)
        );
        if data > availability {
            *out += &format!(" ({data} without data loss)");
        }
        if data == LOST {
            *out += "\n\n  Warning: the database may have data loss and availability loss. Please \
                     restart following tlog interfaces, otherwise storage servers may never be \
                     able to catch up.\n";
            let epochs: Items = cluster.get("logs")?.unwrap_or_default();
            epochs.each().try_for_each(|epoch| {
                *out += &losses(epoch?)?;
                Ok(())
            })?;
        }
    }
    Ok(())
}

fn losses(epoch: Document<'_>) -> Result<String, Mismatch> {
    match epoch.get("possibly_losing_data")? {
        Some(false) => Ok(String::new()),
        Some(true) | None => {
            let number = |path| epoch.get::<i64>(path);
            let (count, begin) = (number("epoch")?, number("begin_version")?);
            let end = number("end_version")?.filter(|end| *end != i64::from(LOST));
            let age = match epoch.get("current")? {
                Some(true) => "Current",
                Some(false) | None => "Old",
            };
            let logs: Items = epoch.get("log_interfaces")?.unwrap_or_default();
            let missing = logs
                .each()
                .map(|log| missing_log(log?))
                .collect::<Result<String, _>>()?;
            Ok(format!(
                "  {age} log epoch: {} begin: {} end: {}, missing log interfaces(id,address): \
                 {missing}\n",
                count.unwrap_or_default(),
                begin.unwrap_or_default(),
                end.map_or_else(|| "(unknown)".into(), |end| end.to_string()),
            ))
        }
    }
}

fn missing_log(log: Document<'_>) -> Result<String, Mismatch> {
    match log.get("healthy")? {
        Some(false) => {
            let text = |path| Ok(log.get::<String>(path)?.unwrap_or_default());
            Ok(format!("{},{} ", text("id")?, text("address")?))
        }
        Some(true) | None => Ok(String::new()),
    }
}
