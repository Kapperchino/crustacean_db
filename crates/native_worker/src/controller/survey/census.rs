use std::collections::{BTreeMap, BTreeSet};

use crustacean_core::address::Address;
use crustacean_inspection::correspondence::latest_from_all;
use crustacean_runtime::fault::Fault;
use crustacean_status::{
    json::{Array, Object},
    reading::Fields,
};
use futures::try_join;

use super::{
    clerk::{Clerk, LAST_ERROR},
    staff::{Staff, text},
};

pub type Events = BTreeMap<Address, Option<Fields>>;

pub struct Census {
    pub machines: Events,
    pub processes: Events,
    pub networks: Events,
    pub errors: Events,
    pub open_errors: Events,
    pub starts: Events,
}

pub fn event_at(events: &Events, address: Address) -> Fields {
    events.get(&address).cloned().flatten().unwrap_or_default()
}

async fn count(clerk: &Clerk, staff: &Staff, event: &str) -> Result<Events, Fault> {
    let told = latest_from_all(clerk.clone(), staff.everyone(), event.to_owned()).await?;
    let addresses = staff.colleagues.iter().map(|colleague| colleague.address());
    Ok(addresses.zip(told).collect())
}

impl Census {
    pub async fn take(clerk: &Clerk, staff: &Staff) -> Result<Self, Fault> {
        let (machines, processes, networks, errors, open_errors, starts) = try_join!(
            count(clerk, staff, "MachineMetrics"),
            count(clerk, staff, "ProcessMetrics"),
            count(clerk, staff, "NetworkMetrics"),
            count(clerk, staff, LAST_ERROR),
            count(clerk, staff, "TraceFileOpenError"),
            count(clerk, staff, "ProgramStart"),
        )?;
        Ok(Self {
            machines,
            processes,
            networks,
            errors,
            open_errors,
            starts,
        })
    }

    pub fn silent(&self) -> Option<Object> {
        let counted = [
            &self.machines,
            &self.processes,
            &self.networks,
            &self.errors,
            &self.open_errors,
            &self.starts,
        ];
        let silent: BTreeSet<_> = counted
            .into_iter()
            .flatten()
            .filter(|(_, event)| event.is_none())
            .map(|(address, _)| text(*address))
            .collect();
        let listed: Array = silent
            .iter()
            .map(|address| Object::default().with("address", address))
            .collect();
        (!silent.is_empty()).then(|| {
            Object::message(
                "unreachable_processes",
                "The cluster has some unreachable processes.",
            )
            .with("unreachable_processes", listed)
        })
    }
}
