use std::collections::BTreeSet;

use super::{
    Document, Mismatch,
    opening::{Listing, coordinators},
    wrapped,
};

const USABLE: [&str; 4] = [
    "accepting_commits",
    "all_logs_recruited",
    "storage_recovered",
    "fully_recovered",
];
const COORDINATED: [&str; 4] = [
    "reading_coordinated_state",
    "locking_coordinated_state",
    "configuration_never_created",
    "writing_coordinated_state",
];

struct Recovery<'a> {
    state: Document<'a>,
    name: String,
    description: String,
}

impl<'a> Recovery<'a> {
    fn stuck(cluster: Document<'a>) -> Result<Option<Self>, Mismatch> {
        let state: Document = cluster.get("recovery_state")?.unwrap_or_default();
        let name: Option<String> = state.get("name")?;
        let named = name.map(|name| {
            let description = state.get("description")?;
            Ok(description.map(|description| Self {
                state,
                name,
                description,
            }))
        });
        let recovery = named.transpose()?.flatten();
        Ok(recovery.filter(|recovery| !USABLE.contains(&&*recovery.name)))
    }

    fn details(&self, cluster: Document<'_>) -> Result<String, Mismatch> {
        match &*self.name {
            "recruiting_transaction_servers" => {
                let wanted = |path| self.state.demand::<i32>(path);
                let needed = format!(
                    "\nNeed at least {} log servers across unique zones, {} commit proxies, {} \
                     GRV proxies and {} resolvers.",
                    wanted("required_logs")?,
                    wanted("required_commit_proxies")?,
                    wanted("required_grv_proxies")?,
                    wanted("required_resolvers")?,
                );
                Ok(needed + &available(cluster)?)
            }
            "locking_old_transaction_servers" => {
                let missing: String = self.state.demand("missing_logs")?;
                Ok(match missing.is_empty() {
                    true => String::new(),
                    false => {
                        format!("\nNeed one or more of the following log servers: {missing}")
                    }
                })
            }
            _ => Ok(String::new()),
        }
    }

    fn explained(
        &self,
        root: Document<'_>,
        cluster: Document<'_>,
        listing: Listing,
    ) -> Result<String, Mismatch> {
        let text = wrapped(&format!("{}{}", self.description, self.details(cluster)?));
        let is_coordinated = COORDINATED.contains(&&*self.name);
        Ok(match (listing, is_coordinated) {
            (Listing::Unseen, true) => format!("\n{text}{}\n", coordinators(root)),
            _ => format!("\n{text}"),
        })
    }
}

fn available(cluster: Document<'_>) -> Result<String, Mismatch> {
    let machines = cluster.find("machines")?;
    let processes = machines.map(|_| cluster.find("processes")).transpose()?;
    match processes.flatten() {
        None => Ok(String::new()),
        Some(_) => {
            let (processes, machines): (Document, Document) =
                (cluster.demand("processes")?, cluster.demand("machines")?);
            let working = processes
                .documents()
                .filter_map(|process| match process.get("excluded") {
                    Ok(Some(true)) => None,
                    Ok(_) => Some(process.get("locality.zoneid")),
                    Err(mismatch) => Some(Err(mismatch)),
                })
                .collect::<Result<Vec<Option<String>>, Mismatch>>()?;
            let states = machines
                .documents()
                .map(|machine| machine.get("excluded"))
                .collect::<Result<Vec<Option<bool>>, Mismatch>>()?;
            Ok(format!(
                "\nHave {} non-excluded processes on {} machines across {} zones.",
                working.len(),
                states.iter().filter(|state| **state == Some(false)).count(),
                working.iter().flatten().collect::<BTreeSet<_>>().len(),
            ))
        }
    }
}

pub fn stoppage(root: Document<'_>, cluster: Document<'_>, listing: Listing) -> Option<String> {
    let recovery = Recovery::stuck(cluster).ok().flatten()?;
    let explained = recovery.explained(root, cluster, listing);
    Some(explained.unwrap_or_default())
}
