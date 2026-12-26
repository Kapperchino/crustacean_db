use super::{
    Document, Mismatch,
    cluster::{Fleet, date},
    configuration::Engine,
    workload::Roles,
};

const OLD_MEMORY: &str = "\n\nWARNING: type `configure memory' to switch to a safer method of \
                          persisting data on the transaction logs.";
const SHARED_ROLES: &str = "\n\nWARNING: A single process is both a transaction log and a storage \
                            server.\n  For best performance use dedicated disks for the \
                            transaction logs by setting process classes.";
const DISTRIBUTION_OFF: &str = "\n\nWARNING: Data distribution is off.";
const FAILURES_IGNORED: &str = "\n\nWARNING: Data distribution is currently turned on but \
                                disabled for all storage server failures.";
const REBALANCE_OFF: &str = "\n\nWARNING: Data distribution is currently turned on but one or \
                             both of shard size and read-load based balancing are disabled.";

pub fn write(
    out: &mut String,
    client: Document<'_>,
    cluster: Document<'_>,
    fleet: Fleet<'_>,
    engine: Engine,
    roles: Roles,
) -> Result<(), Mismatch> {
    *out += &date(client, "timestamp")?
        .map_or_else(String::new, |date| format!("\n\nClient time: {date}"));
    *out += match (fleet.processes.len(), engine) {
        (2.., Engine::OldMemory) => OLD_MEMORY,
        _ => "",
    };
    *out += match (fleet.processes.len(), roles) {
        (10.., Roles::Shared) => SHARED_ROLES,
        _ => "",
    };
    *out += &match cluster.find("data_distribution_disabled")? {
        Some(_) => DISTRIBUTION_OFF.into(),
        None => reservations(cluster)?,
    };
    Ok(())
}

fn reservations(cluster: Document<'_>) -> Result<String, Mismatch> {
    let failures = cluster.find("data_distribution_disabled_for_ss_failures")?;
    let failures = failures.map_or("", |_| FAILURES_IGNORED);
    let rebalance = match cluster.find("data_distribution_disabled_for_rebalance")? {
        None => String::new(),
        Some(_) => {
            let code: Option<String> = cluster.get("data_distribution_disabled_hex")?;
            let code = code.map_or_else(String::new, |code| format!(" Ignore code: {code}"));
            format!("{REBALANCE_OFF}{code}")
        }
    };
    Ok(format!("{failures}{rebalance}"))
}
