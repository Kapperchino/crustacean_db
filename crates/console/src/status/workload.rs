use super::{Document, Mismatch, cluster::Fleet, document::Items, section};

const STALE_FILE: &str = "Unable to update cluster file.";
const RATES: [(&str, &str, &str); 5] = [
    ("\n  Read rate              - ", "operations", "reads.hz"),
    ("\n  Write rate             - ", "operations", "writes.hz"),
    (
        "\n  Transactions started   - ",
        "transactions",
        "started.hz",
    ),
    (
        "\n  Transactions committed - ",
        "transactions",
        "committed.hz",
    ),
    (
        "\n  Conflict rate          - ",
        "transactions",
        "conflicted.hz",
    ),
];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Roles {
    Separate,
    Shared,
}

pub fn write(out: &mut String, cluster: Document<'_>, fleet: Fleet<'_>) -> Roles {
    let mut roles = Roles::Separate;
    *out += "\n\nWorkload:";
    section(out, "\n  Unable to retrieve workload status", |out| {
        let workload: Document = cluster.get("workload")?.unwrap_or_default();
        RATES.iter().try_for_each(|(title, group, path)| {
            *out += title;
            *out += &rate(workload, group, path)?;
            Ok(())
        })?;
        *out += &limit(cluster, fleet).unwrap_or_default();
        let mut stale = Vec::new();
        fleet.processes.documents().try_for_each(|process| {
            if roles_of(process)? == Roles::Shared {
                roles = Roles::Shared;
            }
            stale.extend(complaints(process)?);
            Ok(())
        })?;
        if !stale.is_empty() {
            *out += &format!(
                "\n\n{} FoundationDB processes reported unable to update cluster file:\n  {}",
                stale.len(),
                stale.join("\n  ")
            );
        }
        Ok(())
    });
    roles
}

fn rate(workload: Document<'_>, group: &str, path: &str) -> Result<String, Mismatch> {
    let group: Document = workload.get(group)?.unwrap_or_default();
    let rate: Option<f64> = group.get(path)?;
    Ok(rate.map_or_else(
        || "unknown".into(),
        |rate| format!("{} Hz", rate.round() as i32),
    ))
}

fn limit(cluster: Document<'_>, fleet: Fleet<'_>) -> Result<String, Mismatch> {
    let limit: Document = cluster.demand("qos.performance_limited_by")?;
    match &*limit.demand::<String>("name")? {
        "workload" => Ok(String::new()),
        _ => {
            let description: String = limit.demand("description")?;
            let server: String = limit.get("reason_server_id")?.unwrap_or_default();
            let line =
                |culprit: &str| format!("\n  Performance limited by {culprit}: {description}");
            Ok(match (home(fleet.processes, &server), &*server) {
                (Some(address), _) => {
                    format!("{}\n  Most limiting process: {address}", line("process"))
                }
                (None, "") => line("server"),
                (None, server) => line(&format!("server {server}")),
            })
        }
    }
}

fn home(processes: Document<'_>, server: &str) -> Option<String> {
    let mut processes = processes.documents().filter(|_| !server.is_empty());
    let address = processes.find_map(|process| {
        let roles: Items = process.demand("roles").ok()?;
        let ids = roles.documents().map(|role| role.demand::<String>("id"));
        let mut ids = ids.take_while(Result::is_ok).flatten();
        ids.find(|id| id.starts_with(server))
            .and_then(|_| process.demand("address").ok())
    });
    address.filter(|address| address != "unknown")
}

fn roles_of(process: Document<'_>) -> Result<Roles, Mismatch> {
    let roles: Items = process.get("roles")?.unwrap_or_default();
    let roles = roles
        .documents()
        .map(|role| role.demand("role"))
        .collect::<Result<Vec<String>, _>>()?;
    let holds = |wanted: &str| roles.iter().any(|role| role == wanted);
    Ok(match holds("storage") && holds("log") {
        true => Roles::Shared,
        false => Roles::Separate,
    })
}

fn complaints(process: Document<'_>) -> Result<Vec<String>, Mismatch> {
    let messages: Items = process.get("messages")?.unwrap_or_default();
    let found = messages.documents().map(|message| {
        match message.get::<String>("description")?.as_deref() {
            Some(STALE_FILE) => process.get("address"),
            _ => Ok(None),
        }
    });
    found.filter_map(Result::transpose).collect()
}
