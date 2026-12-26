use super::{Detail, Document, Mismatch, document::Items, wrapped};

const HIDDEN: [&str; 2] = ["unreachable_process", ""];
const HIDDEN_WHILE_STUCK: [&str; 7] = [
    "status_incomplete",
    "unreadable_configuration",
    "immediate_priority_transaction_start_probe_timeout",
    "batch_priority_transaction_start_probe_timeout",
    "transaction_start_probe_timeout",
    "read_probe_timeout",
    "commit_probe_timeout",
];
const MOST_ADDRESSES: usize = 4;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Progress {
    Running,
    Stuck,
}

impl Progress {
    fn hides(self, name: &str) -> bool {
        let is_hidden_now = self == Self::Stuck && HIDDEN_WHILE_STUCK.contains(&name);
        is_hidden_now || HIDDEN.contains(&name)
    }
}

pub fn write(
    out: &mut String,
    cluster: Document<'_>,
    progress: Progress,
    detail: Detail,
) -> Result<(), Mismatch> {
    let messages: Items = cluster.get("messages")?.unwrap_or_default();
    messages.each().try_for_each(|message| {
        let message: Document = message?;
        let name: Option<String> = message.get("name")?;
        match name.filter(|name| !progress.hides(name)).as_deref() {
            None => Ok(()),
            Some("client_issues") => {
                let issues: Items = message.get("issues")?.unwrap_or_default();
                issues
                    .each()
                    .try_for_each(|issue| describe(out, issue?, detail))
            }
            Some(_) => {
                let description: Option<String> = message.get("description")?;
                *out += &description.map_or_else(String::new, |description| {
                    format!("\n{}", wrapped(&description))
                });
                Ok(())
            }
        }
    })
}

fn describe(out: &mut String, issue: Document<'_>, detail: Detail) -> Result<(), Mismatch> {
    let name: Option<String> = issue.get("name")?;
    name.map_or(Ok(()), |name| {
        let description = issue.get("description")?.unwrap_or(name);
        let addresses: Option<Items> = issue.get("addresses")?;
        let clients = addresses.map_or_else(
            || "Some client(s)".into(),
            |addresses| format!("{} client(s)", addresses.len()),
        );
        *out += &format!("\n{clients} reported: {description}\n");
        match detail {
            Detail::Plain => Ok(()),
            Detail::Full => list(out, addresses.unwrap_or_default()),
        }
    })
}

fn list(out: &mut String, addresses: Items<'_>) -> Result<(), Mismatch> {
    addresses
        .each::<String>()
        .take(MOST_ADDRESSES)
        .try_for_each(|address| {
            *out += &format!("  {}\n", address?);
            Ok(())
        })?;
    if addresses.len() > MOST_ADDRESSES {
        *out += "  ...\n";
    }
    Ok(())
}
