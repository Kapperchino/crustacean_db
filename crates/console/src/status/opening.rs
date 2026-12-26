use super::{Document, Mismatch, document::Items, wrapped};

const PARTLY_UNREACHABLE: &str = "\nCould not communicate with all of the coordination servers.\
                                  \n  The database will remain operational as long as we\
                                  \n  can connect to a quorum of servers, however the fault\
                                  \n  tolerance of the system is reduced as long as the\
                                  \n  servers remain disconnected.\n";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Listing {
    Shown,
    Unseen,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Opening {
    Unreachable,
    Reachable(Listing),
}

pub fn coordinators(root: Document<'_>) -> String {
    let listed = root
        .demand("client.coordinators.coordinators")
        .and_then(|coordinators: Items| {
            coordinators
                .documents()
                .map(|coordinator| {
                    let address: String = coordinator.demand("address")?;
                    let state = match coordinator.demand("reachable")? {
                        true => "reachable",
                        false => "unreachable",
                    };
                    Ok(format!("\n  {address}  ({state})"))
                })
                .collect()
        });
    listed.unwrap_or_else(|_| "\n  Unable to retrieve list of coordination servers".into())
}

pub fn write(
    out: &mut String,
    root: Document<'_>,
    client: Document<'_>,
) -> Result<Opening, Mismatch> {
    *out += &match client.get::<String>("cluster_file.path")? {
        Some(path) => format!("Using cluster file `{path}'.\n"),
        None => "Using unknown cluster file.\n".into(),
    };
    let council: Document = client.get("coordinators")?.unwrap_or_default();
    let members: Items = council.get("coordinators")?.unwrap_or_default();
    let opening = match council.get("quorum_reachable")? {
        Some(false) => {
            *out += "\nCould not communicate with a quorum of coordination servers:";
            *out += &coordinators(root);
            Opening::Unreachable
        }
        Some(true) | None => Opening::Reachable(missing(out, root, members)?),
    };
    if opening != Opening::Unreachable {
        let messages: Items = client.get("messages")?.unwrap_or_default();
        messages.each().try_for_each(|message| {
            let description = Document::get::<String>(message?, "description")?;
            *out += &description.map_or_else(String::new, |description| {
                format!("\n{}", wrapped(&description))
            });
            Ok(())
        })?;
    }
    Ok(opening)
}

fn missing(out: &mut String, root: Document<'_>, members: Items<'_>) -> Result<Listing, Mismatch> {
    let unreachable = members
        .documents()
        .map(|member| member.get("reachable"))
        .find(|reachable| *reachable != Ok(Some(true)) && *reachable != Ok(None))
        .transpose()?;
    Ok(match unreachable {
        None => Listing::Unseen,
        Some(_) => {
            *out += PARTLY_UNREACHABLE;
            *out += &coordinators(root);
            *out += "\n";
            Listing::Shown
        }
    })
}
