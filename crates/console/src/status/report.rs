use super::{
    Document, Mismatch, blobs, closing,
    cluster::{self, Fleet},
    configuration::{self, Granules},
    data, layers, messages, opening,
    opening::{Listing, Opening},
    processes, recovery, section, workload,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Detail {
    Plain,
    Full,
}

pub fn report(root: Document<'_>, detail: Detail, now: f64) -> Result<String, Mismatch> {
    let client: Document = root.get("client")?.unwrap_or_default();
    let mut out = String::new();
    match opening::write(&mut out, root, client)? {
        Opening::Unreachable => {
            out += "\n";
            Ok(out)
        }
        Opening::Reachable(listing) => surveyed(out, root, client, listing, detail, now),
    }
}

fn surveyed(
    mut out: String,
    root: Document<'_>,
    client: Document<'_>,
    listing: Listing,
    detail: Detail,
    now: f64,
) -> Result<String, Mismatch> {
    let cluster: Document = root.get("cluster").ok().flatten().unwrap_or_default();
    let stoppage = recovery::stoppage(root, cluster, listing);
    out += stoppage.as_deref().unwrap_or_default();
    let progress = match stoppage {
        Some(_) => messages::Progress::Stuck,
        None => messages::Progress::Running,
    };
    messages::write(&mut out, cluster, progress, detail).unwrap_or_default();
    match progress {
        messages::Progress::Stuck => Ok(out),
        messages::Progress::Running => running(out, root, client, cluster, listing, detail, now),
    }
}

fn running(
    mut out: String,
    root: Document<'_>,
    client: Document<'_>,
    cluster: Document<'_>,
    listing: Listing,
    detail: Detail,
    now: f64,
) -> Result<String, Mismatch> {
    let settings = configuration::write(&mut out, cluster)?;
    let fleet = Fleet::of(cluster);
    cluster::write(&mut out, cluster, fleet);
    data::write(&mut out, cluster)?;
    let roles = workload::write(&mut out, cluster, fleet);
    let layers = layers::Layers::of(cluster);
    layers.summarize(&mut out);
    if detail == Detail::Full {
        layers.describe(&mut out);
        out += "\n\nProcess performance details:";
        section(
            &mut out,
            "\n  Unable to retrieve process performance details",
            |out| processes::write(out, fleet),
        );
        if listing == Listing::Unseen {
            out += "\n\nCoordination servers:";
            out += &opening::coordinators(root);
        }
        if settings.granules == Granules::Enabled {
            blobs::write(&mut out, cluster, now)?;
        }
    }
    closing::write(&mut out, client, cluster, fleet, settings.engine, roles)?;
    out += "\n";
    Ok(out)
}
