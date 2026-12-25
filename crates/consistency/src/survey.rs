use crustacean_core::key::KeyRange;
use crustacean_runtime::{
    event::Event,
    host::{Host, Odds, Site},
    priority::Priority,
};
use futures::future::{Either, select};

use crate::{
    cluster::{Cluster, Directory, Holding, ProxyReply},
    halt::Halt,
    inspection::{Activity, Inspection},
};

const SMALL_SURVEYS: Site = Site {
    component: "scan",
    number: 0,
};
const RETRY_DELAY: f64 = 1.0;

pub async fn survey<H: Host, C: Cluster>(
    inspection: &Inspection<H, C>,
    range: &KeyRange,
) -> Result<Vec<Holding<C::Server>>, Halt> {
    let limit = match inspection.host.misbehaves(SMALL_SURVEYS, Odds::Usual) {
        true => 1,
        false => 100,
    };
    let directory = inspection.cluster.directory();
    let mut known: Vec<Holding<C::Server>> = Vec::new();
    let mut unknown = range.clone();
    let mut listed = None;
    while !unknown.is_empty() {
        let proxies = listed.insert(directory.proxies().await?);
        let replies = directory.holdings(proxies, &unknown, limit);
        let change = async { directory.change().await };
        let found = match select(replies, Box::pin(change)).await {
            Either::Left((replies, _)) => choose(inspection, replies?)?,
            Either::Right((changed, _)) => {
                changed?;
                Vec::new()
            }
        };
        match found.last().map(|holding| holding.range.end().clone()) {
            Some(end) => {
                unknown = unknown.since(&end);
                known.extend(found);
            }
            None => {
                let priority = Priority::DEFAULT_DELAY;
                inspection.host.pause(RETRY_DELAY, priority).await?;
            }
        }
    }
    Ok(known)
}

fn choose<H: Host, C: Cluster>(
    inspection: &Inspection<H, C>,
    replies: Vec<ProxyReply<C::Server>>,
) -> Result<Vec<Holding<C::Server>>, Halt> {
    let refusal = replies.iter().find_map(|reply| {
        let fault = reply.holdings.as_ref().err()?;
        Some((reply.proxy, *fault))
    });
    match (inspection.activity, refusal) {
        (Activity::Quiet, Some((proxy, fault))) => {
            let event = Event::info(c"ConsistencyCheck_CommitProxyUnavailable")
                .because(fault)
                .detail(c"CommitProxyID", proxy);
            inspection.report(event);
            inspection.fail("Commit proxy unavailable");
            Err(Halt::Abandoned)
        }
        (Activity::Quiet, None) | (Activity::Busy, _) => Ok(replies
            .into_iter()
            .find_map(|reply| reply.holdings.ok())
            .unwrap_or_default()),
    }
}
