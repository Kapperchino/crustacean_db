use bytes::Bytes;
use crustacean_core::selector::KeySelector;
use crustacean_runtime::{
    event::{Event, Severity},
    fault::Fault,
    host::Host,
    question::Question,
};

use crate::{
    cluster::{Cluster, Holding, Query, Server},
    halt::{ALL_ALTERNATIVES_FAILED, Halt},
    inspection::{Inspection, insistently},
    page::{Extent, Page, Row},
};

pub const PREFIX: &[u8] = b"\xff/keyServers/";
const END: &[u8] = b"\xff/keyServers/\xff\xff";

#[derive(Debug)]
pub struct Locations {
    rows: Vec<Row>,
    next: Bytes,
}

impl Default for Locations {
    fn default() -> Self {
        Self {
            rows: Vec::new(),
            next: Bytes::from_static(PREFIX),
        }
    }
}

impl Locations {
    pub fn add(&mut self, page: Page, end: &Bytes) -> Result<(), Fault> {
        let last = page.rows.last().cloned();
        let (count, next) = match (page.extent, &last) {
            (Extent::Complete, _) => (page.rows.len(), end.clone()),
            (Extent::Partial, Some(last)) if last.key > self.next => {
                (page.rows.len() - 1, last.key.clone())
            }
            (Extent::Partial, _) => Err(Fault::violated("a partial page reaches a new location"))?,
        };
        let closing = (next.as_ref() >= END).then(|| Row {
            key: end.clone(),
            value: last.map(|row| row.value).unwrap_or_default(),
        });
        let boundaries = page.rows.into_iter().take(count).chain(closing);
        self.rows.extend(boundaries.map(|row| Row {
            key: row.key.slice(PREFIX.len()..),
            value: row.value,
        }));
        self.next = next;
        Ok(())
    }

    pub fn into_rows(self) -> Vec<Row> {
        self.rows
    }
}

pub async fn locate<H: Host, C: Cluster>(
    inspection: &Inspection<H, C>,
    holdings: &[Holding<C::Server>],
) -> Result<Vec<Row>, Halt> {
    let retries = inspection.cluster.transaction();
    let warn = |fault| {
        let event = Event::info(c"ConsistencyCheck_RetryGetKeyLocations").because(fault);
        inspection.report(event);
    };
    let mut locations = Locations::default();
    for holding in holdings {
        let end = Bytes::from_static(END).min(holding.range.end().clone());
        while locations.next < end {
            insistently(&retries, warn, async || {
                let page = read(inspection, holding, &locations.next, &end).await?;
                Ok(locations.add(page, &end)?)
            })
            .await?;
        }
    }
    Ok(locations.into_rows())
}

async fn read<H: Host, C: Cluster>(
    inspection: &Inspection<H, C>,
    holding: &Holding<C::Server>,
    begin: &Bytes,
    end: &Bytes,
) -> Result<Page, Halt> {
    let query = Query {
        version: inspection.version().await?,
        begin: KeySelector::first_at_or_after(begin.clone()),
        end: end.clone(),
        size: inspection.cluster.limits().locations,
    };
    let Question { answer, .. } = inspection.cluster.pages(&holding.servers, &query);
    let pages = answer.await?;
    let mut answers = holding
        .servers
        .iter()
        .zip(pages)
        .filter_map(|(server, page)| Some((server, page.ok()?)));
    let (first, reference) = answers.next().ok_or(ALL_ALTERNATIVES_FAILED)?;
    let dissenter = answers.find(|(_, page)| !page.agrees_with(&reference));
    match dissenter {
        None => Ok(reference),
        Some((other, _)) => {
            let event = Event::info(c"ConsistencyCheck_InconsistentKeyServers")
                .detail(c"StorageServer1", first.id())
                .detail(c"StorageServer2", other.id());
            inspection.report(event);
            inspection.fail_with(Severity::Error, "Key servers inconsistent");
            Err(Halt::Abandoned)
        }
    }
}
