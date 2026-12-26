use std::collections::{BTreeMap, BTreeSet};

use bytes::Bytes;
use crustacean_encryption::json::Json;
use crustacean_management::exclusion::{Exclusion, Place, covers};
use crustacean_runtime::{
    event::{Event, Reporter},
    fault::Fault,
    host::Host,
};

use crate::session::Session;

const MOST_UNAVAILABLE: f64 = 0.9;

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Departure {
    pub servers: Vec<Exclusion>,
    pub localities: BTreeSet<Bytes>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Capacity {
    Unknown,
    Scarce,
    Sufficient,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Fate {
    Leaving,
    Staying,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Usage {
    used: i64,
    free: i64,
    available: i64,
}

struct Process {
    fate: Fate,
    disk: Option<Bytes>,
    stores: Vec<Usage>,
}

#[derive(Debug, Default)]
struct Census {
    stores: i64,
    leaving: i64,
    total: Usage,
    staying: Usage,
    disks: BTreeSet<Bytes>,
}

struct Rule {
    servers: BTreeSet<Exclusion>,
    places: BTreeMap<Bytes, Vec<Bytes>>,
}

impl From<&Departure> for Rule {
    fn from(departure: &Departure) -> Self {
        let places = departure
            .localities
            .iter()
            .map(|locality| Place::from(locality.as_ref()))
            .filter(|place| !place.name.is_empty())
            .fold(BTreeMap::<_, Vec<_>>::new(), |mut places, place| {
                places.entry(place.name).or_default().push(place.value);
                places
            });
        Self {
            servers: departure.servers.iter().copied().collect(),
            places,
        }
    }
}

fn number(role: &Json, name: &str) -> Option<i64> {
    role.member(name)?.as_integer()
}

fn storage(role: &Json) -> Option<Option<Usage>> {
    match role.member("role")?.as_text()? == b"storage" {
        false => Some(None),
        true => Some(Some(Usage {
            used: number(role, "kvstore_used_bytes")?,
            free: number(role, "kvstore_free_bytes")?,
            available: number(role, "kvstore_available_bytes")?,
        })),
    }
}

impl Rule {
    fn expels(&self, locality: &Json) -> bool {
        self.places.iter().any(|(name, values)| {
            std::str::from_utf8(name)
                .ok()
                .and_then(|name| locality.member(name))
                .and_then(Json::as_text)
                .is_some_and(|value| values.iter().any(|expelled| expelled == value))
        })
    }

    fn fate(&self, session: &impl Session, process: &Json) -> Option<Fate> {
        let locality = process.member("locality");
        let gone = match process.member("excluded") {
            Some(Json::Boolean(gone)) => Some(*gone),
            Some(_) => None,
            None => Some(false),
        }?;
        let leaves = match gone {
            true => true,
            false => {
                let address = session
                    .address(process.member("address")?.as_text()?)
                    .ok()?;
                covers(&self.servers, &address)
                    || locality.is_some_and(|locality| self.expels(locality))
            }
        };
        Some(match leaves {
            true => Fate::Leaving,
            false => Fate::Staying,
        })
    }

    fn process(&self, session: &impl Session, process: &Json) -> Option<Process> {
        let fate = self.fate(session, process)?;
        let disk = process
            .member("locality")
            .filter(|locality| matches!(locality, Json::Object(_)))
            .and_then(|_| process.member("disk_id")?.as_text())
            .filter(|disk| !disk.is_empty())
            .map(Bytes::copy_from_slice);
        let stores = process
            .member("roles")?
            .as_array()?
            .iter()
            .map(storage)
            .collect::<Option<Vec<_>>>()?;
        Some(Process {
            fate,
            disk,
            stores: stores.into_iter().flatten().collect(),
        })
    }

    fn census(&self, session: &impl Session, status: &[u8]) -> Option<Census> {
        let status = Json::try_from(status).ok()?;
        match status.member("cluster")?.member("processes")? {
            Json::Object(processes) => processes
                .iter()
                .map(|process| self.process(session, &process.value))
                .try_fold(Census::default(), |census, process| {
                    Some(census.with(process?))
                }),
            _ => None,
        }
    }
}

impl Census {
    fn with(self, process: Process) -> Self {
        process.stores.iter().fold(self, |census, usage| {
            census.with_store(process.fate, process.disk.as_ref(), usage)
        })
    }

    fn with_store(mut self, fate: Fate, disk: Option<&Bytes>, usage: &Usage) -> Self {
        self.stores += 1;
        self.total.used += usage.used;
        self.total.free += usage.free;
        self.total.available += usage.available;
        match fate {
            Fate::Leaving => self.leaving += 1,
            Fate::Staying => {
                self.staying.used += usage.used;
                let is_counted = disk.is_some_and(|disk| !self.disks.insert(disk.clone()));
                self.staying.free += match is_counted {
                    true => 0,
                    false => usage.free,
                };
            }
        }
        self
    }

    fn judge(&self, host: &impl Host) -> Capacity {
        let reserved = (self.total.used + self.total.free - self.total.available) as f64;
        let room = ((self.staying.used + self.staying.free) as f64).max(1.0);
        let unavailable = reserved / room;
        host.report(
            Event::info(c"CheckExclusionDetails")
                .by(Reporter::Nobody)
                .detail(c"SsTotalCount", self.stores)
                .detail(c"SsExcludedCount", self.leaving)
                .detail(c"FinalUnavailableRatio", unavailable)
                .detail(c"TotalKvStoreUsedBytes", self.total.used)
                .detail(c"TotalKvStoreFreeBytes", self.total.free)
                .detail(c"TotalKvStoreAvailableBytes", self.total.available)
                .detail(c"TotalKvStoreUsedBytesNotExcluded", self.staying.used)
                .detail(c"TotalKvStoreFreeBytesNotExcluded", self.staying.free),
        );
        match self.leaving == self.stores || unavailable > MOST_UNAVAILABLE {
            true => Capacity::Scarce,
            false => Capacity::Sufficient,
        }
    }
}

pub async fn after(session: &impl Session, departure: &Departure) -> Result<Capacity, Fault> {
    let status = session.status().await?;
    let census = Rule::from(departure).census(session, &status);
    Ok(match census {
        None => Capacity::Unknown,
        Some(census) if census.leaving == 0 => Capacity::Sufficient,
        Some(census) => census.judge(session.clerk()),
    })
}
