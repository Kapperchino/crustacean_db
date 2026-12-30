#![allow(dead_code)]

use std::collections::{BTreeMap, BTreeSet};

use bytes::Bytes;
use crustacean_backup::database::{Privilege, Transaction, transact};
use crustacean_core::{key::KeyRange, tuple};
use crustacean_native_database::listing::{server, server_attribute};
use crustacean_native_worker::key_servers::assignment;
use crustacean_shard_movement::identity::Id;

use crate::{
    bench::{place, with_database},
    examiner::checked,
    load::{Rank, Weight},
    town::{Program, Town, eventually},
};

pub const ZONES: [&str; 4] = ["north", "east", "south", "west"];
pub const KNOBS: [&str; 6] = [
    "--locality-zoneid",
    "middle",
    "--knob_min_shard_bytes",
    "100000",
    "--knob_shard_bytes_per_sqrt_bytes",
    "0",
];
pub const CALM: Weight = Weight {
    clients: 3,
    rows: 4,
    row_bytes: 2000,
    kept: 48,
    rank: Rank::Usual,
};
pub const PROGRAMS: [Program; 2] = [Program::Original, Program::Native];
pub const KEY_SERVERS: &[u8] = b"\xff/keyServers/";

const RECORDS: [&[u8]; 3] = [KEY_SERVERS, b"\xff/serverKeys/", b"\xff/serverList/"];

pub struct Shard {
    pub begin: Bytes,
    pub sources: BTreeSet<Id>,
    pub destinations: BTreeSet<Id>,
}

const ROLES: [&str; 6] = [
    "master",
    "commit_proxy",
    "grv_proxy",
    "resolution",
    "ratekeeper",
    "consistency_scan",
];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Cast {
    Originals,
    SideBySide,
    Sealed,
    Natives,
}

impl Cast {
    pub fn chosen() -> Self {
        match std::env::var("CRUSTACEAN_CAST").as_deref() {
            Ok("natives") => Self::Natives,
            Ok("side-by-side") => Self::SideBySide,
            Ok("sealed") => Self::Sealed,
            _ => Self::Originals,
        }
    }

    fn storage(self, place: usize) -> Program {
        match self {
            Self::Originals | Self::Sealed => Program::Original,
            Self::SideBySide => PROGRAMS[place % PROGRAMS.len()],
            Self::Natives => Program::Native,
        }
    }

    fn log(self) -> Program {
        match self {
            Self::Originals => Program::Original,
            Self::SideBySide | Self::Sealed | Self::Natives => Program::Native,
        }
    }

    fn first(self) -> &'static str {
        match self {
            Self::Originals | Self::SideBySide | Self::Sealed => "stateless",
            Self::Natives => "cluster_controller",
        }
    }

    fn roles(self) -> &'static [&'static str] {
        match self {
            Self::Originals | Self::SideBySide | Self::Sealed => &[],
            Self::Natives => &ROLES,
        }
    }

    fn configuration(self) -> &'static str {
        match self {
            Self::Originals => "double ssd-redwood-1",
            Self::SideBySide => "double storage_engine=ssd-redwood-1 log_engine=ssd-redwood-1",
            Self::Sealed => {
                "double storage_engine=ssd-redwood-1 log_engine=ssd-redwood-1 encryption_at_rest_mode=cluster_aware"
            }
            Self::Natives => {
                "double storage_engine=ssd-redwood-1 log_engine=ssd-redwood-1 commit_proxies=1 grv_proxies=1 resolvers=1"
            }
        }
    }

    pub fn knobs(self) -> &'static [&'static str] {
        match self {
            Self::Originals | Self::SideBySide | Self::Natives => &[],
            Self::Sealed => &["--knob_kms_connector_type", "FDBPerfKmsConnector"],
        }
    }

    pub fn quarters(self, further: &[&str]) -> Town {
        let further = [self.knobs(), further].concat();
        self.zoned(&ZONES, self.configuration(), &further)
    }

    fn zoned(self, zones: &[&str], configuration: &str, further: &[&str]) -> Town {
        let mut town = Town::gathering(self.first(), &[&KNOBS, self.knobs()].concat());
        zones.iter().enumerate().for_each(|(place, zone)| {
            let knobs = [&["--locality-zoneid", *zone], &KNOBS[2..], further].concat();
            town.join_with(self.storage(place), "storage", &knobs);
        });
        ["north", "east"].iter().for_each(|zone| {
            let knobs = [&["--locality-zoneid", *zone], self.knobs()].concat();
            town.join_with(self.log(), "log", &knobs);
        });
        self.roles().iter().for_each(|role| {
            town.join_with(Program::Native, role, &KNOBS);
        });
        town.create(configuration);
        town
    }
}

pub fn quarters() -> Town {
    Cast::chosen().quarters(&[])
}

pub fn zoned(zones: &[&str], configuration: &str, further: &[&str]) -> Town {
    Cast::Originals.zoned(zones, configuration, further)
}

pub fn shards(town: &Town) -> Vec<Shard> {
    with_database(town, async |database| {
        let range = KeyRange::starting_with(Bytes::from_static(KEY_SERVERS));
        let rows = transact(&database, async |transaction| {
            transaction.claim(Privilege::ReadSystemKeys)?;
            transaction.claim(Privilege::ReadLockAware)?;
            transaction.scan(&range, 100_000).await?.complete()
        });
        let end = [KEY_SERVERS, b"\xff\xff"].concat();
        let rows = rows.await.unwrap().into_iter();
        let shards = rows.filter(|row| row.key != end).map(|row| {
            let placed = assignment(&row.value, &[]).unwrap();
            let ids = |servers: Vec<Id>| {
                assert!(servers.is_sorted(), "the recorded servers are in order");
                servers.into_iter().collect()
            };
            Shard {
                begin: row.key.slice(KEY_SERVERS.len()..),
                sources: ids(placed.sources.iter().map(|server| Id(server.0)).collect()),
                destinations: ids(placed
                    .destinations
                    .iter()
                    .map(|server| Id(server.0))
                    .collect()),
            }
        });
        shards.collect()
    })
}

pub fn records(town: &Town) -> BTreeMap<Bytes, Bytes> {
    with_database(town, async |database| {
        let mut records = BTreeMap::new();
        for prefix in RECORDS {
            let range = KeyRange::starting_with(Bytes::from_static(prefix));
            let rows = transact(&database, async |transaction| {
                transaction.claim(Privilege::ReadSystemKeys)?;
                transaction.claim(Privilege::ReadLockAware)?;
                transaction.claim(Privilege::ReadLockAware)?;
                transaction.scan(&range, 100_000).await?.complete()
            });
            let rows = rows.await.unwrap().into_iter();
            records.extend(rows.map(|row| (row.key, row.value)));
        }
        records
    })
}

pub fn holders(town: &Town) -> BTreeSet<Id> {
    let shards = shards(town).into_iter();
    shards
        .flat_map(|shard| shard.sources.into_iter().chain(shard.destinations))
        .collect()
}

pub fn is_healthy(town: &Town) -> Option<()> {
    let status = town.status();
    let is_healthy = status.pointer("/cluster/data/state/healthy")?;
    (is_healthy == true).then_some(())
}

pub fn spread(town: &Town) -> Option<()> {
    let is_spread = holders(town).len() == ZONES.len() && shards(town).len() > 8;
    is_healthy(town).filter(|()| is_spread)
}

pub fn candidate(town: &mut Town, program: Program) -> usize {
    candidate_with(town, program, &[])
}

pub fn candidate_with(town: &mut Town, program: Program, further: &[&str]) -> usize {
    let knobs = [&KNOBS[..], further].concat();
    town.join_with(program, "data_distributor", &knobs)
}

pub fn successor(town: &mut Town, program: Program) -> usize {
    successor_with(town, program, &[])
}

pub fn successor_with(town: &mut Town, program: Program, further: &[&str]) -> usize {
    let member = candidate_with(town, program, further);
    eventually(90, "the new distributor", || {
        let status = town.status();
        let roles = town.roles(&status, member);
        roles.contains("data_distributor").then_some(())
    });
    member
}

pub fn judged(town: &Town) {
    let verdict = checked(town);
    println!("the original read {} bytes", verdict.bytes);
    assert!(verdict.bytes > 0);
    assert!(verdict.complaints.is_empty(), "{:#?}", verdict.complaints);
}

pub fn engines(town: &Town) -> BTreeSet<String> {
    let status = town.status();
    let processes = status.pointer("/cluster/processes").cloned();
    let processes = processes.and_then(|processes| processes.as_object().cloned());
    let roles = processes.into_iter().flatten().flat_map(|(_, process)| {
        let roles = process["roles"].as_array().cloned();
        roles.unwrap_or_default()
    });
    let storage = roles.filter(|role| role["role"] == "storage");
    let engines = storage.map(|role| role["storage_metadata"]["storage_engine"].to_string());
    engines.collect()
}

#[derive(Debug, Default, PartialEq, Eq)]
pub struct Pairs {
    pub complete: usize,
    pub all: usize,
}

pub fn twins(town: &Town) -> Pairs {
    let servers = with_database(town, async |database| {
        let range = KeyRange::starting_with(Bytes::from_static(RECORDS[2]));
        let rows = transact(&database, async |transaction| {
            transaction.claim(Privilege::ReadSystemKeys)?;
            transaction.claim(Privilege::ReadLockAware)?;
            transaction.scan(&range, 1_000).await?.complete()
        });
        let rows = rows.await.unwrap().into_iter();
        let servers = rows.map(|row| server(&row.value).unwrap());
        servers
            .map(|server| (server.id, server.testing_pair))
            .collect::<Vec<_>>()
    });
    let pairs: Vec<_> = servers.iter().filter_map(|(_, pair)| *pair).collect();
    let complete = pairs
        .iter()
        .filter(|pair| servers.iter().any(|(id, _)| id == *pair));
    Pairs {
        complete: complete.count(),
        all: pairs.len(),
    }
}

pub fn provinces() -> Town {
    let housed = |home: &'static str, zone: &'static str| {
        [
            &["--datacenter-id", home, "--locality-zoneid", zone],
            &KNOBS[2..],
        ]
        .concat()
    };
    let mut town = Town::gathering("stateless", &housed("dc1", "middle"));
    town.join_with(Program::Original, "stateless", &housed("dc2", "far"));
    [("dc1", ["n1", "e1", "s1"]), ("dc2", ["n2", "e2", "s2"])]
        .iter()
        .for_each(|(home, zones)| {
            zones.iter().for_each(|zone| {
                town.join_with(Program::Original, "storage", &housed(home, zone));
            });
            zones[..2].iter().for_each(|zone| {
                town.join_with(Program::Original, "log", &housed(home, zone));
            });
        });
    town.create("double ssd-redwood-1");
    town
}

pub fn homes(town: &Town) -> BTreeMap<Id, Bytes> {
    with_database(town, async |database| {
        let range = KeyRange::starting_with(Bytes::from_static(RECORDS[2]));
        let rows = transact(&database, async |transaction| {
            transaction.claim(Privilege::ReadSystemKeys)?;
            transaction.claim(Privilege::ReadLockAware)?;
            transaction.scan(&range, 1_000).await?.complete()
        });
        let rows = rows.await.unwrap().into_iter();
        let homes = rows.map(|row| {
            let server = server(&row.value).unwrap();
            let home = server_attribute(&server, b"dcid").unwrap_or_default();
            (Id([server.id.first, server.id.second]), home)
        });
        homes.collect()
    })
}

pub fn copies_per_home(town: &Town) -> BTreeSet<(usize, usize)> {
    let homes = homes(town);
    let shards = shards(town).into_iter();
    let copies = shards.map(|shard| {
        let at = |home: &[u8]| {
            let sources = shard.sources.iter();
            let there = sources.filter(|id| homes.get(*id).is_some_and(|known| known == home));
            there.count()
        };
        (at(b"dc1"), at(b"dc2"))
    });
    copies.collect()
}

pub fn adjust(town: &Town, change: &str) {
    eventually(120, "the changed configuration", || {
        let answer = town.console(change);
        answer.contains("Configuration changed").then_some(())
    });
}

pub fn is_described(town: &Town, id: Id) -> bool {
    with_database(town, async move |database| {
        let packed = tuple::bytes(&id.encoded());
        let key = [&b"\xff/serverMetadata/"[..], &packed].concat();
        let described = transact(&database, async |transaction| {
            transaction.claim(Privilege::ReadSystemKeys)?;
            transaction.claim(Privilege::ReadLockAware)?;
            transaction.get(&key).await
        });
        described.await.unwrap().is_some()
    })
}

pub fn in_order() -> Vec<Program> {
    let mut programs = PROGRAMS.to_vec();
    if std::env::var("CRUSTACEAN_NATIVE_FIRST").is_ok() {
        programs.reverse();
    }
    programs
}

pub fn addresses(town: &Town) -> BTreeMap<Id, u16> {
    with_database(town, async |database| {
        let range = KeyRange::starting_with(Bytes::from_static(RECORDS[2]));
        let rows = transact(&database, async |transaction| {
            transaction.claim(Privilege::ReadSystemKeys)?;
            transaction.claim(Privilege::ReadLockAware)?;
            transaction.scan(&range, 1_000).await?.complete()
        });
        let rows = rows.await.unwrap().into_iter();
        let servers = rows.map(|row| server(&row.value).unwrap());
        let ports = servers.map(|server| {
            let id = Id([server.id.first, server.id.second]);
            (id, place(&server.wait_failure()).contact.primary.port)
        });
        ports.collect()
    })
}
