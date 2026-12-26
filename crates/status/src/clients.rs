use std::collections::{BTreeMap, BTreeSet};

use bytes::Bytes;
use crustacean_runtime::coded;

use crate::{
    json::{Array, Object},
    recovery::until_nul,
};

const WRONG_CLUSTER_FILE: &[u8] = b"incorrect_cluster_file_contents";
const WRONG_CLUSTER_FILE_MEANING: &[u8] = b"Cluster file contents do not match current cluster connection string. Verify the cluster file and its parent directory are writable and that the cluster file has not been overwritten externally.";

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Sample {
    pub rank: Bytes,
    pub log_group: Bytes,
    pub address: Bytes,
    pub host: Bytes,
}

coded!(Sample {
    rank,
    log_group,
    address,
    host
});

impl Sample {
    fn describe(&self) -> Object {
        Object::default()
            .with("address", &self.address)
            .with("log_group", &self.log_group)
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Samples {
    pub count: i32,
    pub samples: Vec<Sample>,
}

coded!(Samples { count, samples });

#[derive(Default)]
struct Joined {
    count: i32,
    samples: BTreeSet<Sample>,
}

impl Joined {
    fn add(&mut self, other: &Samples) {
        self.count = self.count.wrapping_add(other.count);
        self.samples.extend(other.samples.iter().cloned());
    }

    fn describe(&self) -> Array {
        self.samples.iter().map(Sample::describe).collect()
    }
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Version {
    pub protocol: Bytes,
    pub client: Bytes,
    pub source: Bytes,
}

coded!(Version {
    protocol,
    client,
    source
});

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Supported {
    pub version: Version,
    pub samples: Samples,
}

coded!(Supported { version, samples });

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Named {
    pub name: Bytes,
    pub samples: Samples,
}

coded!(Named { name, samples });

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Client {
    pub count: i32,
    pub versions: Vec<Supported>,
    pub protocols: Vec<Named>,
}

coded!(Client {
    count,
    versions,
    protocols
});

fn joined<'a, K: Ord + Clone + 'a>(
    samples: impl Iterator<Item = (&'a K, &'a Samples)>,
) -> BTreeMap<K, Joined> {
    samples.fold(
        BTreeMap::new(),
        |mut joined: BTreeMap<K, Joined>, (key, samples)| {
            joined.entry(key.clone()).or_default().add(samples);
            joined
        },
    )
}

pub fn describe_clients(clients: &[Client]) -> Object {
    let versions = clients.iter().flat_map(|client| &client.versions);
    let versions = joined(versions.map(|supported| (&supported.version, &supported.samples)));
    let protocols = clients.iter().flat_map(|client| &client.protocols);
    let mut protocols = joined(protocols.map(|named| (&named.name, &named.samples)));
    let count = clients
        .iter()
        .map(|client| i64::from(client.count))
        .sum::<i64>();
    let versions: Array = versions
        .iter()
        .map(|(version, clients)| {
            let newest = protocols.remove(&version.protocol);
            Object::default()
                .with("count", i64::from(clients.count))
                .with("client_version", &version.client)
                .with("protocol_version", &version.protocol)
                .with("source_version", &version.source)
                .with_some(
                    "max_protocol_count",
                    newest.as_ref().map(|newest| newest.count),
                )
                .with_some(
                    "max_protocol_clients",
                    newest.as_ref().map(Joined::describe),
                )
                .with("connected_clients", clients.describe())
        })
        .collect();
    let versions = Some(versions).filter(|versions| !versions.is_empty());
    Object::default()
        .with("count", count)
        .with_some("supported_versions", versions)
}

pub fn describe_issue(name: &[u8]) -> Object {
    let name = until_nul(name);
    let description = match name {
        WRONG_CLUSTER_FILE => WRONG_CLUSTER_FILE_MEANING,
        _ => name,
    };
    Object::default()
        .with("name", name)
        .with("description", description)
}

#[derive(Default)]
struct Affected {
    count: i32,
    hosts: Vec<Bytes>,
}

pub fn describe_client_issues(issues: &[Named]) -> Array {
    let mut affected: BTreeMap<&Bytes, Affected> = BTreeMap::new();
    issues.iter().for_each(|Named { name, samples }| {
        let affected = affected.entry(name).or_default();
        affected.count = affected.count.wrapping_add(samples.count);
        let hosts = samples.samples.iter().map(|sample| sample.host.clone());
        affected.hosts.extend(hosts);
    });
    affected
        .into_iter()
        .map(|(name, Affected { count, hosts })| {
            describe_issue(name)
                .with("count", count)
                .with("addresses", hosts.iter().collect::<Array>())
        })
        .collect()
}
