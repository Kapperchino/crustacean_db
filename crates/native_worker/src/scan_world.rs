use std::{cell::RefCell, rc::Rc};

use bytes::Bytes;
use crustacean_backup::database::{Database, Dialect, Privilege, Transaction as Transacting};
use crustacean_consistency::{
    cluster::{
        Assignment, Cluster, Contact, CustomRange, Directory, Duty, Holding, Journal,
        LargeTeamPolicy, Limits, Load, PageSize, Process, ProxyReply, Query, Retrying, Server,
        ServerId, Standing, Transaction, TwinMode, Unused,
    },
    measure::{Sample, Selection, SizeBounds, SplitRules},
    page::{Extent, Page, Row},
    record::{Restart, ScanRecord, Switch},
    scan::{Dismissal, Post},
};
use crustacean_core::{
    key::KeyRange, protocol::Continuation, selector::KeySelector, version::Version,
};
use crustacean_management::ranges::{Boundary, every};
use crustacean_native_database::{
    database::NativeDatabase,
    listing::{server, server_attribute},
    message::{LATEST, NO_COMMITS, NO_SPAN, NOBODY},
    office::NativeOffice,
    proxies::{Generation, commit},
    surveying::estimated_bytes,
    tenant::Domain,
    transaction::NativeTransaction,
};
use crustacean_native_network::{
    service::{Asked, Caller, Inbox, Place},
    station::NativeNetwork,
};
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Operation},
    question::Question,
};
use crustacean_storage_server::sample::{Choice, Sampling};
use crustacean_transport::{failure::Endurance, station::Availability};
use crustacean_wire::{
    domain::Flag,
    interface::{
        common::Void,
        configuration::Document,
        consistency_scan::HaltConsistencyScanRequest,
        management::ConsistencyScan,
        proxy::KeyLocationsRequest,
        storage::{
            GetKeyValuesRequest, StorageMetrics, StorageServerInterface, WaitMetricsRequest,
        },
    },
    reply::ReplyPromise,
    uid::Uid,
};
use crustacean_worker::role::Role;
use futures::{
    FutureExt,
    future::{join_all, try_join, try_join_all},
};

use crate::{
    employment::{await_failure, refresh},
    insistence::insist_unless_failed,
    key_servers::{assignment, server_id},
    voice::Voice,
};

const RECORD: &[u8] = b"\xff/consistencyScanInfo";
const SERVER_LIST: &[u8] = b"\xff/serverList/";
const SERVER_TAGS: [&[u8]; 2] = [b"\xff/serverTag/", b"\xff/serverTag0"];
const DATA: [&[u8]; 2] = [b"", b"\xff/keyServers/"];
const KEY_SERVERS: &[u8] = b"\xff/keyServers/";
const MOST_ROWS: usize = 1_000_000;
const PATIENCE: Endurance = Endurance {
    seconds: 2.0,
    slope: 0.0,
};
const ROW: usize = 24;
const UNSET: &str = "[not set]";
const SAMPLING: Sampling = Sampling {
    overhead: 100,
    factor: 250,
    least_probability: 0.0,
};
const LIMITS: Limits = Limits {
    locations: PageSize {
        rows: 2_000,
        bytes: 100_000,
    },
    page: PageSize {
        rows: 10_000,
        bytes: 80_000,
    },
    split: SplitRules {
        longest_key: 5_000,
        unfairness: 2.0 / 3.0,
    },
    split_write_rate: 250_000_000,
    large_teams: LargeTeamPolicy::UpTo(100),
    usual_interval: 7 * 24 * 60 * 60,
};
const SMALLEST_SHARD: i64 = 10_000_000;
const LARGEST_SHARD: i64 = 500_000_000;
const SHARD_RATIO: i64 = 4;
const SHARD_GROWTH: i64 = 45;
const UNMEASURED: StorageMetrics = StorageMetrics {
    bytes: -1,
    ..NOTHING
};
const NOTHING: StorageMetrics = StorageMetrics {
    bytes: 0,
    bytes_written_per_ksecond: 0,
    ios_per_ksecond: 0,
    bytes_read_per_ksecond: 0,
    operations_read_per_ksecond: 0,
};

fn range([begin, end]: [&'static [u8]; 2]) -> Result<KeyRange, Fault> {
    let [begin, end] = [begin, end].map(Bytes::from_static);
    KeyRange::new(begin, end).map_err(Fault::genuine)
}

#[derive(Clone)]
pub struct NativeServer {
    network: NativeNetwork,
    interface: Rc<StorageServerInterface>,
}

impl NativeServer {
    fn new(network: &NativeNetwork, interface: StorageServerInterface) -> Self {
        Self {
            network: network.clone(),
            interface: Rc::new(interface),
        }
    }

    fn rows(&self) -> Place {
        self.network
            .station()
            .place(&self.interface.get_key_values())
    }

    async fn page(self, query: Query) -> Result<Page, Fault> {
        let request = |reply| GetKeyValuesRequest {
            begin: query.begin.clone(),
            end: KeySelector::first_at_or_after(query.end.clone()),
            version: query.version,
            limit: query.size.rows,
            byte_limit: query.size.bytes,
            tags: Some(Bytes::new()),
            reply,
            span: NO_SPAN,
            tenant: NOBODY,
            options: None,
            commit_versions: NO_COMMITS,
        };
        let asked = insist_unless_failed(self.network.clone(), self.rows(), PATIENCE, request);
        let reply = asked.await?;
        reply
            .error
            .map_or(Ok(()), |code| Err(Fault::genuine(code)))?;
        let rows = reply.rows.0.into_iter().map(|row| Row {
            key: row.key,
            value: row.value,
        });
        let rows: Vec<Row> = rows.collect();
        let sizes = rows.iter().map(|row| ROW + row.key.len() + row.value.len());
        Ok(Page {
            weight: sizes.sum::<usize>() as i64,
            rows,
            extent: match reply.more {
                Continuation::More => Extent::Partial,
                Continuation::Exhausted => Extent::Complete,
            },
        })
    }

    async fn load(self, range: KeyRange) -> Result<Load, Fault> {
        let place = self.network.station().place(&self.interface.wait_metrics());
        let request = |reply| WaitMetricsRequest {
            range: range.clone(),
            minimum: NOTHING,
            maximum: UNMEASURED,
            reply,
            tenant: NOBODY,
            minimum_version: LATEST,
        };
        let asked = insist_unless_failed(self.network.clone(), place, PATIENCE, request);
        let metrics = asked.await?;
        Ok(Load {
            bytes: metrics.bytes,
            bytes_written: metrics.bytes_written_per_ksecond,
            operations: metrics.ios_per_ksecond,
            bytes_read: metrics.bytes_read_per_ksecond,
            reads: metrics.operations_read_per_ksecond,
        })
    }
}

impl Server for NativeServer {
    fn id(&self) -> ServerId {
        server_id(self.interface.id)
    }

    fn duty(&self) -> Duty {
        match self.interface.testing_pair {
            Some(_) => Duty::Testing,
            None => Duty::Storing,
        }
    }

    fn standing(&self) -> Standing {
        let failures = self.network.failures();
        Standing {
            process: match failures.of_endpoint(self.rows().endpoint()) {
                Availability::Available => Process::Running,
                Availability::Failed => Process::Failed,
            },
            data_center: server_attribute(&self.interface, b"dcid").unwrap_or_default(),
        }
    }

    fn contact(&self) -> Contact {
        let place = self.rows();
        Contact {
            address: place.contact.primary.to_string().into(),
            token: server_id(place.token),
        }
    }
}

pub struct Errand {
    database: NativeDatabase,
    transaction: NativeTransaction,
}

impl Errand {
    fn begin(database: &NativeDatabase) -> Self {
        let transaction = database.begin(Dialect::Native);
        claim(&transaction).expect("a fresh transaction takes every privilege");
        Self {
            database: database.clone(),
            transaction,
        }
    }
}

fn claim(transaction: &NativeTransaction) -> Result<(), Fault> {
    [Privilege::ReadSystemKeys, Privilege::LockAware]
        .into_iter()
        .try_for_each(|privilege| transaction.claim(privilege))
}

impl Retrying for Errand {
    fn recover(&self, fault: Fault) -> Operation<()> {
        let transaction = self.transaction.clone();
        async move {
            transaction.recover(fault).await?;
            claim(&transaction)
        }
        .boxed_local()
    }
}

impl Transaction for Errand {
    type Server = NativeServer;

    fn read_version(&self) -> Operation<Version> {
        self.transaction.read_version()
    }

    fn database_size(&self) -> Operation<i64> {
        let database = self.database.clone();
        async move { estimated_bytes(database, range(DATA)?, Domain::Cluster).await }.boxed_local()
    }

    fn assignment(&self, location: &Bytes) -> Operation<Assignment> {
        let (transaction, location) = (self.transaction.clone(), location.clone());
        async move {
            let tags = transaction.scan(&range(SERVER_TAGS)?, MOST_ROWS).await?;
            let tags = tags.every().into_iter().map(|row| (row.key, row.value));
            let tags: Vec<(Bytes, Bytes)> = tags.collect();
            assignment(&location, &tags)
        }
        .boxed_local()
    }

    fn servers(&self, ids: &[ServerId]) -> Operation<Vec<Option<NativeServer>>> {
        let network = self.database.network().clone();
        let listings = ids.iter().map(|ServerId([first, second])| {
            let id = Uid {
                first: *first,
                second: *second,
            };
            self.transaction
                .get(&[SERVER_LIST, &id.to_bytes()].concat())
        });
        let listings = try_join_all(listings);
        async move {
            let listings = listings.await?.into_iter();
            let servers = listings.map(|listing| {
                let interface = listing.map(|listing| server(&listing)).transpose()?;
                Ok(interface.map(|interface| NativeServer::new(&network, interface)))
            });
            servers.collect()
        }
        .boxed_local()
    }
}

pub struct Notebook(NativeTransaction);

impl Notebook {
    fn claim(&self, privileges: &[Privilege]) -> Result<(), Fault> {
        let mut privileges = privileges.iter();
        privileges.try_for_each(|privilege| self.0.claim(*privilege))
    }
}

impl Retrying for Notebook {
    fn recover(&self, fault: Fault) -> Operation<()> {
        self.0.recover(fault)
    }
}

fn is_on(flag: Flag) -> Switch {
    match flag {
        Flag::On => Switch::On,
        Flag::Off => Switch::Off,
    }
}

fn read(record: &Bytes) -> Result<ScanRecord, Fault> {
    let scan = ConsistencyScan::read(record);
    let scan = scan.map_err(|_| Fault::violated("the settings of the scan are readable"))?;
    Ok(ScanRecord {
        switch: is_on(scan.enabled),
        restart: match scan.restart {
            Flag::On => Restart::FromTheStart,
            Flag::Off => Restart::WhereLeftOff,
        },
        ceiling: scan.ceiling,
        target_interval: scan.interval,
        previous_bytes: scan.bytes_read,
        progress: Bytes::new(),
        round_started: scan.last_round_start,
        round_finished: scan.last_round_finish,
        round_duration: scan.round_duration,
        finished_rounds: scan.finished_rounds,
    })
}

fn written(record: &ScanRecord) -> Bytes {
    let scan = ConsistencyScan {
        enabled: match record.switch {
            Switch::On => Flag::On,
            Switch::Off => Flag::Off,
        },
        restart: match record.restart {
            Restart::FromTheStart => Flag::On,
            Restart::WhereLeftOff => Flag::Off,
        },
        ceiling: record.ceiling,
        interval: record.target_interval,
        bytes_read: record.previous_bytes,
        last_round_start: record.round_started,
        last_round_finish: record.round_finished,
        round_duration: record.round_duration,
        finished_rounds: record.finished_rounds,
    };
    scan.document()
}

impl Journal for Notebook {
    fn begin(&self) -> Result<(), Fault> {
        self.0.reset()?;
        self.claim(&[Privilege::FirstInLine])
    }

    fn read(&self) -> Operation<Option<ScanRecord>> {
        let claimed = self.claim(&[Privilege::ReadSystemKeys, Privilege::ReadLockAware]);
        let transaction = self.0.clone();
        async move {
            claimed?;
            let record = transaction.get(RECORD).await?;
            record.as_ref().map(read).transpose()
        }
        .boxed_local()
    }

    fn write(&self, record: &ScanRecord) -> Result<(), Fault> {
        self.claim(&[Privilege::SystemKeys, Privilege::LockAware])?;
        self.0.set(RECORD, &written(record))
    }

    fn watch(&self) -> Operation<()> {
        self.0.watch(RECORD)
    }

    fn commit(&self) -> Operation<()> {
        self.0.commit()
    }
}

pub struct Proxies(NativeDatabase);

impl Directory for Proxies {
    type Server = NativeServer;
    type Proxies = Vec<Place>;

    fn proxies(&self) -> Operation<Vec<Place>> {
        let database = self.0.clone();
        async move {
            let mut proxies = database.proxies(Generation::Regular);
            while proxies.is_none() {
                database.proxies_changed().await?;
                proxies = database.proxies(Generation::Regular);
            }
            let proxies = proxies.ok_or(Fault::INTERNAL)?;
            let members = proxies.commit.circle().members().iter();
            Ok(members.map(|member| member.interface.place()).collect())
        }
        .boxed_local()
    }

    fn holdings(
        &self,
        proxies: &Vec<Place>,
        range: &KeyRange,
        limit: i32,
    ) -> Operation<Vec<ProxyReply<NativeServer>>> {
        let asked = proxies.iter().map(|place| {
            let (network, place, range) = (self.0.network().clone(), *place, range.clone());
            async move {
                let request = |reply| KeyLocationsRequest {
                    begin: range.begin().clone(),
                    end: Some(range.end().clone()),
                    limit,
                    reverse: Flag::Off,
                    reply,
                    span: NO_SPAN,
                    tenant: NOBODY,
                    minimum_tenant_version: LATEST,
                };
                let locations = place.adjusted(commit::LOCATIONS);
                let asked = insist_unless_failed(network.clone(), locations, PATIENCE, request);
                let holdings = asked.await.map(|reply| {
                    let shards = reply.shards.into_iter().map(|shard| Holding {
                        range: shard.range,
                        servers: shard
                            .servers
                            .into_iter()
                            .map(|interface| NativeServer::new(&network, interface))
                            .collect(),
                    });
                    shards.collect()
                });
                ProxyReply {
                    proxy: server_id(place.token),
                    holdings,
                }
            }
        });
        join_all(asked).map(Ok).boxed_local()
    }

    fn change(&self) -> Operation<()> {
        self.0.proxies_changed().boxed_local()
    }
}

pub struct NativeCluster {
    pub voice: Voice,
    pub database: NativeDatabase,
}

fn custom(begin: &Boundary, end: &Boundary) -> Result<CustomRange, Fault> {
    let shown = |number: Option<i32>| number.map_or(UNSET.to_owned(), |number| number.to_string());
    let settings = begin.settings;
    let (replication, team) = (shown(settings.replication), shown(settings.team));
    Ok(CustomRange {
        range: KeyRange::new(begin.key.clone(), end.key.clone()).map_err(Fault::genuine)?,
        replicas: settings.replication.map(i64::from),
        summary: format!("replication={replication} teamID={team}").into(),
    })
}

fn largest_shard(database_size: f64) -> i64 {
    let growth = database_size.max(0.0).sqrt() as i64 * SHARD_GROWTH;
    LARGEST_SHARD.min((SMALLEST_SHARD + growth) * SHARD_RATIO)
}

impl Cluster for NativeCluster {
    type Server = NativeServer;
    type Transaction = Errand;
    type Journal = Notebook;
    type Directory = Proxies;

    fn limits(&self) -> Limits {
        LIMITS
    }

    fn epoch_seconds(&self) -> f64 {
        self.voice.now()
    }

    fn smoothed(&self, seconds: f64) -> f64 {
        seconds
    }

    fn skip_draws_of(&self, _: Unused) {}

    fn twin_mode(&self) -> TwinMode {
        TwinMode::Disabled
    }

    fn transaction(&self) -> Errand {
        Errand::begin(&self.database)
    }

    fn journal(&self) -> Notebook {
        Notebook(self.database.begin(Dialect::ReadsItsWrites))
    }

    fn directory(&self) -> Proxies {
        Proxies(self.database.clone())
    }

    fn storage_servers(&self) -> Operation<usize> {
        let transaction = self.transaction().transaction;
        async move {
            let listed = KeyRange::starting_with(Bytes::from_static(SERVER_LIST));
            let listed = transaction.scan(&listed, MOST_ROWS).await?.every();
            let servers = listed.iter().map(|row| server(&row.value));
            let servers: Vec<StorageServerInterface> = servers.collect::<Result<_, _>>()?;
            let storing = servers
                .iter()
                .filter(|server| server.testing_pair.is_none());
            Ok(storing.count())
        }
        .boxed_local()
    }

    fn custom_ranges(&self) -> Operation<Vec<CustomRange>> {
        let database = self.database.clone();
        async move {
            let transaction = database.begin(Dialect::ReadsItsWrites);
            let found = every(&NativeOffice::new(&database), &transaction).await?;
            let pairs = found.windows(2);
            pairs.map(|pair| custom(&pair[0], &pair[1])).collect()
        }
        .boxed_local()
    }

    fn twin_of(&self, _: ServerId) -> Option<NativeServer> {
        None
    }

    fn pages(&self, servers: &[NativeServer], query: &Query) -> Question<Vec<Result<Page, Fault>>> {
        let asked = servers.iter().cloned();
        let asked = join_all(asked.map(|server| server.page(query.clone())));
        asked.map(Ok).boxed_local().into()
    }

    fn loads(
        &self,
        servers: &[NativeServer],
        range: &KeyRange,
    ) -> Question<Vec<Result<Load, Fault>>> {
        let asked = servers.iter().cloned();
        let asked = join_all(asked.map(|server| server.load(range.clone())));
        asked.map(Ok).boxed_local().into()
    }

    fn split_points(&self, _: &KeyRange, _: Load, _: Load) -> Operation<usize> {
        async { Err(Fault::violated("only a quiet check splits shards")) }.boxed_local()
    }

    fn size_bounds(&self, range: &KeyRange, database_size: f64) -> SizeBounds {
        let largest = largest_shard(database_size);
        let max = match range.begin().as_ref() >= KEY_SERVERS {
            true => LARGEST_SHARD,
            false => largest,
        };
        SizeBounds {
            min: match range.begin().is_empty() {
                true => 0,
                false => largest / SHARD_RATIO,
            },
            max,
            tolerance: max / SHARD_RATIO / 3,
        }
    }

    fn sample(&self, row: &Row) -> Sample {
        let size = (row.key.len() + row.value.len()) as i64;
        let weight = SAMPLING.weigh(&row.key, size);
        Sample {
            size,
            probability: weight.probability,
            weight: weight.amount,
            selection: match weight.choice {
                Choice::Sampled => Selection::Chosen,
                Choice::Skipped => Selection::PassedOver,
            },
        }
    }

    fn shuffled(&self, _: i64, count: usize) -> Vec<usize> {
        let mut order: Vec<usize> = (0..count).collect();
        (1..count).rev().for_each(|last| {
            let chosen = self.voice.between(0..last as i64 + 1) as usize;
            order.swap(last, chosen);
        });
        order
    }
}

pub struct NativeDismissal {
    requester: Uid,
    caller: Caller<Void>,
}

impl Dismissal for NativeDismissal {
    fn requester(&self) -> ServerId {
        server_id(self.requester)
    }

    fn acknowledge(self) {
        self.caller.answer(Ok(Void {}));
    }
}

pub struct ScanDesk {
    pub voice: Voice,
    pub halts: Rc<Inbox<HaltConsistencyScanRequest>>,
    pub failure: RefCell<Option<Inbox<ReplyPromise<Void>>>>,
}

impl Post for ScanDesk {
    type Dismissal = NativeDismissal;

    fn companions(&self) -> Operation<()> {
        let (inbox, voice) = (self.failure.take(), self.voice.clone());
        async move {
            let failures = await_failure(inbox.ok_or(Fault::INTERNAL)?);
            let refreshes = refresh(voice.host, Role::ConsistencyScan, voice.id);
            try_join(failures, refreshes).await.map(drop)
        }
        .boxed_local()
    }

    fn next_dismissal(&self) -> Operation<NativeDismissal> {
        let halts = self.halts.clone();
        async move {
            let Asked { request, caller } = halts.next().await?;
            Ok(NativeDismissal {
                requester: request.requester,
                caller,
            })
        }
        .boxed_local()
    }
}
