use std::rc::Rc;

use bytes::Bytes;
use crustacean_backup::database::{Database, Dialect};
use crustacean_configuration::ledger::Report;
use crustacean_core::address::Address;
use crustacean_inspection::{
    activity::{Overlay, Paced, Proxies, page_cache, workload},
    blueprint::{Scale, load},
    cluster::{Expectation, Milestones, Protocols, data, protocols, recovery},
    correspondence::{Chapter, Office, Subject, dossiers},
    keeper::{Health, health},
    layers::layers,
    notebook::Notebook,
    patience::within,
    probes::latency,
    settings::{consistency_check, consistency_scan, lock, primary_datacenter, version_epoch},
    streams::shared_streams,
};
use crustacean_knobs::{book::Knobs, table};
use crustacean_management::idempotency;
use crustacean_native_console::draft::NativeDraft;
use crustacean_native_database::{blueprint::Plan, database::NativeDatabase, office::NativeOffice};
use crustacean_native_network::{cluster::Cluster, insistence::insist, seat::resolve};
use crustacean_runtime::{
    event::Event,
    eventual::Eventual,
    fault::Fault,
    host::{Host, Hosted, Operation},
};
use crustacean_status::{
    clients::{Client, Named, describe_client_issues, describe_clients},
    data::Urgencies,
    json::{Array, Object},
    logs::Logs,
    machine::{Containment, Machines, Resident},
    reading::Fields,
    recovery::bounce_impact,
    tolerance::Maintenance,
    workload::lag,
};
use crustacean_wire::{
    domain::Flag,
    greeting::ProtocolVersion,
    interface::{
        configuration::Document, coordination::EncryptKeyProxyInterface,
        database_info::RecoveryState, encryption::KeyManagementHealthRequest,
        management::ConsistencyScan, worker::WorkerDetails,
    },
};
use futures::{
    FutureExt,
    future::{ready, try_join_all},
    try_join,
};

use super::{
    census::{Census, event_at},
    clerk::{Clerk, Informant, Service},
    design::Design,
    knobs::describe_knobs,
    moments::describe_scan,
    processes::{Chronicle, Dossiers, Settled, chapter, fields, known_logs},
    settings::{describe_plan, describe_posture},
    staff::Staff,
    stock::Stocked,
    tolerances::{Outlook, Prospects, generations},
    wiggles::rounds,
};
use crate::controller::{banishment::Banishment, court::attribute};

const UNKNOWN_STAGE: i32 = 15;
const UNKNOWN_COPIES: i32 = -1;
const TOLERANT: i32 = 100;
const NAME_PATIENCE: f64 = 5.0;
const SCAN_PATIENCE: f64 = 2.0;
const NO_PROTOCOLS: Protocols = Protocols {
    newest: 0,
    lowest_compatible: 0,
};

pub struct Inquiry {
    pub clerk: Clerk,
    pub staff: Staff,
    pub database: NativeDatabase,
    pub cluster: Cluster,
    pub stock: Vec<Stocked>,
    pub knobs: Option<Report>,
    pub clients: Vec<Client>,
    pub issues: Vec<Named>,
    pub lag: i64,
    pub knobs_in_use: Rc<Knobs>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Silence {
    Wanted,
    Unwanted,
}

enum Keys {
    Usable(Object),
    Broken(Object),
}

struct Known<'a> {
    plan: &'a Plan,
    banned: &'a Banishment,
    maintenance: Maintenance,
}

struct Findings {
    document: Object,
    dossiers: Dossiers,
    coordinators: Vec<Address>,
}

type Folders = Eventual<Vec<Vec<Chapter>>>;

fn urgencies(knobs: &Knobs) -> Urgencies {
    let urgency = |knob| knobs.get::<i64>(knob) as i32;
    Urgencies {
        no_copies_left: urgency(&table::PRIORITY_TEAM_0_LEFT),
        one_copy_left: urgency(&table::PRIORITY_TEAM_1_LEFT),
        two_copies_left: urgency(&table::PRIORITY_TEAM_2_LEFT),
        unhealthy: urgency(&table::PRIORITY_TEAM_UNHEALTHY),
        populating_region: urgency(&table::PRIORITY_POPULATE_REGION),
        merging_shards: urgency(&table::PRIORITY_MERGE_SHARD),
        redundant_team: urgency(&table::PRIORITY_TEAM_REDUNDANT),
        undesired_server: urgency(&table::PRIORITY_TEAM_CONTAINS_UNDESIRED_SERVER),
        healthy: urgency(&table::PRIORITY_TEAM_HEALTHY),
        wiggling: urgency(&table::PRIORITY_PERPETUAL_STORAGE_WIGGLE),
        recovered_move: urgency(&table::PRIORITY_RECOVER_MOVE),
    }
}

fn milestones(versions_per_second: i64) -> Milestones {
    Milestones {
        generations: Bytes::from_static(b"MasterRecoveryGenerations"),
        state: Bytes::from_static(b"MasterRecoveryState"),
        available: Bytes::from_static(b"MasterRecoveryAvailable"),
        versions_per_second,
    }
}

fn unless_empty(document: Object) -> Option<Object> {
    (!document.is_empty()).then_some(document)
}

fn containment() -> Containment {
    match cfg!(target_os = "linux") {
        true => Containment::Reported,
        false => Containment::Unsupported,
    }
}

fn cluster_type(code: i32) -> &'static str {
    match code {
        1 => "metacluster_management",
        2 => "metacluster_data",
        _ => "standalone",
    }
}

fn describe_issues(issues: &[Named]) -> Option<Object> {
    let listed = describe_client_issues(issues);
    (!listed.is_empty()).then(|| {
        Object::message("client_issues", "Some clients of this cluster have issues.")
            .with("issues", listed)
    })
}

fn describe_reasons(clerk: &Clerk) -> Option<Object> {
    let reasons = clerk.reasons();
    let listed = reasons.iter();
    let listed = listed.map(|reason| Object::default().with("description", reason));
    let listed: Array = listed.collect();
    (!reasons.is_empty()).then(|| {
        Object::message(
            "status_incomplete",
            "Unable to retrieve all status information.",
        )
        .with("reasons", listed)
    })
}

async fn within_reach(database: NativeDatabase, cluster: Cluster) -> Result<Vec<Address>, Fault> {
    let network = database.network();
    let coordinators = cluster.coordinators();
    let searches = coordinators.iter().map(|coordinator| async move {
        match (coordinator.address(), coordinator.name()) {
            (Some(address), _) => Ok(address),
            (None, Some(name)) => resolve(network, name).await,
            (None, None) => Err(Fault::violated("a coordinator has an address or a name")),
        }
    });
    within(network.station(), NAME_PATIENCE, try_join_all(searches)).await
}

impl Inquiry {
    pub fn most_rows(&self) -> usize {
        self.knobs_in_use.get(&table::TOO_MANY) as usize
    }

    pub fn versions_per_second(&self) -> i64 {
        self.knobs_in_use.get(&table::SERVER_VERSIONS_PER_SECOND)
    }

    fn silence(&self) -> Silence {
        match self.knobs_in_use.get(&table::DISABLE_DUPLICATE_LOG_WARNING) {
            true => Silence::Wanted,
            false => Silence::Unwanted,
        }
    }

    pub async fn answer(&self) -> Result<Object, Fault> {
        let began = self.clerk.now();
        let document = match self.keys().await? {
            Keys::Broken(document) => document,
            Keys::Usable(document) => self.whole(document).await?,
        };
        let length = document.to_text().len() as i64;
        self.clerk.host().host.report(
            Event::info(c"ClusterGetStatus")
                .unnamed()
                .detail(c"Duration", self.clerk.now() - began)
                .detail(c"StatusSize", length),
        );
        Ok(document)
    }

    async fn keys(&self) -> Result<Keys, Fault> {
        match &self.staff.news.client.encrypt_key_proxy {
            None => Ok(Keys::Usable(Object::default())),
            Some(proxy) => self.examined(proxy).await,
        }
    }

    async fn examined(&self, proxy: &EncryptKeyProxyInterface) -> Result<Keys, Fault> {
        let place = self.database.host().place(&proxy.get_health());
        let network = self.database.network().clone();
        let examination = async move {
            let told = insist(network, place, |reply| KeyManagementHealthRequest { reply });
            told.await.map(|told| Health {
                reaches_service: told.can_connect_to_service == Flag::On,
                reaches_proxy: told.can_connect_to_proxy == Flag::On,
                updated: told.last_updated,
            })
        };
        let examination = Some(examination.boxed_local());
        let patience = &table::EKP_HEALTH_CHECK_REQUEST_TIMEOUT;
        let patience = self.knobs_in_use.get(patience);
        let found = health(self.clerk.clone(), patience, examination).await?;
        let proxy = Object::default().with("ekp_is_healthy", found.reaches_proxy);
        let document = Object::default()
            .with("encryption_at_rest", proxy)
            .with("kms_is_healthy", found.reaches_service);
        Ok(match [found.reaches_proxy, found.reaches_service] {
            [true, true] => Keys::Usable(document),
            _ => Keys::Broken(document),
        })
    }

    fn note_leaders(&self) {
        let news = &self.staff.news;
        let leaders = [
            (
                "unreachable_master_worker",
                "Unable to locate the master worker.",
                Some(news.master.get_commit_version()),
            ),
            (
                "unreachable_cluster_controller_worker",
                "Unable to locate the cluster-controller worker.",
                Some(news.controller.client.open_database.clone()),
            ),
            (
                "unreachable_dataDistributor_worker",
                "Unable to locate the data distributor worker.",
                news.distributor
                    .as_ref()
                    .map(|role| role.wait_failure.clone()),
            ),
            (
                "unreachable_ratekeeper_worker",
                "Unable to locate the ratekeeper worker.",
                news.ratekeeper
                    .as_ref()
                    .map(|role| role.wait_failure.clone()),
            ),
            (
                "unreachable_consistencyScan_worker",
                "Unable to locate the consistencyScan worker.",
                news.consistency_scan
                    .as_ref()
                    .map(|role| role.wait_failure.clone()),
            ),
        ];
        let missing = leaders.into_iter().filter(|(_, _, stream)| {
            let informant = stream.as_ref().map(|stream| self.staff.informant(stream));
            informant.flatten().is_none()
        });
        missing.for_each(|(name, description, _)| self.clerk.note(name, description));
    }

    async fn idempotency(&self) -> Result<Object, Fault> {
        let transaction = self.database.begin(Dialect::ReadsItsWrites);
        let notary = NativeOffice::new(&self.database);
        let found = idempotency::status(&notary, &NativeDraft::from(transaction)).await?;
        let now = self.clerk.now() as i64;
        let known = |number: i64| (number != 0).then_some(number);
        let age = |time: i64| known(time).map(|time| now - time);
        Ok(Object::default()
            .with("size_bytes", found.bytes)
            .with_some("expired_version", known(found.expired.version.0))
            .with_some("expired_age", age(found.expired.time))
            .with_some("oldest_id_version", known(found.oldest.version.0))
            .with_some("oldest_id_age", age(found.oldest.time)))
    }

    fn machines(&self, census: &Census, banned: Option<&Banishment>) -> Object {
        let residents = census.machines.iter().map(|(address, event)| {
            let colleague = self.staff.at(*address);
            let locality = colleague.map(|colleague| colleague.locality());
            Resident {
                host: address.ip.to_string().into(),
                datacenter: locality.and_then(|locality| attribute(locality, b"dcid")),
                locality: locality.map(fields),
                excluded: banned.map(|banned| {
                    let is_named = locality.is_some_and(|place| banned.names_locality(place));
                    banned.names_address(address) || is_named
                }),
                event: event.clone().unwrap_or_default(),
            }
        });
        let residents: Vec<Resident> = residents.collect();
        let machines = Machines::of(&residents, containment());
        let notices = machines.notices.into_iter();
        notices.for_each(|notice| self.clerk.report(notice));
        match machines.failures {
            0 => {}
            _ => self
                .clerk
                .lacks("Cannot retrieve all machine status information."),
        }
        machines.document
    }

    async fn warnings(&self) -> Result<(), Fault> {
        let database = &self.database;
        let checking = consistency_check(self.clerk.clone(), database.clone());
        match (self.clerk.service(), self.silence()) {
            (Service::Unavailable, _) => Ok(()),
            (Service::Available, Silence::Wanted) => checking.await,
            (Service::Available, Silence::Unwanted) => {
                let sharing =
                    shared_streams(self.clerk.clone(), database.clone(), self.most_rows());
                try_join!(checking, sharing).map(drop)
            }
        }
    }

    fn folders(&self, subjects: Vec<Subject<Informant>>, office: Office) -> Folders {
        Eventual::launch(dossiers(self.clerk.clone(), subjects, office))
    }

    fn storage_folders(&self) -> Folders {
        let servers = self.stock.iter().map(|stocked| &stocked.server);
        let subjects = servers.map(|server| self.staff.subject(&server.get_value, server.id));
        self.folders(subjects.collect(), Office::Storage)
    }

    fn log_folders(&self) -> Folders {
        let logs = known_logs(&self.staff.news.log_system.log_sets);
        let subjects = logs.map(|log| self.staff.subject(&log.peek, log.id));
        self.folders(subjects.collect(), Office::Log)
    }

    fn proxy_folders(&self) -> [Folders; 2] {
        let client = &self.staff.news.client;
        let commit = client.commit_proxies.iter().map(|proxy| {
            let id = proxy.commit.endpoint.token;
            self.staff.subject(&proxy.commit, id)
        });
        let grv = client.grv_proxies.iter().map(|proxy| {
            let id = proxy.get_read_version.endpoint.token;
            self.staff.subject(&proxy.get_read_version, id)
        });
        [
            self.folders(commit.collect(), Office::CommitProxy),
            self.folders(grv.collect(), Office::GrvProxy),
        ]
    }

    async fn workload(&self, storage: &Folders) -> Result<Object, Fault> {
        let news = &self.staff.news;
        let commit = news.client.commit_proxies.iter();
        let grv = news.client.grv_proxies.iter();
        let ratekeeper = news.ratekeeper.as_ref();
        let known = |informant: Informant| informant.map(Some);
        let proxies = Proxies {
            commit: commit
                .map(|proxy| known(self.staff.informant(&proxy.commit)))
                .collect(),
            grv: grv
                .map(|proxy| known(self.staff.informant(&proxy.get_read_version)))
                .collect(),
        };
        let paced = Paced {
            ratekeeper: ratekeeper.and_then(|role| self.staff.informant(&role.wait_failure)),
            versions_per_second: self.versions_per_second(),
        };
        let storage = storage.clone();
        workload(self.clerk.clone(), proxies, paced, move || {
            let storage = storage.clone();
            async move {
                let dossiers = storage.await?;
                let metrics = dossiers.iter();
                Ok(metrics
                    .map(|dossier| chapter(dossier, "StorageMetrics"))
                    .collect())
            }
            .boxed_local()
        })
        .await
    }

    async fn page_cache(&self, census: &Census) -> Result<Object, Fault> {
        let metrics = |addresses: Vec<Address>| {
            let known = addresses.into_iter();
            let known = known.filter(|address| census.processes.contains_key(address));
            let metrics: Vec<Fields> = known
                .map(|address| event_at(&census.processes, address))
                .collect();
            move || -> Operation<Vec<Fields>> { ready(Ok(metrics.clone())).boxed_local() }
        };
        let servers = self.stock.iter().map(|stocked| &stocked.server.get_value);
        let logs = known_logs(&self.staff.news.log_system.log_sets).map(|log| &log.peek);
        let storage = metrics(servers.map(|stream| self.staff.address(stream)).collect());
        let logs = metrics(logs.map(|stream| self.staff.address(stream)).collect());
        page_cache(self.clerk.clone(), storage, logs).await
    }

    fn logs(&self) -> (Option<Array>, i32) {
        match self.staff.news.recovery_state as i32 >= RecoveryState::AcceptingCommits as i32 {
            true => {
                let logs = Logs::of(&generations(&self.staff));
                let tolerance = logs.tolerance.unwrap_or(TOLERANT);
                (Some(logs.document), tolerance.min(TOLERANT))
            }
            false => (None, TOLERANT),
        }
    }

    async fn sections(&self, census: &Census, known: Known<'_>) -> Result<Findings, Fault> {
        let Known {
            plan,
            banned,
            maintenance,
        } = known;
        let clerk = &self.clerk;
        let database = &self.database;
        let numbers = &plan.configuration().numbers;
        let latency = latency(clerk.clone(), database.clone()).await?;
        let is_available = clerk.service() == Service::Available;
        let storage = self.storage_folders();
        let logs = self.log_folders();
        let [commit_proxies, grv_proxies] = self.proxy_folders();
        let distributor = self.staff.news.distributor.as_ref();
        let distributor = distributor.and_then(|role| self.staff.informant(&role.wait_failure));
        let copies = clerk.counting_from(UNKNOWN_COPIES);
        let expectation = Expectation {
            team: numbers.storage_replicas,
            urgencies: urgencies(&self.knobs_in_use),
            copies_remaining: UNKNOWN_COPIES,
        };
        let ((), primary, moving, activity, layers, lock, cache, wiggles, coordinators) = try_join!(
            self.warnings(),
            primary_datacenter(clerk.clone(), database.clone(), self.most_rows()),
            data(copies.clone(), distributor, expectation),
            self.workload(&storage),
            layers(clerk.clone(), database.clone()),
            lock(clerk.clone(), database.clone()),
            self.page_cache(census),
            rounds(self, numbers),
            within_reach(database.clone(), self.cluster.clone()),
        )?;
        let (listed_logs, log_tolerance) = self.logs();
        let outlook = Outlook {
            staff: &self.staff,
            plan,
            banned,
        };
        let tolerance = outlook.circumstances(Prospects {
            maintenance,
            coordinators: self.cluster.len() as i32,
            reachable: coordinators.clone(),
            replicas_remaining: copies.figure(),
            log_tolerance,
            replicated_regions: clerk.regions(),
        });
        let metacluster = cluster_type(self.staff.news.client.cluster_type);
        let mut moving = moving;
        moving.absorb(&clerk.overlaid(Overlay::Data));
        let mut document = Object::default()
            .with("database_available", is_available)
            .with_some("latency_probe", unless_empty(latency))
            .with_some("logs", listed_logs)
            .with("fault_tolerance", tolerance.describe())
            .with_some("active_primary_dc", primary)
            .with(
                "configuration",
                describe_plan(plan, banned, self.cluster.len()),
            )
            .with_some("workload", unless_empty(activity))
            .with("layers", layers)
            .with_some(
                "configuration_database",
                self.knobs.as_ref().map(describe_knobs),
            )
            .with_some("qos", unless_empty(clerk.overlaid(Overlay::Quality)))
            .with(
                "metacluster",
                Object::default().with("cluster_type", metacluster),
            )
            .with_some("tenants", unless_empty(clerk.overlaid(Overlay::Tenants)))
            .with_some("data", unless_empty(moving))
            .with_some("database_lock_state", unless_empty(lock))
            .with_some("storage_wiggler", wiggles);
        document.absorb(&cache);
        if numbers.blob_granules != 0 {
            clerk.lacks("The controller without C++ does not describe blob granules yet.");
        }
        let folders = [storage, logs, commit_proxies, grv_proxies].map(IntoFuture::into_future);
        let [storage, logs, commit_proxies, grv_proxies] = folders;
        let (storage, logs, commit_proxies, grv_proxies) =
            try_join!(storage, logs, commit_proxies, grv_proxies)?;
        Ok(Findings {
            document,
            dossiers: Dossiers {
                storage,
                logs,
                commit_proxies,
                grv_proxies,
            },
            coordinators,
        })
    }

    async fn scan(&self) -> Result<Option<Object>, Fault> {
        let settings = consistency_scan(self.clerk.clone(), self.database.clone());
        let settings = within(&self.clerk, SCAN_PATIENCE, settings).await;
        let scan = settings.map(|settings| settings.map(|stored| ConsistencyScan::read(&stored)));
        match scan {
            Ok(None) => Ok(None),
            Ok(Some(Ok(scan))) => Ok(Some(describe_scan(&scan))),
            Ok(Some(Err(_))) | Err(_) => {
                self.clerk.note(
                    "fetch_consistency_scan_info_timeout",
                    "Fetching consistency scan information timed out.",
                );
                Ok(None)
            }
        }
    }

    async fn whole(&self, document: Object) -> Result<Object, Fault> {
        let (clerk, staff, database) = (&self.clerk, &self.staff, &self.database);
        let news = &staff.news;
        let controller = staff.informant(&news.controller.client.open_database);
        self.note_leaders();
        let census = Census::take(clerk, staff).await?;
        let silent = census.silent().into_iter();
        silent.for_each(|message| clerk.add_message(message));
        let protocols = protocols(clerk.clone(), controller).await?;
        let protocols = protocols.unwrap_or(NO_PROTOCOLS);
        let ledger = clerk.counting_from(UNKNOWN_STAGE);
        let (recovery, idempotency, epoch) = try_join!(
            recovery(
                ledger.clone(),
                database.clone(),
                controller,
                milestones(self.versions_per_second())
            ),
            self.idempotency(),
            version_epoch(clerk.clone(), database.clone()),
        )?;
        let design = Design::unread(clerk.host().clone(), &database.tuning().usual_roles)?;
        let scale = Scale {
            rows: self.most_rows(),
            versions_per_second: self.versions_per_second(),
        };
        load(clerk, database.clone(), &design, scale).await?;
        let (plan, posture) = (design.plan(), design.posture());
        let banned = plan.as_ref().map(|plan| Banishment::declared(clerk, plan));
        let exempt = posture.as_ref().and_then(|posture| posture.exempt.as_ref());
        let healthy_zone = exempt.map(|exempt| exempt.zone.clone());
        let settled = plan.as_ref().zip(banned.as_ref());
        let count = i64::try_from(news.recovery_count).unwrap_or(i64::MAX);
        let mut document = document
            .with_some("generation", (count > 0).then_some(count))
            .with(
                "protocol_version",
                format!("{:x}", ProtocolVersion::PLAIN.0),
            )
            .with("connection_string", self.cluster.to_string())
            .with("bounce_impact", bounce_impact(ledger.figure()))
            .with("newest_protocol_version", format!("{:x}", protocols.newest))
            .with(
                "lowest_compatible_protocol_version",
                format!("{:x}", protocols.lowest_compatible),
            );
        let posture = posture.as_ref().map(describe_posture);
        posture.iter().for_each(|posture| document.absorb(posture));
        document.put("machines", self.machines(&census, banned.as_ref()));
        let findings = match settled {
            Some((plan, banned)) => {
                let maintenance = match healthy_zone {
                    Some(_) => Maintenance::Underway,
                    None => Maintenance::Finished,
                };
                let known = Known {
                    plan,
                    banned,
                    maintenance,
                };
                self.sections(&census, known).await?
            }
            None => Findings {
                document: Object::default().with(
                    "layers",
                    Object::default()
                        .with("_valid", false)
                        .with("_error", "configurationMissing"),
                ),
                dossiers: Dossiers::default(),
                coordinators: Vec::new(),
            },
        };
        document.absorb(&findings.document);
        let processes = Chronicle {
            clerk,
            staff,
            census: &census,
            stock: &self.stock,
            dossiers: &findings.dossiers,
            coordinators: &findings.coordinators,
            versions_per_second: self.versions_per_second(),
            logging_delay: self.knobs_in_use.get(&table::STORAGE_LOGGING_DELAY),
            settled: settled.map(|(plan, banned)| Settled { plan, banned }),
            healthy_zone,
        };
        let is_degraded = |details: &WorkerDetails| details.degraded == Flag::On;
        let workers = staff.colleagues.iter().map(|colleague| &colleague.details);
        let degraded = workers.filter(|details| is_degraded(details)).count();
        let pairs = self.stock.iter();
        let pairs = pairs.filter(|stocked| stocked.server.testing_pair.is_some());
        let document = document
            .with("version_epoch", epoch)
            .with("processes", processes.describe()?)
            .with("clients", describe_clients(&self.clients))
            .with("incompatible_connections", Array::default())
            .with("datacenter_lag", lag(self.lag, self.versions_per_second()))
            .with("active_tss_count", pairs.count() as i32)
            .with("degraded_processes", degraded as i32)
            .with_some("recovery_state", unless_empty(recovery))
            .with("idempotency_ids", idempotency);
        let issues = describe_issues(&self.issues).into_iter();
        issues.for_each(|message| clerk.add_message(message));
        let scan = self.scan().await?;
        let reasons = describe_reasons(clerk).into_iter();
        reasons.for_each(|message| clerk.add_message(message));
        Ok(document
            .with_some("consistency_scan_info", scan)
            .with("messages", clerk.messages())
            .with("cluster_controller_timestamp", clerk.now() as i64))
    }
}
