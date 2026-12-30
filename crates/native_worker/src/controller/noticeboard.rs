use std::{cell::RefCell, collections::BTreeMap, rc::Rc};

use bytes::Bytes;
use crustacean_backup::{
    change::NORMAL_END,
    database::{Database, Row},
    uid::Uid as DrawnId,
};
use crustacean_blob::migration::Phase as Migration;
use crustacean_cluster_controller::{
    blob::{
        GranuleDesk, Granules, Phase, Restoration as Restoring, watch_granules, watch_restores,
    },
    bulletin::{
        Chapter, LatencyDesk, SettingsDesk, Storeroom, watch_latency_bands, watch_settings,
        watch_storage_servers,
    },
    class::{ProcessClass as Class, Role},
    enlistment::{Assignment, Enlisted, Listing, Roll, watch_classes},
    enquiries::{EncryptionDesk, answer_enquiries},
    identity::{NamingDesk, Renown, settle_identity},
    records::{Connection, Records},
    timekeeping::{Chronicle, Chronology},
};
use crustacean_core::{error::ErrorCode, key::KeyRange};
use crustacean_granules::{
    paging::PageRows,
    restoration::{Restoration, Status},
};
use crustacean_knobs::table;
use crustacean_native_database::{database::NativeDatabase, listing::server};
use crustacean_native_network::service::Asked;
use crustacean_runtime::{
    event::{Event, Severity},
    fault::Fault,
    host::{Host, Operation},
};
use crustacean_status::latency_bands::LatencyBands as Bands;
use crustacean_transport::station::Station;
use crustacean_wire::{
    greeting::ProtocolVersion,
    interface::{
        configuration::Document,
        coordination::{ClientDbInfo, VersionHistory},
        database_info::{CommitLatencyBands, LatencyBandConfig, LatencyBands, ReadLatencyBands},
        management::StorageMetadata,
        worker::{EncryptionModeReply, EncryptionModeRequest, ProcessClass},
    },
    uid::Uid,
};
use futures::FutureExt;

use super::{
    cabinet::{
        posts::{BlobManager, Post},
        seats::Switch,
    },
    court::{ClientNews, Court, Supplies},
    scribe::metadata_key,
    survey::stock::Stocked,
};
use crate::{suitability::ControllerTrial, voice::Voice};

const PAGE: PageRows = PageRows(1_000);
const UNREADABLE: Fault = Fault::genuine(ErrorCode::SERIALIZATION_FAILED);

#[derive(Clone)]
pub struct Noticeboard {
    court: Rc<Court>,
    voice: Voice,
}

fn configured(bands: Bands) -> LatencyBandConfig {
    let latencies = |bands| LatencyBands { bands };
    LatencyBandConfig {
        read_versions: latencies(bands.grv),
        reads: ReadLatencyBands {
            latencies: latencies(bands.read),
            max_read_bytes: bands.most_read_bytes,
            max_key_selector_offset: bands.most_selector_offset,
        },
        commits: CommitLatencyBands {
            latencies: latencies(bands.commit),
            max_commit_bytes: bands.most_commit_bytes,
        },
    }
}

fn recorded(chapter: &Chapter) -> Result<VersionHistory, Fault> {
    let changes = chapter.changes.as_ref();
    let told = changes.map(|changes| VersionHistory::read(changes).map_err(|_| UNREADABLE));
    let told = told.transpose()?;
    Ok(VersionHistory {
        mutations: told.map(|told| told.mutations).unwrap_or_default(),
        version: chapter.version,
    })
}

impl Noticeboard {
    pub fn of(court: &Rc<Court>) -> Self {
        Self {
            court: court.clone(),
            voice: court.voice(),
        }
    }

    fn restoration(&self) -> Result<Restoration<Voice, NativeDatabase>, Fault> {
        let [begin, end] = [&b""[..], NORMAL_END].map(Bytes::from_static);
        Ok(Restoration {
            host: self.voice.clone(),
            database: self.court.database.clone(),
            range: KeyRange::new(begin, end).map_err(Fault::genuine)?,
            page: PAGE,
        })
    }
}

pub fn hang(court: &Rc<Court>) {
    let board = Noticeboard::of(court);
    let knobs = &court.household.knobs;
    court.crew.add(watch_classes(board.clone()));
    court.crew.add(watch_granules(board.clone()));
    match court.household.company.controller {
        ControllerTrial::Refused | ControllerTrial::Elections => {}
        ControllerTrial::Everything => {
            court.crew.add(watch_restores(board.clone()));
        }
    }
    court.crew.add(settle_identity(board.clone()));
    court.crew.add(answer_enquiries(EncryptionBureau {
        court: court.clone(),
        asked: Rc::default(),
    }));
    court.crew.add(watch_latency_bands(board.clone()));
    court.crew.add(watch_storage_servers(board.clone()));
    court.crew.add(watch_settings(board.clone()));
    let times = Chronology {
        interval: knobs.get(&table::TIME_KEEPER_DELAY),
        moments: knobs.get(&table::TIME_KEEPER_MAX_ENTRIES),
    };
    court.crew.add(times.keep(board));
}

impl Records for Noticeboard {
    type Host = Voice;
    type Database = NativeDatabase;

    fn host(&self) -> &Voice {
        &self.voice
    }

    fn database(&self, _connection: Connection) -> NativeDatabase {
        self.court.database.clone()
    }

    fn unique_id(&self) -> DrawnId {
        let Uid { first, second } = self.voice.host.random_id();
        DrawnId([first, second])
    }

    fn protocol(&self) -> u64 {
        ProtocolVersion::PLAIN.0
    }

    fn row_limit(&self) -> usize {
        self.court.household.knobs.get(&table::TOO_MANY) as usize
    }
}

impl LatencyDesk for Noticeboard {
    fn adopt_bands(&self, configuration: Option<&Bytes>) -> Result<(), Fault> {
        let bands = configuration
            .map(|configuration| Bands::parsed(&self.voice, configuration))
            .transpose()?;
        let bands = bands.flatten().map(configured);
        if self.court.news.get().0.latency_bands != bands {
            let changed = Event::info(c"LatencyBandConfigChanged").unnamed();
            self.voice
                .report(changed.detail(c"Present", i64::from(bands.is_some())));
            self.court.publish(|news| news.latency_bands = bands);
        }
        Ok(())
    }
}

impl Storeroom for Noticeboard {
    type Stock = Vec<Stocked>;

    fn take_stock(&self, servers: &[Row]) -> Result<Vec<Stocked>, Fault> {
        let servers = servers.iter().map(|row| {
            server(&row.value).map(|server| Stocked {
                server,
                metadata: None,
            })
        });
        servers.collect()
    }

    fn label(&self, stock: &mut Vec<Stocked>, details: &[Row]) -> Result<(), Fault> {
        let details: BTreeMap<&Bytes, &Bytes> =
            details.iter().map(|row| (&row.key, &row.value)).collect();
        stock.iter_mut().try_for_each(|stocked| {
            let id = stocked.server.id;
            let detail = details.get(&metadata_key(id));
            let metadata = detail.map(|detail| StorageMetadata::read(detail));
            stocked.metadata = metadata.transpose().map_err(|_| UNREADABLE)?;
            if stocked.metadata.is_none() {
                let missing = Event::new(Severity::Warning, c"StorageServerMetadataMissing");
                self.voice
                    .report(missing.detail(c"ServerID", id.abbreviated()));
            }
            Ok(())
        })
    }

    fn display(&self, stock: Vec<Stocked>) {
        self.court.stock.replace(stock);
    }
}

impl SettingsDesk for Noticeboard {
    type Edition = ();

    fn publish(&self, history: &[Chapter]) -> Result<(), Fault> {
        let history: Vec<VersionHistory> =
            history.iter().map(recorded).collect::<Result<_, _>>()?;
        let current = self.court.client_news.get().0;
        let clients = ClientDbInfo {
            history,
            id: self.voice.host.random_id(),
            ..ClientDbInfo::clone(&current)
        };
        self.court.publish(|news| news.client = clients.clone());
        self.court.client_news.set(ClientNews(Rc::new(clients)));
        Ok(())
    }
}

impl Chronicle for Noticeboard {
    fn trace(
        &self,
        _transaction: &<NativeDatabase as Database>::Transaction,
        _id: DrawnId,
    ) -> Result<(), Fault> {
        Ok(())
    }
}

impl Roll for Noticeboard {
    fn list(&self, listings: &[Listing]) {
        let listings = listings.iter();
        let classes = listings.map(|listing| (listing.process.clone(), listing.assignment));
        self.court.classes.replace(classes.collect());
    }

    fn enlisted(&self) -> Vec<Enlisted> {
        let assignment = |class: &ProcessClass| Assignment {
            class: class.class,
            source: class.source,
        };
        let roll = self.court.roll.borrow();
        let enlisted = roll.iter().map(|(process, enrolled)| Enlisted {
            process: process.clone(),
            initial: assignment(&enrolled.initial_class),
            current: assignment(&enrolled.details.class),
        });
        enlisted.collect()
    }

    fn reassign(&self, process: Option<&Bytes>, assignment: Assignment) {
        let mut roll = self.court.roll.borrow_mut();
        let enrolled = roll.get_mut(&process.cloned()).into_iter();
        enrolled.for_each(|enrolled| {
            let class = Class::from(i32::from(assignment.class));
            enrolled.details.class = ProcessClass {
                class: assignment.class,
                source: assignment.source,
            };
            enrolled.priority.class_fitness = class.fitness(Role::ClusterController) as u8;
            enrolled.tell_appraisal();
        });
    }

    fn reconsider(&self) -> Result<(), Fault> {
        self.court.supplies.set(Supplies::Known);
        self.court.review();
        Ok(())
    }
}

impl GranuleDesk for Noticeboard {
    fn granules(&self) -> Granules {
        match self.court.granules.get() {
            Switch::On => Granules::Enabled,
            Switch::Off => Granules::Disabled,
        }
    }

    fn set_granules(&self, granules: Granules) {
        let trial = self.court.household.company.controller;
        self.court.granules.set(match (granules, trial) {
            (Granules::Enabled, ControllerTrial::Everything) => Switch::On,
            (Granules::Enabled, _) => {
                let idle = Event::new(Severity::Alarm, c"BlobGranulesNotLed");
                let advice = "--unproven-controller everything";
                self.voice.report(idle.detail(c"NeededOption", advice));
                Switch::Off
            }
            (Granules::Disabled, _) => Switch::Off,
        });
    }

    fn set_restoration(&self, restoration: Restoring) {
        self.court.restoring.set(match restoration {
            Restoring::Requested | Restoring::Running => Switch::On,
            Restoring::Over => Switch::Off,
        });
    }

    fn phase(&self, command: &Bytes) -> Result<Phase, Fault> {
        Status::decoded(command).map(|status| Phase(status.phase as i32))
    }

    fn begin_migration(&self) -> Operation<()> {
        let restoration = self.restoration();
        async move {
            let starting = Status::from(Migration::StartingMigrator);
            restoration?.advance(starting, None).await
        }
        .boxed_local()
    }

    fn halt(&self) -> Result<(), Fault> {
        BlobManager::disband(&self.court);
        Ok(())
    }

    fn refusal(&self) -> Bytes {
        let refusal = Bytes::from_static(b"Blob granules should be enabled first.");
        Status::failed(refusal).encoded()
    }
}

impl NamingDesk for Noticeboard {
    fn durable(&self) -> Option<DrawnId> {
        let known = self.court.household.cluster_id.get();
        known.map(|Uid { first, second }| DrawnId([first, second]))
    }

    fn renown(&self) -> Renown {
        match self.court.news.get().0.client.cluster_id == Uid::default() {
            true => Renown::Anonymous,
            false => Renown::Named,
        }
    }

    fn announce(&self, DrawnId([first, second]): DrawnId) {
        let cluster = Uid { first, second };
        let clients = ClientDbInfo {
            id: self.voice.host.random_id(),
            cluster_id: cluster,
            ..ClientDbInfo::clone(&self.court.client_news.get().0)
        };
        self.court.publish(|news| news.client.cluster_id = cluster);
        self.court.client_news.set(ClientNews(Rc::new(clients)));
    }
}

struct EncryptionBureau {
    court: Rc<Court>,
    asked: Rc<RefCell<Option<Asked<EncryptionModeRequest>>>>,
}

impl EncryptionDesk for EncryptionBureau {
    fn enquiry(&self) -> Operation<()> {
        let (court, kept) = (self.court.clone(), self.asked.clone());
        async move {
            let asked = court.inboxes.encryption_modes.next().await?;
            drop(kept.replace(Some(asked)));
            Ok(())
        }
        .boxed_local()
    }

    fn acknowledge(&self) {
        let asked = self.asked.borrow();
        asked.iter().for_each(|asked| {
            let received = Event::info(c"HandleGetEncryptionAtRestModeStart");
            let log = asked.request.log.abbreviated();
            self.court.voice().report(received.detail(c"TLogId", log));
        });
    }

    fn mode(&self) -> Operation<()> {
        let mode = self.court.encryption.promised();
        async move { mode.await.map(drop) }.boxed_local()
    }

    fn answer(&self) {
        let mode = self.court.encryption.promised().outcome();
        let asked = self.asked.take().zip(mode.and_then(Result::ok));
        asked.into_iter().for_each(|(asked, mode)| {
            asked
                .caller
                .answer(Ok(EncryptionModeReply { kind: mode.kind }));
        });
    }
}
