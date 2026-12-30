use std::{
    cell::RefCell,
    rc::{Rc, Weak},
};

use bytes::Bytes;
use crustacean_backup::{
    assignment::{Assignment, Era},
    container::{
        entry::Partition,
        listing::{NewLog, log_path},
        shelf::Shelf,
    },
    database::{Privilege, Transaction, transact},
    file::records::BackupRecords,
    messages::{Audience, Message, Moment},
    progress::Epoch,
    services::{Cluster, Container, Cursor, Gauged, Gauges, LogName, Logs, Peeked, Recovery},
    state::Knobs,
    uid::Uid as JobId,
    worker::Worker,
};
use crustacean_core::{
    error::ErrorCode,
    tag::{Locality, Tag},
    version::Version,
};
use crustacean_log_cursor::{cursor::Shared, message::Page};
use crustacean_log_system::{history::Uid as LogId, peek::Source, pops::Goal};
use crustacean_native_backup::{archive::StoredPlace, shelves::NativeShelf, storeroom::Storeroom};
use crustacean_native_database::{database::NativeDatabase, message::fresh_span};
use crustacean_native_network::service::{Asked, Inbox};
use crustacean_runtime::{
    event::Event,
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
};
use crustacean_wire::{
    interface::{
        common::Void,
        database_info::RecoveryState,
        log_system::BackupInterface,
        proxy::GetReadVersionRequest,
        recruitment::{InitializeBackupReply, InitializeBackupRequest},
        worker::BackupWorkerDoneRequest,
    },
    reply::ReplyPromise,
    uid::Uid,
};
use crustacean_worker::role::Role;
use futures::{
    FutureExt,
    future::{Either, pending, select, select_all},
};

use crate::{
    counters::{Counters, Ledger},
    doors::Doors,
    employment::{Post, await_failure, refresh},
    household::Household,
    insistence::{insist, unless_gone},
    key_ring::{OpenedRing, Usage, ring},
    log::{
        keeper::{Rails, Sheet},
        realm::{Realm, Scope},
    },
    voice::Voice,
};

const KNOWN_COMMITTED: u32 = 4;
const NORMAL: u32 = 8 << 24;
const KNOBS: Knobs = Knobs {
    lock_bytes: 3_000_000_000,
    row_limit: 1_000_000,
    block_bytes: 1 << 20,
    upload_seconds: 10.0,
    idle_pop_seconds: 5.0,
    logging_seconds: 5.0,
};

fn job_id(id: Uid) -> JobId {
    JobId([id.first, id.second])
}

#[derive(Clone)]
pub struct LogBooks {
    id: LogId,
    realm: Rc<Realm>,
    oldest_epoch: Epoch,
}

impl PartialEq for LogBooks {
    fn eq(&self, other: &Self) -> bool {
        Rc::ptr_eq(&self.realm, &other.realm)
    }
}

impl Logs for LogBooks {
    type Cursor = LogReader;

    fn oldest_epoch(&self) -> Epoch {
        self.oldest_epoch
    }

    fn peek(&self, from: Version, tag: Tag) -> LogReader {
        let source = Source::Satellite;
        LogReader(self.realm.peek_for_worker(self.id, tag, from, source))
    }

    fn pop(&self, through: Version, tag: Tag) {
        let kept = Tag {
            locality: Locality::BACKUP,
            id: tag.id,
        };
        let goal = Goal {
            up_to: through,
            known_committed: Version(0),
        };
        self.realm.pop(kept, goal, Locality::INVALID);
    }
}

pub struct LogReader(Shared<Sheet>);

#[derive(Clone, Default)]
pub struct Chunk(Option<Sheet>);

impl Chunk {
    fn holds(&self, sheet: &Sheet) -> bool {
        let start = |sheet: &Sheet| sheet.bytes().as_ptr();
        self.0.as_ref().map(start) == Some(start(sheet))
    }
}

impl Cursor for LogReader {
    type Chunk = Chunk;

    fn more(&self) -> Operation<()> {
        let more = self.0.more(Priority::TLOG_COMMIT);
        async move { more.await }.boxed_local()
    }

    fn peeked(&self, previous: &Chunk) -> Peeked<Chunk> {
        match self.0.message() {
            None => Peeked::Exhausted,
            Some(message) if previous.holds(message.page()) => Peeked::SameChunk,
            Some(message) => Peeked::NewChunk {
                bytes: message.page().bytes().len() as i64,
                chunk: Chunk(Some(message.page().clone())),
            },
        }
    }

    fn take(&self, _chunk: &Chunk) -> Message {
        let at = self.0.position().version();
        let message = self.0.message().expect("a peeked message is there");
        let is_for_recovery = message
            .tags()
            .any(|tag| [Locality::SPECIAL, Locality::TRANSACTION_STATE].contains(&tag.locality));
        let taken = Message {
            at: Moment {
                version: at.version,
                sub: at.sub,
            },
            audience: match is_for_recovery {
                true => Audience::Recovery,
                false => Audience::Storage,
            },
            text: message.page().share(message.body()),
        };
        self.0.advance();
        taken
    }

    fn reached(&self) -> Version {
        self.0.position().version().version
    }

    fn known_committed(&self) -> Version {
        self.0.known().committed
    }
}

#[derive(Clone)]
pub struct Vault(NativeShelf);

impl Container for Vault {
    type File = <NativeShelf as Shelf>::File;

    fn create(&self, name: LogName) -> Operation<Self::File> {
        let log = NewLog {
            begin: name.begin,
            end: name.end,
            block_bytes: name.block_bytes,
            partition: Some(Partition {
                id: name.worker.into(),
                count: name.workers,
            }),
        };
        self.0.create(&log_path(&self.0, log))
    }
}

struct Desk {
    household: Rc<Household>,
    voice: Voice,
    database: NativeDatabase,
    storeroom: Storeroom,
    failure: RefCell<Option<Inbox<ReplyPromise<Void>>>>,
    gauged: RefCell<Option<Weak<dyn Gauged>>>,
}

#[derive(Clone)]
pub struct NativeCluster(Rc<Desk>);

impl NativeCluster {
    fn gauges(&self) -> Option<Gauges> {
        let gauged = self.0.gauged.borrow();
        let gauged = gauged.as_ref()?.upgrade()?;
        Some(gauged.gauges())
    }

    async fn report_gauges(self) -> Result<(), Fault> {
        let desk = &self.0;
        let ledger = Ledger {
            kind: c"BackupWorkerMetrics",
            topic: "BackupWorkerMetrics".into(),
            id: desk.voice.id,
        };
        let counters = Rc::new(Counters::named(&[]));
        let further = |event: Event| {
            let gauges = self.gauges();
            let of = |read: fn(&Gauges) -> i64| gauges.as_ref().map_or(0, read);
            event
                .detail(c"SavedVersion", of(|gauges| gauges.saved.0))
                .detail(
                    c"MinKnownCommittedVersion",
                    of(|gauges| gauges.known_committed.0),
                )
                .detail(c"MsgQ", of(|gauges| gauges.queued as i64))
                .detail(c"BufferedBytes", of(|gauges| gauges.buffered_bytes))
                .detail(c"AvailableBytes", of(|gauges| gauges.available_bytes))
        };
        counters.log(desk.voice.clone(), ledger, further).await
    }

    async fn ask_known_committed(self) -> Result<Version, Fault> {
        let household = &self.0.household;
        let mut found = None;
        while found.is_none() {
            let changed = household.news.next_change();
            let news = household.news.get();
            let proxies = news.map(|news| news.0.client.grv_proxies.clone());
            let proxies = proxies.unwrap_or_default();
            let network = household.network.clone();
            let chosen = match proxies.len() {
                0 => None,
                count => proxies.get(self.0.voice.between(0..count as i64) as usize),
            };
            let place = chosen.map(|proxy| network.station().place(&proxy.get_read_version));
            let asked = async move {
                match place {
                    None => pending().await,
                    Some(place) => {
                        let asked = insist(network, place, |reply| GetReadVersionRequest {
                            transaction_count: 0,
                            flags: NORMAL | KNOWN_COMMITTED,
                            tags: Vec::new(),
                            debug_id: None,
                            reply,
                            span: fresh_span(),
                            max_version: Version(-1),
                        });
                        unless_gone(asked.await).await
                    }
                }
            };
            found = match select(asked.boxed_local(), changed).await {
                Either::Left((Ok(reply), _)) => Some(reply.version),
                Either::Left((Err(fault), _)) => self.excused(fault).await?,
                Either::Right((changed, _)) => changed.map(|()| None)?,
            };
        }
        found.ok_or_else(|| Fault::violated("a found version ends the search"))
    }

    async fn excused(&self, fault: Fault) -> Result<Option<Version>, Fault> {
        match fault.code {
            ErrorCode::BATCH_TRANSACTION_THROTTLED | ErrorCode::GRV_PROXY_MEMORY_LIMIT_EXCEEDED => {
                let pause = self.0.voice.pause_about(5.0, Priority::DEFAULT_DELAY);
                pause.await.map(|()| None)
            }
            _ => Err(fault),
        }
    }
}

impl Cluster for NativeCluster {
    type Host = Voice;
    type Database = NativeDatabase;
    type Logs = LogBooks;
    type Container = Vault;
    type Keyring = OpenedRing;

    fn host(&self) -> &Voice {
        &self.0.voice
    }

    fn database(&self) -> &NativeDatabase {
        &self.0.database
    }

    fn recovery(&self) -> Recovery {
        let news = self.0.household.news.get();
        let started = news.filter(|news| news.0.recovery_state != RecoveryState::Uninitialized);
        started.map_or(Recovery::Starting, |news| Recovery::Reached {
            epoch: Epoch(news.0.recovery_count),
            stage: news.0.recovery_state as i32,
        })
    }

    fn log_servers(&self) -> Bytes {
        let news = self.0.household.news.get();
        let sets = news.iter().flat_map(|news| &news.0.log_system.log_sets);
        let logs = sets.flat_map(|set| &set.logs).map(|log| log.id.to_string());
        logs.collect::<Vec<_>>().join(", ").into()
    }

    fn changed(&self) -> Operation<()> {
        self.0.household.news.next_change().boxed_local()
    }

    fn logs(&self) -> Option<LogBooks> {
        let news = self.0.household.news.get()?;
        let config = &news.0.log_system;
        let is_kept = config.pseudo_localities.contains(&Locality::BACKUP);
        let rails = Rails {
            voice: self.0.voice.clone(),
            network: self.0.household.network.clone(),
        };
        let realm = is_kept.then(|| Realm::current(rails, config, Scope::Source).ok())??;
        let Uid { first, second } = self.0.voice.id;
        Some(LogBooks {
            id: LogId([first, second]),
            realm: Rc::new(realm),
            oldest_epoch: Epoch(config.oldest_backup_epoch),
        })
    }

    fn known_committed(&self) -> Operation<Version> {
        self.clone().ask_known_committed().boxed_local()
    }

    fn answer_health_checks(&self) -> Operation<()> {
        let failure = self.0.failure.take();
        match failure {
            Some(failure) => await_failure(failure).boxed_local(),
            None => pending().boxed_local(),
        }
    }

    fn announce_finished(&self, epoch: Epoch) -> Operation<()> {
        let desk = self.0.clone();
        async move {
            let news = desk.household.news.get();
            let news = news.ok_or_else(|| Fault::violated("a worker knows its controller"))?;
            let network = desk.household.network.clone();
            let door = &news.0.controller.backup_worker_done;
            let place = network.station().place(door);
            let told = insist(network, place, |reply| BackupWorkerDoneRequest {
                worker: desk.voice.id,
                backup_epoch: epoch.0,
                reply,
            });
            unless_gone(told.await).await.map(drop)
        }
        .boxed_local()
    }

    fn container(&self, job: JobId) -> Operation<Option<Vault>> {
        let desk = self.0.clone();
        async move {
            let key = BackupRecords::of(job).container();
            let stored = transact(&desk.database, async |transaction| {
                transaction.claim(Privilege::SystemKeys)?;
                transaction.claim(Privilege::LockAware)?;
                transaction.property(&key).await
            });
            let place = stored
                .await?
                .as_ref()
                .map(StoredPlace::try_from)
                .transpose()?;
            let shelf = place.map(|StoredPlace(place)| desk.storeroom.shelf(&place));
            Ok(shelf.transpose()?.map(Vault))
        }
        .boxed_local()
    }

    fn keyring(&self, sealed: &[Bytes]) -> Operation<OpenedRing> {
        let ring = ring(&self.0.household, Usage::Backup);
        ring.prepared(sealed.to_vec()).boxed_local()
    }

    fn expose(&self, gauged: Weak<dyn Gauged>) {
        self.0.gauged.replace(Some(gauged));
    }
}

fn assignment(request: &InitializeBackupRequest, id: Uid) -> Assignment {
    Assignment {
        id: job_id(id),
        tag: request.router_tag,
        total_tags: request.total_tags,
        start: request.start_version,
        era: request
            .end_version
            .map_or(Era::Current, |last| Era::Past { last }),
        recruited: Epoch(request.recruited_epoch),
        epoch: Epoch(request.backup_epoch),
    }
}

async fn serve(
    household: Rc<Household>,
    voice: Voice,
    failure: Inbox<ReplyPromise<Void>>,
    assignment: Assignment,
) -> Result<(), Fault> {
    let database =
        NativeDatabase::open_for_server(&household.network, household.cluster_file.clone())?;
    let storeroom = household.storeroom()?;
    let cluster = NativeCluster(Rc::new(Desk {
        household,
        database: database.clone(),
        storeroom,
        failure: RefCell::new(Some(failure)),
        gauged: RefCell::default(),
        voice: voice.clone(),
    }));
    let further = [
        refresh(voice.host.clone(), Role::Backup, voice.id).boxed_local(),
        cluster.clone().report_gauges().boxed_local(),
    ];
    let work = Worker::serve(cluster, assignment, KNOBS).boxed_local();
    let outcome = select(work, select_all(further)).await;
    database.close();
    match outcome {
        Either::Left((served, _)) => served,
        Either::Right(((ended, ..), _)) => ended,
    }
}

pub fn recruit(doors: &Doors, asked: Asked<InitializeBackupRequest>) {
    let Asked { request, caller } = asked;
    let household = doors.0.clone();
    let failure = Inbox::open(&household.network, Priority::DEFAULT_ENDPOINT);
    let id = failure.token();
    let interface = BackupInterface {
        wait_failure: doors.at(id),
        locality: household.locality.clone(),
    };
    let post = Post {
        role: Role::Backup,
        id,
    };
    post.begin(&household);
    post.show(
        household.host(),
        "recruited.waitFailure",
        &interface.wait_failure,
    );
    let received = Event::info(c"BackupInitRequest")
        .about([request.id.first, request.id.second])
        .detail(c"BackupId", id.abbreviated());
    household.host().report(received);
    let voice = Voice {
        host: household.host().clone(),
        id,
    };
    let work = serve(household.clone(), voice, failure, assignment(&request, id));
    post.employ(&household, work.boxed_local());
    caller.answer(Ok(InitializeBackupReply {
        interface,
        backup_epoch: request.backup_epoch,
    }));
}
