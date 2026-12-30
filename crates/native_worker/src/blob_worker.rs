use std::{cell::RefCell, rc::Rc};

use bytes::Bytes;
use crustacean_backup::{
    database::{Privilege, Transaction, transact},
    uid::Uid as OfficialId,
};
use crustacean_blob::{
    container::{self, Filter, Sealed, Zstd},
    lineage::GranuleId,
};
use crustacean_cipher::key::Details;
use crustacean_core::{error::ErrorCode, key::KeyRange, version::Version};
use crustacean_encryption::{key::DomainId, metadata::Metadata};
use crustacean_granules::{
    cipher::{CipherKey, CipherKeys, Unlocked},
    records::feed_key,
    tenants::Directory,
    worker::{
        service::serve,
        world::{Budget, Call, Counter, Disk, DiskFate, Encryption, Gauge, Latency, Load, World},
    },
};
use crustacean_native_database::{
    database::NativeDatabase, feeds::popped, office::NativeOffice, surveying::traffic,
    transaction::NativeTransaction,
};
use crustacean_native_network::service::{Asked, Caller};
use crustacean_native_vitals::process::Process;
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Hosted, Operation},
};
use crustacean_wire::{
    greeting::ProtocolVersion,
    identity::Identified,
    interface::{
        blob_worker::BlobWorkerInterface,
        encryption::LatestBlobMetadataRequest,
        recruitment::{InitializeBlobWorkerReply, InitializeBlobWorkerRequest},
    },
    packet::encode,
    uid::Uid,
    value::Member,
};
use crustacean_worker::role::Role;
use futures::{
    FutureExt, TryFutureExt,
    future::{Either, pending, select, select_all},
};

use crate::{
    doors::Doors,
    employment::{Post, await_failure, refresh},
    granule_depot::NativeOpener,
    household::{Household, Vacancy},
    insistence::{insist, unless_gone},
    key_ring::{KeyRing, Usage, ring},
    voice::Voice,
};

use self::{
    calls::{Calls, Done, Files, Listed, Oldest, Reception},
    feed::NativeFeed,
    ledger::Records,
    manager::NativeManager,
    rows::NativeRows,
};

pub mod calls;
pub mod feed;
pub mod ledger;
pub mod manager;
pub mod rows;
pub mod settings;

const ENCRYPTION_MODE: &[u8] = b"\xff/conf/encryption_at_rest_mode";
const LISTING_VERSION: ProtocolVersion = ProtocolVersion(0x0FDB_00B0_7101_0000);
const AFFINITY_VERSION: ProtocolVersion = ProtocolVersion(0x0FDB_00B0_7200_0000);
const HEADER_DOMAIN: DomainId = DomainId(-3);

struct Yard {
    household: Rc<Household>,
    voice: Voice,
    database: NativeDatabase,
    office: NativeOffice,
    opener: NativeOpener,
    interface: BlobWorkerInterface,
    calls: Calls,
    failure: RefCell<Option<Reception>>,
    recruiter: RefCell<Option<Caller<InitializeBlobWorkerReply>>>,
    records: Rc<Records>,
}

#[derive(Clone)]
pub struct NativeBlobWorker(Rc<Yard>);

fn stored<M: Identified + Member>(message: &M, version: ProtocolVersion) -> Bytes {
    let version = version.for_objects().0.to_le_bytes();
    [&version[..], &encode(message).finish()].concat().into()
}

impl NativeBlobWorker {
    fn ring(&self) -> KeyRing {
        ring(&self.0.household, Usage::Granule)
    }
}

pub async fn encryption_mode(database: NativeDatabase) -> Result<Encryption, Fault> {
    let mode = transact(&database, async |transaction| {
        transaction.claim(Privilege::SystemKeys)?;
        transaction.claim(Privilege::LockAware)?;
        transaction.get(ENCRYPTION_MODE).await
    });
    Ok(match mode.await?.as_deref() {
        Some(b"1") => Encryption::DomainAware,
        Some(b"2") => Encryption::ClusterAware,
        _ => Encryption::Disabled,
    })
}

pub async fn locations(
    household: Rc<Household>,
    domains: Vec<i64>,
) -> Result<Vec<Metadata>, Fault> {
    let news = household.news.get();
    let keeper = news.and_then(|news| news.0.client.encrypt_key_proxy.clone());
    match keeper {
        None => pending().await,
        Some(keeper) => {
            let network = household.network.clone();
            let place = network.station().place(&keeper.get_latest_blob_metadata());
            let asked = insist(network, place, |reply| LatestBlobMetadataRequest {
                domains: domains.clone(),
                debug_id: None,
                reply,
            });
            let asked_at = household.host().now();
            let found = unless_gone(asked.await).await?.details.into_iter();
            let host = household.host();
            let accounts = household.key_cache.accounts(host);
            accounts.measure_metadata(host.now() - asked_at);
            let described = found.map(|details| Metadata {
                domain: DomainId(details.domain),
                base: details.base,
                partitions: details.partitions,
                refresh_at: details.refresh_at,
                expire_at: details.expire_at,
            });
            Ok(described.collect())
        }
    }
}

impl Hosted for NativeBlobWorker {
    type Host = Voice;

    fn host(&self) -> &Voice {
        &self.0.voice
    }
}

impl Zstd for NativeBlobWorker {
    fn compress(&self, _plain: &[u8]) -> Result<Vec<u8>, ErrorCode> {
        Err(ErrorCode::NOT_IMPLEMENTED)
    }

    fn expand(&self, _packed: &[u8]) -> Result<Vec<u8>, ErrorCode> {
        Err(ErrorCode::NOT_IMPLEMENTED)
    }
}

impl Directory for NativeBlobWorker {
    type Opener = NativeOpener;

    fn opener(&self) -> NativeOpener {
        self.0.opener.clone()
    }

    fn metadata(&self, domains: &[DomainId]) -> Operation<Vec<Metadata>> {
        let domains = domains.iter().map(|domain| domain.0).collect();
        locations(self.0.household.clone(), domains).boxed_local()
    }

    fn cluster_changed(&self) -> Operation<()> {
        self.0.household.news.next_change().boxed_local()
    }

    fn time_metadata(&self, _seconds: f64) {}
}

pub struct GranuleCipher(Result<Unlocked<Voice>, Fault>);

impl GranuleCipher {
    pub fn of(keys: &CipherKeys, voice: &Voice) -> Self {
        Self(keys.unlocked(voice))
    }
}

impl container::Cipher for GranuleCipher {
    fn seal(&self, plain: &[u8]) -> Result<Sealed, ErrorCode> {
        let unlocked = self.0.as_ref();
        unlocked.map_err(|fault| fault.code)?.seal(plain)
    }

    fn open(&self, header: &[u8], contents: &[u8]) -> Result<Vec<u8>, ErrorCode> {
        let unlocked = self.0.as_ref();
        unlocked.map_err(|fault| fault.code)?.open(header, contents)
    }
}

#[derive(Clone)]
pub enum NoDisk {}

impl Disk for NoDisk {
    fn open(&self) -> Operation<()> {
        match *self {}
    }

    fn remember(&self, _worker: OfficialId) {
        match *self {}
    }

    fn commit(&self) -> Operation<()> {
        match *self {}
    }

    fn recall(&self) -> Operation<Option<OfficialId>> {
        match *self {}
    }

    fn serve_client(&self) {
        match *self {}
    }

    fn close(&self, _fate: DiskFate) {
        match *self {}
    }
}

impl World for NativeBlobWorker {
    type Office = NativeOffice;
    type Database = NativeDatabase;
    type Cipher = GranuleCipher;
    type Feed = NativeFeed;
    type Manager = NativeManager;
    type Rows = NativeRows;
    type Disk = NoDisk;
    type Done = Done;
    type ReadAnswer = Files;
    type ListAnswer = Listed;
    type VersionAnswer = Oldest;

    fn id(&self) -> OfficialId {
        let Uid { first, second } = self.0.interface.id;
        OfficialId([first, second])
    }

    fn office(&self) -> &NativeOffice {
        &self.0.office
    }

    fn database(&self) -> &NativeDatabase {
        &self.0.database
    }

    fn beneath(&self, transaction: &NativeTransaction) -> NativeTransaction {
        transaction.clone()
    }

    fn next_granule_call(&self) -> Operation<Call<Self>> {
        self.0.calls.next_granule_call(self.0.voice.clone())
    }

    fn next_upkeep_call(&self) -> Operation<Call<Self>> {
        self.0.calls.next_upkeep_call()
    }

    fn answer_health_checks(&self) -> Operation<()> {
        match self.0.failure.take() {
            Some(reception) => await_failure(reception.failure).boxed_local(),
            None => pending().boxed_local(),
        }
    }

    fn count(&self, counter: Counter, amount: i64) {
        self.0.records.count(counter, amount);
    }

    fn shift(&self, gauge: Gauge, amount: i64) {
        self.0.records.shift(gauge, amount);
    }

    fn gauge(&self, gauge: Gauge) -> i64 {
        self.0.records.gauge(gauge)
    }

    fn measure(&self, latency: Latency, seconds: f64) {
        self.0.records.measure(latency, seconds);
    }

    fn take(&self, budget: Budget, amount: i64) -> Operation<()> {
        let allowance = self.0.records.budget(budget).clone();
        allowance.take(amount).boxed_local()
    }

    fn give_back(&self, budget: Budget, amount: i64) {
        self.0.records.budget(budget).give_back(amount);
    }

    fn available(&self, budget: Budget) -> i64 {
        self.0.records.budget(budget).available()
    }

    fn resident_memory(&self) -> i64 {
        let resident = Process::own().map_or(0, |process| process.resident_bytes as i64);
        self.0.records.note_resident(resident);
        resident
    }

    fn note_memory(&self, estimated: i64) {
        self.0.records.note_estimated(estimated);
    }

    fn random_filter(&self) -> Filter {
        Filter::Copy
    }

    fn random_vector(&self) -> Bytes {
        Bytes::copy_from_slice(&fastrand::u128(..).to_le_bytes())
    }

    fn latest_key(&self, domain: DomainId) -> Operation<CipherKey> {
        let ring = self.ring();
        async move {
            let ciphers = ring.latest(&[domain]).await?;
            let found = ciphers.first().map(CipherKey::from);
            found.ok_or(Fault::genuine(ErrorCode::ENCRYPT_KEY_NOT_FOUND))
        }
        .boxed_local()
    }

    fn latest_header_key(&self) -> Operation<CipherKey> {
        self.latest_key(HEADER_DOMAIN)
    }

    fn known_key(&self, details: Details) -> Operation<CipherKey> {
        let known = self.ring().known(details);
        known
            .map_ok(|cipher| CipherKey::from(&cipher))
            .boxed_local()
    }

    fn cipher(&self, keys: &CipherKeys) -> GranuleCipher {
        GranuleCipher::of(keys, &self.0.voice)
    }

    fn new_feed(&self) -> NativeFeed {
        let reply_bytes = self.0.household.blobs.reply_bytes();
        NativeFeed::new(&self.0.database, reply_bytes)
    }

    fn pop_feed(&self, granule: GranuleId, version: Version) -> Operation<()> {
        popped(self.0.database.clone(), feed_key(granule), version).boxed_local()
    }

    fn load(&self, range: &KeyRange) -> Operation<Load> {
        let traffic = traffic(self.0.database.clone(), range.clone());
        traffic
            .map_ok(|traffic| Load {
                bytes: traffic.bytes,
                written_per_ksec: traffic.written_per_ksecond,
            })
            .boxed_local()
    }

    fn new_rows(&self) -> NativeRows {
        NativeRows::default()
    }

    fn stream(
        &self,
        transaction: &NativeTransaction,
        range: &KeyRange,
        rows: &NativeRows,
    ) -> Operation<()> {
        let rows = rows.clone();
        rows.fill(transaction.clone(), range.clone()).boxed_local()
    }

    fn minimum_version(&self, latest: Version, desired: Version) -> Version {
        let feeds = self.0.database.feeds();
        feeds.wish(desired);
        let minimum = feeds.minimum_version(self.0.voice.now());
        let late = feeds.late_courses();
        self.0.records.note_feeds(latest, minimum, late);
        minimum
    }

    fn no_manager(&self) -> NativeManager {
        NativeManager::Nobody
    }

    fn is_hurried(&self) -> bool {
        false
    }

    fn restart_due(&self) -> bool {
        false
    }

    fn cancel_restart(&self) {}

    fn registration(&self) -> Bytes {
        stored(&self.0.interface, LISTING_VERSION)
    }

    fn affinity(&self, previous: OfficialId) -> Bytes {
        let [first, second] = previous.0;
        stored(&Uid { first, second }, AFFINITY_VERSION)
    }

    fn encryption(&self) -> Operation<Encryption> {
        encryption_mode(self.0.database.clone()).boxed_local()
    }

    fn disk(&self) -> Option<NoDisk> {
        None
    }

    fn announce(&self, outcome: Result<(), Fault>) {
        let recruiter = self.0.recruiter.take();
        let interface = self.0.interface.clone();
        let answer = outcome.map(|()| InitializeBlobWorkerReply { interface });
        recruiter
            .into_iter()
            .for_each(|recruiter| recruiter.answer(answer.clone().map_err(|fault| fault.code)));
    }

    fn is_announced(&self) -> bool {
        self.0.recruiter.borrow().is_none()
    }
}

struct Seat(Rc<Household>);

impl Drop for Seat {
    fn drop(&mut self) {
        self.0.blob_worker.set(Vacancy::Open);
    }
}

async fn work(
    household: Rc<Household>,
    reception: Reception,
    interface: BlobWorkerInterface,
    recruiter: Caller<InitializeBlobWorkerReply>,
) -> Result<(), Fault> {
    let _seat = Seat(household.clone());
    let voice = Voice {
        host: household.host().clone(),
        id: interface.id,
    };
    let database =
        NativeDatabase::open_for_server(&household.network, household.cluster_file.clone())?;
    let storeroom = household.storeroom()?;
    let settings = &household.blobs;
    let offer = settings.offer(household.memory);
    let records = Records::open(voice.clone(), settings.initial_snapshots, &offer.knobs);
    let world = NativeBlobWorker(Rc::new(Yard {
        voice: voice.clone(),
        office: NativeOffice::new(&database),
        opener: NativeOpener(storeroom),
        calls: reception.calls.clone(),
        failure: RefCell::new(Some(reception)),
        recruiter: RefCell::new(Some(recruiter)),
        records: records.clone(),
        database: database.clone(),
        interface,
        household,
    }));
    let further = [
        refresh(voice.host.clone(), Role::BlobWorker, voice.id).boxed_local(),
        records.report().boxed_local(),
    ];
    let outcome = select(serve(world, offer).boxed_local(), select_all(further)).await;
    database.close();
    match outcome {
        Either::Left((served, _)) => served,
        Either::Right(((ended, ..), _)) => ended,
    }
}

pub fn recruit(doors: &Doors, asked: Asked<InitializeBlobWorkerRequest>) {
    let Asked { request, caller } = asked;
    let household = doors.0.clone();
    match household.blob_worker.replace(Vacancy::Taken) {
        Vacancy::Taken => caller.answer(Err(ErrorCode::RECRUITMENT_FAILED)),
        Vacancy::Open => {
            let reception = Reception::open(&household.network);
            let interface = BlobWorkerInterface {
                id: request.interface,
                locality: household.locality.clone(),
                wait_failure: doors.at(reception.first),
            };
            let post = Post {
                role: Role::BlobWorker,
                id: interface.id,
            };
            post.begin(&household);
            let shown = [
                ("recruited.waitFailure", interface.wait_failure.clone()),
                (
                    "recruited.blobGranuleFileRequest",
                    interface.get_granule_files(),
                ),
                ("recruited.assignBlobRangeRequest", interface.assign_range()),
                ("recruited.revokeBlobRangeRequest", interface.revoke_range()),
                (
                    "recruited.granuleAssignmentsRequest",
                    interface.get_granule_assignments(),
                ),
                (
                    "recruited.granuleStatusStreamRequest",
                    interface.stream_granule_status(),
                ),
                ("recruited.haltBlobWorker", interface.halt()),
                (
                    "recruited.minBlobVersionRequest",
                    interface.get_minimum_version(),
                ),
            ];
            shown
                .iter()
                .for_each(|(name, stream)| post.show(household.host(), name, stream));
            let work = work(household.clone(), reception, interface, caller);
            post.employ(&household, work.boxed_local());
        }
    }
}
