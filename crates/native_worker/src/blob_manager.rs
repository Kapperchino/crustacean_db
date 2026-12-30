use std::{cell::RefCell, collections::BTreeMap, rc::Rc};

use bytes::Bytes;
use crustacean_backup::{
    container::{
        describing::describe,
        expiring::{Expiry, Insistence, Witness},
    },
    file::{depot::Depth, submission::Place},
    uid::Uid as OfficialId,
};
use crustacean_blob::container::Zstd;
use crustacean_consistency::pace::Budget;
use crustacean_core::{error::ErrorCode, key::KeyRange, version::Version};
use crustacean_encryption::{key::DomainId, metadata::Metadata};
use crustacean_granules::{
    manager::{
        service::{Offer, serve},
        world::{Archive, Call, Counter, Gauge, Limit, Points, Work, World},
    },
    migrating::LogShelf,
    tenants::Directory,
    worker::world::{Encryption, Load, Switch},
};
use crustacean_management::exclusion::Exclusion;
use crustacean_native_backup::{shelves::NativeShelf, storeroom::Storeroom};
use crustacean_native_client::granules::Extent;
use crustacean_native_database::{
    blob_ranges::verified,
    database::NativeDatabase,
    granules::{Window, collect},
    message::LATEST,
    office::NativeOffice,
    splitting::{Portion, Splits},
    surveying::traffic,
    transaction::NativeTransaction,
};
use crustacean_native_network::{service::Asked, socket::wire::host};
use crustacean_runtime::{
    event::Event,
    fault::Fault,
    host::{Host, Hosted, Operation},
    priority::Priority,
};
use crustacean_wire::{
    interface::{
        blob_manager::BlobManagerInterface,
        blob_worker::BlobWorkerInterface,
        proxy::Exclusion as ToldExclusion,
        recruitment::{InitializeBlobManagerRequest, RecruitBlobWorkerRequest},
        storage::StorageMetrics,
    },
    packet::decode,
};
use crustacean_worker::role::Role;
use futures::{
    FutureExt, TryFutureExt,
    future::{Either, pending, select, select_all},
};

use crate::{
    blob_worker::{encryption_mode, locations},
    doors::Doors,
    employment::{Post, await_failure, refresh},
    granule_depot::NativeOpener,
    household::Household,
    insistence::{insist, unless_gone},
    voice::Voice,
};

use self::{
    calls::{Calls, Counted, Done, Judged, Reception},
    chunks::NativeChunk,
    exclusions::Exclusions,
    ledger::Records,
    peers::{NativeCandidate, NativePeer, official},
};

pub mod calls;
pub mod chunks;
pub mod exclusions;
pub mod ledger;
pub mod peers;

const LISTING_VERSION: usize = 8;
const CACHE_DISABLED: i32 = 508;
const VERIFICATION: f64 = 10.0;
const INFINITE: i64 = 1 << 60;
const CHECKED_PER_SECOND: i64 = 1000 * 1024;

struct Yard {
    household: Rc<Household>,
    voice: Voice,
    database: NativeDatabase,
    office: NativeOffice,
    storeroom: Storeroom,
    calls: RefCell<Option<Calls>>,
    exclusions: Rc<Exclusions>,
    known: RefCell<BTreeMap<OfficialId, NativePeer>>,
    allowance: RefCell<Option<Budget>>,
    records: Rc<Records>,
}

#[derive(Clone)]
pub struct NativeBlobManager(Rc<Yard>);

impl Hosted for NativeBlobManager {
    type Host = Voice;

    fn host(&self) -> &Voice {
        &self.0.voice
    }
}

impl Zstd for NativeBlobManager {
    fn compress(&self, _plain: &[u8]) -> Result<Vec<u8>, ErrorCode> {
        Err(ErrorCode::NOT_IMPLEMENTED)
    }

    fn expand(&self, _packed: &[u8]) -> Result<Vec<u8>, ErrorCode> {
        Err(ErrorCode::NOT_IMPLEMENTED)
    }
}

fn place(url: &Bytes) -> Place {
    Place {
        url: url.clone(),
        key_file: None,
        proxy: None,
    }
}

impl LogShelf for NativeBlobManager {
    fn latest_folder(&self, base: &Bytes) -> Operation<Option<Bytes>> {
        let listed = self.0.storeroom.clone().containers(place(base));
        async move { Ok(listed.await?.pop().map(Bytes::from)) }.boxed_local()
    }
}

impl Directory for NativeBlobManager {
    type Opener = NativeOpener;

    fn opener(&self) -> NativeOpener {
        NativeOpener(self.0.storeroom.clone())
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

pub struct NativePoints(Splits);

impl Points for NativePoints {
    fn next(&self) -> Operation<Bytes> {
        self.0.next()
    }
}

struct Silence;

impl Witness for Silence {
    fn enter(&self, _step: &'static str, _files: Option<i64>) {}

    fn advance(&self) {}
}

pub struct NativeArchive(NativeShelf);

impl Archive for NativeArchive {
    fn latest(&self) -> Operation<Option<Version>> {
        let shelf = self.0.clone();
        async move {
            let described = describe(&shelf, Depth::Surface, Version(-1)).await?;
            Ok(described.logs.map(|logs| logs.contiguous_end))
        }
        .boxed_local()
    }

    fn expire(&self, version: Version) -> Operation<()> {
        let shelf = self.0.clone();
        async move {
            let expiry = Expiry {
                end: version,
                restorable_from: Version(i64::MAX),
                insistence: Insistence::Forced,
            };
            expiry.run(&shelf, None::<Silence>).await
        }
        .boxed_local()
    }
}

impl World for NativeBlobManager {
    type Office = NativeOffice;
    type Database = NativeDatabase;
    type Peer = NativePeer;
    type Candidate = NativeCandidate;
    type Points = NativePoints;
    type Chunk = NativeChunk;
    type Archive = NativeArchive;
    type Done = Done;
    type SafetyAnswer = Judged;
    type CountAnswer = Counted;

    fn id(&self) -> OfficialId {
        official(self.0.voice.id)
    }

    fn office(&self) -> &NativeOffice {
        &self.0.office
    }

    fn database(&self) -> &NativeDatabase {
        &self.0.database
    }

    fn beneath(&self, transaction: &Work<Self>) -> NativeTransaction {
        transaction.clone()
    }

    fn next_call(&self) -> Operation<Call<Self>> {
        match &*self.0.calls.borrow() {
            Some(calls) => calls.next(),
            None => pending().boxed_local(),
        }
    }

    fn close(&self) {
        drop(self.0.calls.take());
    }

    fn count(&self, counter: Counter, amount: i64) {
        self.0.records.count(counter, amount);
    }

    fn gauge(&self, gauge: Gauge, amount: i64) {
        self.0.records.gauge(gauge, amount);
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

    fn split_points(&self, range: &KeyRange, limit: Limit) -> NativePoints {
        let portion = Portion {
            limit: StorageMetrics {
                bytes: limit.bytes,
                bytes_written_per_ksecond: limit.written_per_ksec,
                ios_per_ksecond: INFINITE,
                bytes_read_per_ksecond: INFINITE,
                operations_read_per_ksecond: 0,
            },
            smallest: (limit.bytes / 3) as i32,
        };
        NativePoints(Splits::of(&self.0.database, range.clone(), portion))
    }

    fn verify(&self, range: &KeyRange) -> Operation<Option<Version>> {
        let database = self.0.database.clone();
        let checked = verified(database, None, range.clone(), Some(LATEST)).boxed_local();
        let late = self.pause(VERIFICATION, Priority::DEFAULT_DELAY);
        async move {
            match select(checked, late).await {
                Either::Left((version, _)) => version.map(|version| Some(version)),
                Either::Right((passed, _)) => passed.map(|()| None),
            }
        }
        .map_ok(|version| version.filter(|version| version.0 != -1))
        .boxed_local()
    }

    fn peer(&self, stored: &[u8]) -> Result<NativePeer, Fault> {
        let unreadable = Fault::genuine(ErrorCode::SERIALIZATION_FAILED);
        let body = stored.get(LISTING_VERSION..).ok_or(unreadable)?;
        let interface: BlobWorkerInterface =
            decode(Bytes::copy_from_slice(body)).map_err(|_| unreadable)?;
        Ok(NativePeer::new(&self.0.household.network, interface))
    }

    fn is_near(&self, peer: &NativePeer) -> bool {
        let center = |entries: &[crustacean_wire::interface::common::LocalityEntry]| {
            let mut entries = entries.iter();
            entries
                .find(|entry| entry.key == b"dcid"[..])
                .and_then(|entry| entry.value.clone())
        };
        let own = &self.0.household.locality.entries;
        center(&peer.interface().locality.entries) == center(own)
    }

    fn known_peer(&self, worker: OfficialId) -> Option<NativePeer> {
        self.0.known.borrow().get(&worker).cloned()
    }

    fn remember_peer(&self, peer: &NativePeer) {
        let id = official(peer.interface().id);
        self.0.known.borrow_mut().insert(id, peer.clone());
    }

    fn excluded(&self) -> Vec<Exclusion> {
        self.0.exclusions.all()
    }

    fn exclusions_changed(&self) -> Operation<()> {
        self.0.exclusions.changed()
    }

    fn open_recruitment(&self) {}

    fn recruiter_changed(&self) -> Operation<()> {
        let news = self.0.household.clone();
        let recruiter = |household: &Household| {
            let news = household.news.get();
            news.map(|news| news.0.controller.recruit_blob_worker.endpoint.token)
        };
        async move {
            let former = recruiter(&news);
            while recruiter(&news) == former {
                news.news.next_change().await?;
            }
            Ok(())
        }
        .boxed_local()
    }

    fn recruit(&self, unwanted: &[Exclusion]) -> Operation<NativeCandidate> {
        let excluded_addresses: Vec<ToldExclusion> = unwanted
            .iter()
            .map(|place| ToldExclusion {
                ip: host(place.ip),
                port: place.port.into(),
            })
            .collect();
        let household = self.0.household.clone();
        async move {
            let news = household.news.get();
            match news {
                None => pending().await,
                Some(news) => {
                    let network = household.network.clone();
                    let door = &news.0.controller.recruit_blob_worker;
                    let place = network.station().place(door);
                    let asked = insist(network.clone(), place, |reply| RecruitBlobWorkerRequest {
                        excluded_addresses: excluded_addresses.clone(),
                        reply,
                    });
                    let worker = unless_gone(asked.await).await?.worker;
                    Ok(NativeCandidate::new(&network, worker))
                }
            }
        }
        .boxed_local()
    }

    fn forget_request(&self) {}

    fn encryption(&self) -> Operation<Encryption> {
        encryption_mode(self.0.database.clone()).boxed_local()
    }

    fn chunks(
        &self,
        transaction: &NativeTransaction,
        range: &KeyRange,
        version: Version,
    ) -> Operation<Vec<NativeChunk>> {
        let window = Window {
            begin: Version(0),
            end: Some(version),
        };
        let extent = Extent::Everything;
        let collected = collect(transaction.attempt(), range.clone(), window, extent);
        let voice = self.0.voice.clone();
        collected
            .map_ok(move |haul| {
                let chunks = haul.chunks.into_iter();
                chunks
                    .map(|chunk| NativeChunk::new(&voice, chunk))
                    .collect()
            })
            .boxed_local()
    }

    fn bypass_cache(&self, transaction: &NativeTransaction) -> Result<(), Fault> {
        transaction.option(CACHE_DISABLED, None)
    }

    fn start_check_limit(&self) {
        let budget = Budget::new(CHECKED_PER_SECOND, self.0.voice.now());
        self.0.allowance.replace(Some(budget));
    }

    fn allowance(&self, bytes: i64) -> Operation<()> {
        let now = self.0.voice.now();
        let mut allowance = self.0.allowance.borrow_mut();
        let rest = allowance
            .as_mut()
            .and_then(|budget| budget.spend(bytes, now));
        match rest {
            None => std::future::ready(Ok(())).boxed_local(),
            Some(seconds) => self.pause(seconds, Priority::DEFAULT_DELAY),
        }
    }

    fn archive(&self, folder: &Bytes) -> Result<NativeArchive, Fault> {
        self.0.storeroom.shelf(&place(folder)).map(NativeArchive)
    }

    fn explain(&self, fault: Fault) -> String {
        fault.code.description().to_owned()
    }

    fn elected_epoch(&self) -> Option<i64> {
        let news = self.0.household.news.get()?;
        news.0.blob_manager.as_ref().map(|manager| manager.epoch)
    }

    fn register(&self, _cluster: OfficialId, _epoch: i64) -> Option<OfficialId> {
        None
    }

    fn dumping(&self) -> Switch {
        self.0.household.blobs.dumping
    }

    fn is_hurried(&self) -> bool {
        false
    }

    fn restart_due(&self) -> bool {
        false
    }

    fn cancel_restart(&self) {}
}

struct Seat {
    household: Rc<Household>,
    epoch: i64,
}

impl Drop for Seat {
    fn drop(&mut self) {
        let seated = self.household.blob_manager.get();
        if seated.is_some_and(|seated| seated.epoch == self.epoch) {
            self.household.blob_manager.set(None);
        }
    }
}

async fn work(
    household: Rc<Household>,
    reception: Reception,
    interface: BlobManagerInterface,
) -> Result<(), Fault> {
    let epoch = interface.epoch;
    let _seat = Seat {
        household: household.clone(),
        epoch,
    };
    let voice = Voice {
        host: household.host().clone(),
        id: interface.id,
    };
    let database =
        NativeDatabase::open_for_server(&household.network, household.cluster_file.clone())?;
    let storeroom = household.storeroom()?;
    let records = Records::open(voice.clone(), epoch);
    let exclusions = Rc::<Exclusions>::default();
    let offer: Offer = household.blobs.management(epoch);
    let world = NativeBlobManager(Rc::new(Yard {
        voice: voice.clone(),
        office: NativeOffice::new(&database),
        storeroom,
        calls: Some(reception.calls).into(),
        exclusions: exclusions.clone(),
        known: RefCell::default(),
        allowance: RefCell::default(),
        records: records.clone(),
        database: database.clone(),
        household,
    }));
    let further = [
        refresh(voice.host.clone(), Role::BlobManager, voice.id).boxed_local(),
        records.report().boxed_local(),
        exclusions.follow(database.clone()).boxed_local(),
        await_failure(reception.failure).boxed_local(),
    ];
    let outcome = select(serve(world, offer).boxed_local(), select_all(further)).await;
    database.close();
    match outcome {
        Either::Left((served, _)) => served,
        Either::Right(((ended, ..), _)) => ended,
    }
}

fn begun(
    doors: &Doors,
    household: &Rc<Household>,
    request: &InitializeBlobManagerRequest,
) -> BlobManagerInterface {
    let reception = Reception::open(&household.network);
    let tokens = &reception.tokens;
    let interface = BlobManagerInterface {
        wait_failure: doors.at(tokens.failure),
        halt: doors.at(tokens.halt),
        halt_granules: doors.at(tokens.halt_granules),
        check_exclusion_safety: doors.at(tokens.exclusions),
        get_blocked: doors.at(tokens.counts),
        locality: household.locality.clone(),
        id: request.id,
        epoch: request.epoch,
    };
    let post = Post {
        role: Role::BlobManager,
        id: interface.id,
    };
    post.begin(household);
    let shown = [
        ("recruited.waitFailure", &interface.wait_failure),
        ("recruited.haltBlobManager", &interface.halt),
        ("recruited.haltBlobGranules", &interface.halt_granules),
        (
            "recruited.blobManagerExclCheckReq",
            &interface.check_exclusion_safety,
        ),
    ];
    shown
        .iter()
        .for_each(|(name, stream)| post.show(household.host(), name, stream));
    household.latest_blob_manager.set(Some(request.id));
    household.blob_manager.set(Some(interface.clone()));
    let work = work(household.clone(), reception, interface.clone());
    post.employ(household, work.boxed_local());
    interface
}

fn unoccupied(doors: &Doors, request: &InitializeBlobManagerRequest) -> BlobManagerInterface {
    let reception = Reception::open(&doors.0.network);
    let tokens = &reception.tokens;
    BlobManagerInterface {
        wait_failure: doors.at(tokens.failure),
        halt: doors.at(tokens.halt),
        halt_granules: doors.at(tokens.halt_granules),
        check_exclusion_safety: doors.at(tokens.exclusions),
        get_blocked: doors.at(tokens.counts),
        locality: doors.0.locality.clone(),
        id: request.id,
        epoch: request.epoch,
    }
}

pub fn recruit(doors: &Doors, asked: Asked<InitializeBlobManagerRequest>) {
    let Asked { request, caller } = asked;
    let household = doors.0.clone();
    let seated = household.blob_manager.get();
    let seated = seated.filter(|seated| seated.epoch == request.epoch);
    let is_repeated = household.latest_blob_manager.get() == Some(request.id);
    let interface = match (seated, household.blob_manager.get(), is_repeated) {
        (Some(seated), _, _) => seated,
        (None, None, true) => unoccupied(doors, &request),
        _ => begun(doors, &household, &request),
    };
    household.host().report(
        Event::info(c"BlobManagerReceived")
            .about([request.id.first, request.id.second])
            .detail(c"BlobManagerId", interface.id.abbreviated()),
    );
    caller.answer(Ok(interface));
}
