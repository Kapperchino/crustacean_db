use std::rc::Rc;

use bytes::Bytes;
use crustacean_backup::{
    container::{describing::describe, restoring::find_restorable},
    file::{
        depot::{Consistency, Depth, Wanted},
        restoring::{
            moving::Moving,
            request::{Patience, RestoreRequest, restore},
            submission::{After, Before, Contents, RestoreSubmission, Snapshots},
            watching::Reporting,
        },
        submission::Place,
    },
    uid::Uid as OfficialId,
};
use crustacean_blob::{container::Zstd, migration::Logs};
use crustacean_core::{error::ErrorCode, key::KeyRange, version::Version};
use crustacean_granules::{
    depot::Connection,
    manifest::Archive,
    migrating::{
        Assignment, Halt, LogShelf, LogSpan, Portioned, Post as MigratorPost, Question,
        Unsupported, migrate,
    },
};
use crustacean_management::office::Office;
use crustacean_native_backup::{depot::NativeDepot, shelves::NativeShelf, storeroom::Storeroom};
use crustacean_native_database::{
    database::NativeDatabase,
    office::NativeOffice,
    proxies::Generation,
    trail::Trail,
    transaction::NativeTransaction,
    versions::{Terms, Urgency},
};
use crustacean_native_network::service::{Asked, Inbox};
use crustacean_runtime::{
    event::Event,
    fault::Fault,
    host::{Host, Hosted, Operation},
};
use crustacean_shard_movement::{identity::Id, placement::Placement};
use crustacean_wire::{
    interface::{
        blob_manager::BlobMigratorInterface, common::Void,
        recruitment::InitializeBlobMigratorRequest, storage::StorageServerInterface,
    },
    reply::ReplyPromise,
};
use crustacean_worker::role::Role;
use futures::{
    FutureExt, TryFutureExt,
    future::{Either, select},
};

use crate::{
    blob_manager::peers::official,
    doors::Doors,
    employment::{Post, await_failure, refresh},
    granule_depot::NativeOpener,
    household::Household,
    storage::joining::joined,
    voice::Voice,
};

use self::calls::{Calls, NativeReply, Reception};

pub mod calls;

const NOWHERE: Version = Version(-1);

struct Yard {
    voice: Voice,
    database: NativeDatabase,
    office: NativeOffice,
    storeroom: Storeroom,
    calls: Calls,
    failure: std::cell::RefCell<Option<Inbox<ReplyPromise<Void>>>>,
    storage: StorageServerInterface,
    address: String,
    logs: std::cell::RefCell<Option<NativeShelf>>,
}

#[derive(Clone)]
pub struct NativeMigrator(Rc<Yard>);

impl Hosted for NativeMigrator {
    type Host = Voice;

    fn host(&self) -> &Voice {
        &self.0.voice
    }
}

impl Zstd for NativeMigrator {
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

fn ranges(portions: &[Portioned]) -> Vec<KeyRange> {
    let ranges = portions.iter().map(|portion| portion.range.clone());
    ranges.collect()
}

impl LogShelf for NativeMigrator {
    fn latest_folder(&self, base: &Bytes) -> Operation<Option<Bytes>> {
        let listed = self.0.storeroom.clone().containers(place(base));
        async move { Ok(listed.await?.pop().map(Bytes::from)) }.boxed_local()
    }
}

impl MigratorPost for NativeMigrator {
    type Database = NativeDatabase;
    type Office = NativeOffice;
    type Opener = NativeOpener;
    type Reply = NativeReply;

    fn id(&self) -> OfficialId {
        official(self.0.voice.id)
    }

    fn database(&self) -> &NativeDatabase {
        &self.0.database
    }

    fn office(&self) -> &NativeOffice {
        &self.0.office
    }

    fn address(&self) -> String {
        self.0.address.clone()
    }

    fn explain(&self, fault: Fault) -> String {
        fault.code.description().to_owned()
    }

    fn answer_health_checks(&self) -> Operation<()> {
        let failure = self.0.failure.take();
        async move { await_failure(failure.ok_or(Fault::INTERNAL)?).await }.boxed_local()
    }

    fn next_halt(&self) -> Operation<Halt<NativeReply>> {
        self.0.calls.next_halt()
    }

    fn next_question(&self) -> Operation<Question<NativeReply>> {
        let voice = self.0.voice.clone();
        self.0.calls.next_question(move || voice.now())
    }

    fn next_unsupported(&self) -> Operation<Unsupported<NativeReply>> {
        self.0.calls.next_unsupported()
    }

    fn join_storage(&self) -> Operation<()> {
        let Yard {
            voice,
            database,
            storage,
            ..
        } = &*self.0;
        joined(voice, database, storage).map_ok(drop).boxed_local()
    }

    fn ownership(&self) -> Bytes {
        let id = self.0.storage.id;
        Placement::settled(vec![Id([id.first, id.second])], Id::NONE).encode_located()
    }

    fn raw_read_version(&self, _transaction: &NativeTransaction) -> Operation<Version> {
        let terms = Terms::new(Urgency::Immediate, Generation::Regular, 0);
        let asked = self
            .0
            .database
            .ask_version(terms, Vec::new(), Trail::default());
        async move { Ok(asked.await?.version) }.boxed_local()
    }

    fn describe_logs(&self, folder: &Bytes) -> Operation<LogSpan> {
        let shelf = self.0.storeroom.shelf(&place(folder));
        let desk = self.0.clone();
        async move {
            let shelf = shelf?;
            desk.logs.replace(Some(shelf.clone()));
            let described = describe(&shelf, Depth::Deep, NOWHERE).await?;
            Ok(LogSpan {
                first: described.logs.map(|logs| logs.begin),
                end: described.logs.map(|logs| logs.contiguous_end),
            })
        }
        .boxed_local()
    }

    fn covers(&self, logs: Logs, portions: &[Portioned]) -> Operation<bool> {
        let (shelf, ranges) = (self.0.logs.borrow().clone(), ranges(portions));
        async move {
            let wanted = Wanted {
                version: logs.last,
                begin: logs.first,
                ranges: &ranges,
                consistency: Consistency::LogsOnly,
            };
            let shelf = shelf.ok_or(Fault::INTERNAL)?;
            Ok(find_restorable(&shelf, &wanted).await?.is_some())
        }
        .boxed_local()
    }

    fn replay(
        &self,
        tag: &str,
        folder: &Bytes,
        portions: &[Portioned],
        target: Version,
    ) -> Operation<Version> {
        let Yard {
            voice,
            database,
            storeroom,
            office,
            ..
        } = &*self.0;
        let request = RestoreRequest {
            submission: RestoreSubmission {
                job: office.unique_id(),
                tag: Bytes::copy_from_slice(tag.as_bytes()),
                place: place(folder),
                ranges: ranges(portions),
                version: target,
                begin: NOWHERE,
                moving: Moving {
                    removed: Bytes::new(),
                    added: Bytes::new(),
                },
                contents: Contents::LogsOnly,
                snapshots: Snapshots::Consistent,
                before: Before::Lock,
                after: After::Unlock,
            },
            begins: portions.iter().map(|portion| portion.since).collect(),
            patience: Patience::UntilDone,
            reporting: Reporting::Spoken,
            calendar: None,
        };
        let shop = NativeDepot::open(voice.host.clone(), storeroom.clone());
        let database = database.clone();
        async move { restore(&shop, &database, request).await }.boxed_local()
    }
}

struct Seat(Rc<Household>);

impl Drop for Seat {
    fn drop(&mut self) {
        self.0.blob_migrator.set(None);
    }
}

async fn work(household: Rc<Household>, reception: Reception) -> Result<(), Fault> {
    let _seat = Seat(household.clone());
    let Reception {
        interface,
        storage,
        failure,
        calls,
    } = reception;
    let voice = Voice {
        host: household.host().clone(),
        id: interface.id,
    };
    voice.host.report(
        Event::info(c"StartBlobMigrator")
            .about([interface.id.first, interface.id.second])
            .detail(c"Interface", interface.id.abbreviated()),
    );
    let database =
        NativeDatabase::open_for_server(&household.network, household.cluster_file.clone())?;
    let storeroom = household.storeroom()?;
    let station = household.network.station();
    let settings = household.blobs.migration();
    let connection = Connection::at(
        NativeOpener(storeroom.clone()),
        &settings.manifests.location,
    )?;
    let post = NativeMigrator(Rc::new(Yard {
        address: station.place(&interface.halt).contact.primary.to_string(),
        office: NativeOffice::new(&database),
        voice: voice.clone(),
        database: database.clone(),
        storeroom,
        calls,
        failure: Some(failure).into(),
        storage,
        logs: None.into(),
    }));
    let archive = Archive {
        host: post.clone(),
        database: database.clone(),
        connection: Rc::new(connection),
        knobs: settings.manifests,
    };
    let assignment = Assignment {
        post,
        rhythm: settings.rhythm,
        logs: settings.logs,
        archive,
    };
    let working = migrate(assignment).boxed_local();
    let refreshed = refresh(voice.host.clone(), Role::BlobMigrator, voice.id).boxed_local();
    let outcome = select(working, refreshed).await;
    database.close();
    match outcome {
        Either::Left((served, _)) => served,
        Either::Right((ended, _)) => ended,
    }
}

fn begun(
    doors: &Doors,
    household: &Rc<Household>,
    request: &InitializeBlobMigratorRequest,
) -> BlobMigratorInterface {
    let reception = Reception::open(doors, request.id);
    let interface = reception.interface.clone();
    let post = Post {
        role: Role::BlobMigrator,
        id: interface.id,
    };
    post.begin(household);
    post.show(
        household.host(),
        "recruited.haltBlobMigrator",
        &interface.halt,
    );
    post.show(
        household.host(),
        "recruited.waitFailure",
        &interface.wait_failure,
    );
    household.blob_migrator.set(Some(interface.clone()));
    let work = work(household.clone(), reception);
    post.employ(household, work.boxed_local());
    interface
}

pub fn recruit(doors: &Doors, asked: Asked<InitializeBlobMigratorRequest>) {
    let Asked { request, caller } = asked;
    let household = doors.0.clone();
    let seated = household.blob_migrator.get();
    let interface = seated.unwrap_or_else(|| begun(doors, &household, &request));
    let received = Event::info(c"BlobMigrator_InitRequest")
        .about([request.id.first, request.id.second])
        .detail(c"BlobMigratorId", interface.id.abbreviated());
    household.host().report(received);
    caller.answer(Ok(interface));
}
