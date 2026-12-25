use bytes::Bytes;
use crustacean_exported::exported;
use crustacean_wire::{greeting::ProtocolVersion, uid::Uid};
use crustacean_worker::{
    identity::{keep_cluster_id, process_id, read_id},
    priority::{ControllerPriority, Eligibility},
    software::{Running, SoftwareVersion, checked, compatible, record},
};
use futures::TryFutureExt;

use crate::{
    flow::{Delivery, RawCompletion},
    host::FlowHost,
    memory::{Items, flagged},
    worker::{DataFolder, RawText, RawUid, Texts, owned, required},
};

const HOST: FlowHost = FlowHost { id: [0; 2] };

struct Fetched(Vec<u8>);

impl Delivery for Fetched {
    fn deliver(self, completion: &RawCompletion) -> u64 {
        Bytes::from(self.0).deliver(completion)
    }
}

impl From<Uid> for Fetched {
    fn from(id: Uid) -> Self {
        Self(id.to_bytes().to_vec())
    }
}

impl From<SoftwareVersion> for Fetched {
    fn from(version: SoftwareVersion) -> Self {
        let versions = [version.newest, version.last_run, version.lowest_compatible];
        Self(versions.map(u64::to_le_bytes).concat())
    }
}

#[exported]
pub extern "C-unwind" fn crustacean_worker_process_id(
    folder: RawText,
    completion: RawCompletion,
) -> u64 {
    completion.run_holding(
        process_id(HOST, DataFolder::at(&folder))
            .map_ok(|identity| (Fetched::from(identity.id), identity.held)),
    )
}

#[exported]
pub extern "C-unwind" fn crustacean_worker_keep_cluster_id(
    folder: RawText,
    protocol: u64,
    id: RawUid,
    completion: RawCompletion,
) -> u64 {
    completion.run(keep_cluster_id(
        HOST,
        DataFolder::at(&folder),
        ProtocolVersion(protocol),
        id.into(),
    ))
}

#[exported]
pub extern "C-unwind" fn crustacean_worker_read_id(contents: RawText, id: &mut RawUid) {
    *id = required(read_id(&HOST, unsafe { contents.to_bytes() })).into();
}

#[repr(C)]
pub struct RawPriority {
    readable: i32,
    class_fitness: u8,
    excluded: u8,
    data_center_fitness: u8,
}

impl From<Option<ControllerPriority>> for RawPriority {
    fn from(priority: Option<ControllerPriority>) -> Self {
        priority.map_or(
            Self {
                readable: 0,
                class_fitness: 0,
                excluded: 0,
                data_center_fitness: 0,
            },
            |priority| Self {
                readable: 1,
                class_fitness: priority.class_fitness,
                excluded: u8::from(priority.eligibility == Eligibility::Excluded),
                data_center_fitness: priority.data_center_fitness,
            },
        )
    }
}

#[exported]
pub extern "C-unwind" fn crustacean_worker_read_priority(
    path: RawText,
    contents: RawText,
) -> RawPriority {
    let contents = unsafe { contents.to_bytes() };
    required(ControllerPriority::read(&HOST, &owned(&path), contents)).into()
}

#[exported]
pub extern "C-unwind" fn crustacean_worker_write_priority(raw: RawPriority, contents: Texts) {
    let priority = ControllerPriority {
        class_fitness: raw.class_fitness,
        eligibility: flagged(
            i32::from(raw.excluded),
            Eligibility::Excluded,
            Eligibility::Included,
        ),
        data_center_fitness: raw.data_center_fitness,
    };
    contents.extend([Items::from(priority.encoded().as_slice())]);
}

#[exported]
pub extern "C-unwind" fn crustacean_worker_compatible(
    folder: RawText,
    current: u64,
    completion: RawCompletion,
) -> u64 {
    let folder = DataFolder::at(&folder);
    completion.run(async move {
        compatible(&HOST, &folder, ProtocolVersion(current))
            .await
            .map(Fetched::from)
    })
}

#[repr(C)]
pub struct RawVersions {
    newest: u64,
    last_run: u64,
    lowest_compatible: u64,
}

#[exported]
pub extern "C-unwind" fn crustacean_worker_record_version(
    folder: RawText,
    writer: u64,
    versions: RawVersions,
    completion: RawCompletion,
) -> u64 {
    let folder = DataFolder::at(&folder);
    let version = SoftwareVersion {
        newest: versions.newest,
        last_run: versions.last_run,
        lowest_compatible: versions.lowest_compatible,
    };
    completion.run(async move { record(&HOST, &folder, ProtocolVersion(writer), version).await })
}

#[exported]
pub extern "C-unwind" fn crustacean_worker_check_version(
    folder: RawText,
    process: RawUid,
    current: u64,
    lowest_compatible: u64,
    completion: RawCompletion,
) -> u64 {
    let running = Running {
        current: ProtocolVersion(current),
        lowest_compatible: ProtocolVersion(lowest_compatible),
    };
    completion.run(checked(
        HOST,
        DataFolder::at(&folder),
        process.into(),
        running,
    ))
}
