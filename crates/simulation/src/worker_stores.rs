use crustacean_exported::exported;
use crustacean_log::generation::SpillType;
use crustacean_runtime::fault::Fault;
use crustacean_worker::{
    disk_store::{Component, DiskStore, log_queue},
    engine::Engine,
    log_options::{LogOptions, LogVersion},
};

use crate::{
    host::FlowHost,
    memory::Collector,
    worker::{DataFolder, RawText, RawUid, Texts, raw, required},
};

const HOST: FlowHost = FlowHost { id: [0; 2] };

#[derive(Clone, Copy)]
#[repr(C)]
pub struct RawLogOptions {
    version: u32,
    spill: u32,
}

impl RawLogOptions {
    const NONE: Self = Self {
        version: 0,
        spill: 0,
    };
}

impl From<LogOptions> for RawLogOptions {
    fn from(options: LogOptions) -> Self {
        Self {
            version: options.version as u32,
            spill: options.spill.map_or(0, |spill| spill as u32),
        }
    }
}

impl TryFrom<RawLogOptions> for LogOptions {
    type Error = Fault;

    fn try_from(raw: RawLogOptions) -> Result<Self, Fault> {
        Ok(Self {
            version: LogVersion::try_from(raw.version)?,
            spill: match raw.spill {
                0 => None,
                spill => Some(SpillType::try_from(spill)?),
            },
        })
    }
}

#[repr(C)]
pub struct RawStore {
    component: i32,
    engine: u32,
    id: RawUid,
    file: RawText,
    queue: RawText,
    options: RawLogOptions,
}

#[exported]
pub extern "C-unwind" fn crustacean_worker_stores(folder: RawText, found: Collector<RawStore>) {
    required(DiskStore::discovered(&HOST, &DataFolder::at(&folder)))
        .iter()
        .for_each(|store| {
            let queue = store.log_queue();
            let (component, options) = match store.component {
                Component::Storage => (0, RawLogOptions::NONE),
                Component::TestingStorage => (1, RawLogOptions::NONE),
                Component::Log(options) => (2, options.into()),
                Component::BlobWorker => (3, RawLogOptions::NONE),
            };
            found.extend([RawStore {
                component,
                engine: store.engine as u32,
                id: store.id.into(),
                file: raw(&store.file),
                queue: raw(&queue),
                options,
            }]);
        });
}

#[exported]
pub extern "C-unwind" fn crustacean_worker_store_ids(
    folder: RawText,
    all: i32,
    found: Collector<RawUid>,
) {
    let folder = DataFolder::at(&folder);
    let stores = required(DiskStore::discovered(&HOST, &folder));
    let selected = match all {
        0 => stores
            .into_iter()
            .filter(|store| store.is_complete(&folder))
            .collect(),
        _ => stores,
    };
    found.extend(selected.into_iter().map(|store| store.id.into()));
}

type RawEngine = u32;

fn store_file(component: Component, engine: RawEngine, id: RawUid) -> Result<String, Fault> {
    Engine::recognized(&HOST, engine).map(|engine| component.file(engine, id.into()))
}

#[exported]
pub extern "C-unwind" fn crustacean_worker_store_file(
    component: i32,
    engine: RawEngine,
    id: RawUid,
    name: Texts,
) {
    let component = match component {
        0 => Component::Storage,
        1 => Component::TestingStorage,
        _ => Component::BlobWorker,
    };
    name.extend([raw(&required(store_file(component, engine, id)))]);
}

#[exported]
pub extern "C-unwind" fn crustacean_worker_log_file(
    options: RawLogOptions,
    engine: RawEngine,
    id: RawUid,
    name: Texts,
) {
    let component = Component::Log(required(options.try_into()));
    name.extend([raw(&required(store_file(component, engine, id)))]);
}

#[exported]
pub extern "C-unwind" fn crustacean_worker_log_queue(
    options: RawLogOptions,
    id: RawUid,
    name: Texts,
) {
    name.extend([raw(&log_queue(required(options.try_into()), id.into()))]);
}

#[exported]
pub extern "C-unwind" fn crustacean_worker_queue_version(options: RawLogOptions) -> u32 {
    u32::from(required::<LogOptions>(options.try_into()).checksum().code())
}

#[exported]
pub extern "C-unwind" fn crustacean_worker_log_server(options: RawLogOptions) -> i32 {
    required(required::<LogOptions>(options.try_into()).server()) as i32
}
