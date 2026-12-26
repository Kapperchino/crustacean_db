use bytes::Bytes;
use crustacean_exported::exported;
use crustacean_native_client::{
    granules::{
        Chunk, Directory, Extent, Listed, Lister, Listing, Reader, Request, granule_ranges,
        list_granules, read_granules,
    },
    journey::Shard,
};
use crustacean_runtime::{
    codec::Coded,
    fault::Fault,
    host::{Hosted, Operation},
};
use futures::TryFutureExt;

use crate::{
    correspondence::{telling, told},
    desk::{RawDesk, Seat},
    flow::{Outcome, RawCompletion, RawOperation, finished, started},
    host::FlowHost,
    management::Text,
    memory::{Collector, Items, collected, flagged},
};

unsafe extern "C-unwind" {
    fn crustacean_directory_drop(desk: *mut RawDesk);
    fn crustacean_directory_count_request(desk: *mut RawDesk);
    fn crustacean_directory_count_answer(desk: *mut RawDesk);
    fn crustacean_directory_changed(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_directory_ask(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_directory_listed(desk: *mut RawDesk, listed: Collector<Items<u8>>);
    fn crustacean_directory_keep(
        desk: *mut RawDesk,
        granule: usize,
        begin: Items<u8>,
        end: Items<u8>,
    );

    fn crustacean_lister_drop(desk: *mut RawDesk);
    fn crustacean_lister_tenant_ready(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_lister_locate(
        desk: *mut RawDesk,
        begin: Items<u8>,
        end: Items<u8>,
        limit: i32,
    ) -> *mut RawOperation;

    fn crustacean_reader_drop(desk: *mut RawDesk);
    fn crustacean_reader_version(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_reader_adopt_version(desk: *mut RawDesk, version: i64);
    fn crustacean_reader_tenant_ready(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_reader_tenant_prefix(desk: *mut RawDesk, prefix: Collector<Items<u8>>);
    fn crustacean_reader_locate(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_reader_refuse_mapping(desk: *mut RawDesk);
    fn crustacean_reader_select_worker(desk: *mut RawDesk, granule: usize) -> Outcome;
    fn crustacean_reader_calm(desk: *mut RawDesk) -> i32;
    fn crustacean_reader_count_workers(desk: *mut RawDesk) -> usize;
    fn crustacean_reader_mistake_worker(desk: *mut RawDesk, worker: usize);
    fn crustacean_reader_ask(
        desk: *mut RawDesk,
        begin: Items<u8>,
        end: Items<u8>,
    ) -> *mut RawOperation;
    fn crustacean_reader_worker_failed(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_reader_gather(desk: *mut RawDesk, chunk: usize, superseded: usize);
    fn crustacean_reader_conclude(desk: *mut RawDesk, elapsed: f64);
}

fn perhaps(operation: *mut RawOperation) -> Option<Operation<()>> {
    (!operation.is_null()).then(|| finished(operation))
}

#[derive(Clone)]
struct FlowDirectory(Seat);

impl Hosted for FlowDirectory {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.0.host
    }
}

impl Directory for FlowDirectory {
    fn count_request(&self) {
        unsafe { crustacean_directory_count_request(self.0.raw()) };
    }

    fn count_answer(&self) {
        unsafe { crustacean_directory_count_answer(self.0.raw()) };
    }

    fn proxies_changed(&self) -> Operation<()> {
        finished(unsafe { crustacean_directory_changed(self.0.raw()) })
    }

    fn ask(&self) -> Operation<()> {
        finished(unsafe { crustacean_directory_ask(self.0.raw()) })
    }

    fn listed(&self) -> Listed {
        let read = |listed| unsafe { crustacean_directory_listed(self.0.raw(), listed) };
        let listed: Vec<Text> = collected(read);
        listed
            .into_iter()
            .next()
            .and_then(|Text(listed)| Listed::decoded(listed).ok())
            .expect("an answer lists granules")
    }

    fn keep(&self, granule: usize, Shard { begin, end }: &Shard) {
        let (begin, end) = (begin[..].into(), end[..].into());
        unsafe { crustacean_directory_keep(self.0.raw(), granule, begin, end) };
    }
}

#[derive(Clone)]
struct FlowLister(Seat);

impl Hosted for FlowLister {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.0.host
    }
}

impl Lister for FlowLister {
    fn tenant_ready(&self) -> Option<Operation<()>> {
        perhaps(unsafe { crustacean_lister_tenant_ready(self.0.raw()) })
    }

    fn locate(&self, Shard { begin, end }: &Shard, limit: i32) -> Operation<Listed> {
        let (begin, end) = (begin[..].into(), end[..].into());
        told(unsafe { crustacean_lister_locate(self.0.raw(), begin, end, limit) })
    }
}

#[derive(Clone)]
struct FlowReader(Seat);

impl Hosted for FlowReader {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.0.host
    }
}

impl Reader for FlowReader {
    fn read_version(&self) -> Operation<i64> {
        let version = started(unsafe { crustacean_reader_version(self.0.raw()) });
        Box::pin(version.map_ok(|version| version as i64))
    }

    fn adopt_version(&self, version: i64) {
        unsafe { crustacean_reader_adopt_version(self.0.raw(), version) };
    }

    fn tenant_ready(&self) -> Option<Operation<()>> {
        perhaps(unsafe { crustacean_reader_tenant_ready(self.0.raw()) })
    }

    fn tenant_prefix(&self) -> Option<Bytes> {
        let read = |prefix| unsafe { crustacean_reader_tenant_prefix(self.0.raw(), prefix) };
        let prefix: Vec<Text> = collected(read);
        prefix.into_iter().next().map(|Text(prefix)| prefix)
    }

    fn locate(&self) -> Operation<Listed> {
        told(unsafe { crustacean_reader_locate(self.0.raw()) })
    }

    fn refuse_mapping(&self) {
        unsafe { crustacean_reader_refuse_mapping(self.0.raw()) };
    }

    fn select_worker(&self, granule: usize) -> Result<(), Fault> {
        unsafe { crustacean_reader_select_worker(self.0.raw(), granule) }.finished()
    }

    fn is_calm(&self) -> bool {
        unsafe { crustacean_reader_calm(self.0.raw()) != 0 }
    }

    fn count_workers(&self) -> usize {
        unsafe { crustacean_reader_count_workers(self.0.raw()) }
    }

    fn mistake_worker(&self, worker: usize) {
        unsafe { crustacean_reader_mistake_worker(self.0.raw(), worker) };
    }

    fn ask(&self, Shard { begin, end }: &Shard) -> Operation<Vec<Chunk>> {
        told(unsafe { crustacean_reader_ask(self.0.raw(), begin[..].into(), end[..].into()) })
    }

    fn worker_failed(&self) -> Operation<()> {
        finished(unsafe { crustacean_reader_worker_failed(self.0.raw()) })
    }

    fn gather(&self, chunk: usize, superseded: usize) {
        unsafe { crustacean_reader_gather(self.0.raw(), chunk, superseded) };
    }

    fn conclude(&self, elapsed: f64) {
        unsafe { crustacean_reader_conclude(self.0.raw(), elapsed) };
    }
}

#[repr(C)]
pub struct RawKeys {
    begin: Items<u8>,
    end: Items<u8>,
}

impl RawKeys {
    unsafe fn to_shard(&self) -> Shard {
        Shard {
            begin: unsafe { self.begin.to_bytes() },
            end: unsafe { self.end.to_bytes() },
        }
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_granules_list(
    desk: *mut RawDesk,
    keys: RawKeys,
    listing: Listing,
    completion: RawCompletion,
) -> u64 {
    let directory = FlowDirectory(Seat::taken(desk, crustacean_directory_drop));
    completion.run(list_granules(
        directory,
        unsafe { keys.to_shard() },
        listing,
    ))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_granules_ranges(
    desk: *mut RawDesk,
    keys: RawKeys,
    limit: i32,
    completion: RawCompletion,
) -> u64 {
    let lister = FlowLister(Seat::taken(desk, crustacean_lister_drop));
    let ranges = granule_ranges(lister, unsafe { keys.to_shard() }, limit);
    completion.run(ranges.map_ok(telling))
}

#[repr(C)]
pub struct RawReading {
    keys: RawKeys,
    has_version: i32,
    version: i64,
    summarizes: i32,
    most_chunks: usize,
    most_granules: usize,
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_granules_read(
    desk: *mut RawDesk,
    reading: RawReading,
    completion: RawCompletion,
) -> u64 {
    let reader = FlowReader(Seat::taken(desk, crustacean_reader_drop));
    let extent = flagged(
        reading.summarizes,
        Extent::Summaries(reading.most_chunks),
        Extent::Everything,
    );
    let request = Request {
        keys: unsafe { reading.keys.to_shard() },
        version: (reading.has_version != 0).then_some(reading.version),
        extent,
        most_granules: reading.most_granules,
    };
    completion.run(read_granules(reader, request))
}
