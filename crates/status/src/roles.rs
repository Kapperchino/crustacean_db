use bytes::Bytes;
use crustacean_core::error::ErrorCode;
use crustacean_runtime::{
    codec::Coded,
    coded,
    event::{Event, Reporter, Severity},
    fault::Fault,
};

use crate::{
    counter::Counter,
    json::{Composed, Object},
    reading::{Cause, Fields, Unreadable},
    workload::lag,
};

struct Copied {
    name: &'static str,
    field: &'static str,
}

const fn copied(name: &'static str, field: &'static str) -> Copied {
    Copied { name, field }
}

const LATENCIES: [Copied; 10] = [
    copied("count", "Count"),
    copied("min", "Min"),
    copied("max", "Max"),
    copied("median", "Median"),
    copied("mean", "Mean"),
    copied("p25", "P25"),
    copied("p90", "P90"),
    copied("p95", "P95"),
    copied("p99", "P99"),
    copied("p99.9", "P99.9"),
];

const STORAGE_SPACE: [Copied; 8] = [
    copied("stored_bytes", "BytesStored"),
    copied("kvstore_used_bytes", "KvstoreBytesUsed"),
    copied("kvstore_free_bytes", "KvstoreBytesFree"),
    copied("kvstore_available_bytes", "KvstoreBytesAvailable"),
    copied("kvstore_total_bytes", "KvstoreBytesTotal"),
    copied("kvstore_total_size", "KvstoreSizeTotal"),
    copied("kvstore_total_nodes", "KvstoreNodeTotal"),
    copied("kvstore_inline_keys", "KvstoreInlineKey"),
];

const STORAGE_FLOW: [Copied; 2] = [
    copied("input_bytes", "BytesInput"),
    copied("durable_bytes", "BytesDurable"),
];

const STORAGE_READS: [Copied; 7] = [
    copied("total_queries", "QueryQueue"),
    copied("finished_queries", "FinishedQueries"),
    copied("low_priority_queries", "LowPriorityQueries"),
    copied("bytes_queried", "BytesQueried"),
    copied("keys_queried", "RowsQueried"),
    copied("mutation_bytes", "MutationBytes"),
    copied("mutations", "Mutations"),
];

const STORAGE_FETCHES: [Copied; 2] = [
    copied("fetched_versions", "FetchedVersions"),
    copied("fetches_from_logs", "FetchesFromLogs"),
];

const ROCKSDB: [Copied; 6] = [
    copied("block_cache_hits", "BlockCacheHits"),
    copied("block_cache_misses", "BlockCacheMisses"),
    copied("pending_compaction_bytes", "EstPendCompactBytes"),
    copied("memtable_bytes", "AllMemtablesBytes"),
    copied("sst_reader_bytes", "EstimateSstReaderBytes"),
    copied("block_cache_usage", "BlockCacheUsage"),
];

const ROCKSDB_WRITES: [Copied; 2] = [
    copied("throttled_commits", "CommitDelayed"),
    copied("write_stall_microseconds", "StallMicros"),
];

const LOG_SPACE: [Copied; 8] = [
    copied("kvstore_used_bytes", "KvstoreBytesUsed"),
    copied("kvstore_free_bytes", "KvstoreBytesFree"),
    copied("kvstore_available_bytes", "KvstoreBytesAvailable"),
    copied("kvstore_total_bytes", "KvstoreBytesTotal"),
    copied("queue_disk_used_bytes", "QueueDiskBytesUsed"),
    copied("queue_disk_free_bytes", "QueueDiskBytesFree"),
    copied("queue_disk_available_bytes", "QueueDiskBytesAvailable"),
    copied("queue_disk_total_bytes", "QueueDiskBytesTotal"),
];

fn put_numbers(document: &mut Object, event: &Fields, copies: &[Copied]) -> Result<(), Unreadable> {
    copies.iter().try_for_each(|Copied { name, field }| {
        document.put(name, event.verbatim(field)?);
        Ok(())
    })
}

fn put_counters(
    document: &mut Object,
    event: &Fields,
    copies: &[Copied],
) -> Result<(), Unreadable> {
    copies.iter().try_for_each(|Copied { name, field }| {
        document.put(name, event.counter(field)?.to_object());
        Ok(())
    })
}

fn latencies(event: &Fields) -> Result<Object, Unreadable> {
    let mut document = Object::default();
    put_numbers(&mut document, event, &LATENCIES)?;
    Ok(document)
}

fn bands(event: &Fields) -> Object {
    let mut document = Object::default();
    event.iter().for_each(|field| {
        let band = match field.name.as_ref() {
            [b'B', b'a', b'n', b'd', band @ ..] => Some(band),
            b"Filtered" => Some(b"filtered".as_slice()),
            _ => None,
        };
        if let Some(band) = band {
            document.put(band, Counter::from(&field.value[..]).total);
        }
    });
    document
}

fn put_latencies(document: &mut Object, name: &str, event: &Fields) -> Result<(), Unreadable> {
    if !event.is_empty() {
        document.put(name, latencies(event)?);
    }
    Ok(())
}

fn put_bands(document: &mut Object, name: &str, event: &Fields) {
    if !event.is_empty() {
        document.put(name, bands(event));
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Holder {
    pub address: Bytes,
    pub id: Bytes,
    pub role: Bytes,
}

coded!(Holder { address, id, role });

impl Holder {
    pub fn describe(&self) -> Object {
        Object::default()
            .with("id", &self.id)
            .with("role", &self.role)
    }
}

pub struct Described<T> {
    pub document: Object,
    pub finding: T,
    pub notices: Vec<Event>,
}

fn forgiven(outcome: Result<(), Unreadable>) -> Result<Option<Event>, Unreadable> {
    match outcome {
        Ok(()) => Ok(None),
        Err(unreadable) if unreadable.code() == ErrorCode::ATTRIBUTE_NOT_FOUND => {
            Ok(unreadable.into_notice())
        }
        Err(unreadable) => Err(unreadable),
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct CommitProxy {
    pub latency: Fields,
    pub latency_bands: Fields,
    pub batching_window: Fields,
}

coded!(CommitProxy {
    latency,
    latency_bands,
    batching_window
});

impl CommitProxy {
    pub fn describe(&self, holder: &Holder) -> Result<Described<()>, Unreadable> {
        let mut document = holder.describe();
        let notice = forgiven(self.write(&mut document))?;
        Ok(Described {
            document,
            finding: (),
            notices: notice.into_iter().collect(),
        })
    }

    fn write(&self, document: &mut Object) -> Result<(), Unreadable> {
        put_latencies(document, "commit_latency_statistics", &self.latency)?;
        put_bands(document, "commit_latency_bands", &self.latency_bands);
        put_latencies(
            document,
            "commit_batching_window_size",
            &self.batching_window,
        )
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct GrvProxy {
    pub latency: Fields,
    pub batch_latency: Fields,
    pub latency_bands: Fields,
}

coded!(GrvProxy {
    latency,
    batch_latency,
    latency_bands
});

impl GrvProxy {
    pub fn describe(&self, holder: &Holder) -> Result<Described<()>, Unreadable> {
        let mut document = holder.describe();
        let notice = forgiven(self.write(&mut document))?;
        Ok(Described {
            document,
            finding: (),
            notices: notice.into_iter().collect(),
        })
    }

    fn write(&self, document: &mut Object) -> Result<(), Unreadable> {
        let mut priorities = Object::default();
        put_latencies(&mut priorities, "default", &self.latency)?;
        put_latencies(&mut priorities, "batch", &self.batch_latency)?;
        if !priorities.is_empty() {
            document.put("grv_latency_statistics", priorities);
        }
        put_bands(document, "grv_latency_bands", &self.latency_bands);
        Ok(())
    }
}

pub fn describe_log(holder: &Holder, event: &Fields) -> Result<Described<i64>, Unreadable> {
    let mut document = holder.describe();
    let mut version = 0;
    let notice = forgiven(write_log(&mut document, event, &mut version))?;
    Ok(Described {
        document,
        finding: version,
        notices: notice.into_iter().collect(),
    })
}

fn write_log(document: &mut Object, event: &Fields, version: &mut i64) -> Result<(), Unreadable> {
    put_numbers(document, event, &LOG_SPACE)?;
    put_counters(document, event, &STORAGE_FLOW)?;
    *version = event.number("Version")?;
    document.put("data_version", *version);
    Ok(())
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Purpose {
    Serving,
    Testing,
}

impl Coded for Purpose {
    fn write(&self, output: &mut Vec<u8>) {
        (*self == Self::Testing).write(output);
    }

    fn read(input: &mut Bytes) -> Result<Self, Fault> {
        bool::read(input).map(|testing| match testing {
            true => Self::Testing,
            false => Self::Serving,
        })
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct Storage {
    pub purpose: Purpose,
    pub metadata: Option<Bytes>,
    pub metrics: Fields,
    pub read_latency: Fields,
    pub read_latency_bands: Fields,
    pub busiest_read: Fields,
    pub busiest_write: Fields,
    pub rocksdb: Fields,
}

coded!(Storage {
    purpose,
    metadata,
    metrics,
    read_latency,
    read_latency_bands,
    busiest_read,
    busiest_write,
    rocksdb
});

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Yardstick {
    pub newest_log_version: i64,
    pub unlogged_versions: f64,
    pub versions_per_second: i64,
    pub block_cache_limit: i64,
}

coded!(Yardstick {
    newest_log_version,
    unlogged_versions,
    versions_per_second,
    block_cache_limit
});

impl Yardstick {
    fn lag(&self, reported: i64, version: i64) -> i64 {
        match self.newest_log_version {
            1.. => {
                let behind = self.newest_log_version.wrapping_sub(version) as f64;
                reported.max((behind - self.unlogged_versions) as i64)
            }
            _ => reported,
        }
    }
}

impl Storage {
    pub fn describe(
        &self,
        holder: &Holder,
        yardstick: &Yardstick,
    ) -> Result<Described<Option<f64>>, Unreadable> {
        let mut described = Described {
            document: holder
                .describe()
                .with("tss", self.purpose == Purpose::Testing)
                .with_some("storage_metadata", self.metadata.as_deref().map(Composed)),
            finding: None,
            notices: Vec::new(),
        };
        match self.write(yardstick, &mut described) {
            Ok(()) => Ok(described),
            Err(unreadable) => match unreadable.cause() {
                Cause::Missing(name) => {
                    let missing = Event::new(Severity::Alarm, c"StorageServerStatusJson")
                        .by(Reporter::Nobody)
                        .detail(c"MissingAttribute", name);
                    described.notices.extend(unreadable.into_notice());
                    described.notices.push(missing);
                    Ok(described)
                }
                Cause::Malformed(_) => Err(unreadable),
            },
        }
    }

    fn write(
        &self,
        yardstick: &Yardstick,
        described: &mut Described<Option<f64>>,
    ) -> Result<(), Unreadable> {
        let document = &mut described.document;
        let metrics = &self.metrics;
        put_numbers(document, metrics, &STORAGE_SPACE)?;
        put_counters(document, metrics, &STORAGE_FLOW)?;
        document.put("query_queue_max", metrics.verbatim("QueryQueueMax")?);
        put_counters(document, metrics, &STORAGE_READS)?;
        document.put("local_rate", metrics.verbatim("LocalRate")?);
        put_counters(document, metrics, &STORAGE_FETCHES)?;
        let version: i64 = metrics.number("Version")?;
        let durable: i64 = metrics.number("DurableVersion")?;
        document.put("data_version", version);
        document.put("durable_version", durable);
        let behind = yardstick.lag(metrics.number("VersionLag")?, version);
        put_latencies(document, "read_latency_statistics", &self.read_latency)?;
        put_bands(document, "read_latency_bands", &self.read_latency_bands);
        let per_second = yardstick.versions_per_second;
        document.put("data_lag", lag(behind, per_second));
        document.put(
            "durability_lag",
            lag(version.wrapping_sub(durable), per_second),
        );
        described.finding = Some(behind as f64 / per_second as f64);
        self.write_busiest_read(document)?;
        self.write_busiest_write(document)?;
        self.write_rocksdb(yardstick, document)
    }

    fn write_busiest_read(&self, document: &mut Object) -> Result<(), Unreadable> {
        let event = &self.busiest_read;
        if !event.is_empty() {
            let cost: i64 = event.number("TagCost")?;
            if cost > 0 {
                let busiest = Object::default()
                    .with("tag", event.text("Tag")?)
                    .with("cost", cost)
                    .with("fractional_cost", event.text("FractionalBusyness")?);
                document.put("busiest_read_tag", busiest);
            }
        }
        Ok(())
    }

    fn write_busiest_write(&self, document: &mut Object) -> Result<(), Unreadable> {
        let event = &self.busiest_write;
        if !event.is_empty() {
            let cost: i64 = event.number("TagCost")?;
            if cost > 0 {
                document.put("busiest_write_tag", busiest_write(event, cost)?);
            }
        }
        Ok(())
    }

    fn write_rocksdb(
        &self,
        yardstick: &Yardstick,
        document: &mut Object,
    ) -> Result<(), Unreadable> {
        let event = &self.rocksdb;
        if !event.is_empty() {
            let mut rocksdb = Object::default();
            put_numbers(&mut rocksdb, event, &ROCKSDB)?;
            rocksdb.put("block_cache_limit", yardstick.block_cache_limit);
            put_numbers(&mut rocksdb, event, &ROCKSDB_WRITES)?;
            document.put("rocksdb_metrics", rocksdb);
        }
        Ok(())
    }
}

fn busiest_write(event: &Fields, cost: i64) -> Result<Object, Unreadable> {
    let total = match event.number("TotalCost")? {
        total @ 1_i64.. => Ok(total),
        _ => Err(Unreadable::silent(
            Fault::violated("the costs of all tags are positive").code,
        )),
    }?;
    let busiest = Object::default()
        .with("tag", event.text("Tag")?)
        .with("fractional_cost", cost as f64 / total as f64);
    let elapsed: f64 = event.number("Elapsed")?;
    let rate = (elapsed > 0.0).then(|| Object::default().with("hz", cost as f64 / elapsed));
    Ok(busiest.with_some("estimated_cost", rate))
}
