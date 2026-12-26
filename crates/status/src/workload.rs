use crustacean_runtime::coded;

use crate::{
    counter::Counter,
    json::Object,
    limit::Pace,
    reading::{Fields, Lapse, Unreadable},
};

#[derive(Clone, Debug, PartialEq)]
pub struct Traffic {
    pub grv_proxies: Vec<Fields>,
    pub commit_proxies: Vec<Fields>,
}

coded!(Traffic {
    grv_proxies,
    commit_proxies
});

#[derive(Default)]
pub struct Activity {
    pub operations: Object,
    pub keys: Object,
    pub bytes: Object,
    pub transactions: Object,
    pub tenants: Object,
}

struct Tally<const N: usize>([Counter; N]);

impl<const N: usize> Tally<N> {
    fn of(events: &[Fields], names: [&'static str; N]) -> Result<Self, Unreadable> {
        let mut tally = Self([Counter::default(); N]);
        for event in events {
            tally.add(event, names)?;
        }
        Ok(tally)
    }

    fn add(&mut self, event: &Fields, names: [&'static str; N]) -> Result<(), Unreadable> {
        self.0.iter_mut().zip(names).try_for_each(|(total, name)| {
            let counter = event.counter(name)?;
            *total = [*total, counter].into_iter().sum();
            Ok(())
        })
    }
}

impl Traffic {
    pub fn describe(&self) -> Lapse<Activity> {
        let mut activity = Activity::default();
        let lapse = self.write(&mut activity).err();
        Lapse {
            partial: activity,
            lapse,
        }
    }

    fn write(&self, activity: &mut Activity) -> Result<(), Unreadable> {
        let Tally([started, immediate, default, batch, grv_errors]) = Tally::of(
            &self.grv_proxies,
            [
                "TxnStartOut",
                "TxnSystemPriorityStartOut",
                "TxnDefaultPriorityStartOut",
                "TxnBatchPriorityStartOut",
                "TxnRequestErrors",
            ],
        )?;
        let mut memory_errors = grv_errors;
        let mut totals = Tally([Counter::default(); 6]);
        for event in &self.commit_proxies {
            totals.add(
                event,
                [
                    "Mutations",
                    "MutationBytes",
                    "TxnConflicts",
                    "TxnRejectedForQueuedTooLong",
                    "TxnCommitOutSuccess",
                    "KeyServerLocationOut",
                ],
            )?;
            let mut errors = Tally([memory_errors]);
            errors.add(event, ["KeyServerLocationErrors"])?;
            errors.add(event, ["TxnCommitErrors"])?;
            [memory_errors] = errors.0;
        }
        let Tally(
            [
                mutations,
                written,
                conflicted,
                rejected,
                committed,
                locations,
            ],
        ) = totals;
        activity.operations.put("writes", mutations.to_object());
        activity
            .operations
            .put("location_requests", locations.to_object());
        activity
            .operations
            .put("memory_errors", memory_errors.to_object());
        activity.bytes.put("written", written.to_object());
        activity.transactions = Object::default().with(
            "transactions",
            Object::default()
                .with("conflicted", conflicted.to_object())
                .with("started", started.to_object())
                .with("rejected_for_queued_too_long", rejected.to_object())
                .with("started_immediate_priority", immediate.to_object())
                .with("started_default_priority", default.to_object())
                .with("started_batch_priority", batch.to_object())
                .with("committed", committed.to_object()),
        );
        if let Some(first) = self.commit_proxies.first() {
            activity
                .tenants
                .put("num_tenants", first.number::<u64>("NumTenants")?);
        }
        Ok(())
    }
}

pub fn describe_reads(storage: &[Fields]) -> Lapse<Activity> {
    let mut activity = Activity::default();
    let filled: Vec<Fields> = storage
        .iter()
        .filter(|event| !event.is_empty())
        .cloned()
        .collect();
    let totals = Tally::of(
        &filled,
        [
            "QueryQueue",
            "FinishedQueries",
            "RowsQueried",
            "BytesQueried",
            "LowPriorityQueries",
        ],
    );
    let lapse = totals
        .map(|Tally([requests, reads, keys, bytes, low_priority])| {
            activity
                .operations
                .put("read_requests", requests.to_object());
            activity.operations.put("reads", reads.to_object());
            activity.keys.put("read", keys.to_object());
            activity.bytes.put("read", bytes.to_object());
            activity
                .operations
                .put("low_priority_reads", low_priority.to_object());
        })
        .err();
    Lapse {
        partial: activity,
        lapse,
    }
}

pub fn lag(versions: i64, versions_per_second: i64) -> Object {
    Object::default()
        .with("versions", versions)
        .with("seconds", versions as f64 / versions_per_second as f64)
}

#[derive(Clone, Debug, PartialEq)]
pub struct Rates {
    pub ratekeeper: Fields,
    pub batch: Fields,
    pub versions_per_second: i64,
}

coded!(Rates {
    ratekeeper,
    batch,
    versions_per_second
});

#[derive(Default)]
pub struct Quality {
    pub qos: Object,
    pub data: Object,
}

impl Rates {
    pub fn describe(&self) -> Lapse<Quality> {
        let mut quality = Quality::default();
        let lapse = self.write(&mut quality).err();
        Lapse {
            partial: quality,
            lapse,
        }
    }

    fn put_lag(&self, qos: &mut Object, name: &str, field: &'static str) -> Result<(), Unreadable> {
        let versions = self.ratekeeper.number(field)?;
        qos.put(name, lag(versions, self.versions_per_second));
        Ok(())
    }

    fn write(&self, quality: &mut Quality) -> Result<(), Unreadable> {
        let Quality { qos, data } = quality;
        let ratekeeper = &self.ratekeeper;
        let automatic: i32 = ratekeeper.number("AutoThrottlingEnabled")?;
        let limit: f64 = ratekeeper.number("TPSLimit")?;
        let batch_limit: f64 = self.batch.number("TPSLimit")?;
        let released: f64 = ratekeeper.number("ReleasedTPS")?;
        let batch_released: f64 = ratekeeper.number("ReleasedBatchTPS")?;
        let auto_tags: i32 = ratekeeper.number("TagsAutoThrottled")?;
        let busy_reads: i32 = ratekeeper.number("TagsAutoThrottledBusyRead")?;
        let busy_writes: i32 = ratekeeper.number("TagsAutoThrottledBusyWrite")?;
        let manual_tags: i32 = ratekeeper.number("TagsManuallyThrottled")?;
        let storage_servers: i32 = ratekeeper.number("StorageServers")?;
        let logs: i32 = ratekeeper.number("TLogs")?;
        let storage_space: i64 = ratekeeper.number("WorstFreeSpaceStorageServer")?;
        let log_space: i64 = ratekeeper.number("WorstFreeSpaceTLog")?;
        data.put(
            "total_disk_used_bytes",
            ratekeeper.verbatim("TotalDiskUsageBytes")?,
        );
        if storage_servers > 0 {
            data.put(
                "least_operating_space_bytes_storage_server",
                storage_space.max(0),
            );
            qos.put(
                "worst_queue_bytes_storage_server",
                ratekeeper.verbatim("WorstStorageServerQueue")?,
            );
            qos.put(
                "limiting_queue_bytes_storage_server",
                ratekeeper.verbatim("LimitingStorageServerQueue")?,
            );
            self.put_lag(
                qos,
                "worst_data_lag_storage_server",
                "WorstStorageServerVersionLag",
            )?;
            self.put_lag(
                qos,
                "limiting_data_lag_storage_server",
                "LimitingStorageServerVersionLag",
            )?;
            self.put_lag(
                qos,
                "worst_durability_lag_storage_server",
                "WorstStorageServerDurabilityLag",
            )?;
            self.put_lag(
                qos,
                "limiting_durability_lag_storage_server",
                "LimitingStorageServerDurabilityLag",
            )?;
        }
        if logs > 0 {
            data.put("least_operating_space_bytes_log_server", log_space.max(0));
            qos.put(
                "worst_queue_bytes_log_server",
                ratekeeper.verbatim("WorstTLogQueue")?,
            );
        }
        qos.put("transactions_per_second_limit", limit);
        qos.put("batch_transactions_per_second_limit", batch_limit);
        qos.put("released_transactions_per_second", released);
        qos.put("batch_released_transactions_per_second", batch_released);
        let auto_throttled = Object::default()
            .with("count", auto_tags)
            .with("busy_read", busy_reads)
            .with("busy_write", busy_writes)
            .with("recommended_only", i32::from(automatic == 0));
        let throttled = Object::default()
            .with("auto", auto_throttled)
            .with("manual", Object::default().with("count", manual_tags));
        qos.put("throttled_tags", throttled);
        let limited = Pace { released, limit }.limited_by(ratekeeper)?;
        if !limited.is_empty() {
            qos.put("performance_limited_by", limited);
        }
        let limited = Pace {
            released,
            limit: batch_limit,
        }
        .limited_by(&self.batch)?;
        if !limited.is_empty() {
            qos.put("batch_performance_limited_by", limited);
        }
        Ok(())
    }
}

pub fn hit_rate(processes: &[Fields]) -> Result<f64, Unreadable> {
    let mut hits = 0.0;
    let mut misses = 0.0;
    for process in processes {
        let hit: i64 = process.number("CacheHits")?;
        let missed: i64 = process.number("CacheMisses")?;
        let elapsed: f64 = process.number("Elapsed")?;
        hits += hit as f64 / elapsed;
        misses += missed as f64 / elapsed;
    }
    Ok(match misses == 0.0 {
        true => 1.0,
        false => hits / (hits + misses),
    })
}
