use crate::{
    json::Object,
    reading::{Fields, Lapse, Unreadable},
};

pub fn describe_manifest(manager: &Fields) -> Lapse<Object> {
    let mut document = Object::default();
    let lapse = [
        ("last_manifest_dump_ts", "LastManifestDumpTs"),
        ("last_manifest_seq_no", "LastManifestSeqNo"),
        ("last_manifest_epoch", "Epoch"),
        ("last_manifest_size_in_bytes", "ManifestSizeInBytes"),
    ]
    .into_iter()
    .try_for_each(|(name, field)| {
        manager
            .number::<u64>(field)
            .map(|value| document.put(name, value))
    })
    .err();
    Lapse {
        partial: document,
        lapse,
    }
}

#[derive(Default)]
pub struct Workers {
    pub document: Object,
    pub ranges: i32,
}

impl Workers {
    fn add(&mut self, worker: &Fields) -> Result<(), Unreadable> {
        let ranges: i32 = worker.number("NumRangesAssigned")?;
        self.ranges = self.ranges.wrapping_add(ranges);
        let counter = |name| worker.counter(name).map(|counter| counter.to_object());
        let description = Object::default()
            .with("number_of_key_ranges", ranges)
            .with("put_requests", counter("S3PutReqs")?)
            .with("get_requests", counter("S3GetReqs")?)
            .with("delete_requests", counter("S3DeleteReqs")?)
            .with(
                "bytes_buffered",
                worker.number::<i64>("MutationBytesBuffered")?,
            )
            .with("compression_bytes_raw", counter("CompressionBytesRaw")?)
            .with("compression_bytes_final", counter("CompressionBytesFinal")?);
        self.document.put(worker.text("ID")?, description);
        Ok(())
    }
}

pub fn describe_workers(workers: &[Fields]) -> Lapse<Workers> {
    let mut described = Workers::default();
    let lapse = workers
        .iter()
        .try_for_each(|worker| described.add(worker))
        .err();
    Lapse {
        partial: described,
        lapse,
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;

    use super::*;
    use crate::reading::Field;

    fn worker(ranges: &str) -> Fields {
        [
            ("ID", "w"),
            ("NumRangesAssigned", ranges),
            ("S3PutReqs", "1 2 3"),
            ("S3GetReqs", "1 2 3"),
            ("S3DeleteReqs", "1 2 3"),
            ("MutationBytesBuffered", "7"),
            ("CompressionBytesRaw", "1 2 3"),
            ("CompressionBytesFinal", "1 2 3"),
        ]
        .into_iter()
        .map(|(name, value)| Field {
            name: Bytes::copy_from_slice(name.as_bytes()),
            value: Bytes::copy_from_slice(value.as_bytes()),
        })
        .collect()
    }

    #[test]
    fn an_unreadable_worker_ends_the_description() {
        let Lapse { partial, lapse } = describe_workers(&[worker("4"), worker("5")]);
        assert_eq!((partial.ranges, lapse.is_none()), (9, true));
        let Lapse { partial, lapse } = describe_workers(&[worker("4"), worker("x"), worker("5")]);
        assert_eq!((partial.ranges, lapse.is_none()), (4, false));
        assert!(!partial.document.is_empty());
    }
}
