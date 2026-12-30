use crustacean_core::protocol::Row;

use crate::{codes, domain::Flag, table};

codes!(StoreKind: u32 => {
    SsdBtreeV1 = 0,
    Memory = 1,
    SsdBtreeV2 = 2,
    SsdRedwoodV1 = 3,
    MemoryRadixTree = 4,
    SsdRocksDbV1 = 5,
    SsdShardedRocksDb = 6,
    Absent = 7,
    Undecided = 8,
});

table!(StoreType = 6560359 => { kind: StoreKind });

codes!(LogFormat: u32 => {
    Unset = 0,
    V2 = 2,
    V3 = 3,
    V4 = 4,
    V5 = 5,
    V6 = 6,
    V7 = 7,
});

table!(streamed LogVersion => { format: LogFormat });

codes!(SpillKind: u32 => {
    Unset = 0,
    Value = 1,
    Reference = 2,
});

table!(SpillType => { kind: SpillKind });

codes!(EncryptionKind: u32 => {
    Disabled = 0,
    DomainAware = 1,
    ClusterAware = 2,
});

table!(EncryptionMode => { kind: EncryptionKind });

table!(RawConfiguration => { rows: Vec<Row> });

table!(SealOptions = 3152016 => { configurable: Flag });
