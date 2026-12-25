use crustacean_runtime::{
    event::{Event, Reporter},
    fault::Fault,
    host::Host,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
#[repr(u32)]
pub enum Engine {
    BTreeV1 = 0,
    Memory = 1,
    BTreeV2 = 2,
    Redwood = 3,
    RadixTree = 4,
    RocksDb = 5,
    ShardedRocksDb = 6,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Footprint {
    File,
    Directory,
}

impl Engine {
    pub const DISCOVERED: [Self; 7] = [
        Self::BTreeV1,
        Self::BTreeV2,
        Self::Memory,
        Self::Redwood,
        Self::RadixTree,
        Self::RocksDb,
        Self::ShardedRocksDb,
    ];

    pub fn recognized(host: &impl Host, code: u32) -> Result<Self, Fault> {
        Self::DISCOVERED
            .into_iter()
            .find(|engine| *engine as u32 == code)
            .ok_or_else(|| {
                let unknown = match code {
                    7 => "none",
                    _ => "unknown",
                };
                host.report(
                    Event::error(c"UnknownStoreType")
                        .by(Reporter::Nobody)
                        .detail(c"StoreType", unknown),
                );
                Fault::violated("a stored engine is known")
            })
    }

    pub fn suffix(self) -> &'static str {
        match self {
            Self::BTreeV1 => ".fdb",
            Self::BTreeV2 => ".sqlite",
            Self::Memory => "-0.fdq",
            Self::RadixTree => "-0.fdr",
            Self::Redwood => ".redwood-v1",
            Self::RocksDb => ".rocksdb",
            Self::ShardedRocksDb => ".shardedrocksdb",
        }
    }

    pub fn name(self) -> &'static str {
        match self {
            Self::BTreeV1 => "ssd-1",
            Self::BTreeV2 => "ssd-2",
            Self::Redwood => "ssd-redwood-1",
            Self::RocksDb => "ssd-rocksdb-v1",
            Self::ShardedRocksDb => "ssd-sharded-rocksdb",
            Self::Memory => "memory",
            Self::RadixTree => "memory-radixtree-beta",
        }
    }

    pub fn footprint(self) -> Footprint {
        match self {
            Self::RocksDb | Self::ShardedRocksDb => Footprint::Directory,
            _ => Footprint::File,
        }
    }

    pub fn ending(self) -> &'static str {
        match self {
            Self::Memory | Self::RadixTree => "-",
            _ => self.suffix(),
        }
    }

    pub fn companions(self) -> &'static [&'static str] {
        match self {
            Self::BTreeV1 => &[".fdb-wal"],
            Self::BTreeV2 => &[".sqlite-wal"],
            Self::Memory => &["1.fdq"],
            Self::RadixTree => &["1.fdr"],
            Self::Redwood => &["0.pagerlog", "1.pagerlog"],
            Self::RocksDb | Self::ShardedRocksDb => &["/CURRENT", "/IDENTITY"],
        }
    }
}
