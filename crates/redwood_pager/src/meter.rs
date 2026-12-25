#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum Count {
    DiskWrite,
    DiskRead,
    RemapFree,
    RemapCopy,
    RemapSkip,
    CacheHit,
    CacheMiss,
    ProbeHit,
    ProbeMiss,
    EvictUnhit,
    EvictFail,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum Access {
    Lookup,
    Hit,
    Miss,
    Write,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Reason(pub u32);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Level(pub u32);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Origin {
    pub reason: Reason,
    pub level: Level,
}

impl Origin {
    pub const METADATA: Self = Self {
        reason: Reason(6),
        level: Level(0),
    };
}

pub trait Meter {
    fn count(&self, count: Count);
    fn observe(&self, access: Access, origin: Origin);
}
