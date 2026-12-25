use std::{cmp::max, ffi::CStr};

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[repr(transparent)]
pub struct Urgency(pub i32);

impl Urgency {
    pub const NONE: Self = Self(-1);

    pub fn level(self) -> usize {
        assert!(self.0 > 0 && self.0 < 1000, "an urgency has a level");
        self.0 as usize / 100
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Motive {
    Invalid,
    RecoverMove,
    RebalanceUnderutilizedTeam,
    RebalanceOverutilizedTeam,
    RebalanceReadOverutilizedTeam,
    RebalanceReadUnderutilizedTeam,
    PerpetualWiggle,
    TeamHealthy,
    TeamContainsUndesiredServer,
    TeamRedundant,
    MergeShard,
    PopulateRegion,
    TeamUnhealthy,
    TeamTwoLeft,
    TeamOneLeft,
    TeamFailed,
    TeamNoneLeft,
    SplitShard,
    EnforceMoveOutOfPhysicalShard,
    RebalanceStorageQueue,
}

impl Motive {
    pub const ALL: [Self; 20] = [
        Self::Invalid,
        Self::RecoverMove,
        Self::RebalanceUnderutilizedTeam,
        Self::RebalanceOverutilizedTeam,
        Self::RebalanceReadOverutilizedTeam,
        Self::RebalanceReadUnderutilizedTeam,
        Self::PerpetualWiggle,
        Self::TeamHealthy,
        Self::TeamContainsUndesiredServer,
        Self::TeamRedundant,
        Self::MergeShard,
        Self::PopulateRegion,
        Self::TeamUnhealthy,
        Self::TeamTwoLeft,
        Self::TeamOneLeft,
        Self::TeamFailed,
        Self::TeamNoneLeft,
        Self::SplitShard,
        Self::EnforceMoveOutOfPhysicalShard,
        Self::RebalanceStorageQueue,
    ];

    pub fn appetite(self) -> Appetite {
        match self {
            Self::RebalanceUnderutilizedTeam
            | Self::RebalanceOverutilizedTeam
            | Self::RebalanceReadOverutilizedTeam
            | Self::RebalanceReadUnderutilizedTeam
            | Self::SplitShard
            | Self::TeamRedundant
            | Self::RebalanceStorageQueue => Appetite::NewServers,
            _ => Appetite::CompleteSources,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Appetite {
    CompleteSources,
    NewServers,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Cause {
    Other,
    RebalanceDisk,
    RebalanceRead,
    RebalanceWrite,
    MergeShard,
    SizeSplit,
    WriteSplit,
    TenantSplit,
}

impl Cause {
    pub const ALL: [Self; 8] = [
        Self::Other,
        Self::RebalanceDisk,
        Self::RebalanceRead,
        Self::RebalanceWrite,
        Self::MergeShard,
        Self::SizeSplit,
        Self::WriteSplit,
        Self::TenantSplit,
    ];

    pub fn name(self) -> &'static str {
        match self {
            Self::Other => "Other",
            Self::RebalanceDisk => "RebalanceDisk",
            Self::RebalanceRead => "RebalanceRead",
            Self::RebalanceWrite => "RebalanceWrite",
            Self::MergeShard => "MergeShard",
            Self::SizeSplit => "SizeSplit",
            Self::WriteSplit => "WriteSplit",
            Self::TenantSplit => "TenantSplit",
        }
    }

    pub fn counter(self) -> &'static CStr {
        match self {
            Self::Other => c"OtherPQSD",
            Self::RebalanceDisk => c"RebalanceDiskPQSD",
            Self::RebalanceRead => c"RebalanceReadPQSD",
            Self::RebalanceWrite => c"RebalanceWritePQSD",
            Self::MergeShard => c"MergeShardPQSD",
            Self::SizeSplit => c"SizeSplitPQSD",
            Self::WriteSplit => c"WriteSplitPQSD",
            Self::TenantSplit => c"TenantSplitPQSD",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Aspect {
    Health,
    Boundary,
    Neither,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Condition {
    Unhealthy,
    Wiggling,
    Steady,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Claims {
    pub health: Urgency,
    pub boundary: Urgency,
}

impl Claims {
    pub fn strongest(self) -> Urgency {
        max(self.health, self.boundary)
    }
}

#[derive(Clone, Debug)]
pub struct Priorities([Urgency; Motive::ALL.len()]);

impl Priorities {
    pub fn new(urgencies: [Urgency; Motive::ALL.len()]) -> Option<Self> {
        let mut ascending = urgencies;
        ascending.sort();
        ascending
            .windows(2)
            .all(|pair| pair[0] < pair[1])
            .then_some(Self(urgencies))
    }

    pub fn urgency(&self, motive: Motive) -> Urgency {
        self.0[motive as usize]
    }

    pub fn motive(&self, urgency: Urgency) -> Option<Motive> {
        Motive::ALL
            .into_iter()
            .find(|motive| self.urgency(*motive) == urgency)
    }

    pub fn aspect(&self, urgency: Urgency) -> Aspect {
        match self.motive(urgency) {
            Some(Motive::SplitShard | Motive::MergeShard) => Aspect::Boundary,
            Some(
                Motive::PopulateRegion
                | Motive::TeamUnhealthy
                | Motive::TeamTwoLeft
                | Motive::TeamOneLeft
                | Motive::TeamNoneLeft
                | Motive::TeamRedundant
                | Motive::TeamHealthy
                | Motive::TeamContainsUndesiredServer
                | Motive::PerpetualWiggle,
            ) => Aspect::Health,
            _ => Aspect::Neither,
        }
    }

    pub fn condition(&self, health: Urgency) -> Condition {
        match self.motive(health) {
            Some(
                Motive::PopulateRegion
                | Motive::TeamUnhealthy
                | Motive::TeamTwoLeft
                | Motive::TeamOneLeft
                | Motive::TeamNoneLeft
                | Motive::TeamRedundant,
            ) => Condition::Unhealthy,
            Some(Motive::PerpetualWiggle) => Condition::Wiggling,
            _ => Condition::Steady,
        }
    }

    pub fn claims(&self, urgency: Urgency) -> Claims {
        let none = Claims {
            health: Urgency::NONE,
            boundary: Urgency::NONE,
        };
        match self.aspect(urgency) {
            Aspect::Health => Claims {
                health: urgency,
                ..none
            },
            Aspect::Boundary => Claims {
                boundary: urgency,
                ..none
            },
            Aspect::Neither => none,
        }
    }
}
