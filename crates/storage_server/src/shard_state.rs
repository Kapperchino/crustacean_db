#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum Tenure {
    Unassigned,
    Readable,
    Adding,
    AddedButUnread,
    MovingIn,
    MovedButUnread,
    MovedIn,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum ShardState {
    NotAssigned,
    Adding,
    ReadWritePending,
    ReadWrite,
    MovingIn,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum Mention {
    Omitted,
    Named,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(C)]
pub struct Description {
    pub state: ShardState,
    pub movement: Mention,
}

impl Tenure {
    pub fn describe(self) -> Description {
        let state = match self {
            Self::Unassigned => ShardState::NotAssigned,
            Self::Readable | Self::MovedIn => ShardState::ReadWrite,
            Self::Adding => ShardState::Adding,
            Self::AddedButUnread | Self::MovedButUnread => ShardState::ReadWritePending,
            Self::MovingIn => ShardState::MovingIn,
        };
        let movement = match self {
            Self::MovingIn => Mention::Named,
            _ => Mention::Omitted,
        };
        Description { state, movement }
    }

    fn settled(self) -> Option<Self> {
        matches!(self, Self::Unassigned | Self::Readable).then_some(self)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(C)]
pub struct Neighbour {
    pub tenure: Tenure,
    pub shard: u64,
    pub desired_shard: u64,
    pub version: i64,
}

const INVALID_VERSION: i64 = -1;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Union {
    Impossible,
    Possible,
}

impl Neighbour {
    pub fn union(self, next: Self) -> Union {
        let is_known = self.version != INVALID_VERSION && next.version != INVALID_VERSION;
        let is_same_shard = (self.shard, self.desired_shard) == (next.shard, next.desired_shard);
        let is_same_tenure =
            self.tenure.settled().is_some() && self.tenure.settled() == next.tenure.settled();
        match is_known && is_same_shard && is_same_tenure {
            true => Union::Possible,
            false => Union::Impossible,
        }
    }
}
