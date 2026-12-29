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
}
