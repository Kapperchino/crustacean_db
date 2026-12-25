use std::collections::BTreeSet;

use bytes::Bytes;
use crustacean_coordination::{codec::Coded, identity::Identity};
use crustacean_core::version::Version;
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Operation},
};

use crate::{
    enrolment::{Readiness, Registration},
    follower::Snapshot,
    followers::Followers,
    key::ConfigKey,
    mutation::{Mutation, Versioned},
    simple::Source,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Push {
    Snapshot,
    Changes,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Role {
    Worker,
    Coordinator,
}

impl Coded for Role {
    fn write(&self, output: &mut Vec<u8>) {
        (*self == Self::Coordinator).write(output);
    }

    fn read(input: &mut Bytes) -> Result<Self, Fault> {
        bool::read(input).map(|coordinator| match coordinator {
            true => Self::Coordinator,
            false => Self::Worker,
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Subscription {
    pub identity: Identity,
    pub classes: BTreeSet<Bytes>,
    pub seen: Version,
    pub role: Role,
}

impl Subscription {
    pub fn covers(&self, key: &ConfigKey) -> bool {
        key.class
            .as_ref()
            .is_none_or(|class| self.classes.contains(class))
    }
}

impl Coded for Subscription {
    fn write(&self, output: &mut Vec<u8>) {
        self.identity.write(output);
        let classes: Vec<Bytes> = self.classes.iter().cloned().collect();
        classes.write(output);
        self.seen.0.write(output);
        self.role.write(output);
    }

    fn read(input: &mut Bytes) -> Result<Self, Fault> {
        Ok(Self {
            identity: Identity::read(input)?,
            classes: Vec::read(input)?.into_iter().collect(),
            seen: Version(i64::read(input)?),
            role: Role::read(input)?,
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Predecessors {
    pub connection: Bytes,
    pub coordinators: u64,
}

impl Coded for Predecessors {
    fn write(&self, output: &mut Vec<u8>) {
        self.connection.write(output);
        self.coordinators.write(output);
    }

    fn read(input: &mut Bytes) -> Result<Self, Fault> {
        Ok(Self {
            connection: Bytes::read(input)?,
            coordinators: u64::read(input)?,
        })
    }
}

pub trait Client: 'static {
    fn address(&self) -> Bytes;
    fn registration(&self) -> Operation<Registration>;
    fn prepare(&self, readiness: &Readiness) -> Operation<()>;
    fn replace(&self, snapshot: &Snapshot, version: Version) -> Operation<()>;
    fn extend(&self, changes: &[Versioned<Mutation>], latest: Version) -> Operation<()>;
    fn death(&self) -> Operation<()>;
}

pub trait Newsroom: 'static {
    type Host: Host;
    type Client: Client;
    type Followers: Followers<Host = Self::Host>;
    type Source: Source<Host = Self::Host>;

    fn host(&self) -> &Self::Host;
    fn count(&self, push: Push);
    fn fresh_identity(&self) -> Identity;
    fn previous_coordinators(&self) -> Operation<Option<Predecessors>>;
    fn followers_of(&self, connection: &Bytes) -> Result<Self::Followers, Fault>;
}
