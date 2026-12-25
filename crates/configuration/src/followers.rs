use bytes::Bytes;
use crustacean_core::version::Version;
use crustacean_runtime::host::{Host, Operation};

use crate::{
    follower::{Contents, Rollforward, Standing, Wanted},
    mutation::{Annotation, Changes, Mutation, Versioned},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Errand {
    Repair,
    Update,
    Survey,
}

pub trait Party: 'static {
    fn changes(&self, wanted: Wanted) -> Operation<Changes>;
    fn contents(&self, until: Version) -> Operation<Contents>;
}

pub trait Followers: 'static {
    type Host: Host;
    type Party: Party;

    fn host(&self) -> &Self::Host;
    fn count(&self) -> usize;
    fn address(&self, member: usize) -> Bytes;
    fn standing(&self, member: usize) -> Operation<Standing>;
    fn roll_forward(&self, member: usize, request: &Rollforward) -> Operation<()>;
    fn compact(&self, member: usize, version: Version) -> Operation<()>;
    fn gather(&self, readers: &[usize], errand: Errand) -> Operation<Self::Party>;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Origin {
    CurrentCoordinators,
    PreviousCoordinators,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Reading {
    pub contents: Contents,
    pub committed: Version,
    pub live: Version,
    pub readers: Vec<Bytes>,
    pub origin: Origin,
}

pub struct News<'a> {
    pub mutations: &'a [Versioned<Mutation>],
    pub annotations: &'a [Versioned<Annotation>],
    pub committed: Version,
}

pub trait Listener: 'static {
    fn adopt(&self, reading: Reading);
    fn extend(&self, news: News<'_>, readers: Vec<Bytes>);
    fn confirm(&self, readers: Vec<Bytes>);
    fn compact(&self, version: Version);
}
