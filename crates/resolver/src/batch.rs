use std::rc::Rc;

use crustacean_core::{
    conflict::{Claims, Verdict},
    version::Version,
};
use crustacean_runtime::{call::Answer, host::Operation};

use crate::{
    history::StateRecord,
    logs::{LogId, LogLink},
    senders::SenderId,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Order {
    pub sender: SenderId,
    pub previous: Version,
    pub version: Version,
    pub received: Version,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Size {
    pub transactions: usize,
    pub bytes: i64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reporting {
    Silent,
    ConflictingReads,
}

#[derive(Clone, Debug)]
pub struct Transaction<'a> {
    pub claims: Claims<'a>,
    pub reporting: Reporting,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Ruling {
    pub verdict: Verdict,
    pub reporting: Reporting,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Stage {
    Arrived,
    Admitted,
    Ordered,
    Resolved,
}

#[derive(Clone, Debug)]
pub struct Drafted<S, D> {
    pub record: StateRecord<S>,
    pub mutations: i64,
    pub draft: D,
}

pub trait Draft<S> {
    type Reply: 'static;

    fn include(&mut self, record: &StateRecord<S>);
    fn logs(&self) -> Vec<LogId>;
    fn link(&mut self, link: LogLink);
    fn finish(self) -> Self::Reply;
}

pub type Reply<B> = <<B as Batch>::Draft as Draft<<B as Batch>::State>>::Reply;

pub trait Batch: Answer<Rc<Reply<Self>>> + Sized {
    type State: 'static;
    type Draft: Draft<Self::State>;

    fn order(&self) -> Order;
    fn size(&self) -> Size;
    fn asked_at(&self) -> f64;
    fn transaction(&self, index: usize) -> Transaction<'_>;
    fn unlock(&self) -> Option<Operation<()>>;
    fn mark(&self, stage: Stage);
    fn draft(&self, rulings: &[Ruling]) -> Drafted<Self::State, Self::Draft>;
}
