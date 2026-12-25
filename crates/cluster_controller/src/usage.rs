use std::collections::BTreeMap;

use crate::{locality::Label, worker::Worker};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Employment {
    Unrecorded,
    Idle,
    Employed(i32),
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Usage<'a>(BTreeMap<Label<'a>, i32>);

impl<'a> Usage<'a> {
    pub fn of(&self, process: Label) -> i32 {
        self.0.get(&process).copied().unwrap_or(0)
    }

    pub fn employment(&self, process: Label) -> Employment {
        match self.0.get(&process) {
            None => Employment::Unrecorded,
            Some(0) => Employment::Idle,
            Some(roles) => Employment::Employed(*roles),
        }
    }

    pub fn add(&mut self, process: Label<'a>, roles: i32) {
        *self.0.entry(process).or_default() += roles;
    }

    pub fn amplify(&mut self, factor: i32) {
        self.0.values_mut().for_each(|roles| *roles *= factor);
    }

    pub fn employ(&mut self, workers: &[&Worker<'a>]) {
        workers
            .iter()
            .for_each(|worker| self.add(worker.process, 1));
    }
}

impl<'a> FromIterator<Label<'a>> for Usage<'a> {
    fn from_iter<I: IntoIterator<Item = Label<'a>>>(processes: I) -> Self {
        let mut usage = Self::default();
        processes
            .into_iter()
            .for_each(|process| usage.add(process, 1));
        usage
    }
}
