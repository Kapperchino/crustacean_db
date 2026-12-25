use std::collections::BTreeSet;

use bytes::Bytes;

use crate::archive::Enrolment;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Gate {
    Shut,
    Open,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Welcome {
    Extended,
    Withdrawn,
}

#[derive(Clone, Debug)]
pub struct Registrar {
    members: usize,
    registered: BTreeSet<Bytes>,
    active: BTreeSet<Bytes>,
    answered: BTreeSet<Bytes>,
    strangers: BTreeSet<Bytes>,
    welcome: Welcome,
    gate: Gate,
}

impl Registrar {
    pub fn new(members: usize) -> Self {
        Self {
            members,
            registered: BTreeSet::new(),
            active: BTreeSet::new(),
            answered: BTreeSet::new(),
            strangers: BTreeSet::new(),
            welcome: Welcome::Extended,
            gate: Gate::Shut,
        }
    }

    pub fn gate(&self) -> Gate {
        self.gate
    }

    pub fn welcome(&self) -> Welcome {
        self.welcome
    }

    pub fn is_active(&self, address: &Bytes) -> bool {
        self.active.contains(address)
    }

    pub fn is_stranger(&self, address: &Bytes) -> bool {
        self.strangers.contains(address)
    }

    pub fn is_established(&self) -> bool {
        self.registered.len() >= self.majority()
    }

    pub fn admit(&mut self, address: &Bytes, enrolment: Enrolment) {
        self.retire(address);
        match enrolment {
            Enrolment::Registered => {
                self.registered.insert(address.clone());
                self.active.insert(address.clone());
                self.welcome = Welcome::Withdrawn;
            }
            Enrolment::Unregistered if self.has_room() || self.needs_strangers() => {
                self.active.insert(address.clone());
                self.strangers.insert(address.clone());
                self.open_for(self.active.len().max(self.strangers.len()));
            }
            Enrolment::Unregistered => self.welcome = Welcome::Withdrawn,
        }
        self.answered.insert(address.clone());
    }

    pub fn depart(&mut self, address: &Bytes) {
        self.answered.remove(address);
        self.retire(address);
    }

    pub fn recognise(&mut self, readers: Vec<Bytes>) {
        match self.gate {
            Gate::Open => {}
            Gate::Shut => {
                self.active.extend(readers);
                self.open_for(self.active.len());
                self.withdraw_if_open();
            }
        }
    }

    fn majority(&self) -> usize {
        self.members / 2 + 1
    }

    fn has_room(&self) -> bool {
        self.active.len() < self.majority() && self.welcome == Welcome::Extended
    }

    fn needs_strangers(&self) -> bool {
        let outstanding = self.members as i64 - self.answered.len() as i64;
        let missing = self.majority() as i64 - self.active.len() as i64;
        self.strangers.len() < self.members / 2 && outstanding <= missing
    }

    fn open_for(&mut self, supporters: usize) {
        if supporters >= self.majority() {
            self.gate = Gate::Open;
        }
    }

    fn withdraw_if_open(&mut self) {
        if self.gate == Gate::Open {
            self.welcome = Welcome::Withdrawn;
        }
    }

    fn retire(&mut self, address: &Bytes) {
        if self.active.remove(address) && self.strangers.remove(address) {
            self.welcome = Welcome::Extended;
            self.gate = Gate::Shut;
        }
    }
}
