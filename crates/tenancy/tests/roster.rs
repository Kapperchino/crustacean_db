mod shelf;

use std::{cell::Cell, rc::Rc};

use bytes::Bytes;
use crustacean_backup::database::{Database, Dialect};
use crustacean_core::tuple;
use crustacean_runtime::{fault::Fault, host::Hosted};
use crustacean_tenancy::{
    entry::{Latch, TenantEntry},
    roster::{Census, Mode, Roster},
    stored::storable,
};
use futures::FutureExt;
use shelf::{Draft, Fate, Shelf, text};

#[derive(Clone)]
struct Town {
    fate: Fate,
    shelf: Shelf,
    mode: Rc<Cell<Mode>>,
}

impl Hosted for Town {
    type Host = Fate;

    fn host(&self) -> &Fate {
        &self.fate
    }
}

impl Database for Town {
    type Transaction = Draft;

    fn begin(&self, _dialect: Dialect) -> Draft {
        self.shelf.draft(&self.fate)
    }

    fn discard_unbound(&self, _dialect: Dialect) {}
}

impl Census for Town {
    type Database = Self;

    fn database(&self) -> &Self {
        self
    }
    fn mode(&self) -> Mode {
        self.mode.get()
    }
    fn most_tenants(&self) -> usize {
        10
    }
}

fn entry(id: i64, name: &'static str) -> TenantEntry {
    TenantEntry {
        id,
        name: text(name),
        latch: Latch::Unlocked,
        holder: None,
        group: None,
        revision: 0,
    }
}

impl Town {
    fn with(mode: Mode, entries: &[TenantEntry]) -> Self {
        let town = Self {
            fate: Fate::default(),
            shelf: Shelf::default(),
            mode: Rc::new(Cell::new(mode)),
        };
        entries.iter().for_each(|entry| town.settle(entry));
        town
    }

    fn settle(&self, entry: &TenantEntry) {
        let key = [b"\xff/tenant/map/".as_slice(), &entry.id.to_be_bytes()].concat();
        self.shelf.put(&key, storable(entry));
    }

    fn open(&self) -> Roster<Self> {
        Roster::open(self.clone())
            .now_or_never()
            .expect("nothing is waited for")
            .expect("the tenants are readable")
    }
}

fn name(roster: &Roster<Town>, id: i64) -> Result<Option<Bytes>, Fault> {
    let found = roster
        .find(id)
        .now_or_never()
        .expect("nothing is waited for");
    found.map(|found| found.map(|entry| entry.name))
}

#[test]
fn every_tenant_is_known_after_opening() {
    let town = Town::with(Mode::Enabled, &[entry(1, "one"), entry(2, "two")]);
    let roster = town.open();
    town.fate.events();
    assert_eq!(name(&roster, 1), Ok(Some(text("one"))));
    assert_eq!(name(&roster, 2), Ok(Some(text("two"))));
    assert!(town.fate.events().is_empty());
}

#[test]
fn a_tenant_created_later_is_looked_up_once() {
    let town = Town::with(Mode::Enabled, &[]);
    let roster = town.open();
    town.settle(&entry(3, "three"));
    town.fate.events();
    assert_eq!(name(&roster, 3), Ok(Some(text("three"))));
    let looked_up = town.fate.events();
    assert!(looked_up.contains(&"TenantEntryCacheGetByIdRefresh".to_string()));
    assert_eq!(name(&roster, 3), Ok(Some(text("three"))));
    assert!(town.fate.events().is_empty());
}

#[test]
fn a_cluster_without_tenants_is_not_asked() {
    let town = Town::with(Mode::Disabled, &[]);
    let roster = town.open();
    town.settle(&entry(3, "three"));
    town.fate.events();
    assert_eq!(name(&roster, 3), Ok(None));
    assert!(town.fate.events().is_empty());
}

#[test]
fn a_cluster_that_had_tenants_is_asked_although_they_are_disabled() {
    let town = Town::with(Mode::Disabled, &[]);
    town.shelf.put(b"\xff/tenant/lastId", tuple::of_integer(3));
    let roster = town.open();
    town.settle(&entry(3, "three"));
    assert_eq!(name(&roster, 3), Ok(Some(text("three"))));
}
