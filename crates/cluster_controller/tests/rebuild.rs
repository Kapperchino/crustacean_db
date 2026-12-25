#[path = "bench/mod.rs"]
mod bench;
#[path = "bench/yard.rs"]
mod yard;

use std::{
    cell::{Cell, RefCell},
    collections::VecDeque,
    rc::Rc,
};

use bench::Bench;
use bytes::Bytes;
use crustacean_backup::database::Row;
use crustacean_cluster_controller::{
    founding::Mandate,
    muster::{Domicile, Muster},
    rebuild::{Amendment, Forbearance, Rebuild, Workshop},
    recollection::{Annals, Bounds, Recollection, Regions, Vantage},
    regent::{Audience, Petition, Reading, Subject, Throne, Whereabouts},
};
use crustacean_core::{
    key::KeyRange,
    tag::{Locality, Tag},
    version::Version,
};
use crustacean_runtime::{
    fault::Fault,
    host::{Operation, Setting},
    promise::Promise,
};
use futures::{
    FutureExt,
    future::{pending, ready},
};
use yard::{Site, Work};

#[derive(Clone)]
struct Shop {
    host: Bench,
    amendments: Rc<RefCell<VecDeque<Amendment>>>,
    placed: Promise<()>,
    recruitments: Rc<Cell<usize>>,
    waits: Rc<RefCell<Vec<f64>>>,
    concluded: Rc<Cell<usize>>,
    activated: Promise<()>,
    held: Rc<RefCell<Vec<Work>>>,
}

fn done() -> Operation<()> {
    ready(Ok(())).boxed_local()
}

struct Blank(Bench);

impl Annals for Blank {
    type Host = Bench;

    fn host(&self) -> &Bench {
        &self.0
    }

    fn regions(&self) -> Regions {
        Regions {
            primary: Locality(0),
            secondary: Locality(1),
        }
    }

    fn committed(&self) -> Version {
        Version(5)
    }

    fn observe(&self, _vantage: Vantage) {}

    fn relocation(&self) -> Operation<()> {
        pending().boxed_local()
    }

    fn open(&self) -> Result<(), Fault> {
        Ok(())
    }

    fn read(&self, _key: &'static [u8]) -> Operation<Option<Bytes>> {
        ready(Ok(None)).boxed_local()
    }

    fn scan(&self, _range: &KeyRange) -> Operation<Vec<Row>> {
        ready(Ok(Vec::new())).boxed_local()
    }

    fn elapsed(&self) -> f64 {
        0.0
    }

    fn end(&self) -> Version {
        Version(9)
    }

    fn gap(&self) -> i64 {
        1
    }

    fn settle(&self, _bounds: Bounds) {}

    fn configure(&self) -> Operation<()> {
        done()
    }

    fn populate(&self, _domiciles: &[Domicile]) {}

    fn mandate(&self) -> Result<Mandate, Fault> {
        Ok(Mandate::Ordinary)
    }

    fn list(&self, _tags: &[Tag]) {}

    fn enter_metacluster(&self) -> Operation<()> {
        done()
    }

    fn conclude(&self) {}
}

struct Declaring {
    activated: Promise<()>,
    _held: Rc<RefCell<Vec<Work>>>,
}

impl Throne for Declaring {
    fn activation(&self) -> Operation<()> {
        self.activated.promised().boxed_local()
    }

    fn ascend(&self) -> Result<(), Fault> {
        Ok(())
    }

    fn version_request(&self) -> Operation<Reading> {
        pending().boxed_local()
    }

    fn epoch_end(&self) -> Version {
        Version(9)
    }

    fn answer_version(&self, _audience: Audience) {}

    fn commit_request(&self) -> Operation<()> {
        done()
    }

    fn petition(&self) -> Option<Petition> {
        Petition::new(1, Version(9), Version(9), &[])
    }

    fn subject(&self, _mutation: usize) -> Subject {
        Subject::Configuration
    }

    fn declare(&self) {}

    fn location_request(&self, _whereabouts: Whereabouts) -> Operation<()> {
        pending().boxed_local()
    }

    fn ignore_location(&self, _whereabouts: Whereabouts) {}

    fn failure(&self) -> Operation<()> {
        pending().boxed_local()
    }
}

impl Workshop for Shop {
    type Host = Bench;
    type Yard = Site;
    type Throne = Declaring;
    type Annals = Blank;

    fn host(&self) -> &Bench {
        &self.host
    }

    fn begin(&self) -> Result<(), Fault> {
        Ok(())
    }

    fn popped(&self) -> Operation<()> {
        done()
    }

    fn recollection(&self) -> Recollection<Blank> {
        Recollection {
            annals: Rc::new(Blank(self.host.clone())),
        }
    }

    fn adopt(&self) -> Result<(), Fault> {
        Ok(())
    }

    fn muster(&self) -> Muster<Site> {
        self.recruitments.set(self.recruitments.get() + 1);
        let yard = Site {
            placed: self.placed.clone(),
            work: self.held.clone(),
            ..Site::on(self.host.clone())
        };
        Muster {
            yard,
            seeding_delay: 0.0,
        }
    }

    fn throne(&self, seconds: f64) -> Declaring {
        self.waits.borrow_mut().push(seconds);
        Declaring {
            activated: self.activated.clone(),
            _held: self.held.clone(),
        }
    }

    fn amend(&self) -> Result<Amendment, Fault> {
        let next = self.amendments.borrow_mut().pop_front();
        if self.amendments.borrow().is_empty() {
            self.placed.settle(Ok(()));
        }
        Ok(next.expect("an emergency was declared"))
    }

    fn conclude(&self) -> Result<(), Fault> {
        self.concluded.set(self.concluded.get() + 1);
        Ok(())
    }
}

fn shop(amendments: &[Amendment]) -> Shop {
    Shop {
        host: Bench::seeded(1, Setting::Simulated).resting(1),
        amendments: Rc::new(RefCell::new(amendments.to_vec().into())),
        placed: Promise::default(),
        recruitments: Rc::default(),
        waits: Rc::default(),
        concluded: Rc::default(),
        activated: Promise::default(),
        held: Rc::default(),
    }
}

fn rebuild(shop: &Shop) -> Rebuild<Shop> {
    Rebuild {
        workshop: shop.clone(),
        forbearance: Forbearance {
            seconds: 1.0,
            growth: 1.5,
            ceiling: 2.0,
        },
    }
}

#[test]
fn only_a_material_emergency_restarts_recruitment_and_patience_grows_to_a_limit() {
    let shop = shop(&[
        Amendment::Immaterial,
        Amendment::Material,
        Amendment::Immaterial,
    ]);
    shop.activated.settle(Ok(()));
    assert_eq!(rebuild(&shop).run().now_or_never(), Some(Ok(())));
    assert_eq!(shop.recruitments.get(), 2);
    assert_eq!(shop.concluded.get(), 1);
    assert_eq!(*shop.waits.borrow(), [1.0, 1.5, 2.0, 2.0]);
}

#[test]
fn a_cancelled_rebuild_releases_its_recruits_and_its_throne() {
    let shop = shop(&[]);
    let mut rebuilding = rebuild(&shop).run().boxed_local();
    assert_eq!((&mut rebuilding).now_or_never(), None);
    assert!(Rc::strong_count(&shop.held) > 2);
    drop(rebuilding);
    assert_eq!(Rc::strong_count(&shop.held), 1);
}
