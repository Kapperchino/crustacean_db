mod bench;

use std::{
    cell::{Cell, RefCell},
    collections::VecDeque,
    rc::Rc,
};

use bench::Bench;
use crustacean_cluster_controller::rebuild::{Amendment, Forbearance, Rebuild, Workshop};
use crustacean_runtime::{
    fault::Fault,
    host::{Operation, Setting},
};
use futures::{
    FutureExt,
    future::{pending, ready},
};

#[derive(Clone)]
struct Yard {
    host: Bench,
    amendments: Rc<RefCell<VecDeque<Amendment>>>,
    recruitments: Rc<Cell<usize>>,
    waits: Rc<RefCell<Vec<f64>>>,
    concluded: Rc<Cell<usize>>,
}

fn done() -> Operation<()> {
    ready(Ok(())).boxed_local()
}

impl Workshop for Yard {
    type Host = Bench;

    fn host(&self) -> &Bench {
        &self.host
    }

    fn begin(&self) -> Result<(), Fault> {
        Ok(())
    }

    fn popped(&self) -> Operation<()> {
        done()
    }

    fn read_system(&self) -> Operation<()> {
        done()
    }

    fn adopt(&self) -> Result<(), Fault> {
        Ok(())
    }

    fn recruit(&self) -> Result<(), Fault> {
        self.recruitments.set(self.recruitments.get() + 1);
        Ok(())
    }

    fn recruits(&self) -> Operation<()> {
        match self.amendments.borrow().is_empty() {
            true => done(),
            false => pending().boxed_local(),
        }
    }

    fn emergency(&self, seconds: f64) -> Operation<()> {
        self.waits.borrow_mut().push(seconds);
        done()
    }

    fn amend(&self) -> Result<Amendment, Fault> {
        let next = self.amendments.borrow_mut().pop_front();
        Ok(next.expect("an emergency was declared"))
    }

    fn conclude(&self) -> Result<(), Fault> {
        self.concluded.set(self.concluded.get() + 1);
        Ok(())
    }
}

#[test]
fn only_a_material_emergency_restarts_recruitment_and_patience_grows_to_a_limit() {
    let yard = Yard {
        host: Bench::seeded(1, Setting::Simulated).resting(1),
        amendments: Rc::new(RefCell::new(
            [
                Amendment::Immaterial,
                Amendment::Material,
                Amendment::Immaterial,
            ]
            .into(),
        )),
        recruitments: Rc::default(),
        waits: Rc::default(),
        concluded: Rc::default(),
    };
    let rebuild = Rebuild {
        workshop: yard.clone(),
        forbearance: Forbearance {
            seconds: 1.0,
            growth: 1.5,
            ceiling: 2.0,
        },
    };
    assert_eq!(rebuild.run().now_or_never(), Some(Ok(())));
    assert_eq!(yard.recruitments.get(), 2);
    assert_eq!(yard.concluded.get(), 1);
    assert_eq!(*yard.waits.borrow(), [1.0, 1.5, 2.0, 2.0]);
}
