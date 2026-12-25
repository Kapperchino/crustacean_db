use std::{
    cell::{Cell, RefCell},
    collections::VecDeque,
    rc::Rc,
};

use crustacean_runtime::{
    eventual::{Eventual, Settler},
    fault::Fault,
};

use crate::faults;

#[derive(Clone, Copy, Default, PartialEq, Eq)]
enum Breaking {
    #[default]
    Idle,
    Underway,
}

#[derive(Default)]
struct Breakage {
    broken: RefCell<VecDeque<Settler<()>>>,
    breaking: Cell<Breaking>,
}

impl Breakage {
    fn add(&self, pass: Settler<()>) {
        self.broken.borrow_mut().push_back(pass);
        if let Breaking::Idle = self.breaking.replace(Breaking::Underway) {
            while let Some(pass) = self.next() {
                pass.settle(Err(faults::BROKEN_PROMISE));
            }
            self.breaking.set(Breaking::Idle);
        }
    }

    fn next(&self) -> Option<Settler<()>> {
        self.broken.borrow_mut().pop_front()
    }
}

pub struct Gate {
    latest: RefCell<Settler<()>>,
    breakage: Rc<Breakage>,
}

pub struct Entry {
    previous: Eventual<()>,
    pass: Pass,
}

pub struct Pass {
    turn: Settler<()>,
    breakage: Rc<Breakage>,
}

impl Default for Gate {
    fn default() -> Self {
        let open = Settler::default();
        open.settle(Ok(()));
        Self {
            latest: RefCell::new(open),
            breakage: Rc::default(),
        }
    }
}

impl Gate {
    pub fn is_busy(&self) -> bool {
        !matches!(self.latest.borrow().eventual().outcome(), Some(Ok(())))
    }

    pub fn enter(&self) -> Entry {
        let turn = Settler::default();
        let previous = self.latest.replace(turn.clone());
        Entry {
            previous: previous.eventual(),
            pass: Pass {
                turn,
                breakage: self.breakage.clone(),
            },
        }
    }

    pub fn quiet(&self) -> Eventual<()> {
        match self.is_busy() {
            false => Eventual::ready(()),
            true => {
                let entry = self.enter();
                Eventual::launch(async move {
                    entry.pass().await?.release();
                    Ok(())
                })
            }
        }
    }
}

impl Entry {
    pub async fn pass(self) -> Result<Pass, Fault> {
        self.previous.await?;
        Ok(self.pass)
    }
}

impl Pass {
    pub fn release(self) {
        self.turn.settle(Ok(()));
    }
}

impl Drop for Pass {
    fn drop(&mut self) {
        if !self.turn.is_settled() {
            self.breakage.add(self.turn.clone());
        }
    }
}
