use std::{mem::replace, rc::Rc};

use crate::{assertion::asserting, eventual::Eventual, fault::Fault};

pub trait Farewell<T = ()> {
    fn part(&self, outcome: Result<T, Fault>) -> Result<T, Fault>;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Stage {
    Serving,
    Over,
}

struct Visit<T, O: Farewell<T>> {
    office: Rc<O>,
    stage: Stage,
    take_leave: fn(&O, Result<T, Fault>) -> Result<T, Fault>,
}

impl<T, O: Farewell<T>> Visit<T, O> {
    fn begin(office: Rc<O>) -> Self {
        Self {
            office,
            stage: Stage::Serving,
            take_leave: O::part,
        }
    }

    fn close(&mut self, outcome: Result<T, Fault>) -> Result<T, Fault> {
        match replace(&mut self.stage, Stage::Over) {
            Stage::Serving => (self.take_leave)(&self.office, outcome),
            Stage::Over => outcome,
        }
    }
}

impl<T, O: Farewell<T>> Drop for Visit<T, O> {
    fn drop(&mut self) {
        let _ = self.close(Err(Fault::CANCELLED));
    }
}

pub async fn attend<T, O: Farewell<T>>(
    office: Rc<O>,
    work: impl Future<Output = Result<T, Fault>>,
) -> Result<T, Fault> {
    let mut visit = Visit::begin(office);
    let outcome = asserting(work).await;
    visit.close(outcome)
}

pub async fn serve_alone<T, O: Farewell<T>>(
    office: Rc<O>,
    mut work: impl Future<Output = Result<T, Fault>> + Unpin,
) -> Result<T, Fault> {
    let mut visit = Visit::begin(office);
    let outcome = asserting(&mut work).await;
    visit.close(outcome)
}

pub async fn serve_term<O: Farewell>(
    office: Rc<O>,
    work: impl Future<Output = Result<(), Fault>> + 'static,
    watch: impl Future<Output = Result<(), Fault>> + 'static,
) -> Result<(), Fault> {
    let work = Eventual::launch(work);
    let mut visit = Visit::begin(office);
    let outcome = work.clone().or(Eventual::launch(watch)).await;
    visit.close(outcome)
}
