use std::{
    future::{Future, poll_fn},
    panic::{AssertUnwindSafe, Location, catch_unwind},
    pin::pin,
    sync::OnceLock,
    task::Poll,
};

use crate::fault::Fault;

pub type Catcher = fn(&mut dyn FnMut()) -> Result<(), Fault>;

pub type Witness = fn(&str, &Location<'_>);

pub struct Surroundings {
    pub catcher: Catcher,
    pub witness: Witness,
}

static SURROUNDINGS: OnceLock<Surroundings> = OnceLock::new();

fn catch_nothing(work: &mut dyn FnMut()) -> Result<(), Fault> {
    work();
    Ok(())
}

pub fn install(surroundings: Surroundings) {
    SURROUNDINGS.get_or_init(|| surroundings);
}

pub fn witness(explanation: &str, place: &Location<'_>) {
    if let Some(surroundings) = SURROUNDINGS.get() {
        (surroundings.witness)(explanation, place);
    }
}

pub fn guarded<T>(work: impl FnOnce() -> T) -> Result<T, Fault> {
    let catcher = SURROUNDINGS
        .get()
        .map_or(catch_nothing as Catcher, |surroundings| {
            surroundings.catcher
        });
    let mut work = Some(work);
    let mut finished = None;
    catch_unwind(AssertUnwindSafe(|| {
        catcher(&mut || finished = work.take().map(|work| work()))
    }))
    .unwrap_or(Err(Fault::INTERNAL))
    .and(finished.ok_or(Fault::INTERNAL))
}

pub async fn asserting<T>(work: impl Future<Output = Result<T, Fault>>) -> Result<T, Fault> {
    let mut work = pin!(work);
    poll_fn(|context| {
        guarded(|| work.as_mut().poll(context)).unwrap_or_else(|fault| Poll::Ready(Err(fault)))
    })
    .await
}
