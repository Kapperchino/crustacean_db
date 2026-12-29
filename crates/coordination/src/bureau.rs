use std::{convert::Infallible, rc::Rc};

use crustacean_runtime::{
    fault::Fault,
    host::Operation,
    term::{Farewell, attend},
};

pub trait Bureau: 'static {
    fn work(&self) -> Operation<()>;
    fn report_failure(&self, fault: &Fault);
}

struct Desk<B>(B);

impl<B: Bureau> Farewell<Infallible> for Desk<B> {
    fn part(&self, outcome: Result<Infallible, Fault>) -> Result<Infallible, Fault> {
        outcome.inspect_err(|fault| self.0.report_failure(fault))
    }
}

pub async fn coordinate(bureau: impl Bureau) -> Result<Infallible, Fault> {
    let desk = Rc::new(Desk(bureau));
    attend(desk.clone(), async {
        desk.0.work().await?;
        Err(Fault::INTERNAL)
    })
    .await
}
