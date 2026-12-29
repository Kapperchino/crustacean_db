use std::{cell::RefCell, ops::ControlFlow, rc::Rc};

use crustacean_commit_proxy::{
    assembly::{Assembly, Part, Progress},
    restoration::{StatePart, shards_first},
    world::Row,
};
use crustacean_core::error::ErrorCode;
use crustacean_runtime::{
    calls::{Duty, serve},
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
    term::{Farewell, serve_term},
};
use futures::FutureExt;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Readiness {
    Waiting,
    Ready,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Standing {
    Serving,
    Removed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum Call {
    Work,
    Failure,
    State,
}

pub trait ResolverOffice: 'static {
    type Host: Host;
    type Part: StatePart;

    fn host(&self) -> &Self::Host;
    fn enter(&self);
    fn leave(&self);
    fn readiness(&self) -> Readiness;
    fn news(&self) -> Operation<()>;
    fn open(&self) -> Result<Option<Operation<()>>, Fault>;
    fn chain_logs(&self);
    fn resolve(&self);
    fn listen(&self, call: Call) -> Operation<()>;
    fn part(&self) -> Result<Self::Part, Fault>;
    fn employ(&self, work: Operation<()>);
    fn standing(&self) -> Standing;
    fn report_end(&self, fault: &Fault);

    fn keep(&self, part: &Self::Part);
    fn system_ciphers(&self) -> Option<Operation<()>>;
    fn rows_from(&self, begin: &[u8]) -> Vec<Row>;
    fn restore(&self, rows: &[Row]) -> Result<(), Fault>;
    fn finish_restoring(&self);
    fn pass_on(&self, part: Self::Part);
}

struct Presence<O: ResolverOffice>(Rc<O>);

impl<O: ResolverOffice> Presence<O> {
    fn enter(office: Rc<O>) -> Self {
        office.enter();
        Self(office)
    }
}

impl<O: ResolverOffice> Drop for Presence<O> {
    fn drop(&mut self) {
        self.0.leave();
    }
}

struct Serving<O: ResolverOffice> {
    office: Rc<O>,
    assembly: Rc<RefCell<Assembly>>,
}

impl<O: ResolverOffice> Duty for Serving<O> {
    type Call = Call;

    const CALLS: &'static [Call] = &[Call::Work, Call::Failure, Call::State];

    fn listen(&self, call: Call) -> Operation<()> {
        self.office.listen(call)
    }

    fn answer(&self, call: Call) -> Result<ControlFlow<()>, Fault> {
        match call {
            Call::Work | Call::Failure => {}
            Call::State => {
                let part = self.office.part()?;
                let (office, assembly) = (self.office.clone(), self.assembly.clone());
                self.office
                    .employ(receive_state(office, assembly, part).boxed_local());
            }
        }
        Ok(ControlFlow::Continue(()))
    }
}

async fn work<O: ResolverOffice>(office: Rc<O>) -> Result<(), Fault> {
    let Presence(office) = &Presence::enter(office);
    while office.readiness() == Readiness::Waiting {
        office.news().await?;
    }
    if let Some(recovered) = office.open()? {
        recovered.await?;
        office.chain_logs();
    }
    office.resolve();
    serve(&Serving {
        office: office.clone(),
        assembly: Rc::default(),
    })
    .await
}

async fn await_removal<O: ResolverOffice>(office: Rc<O>) -> Result<(), Fault> {
    while office.standing() == Standing::Serving {
        office.news().await?;
    }
    Err(Fault::genuine(ErrorCode::WORKER_REMOVED))
}

struct Desk<O: ResolverOffice>(Rc<O>);

impl<O: ResolverOffice> Farewell for Desk<O> {
    fn part(&self, outcome: Result<(), Fault>) -> Result<(), Fault> {
        match outcome {
            Err(fault) if is_expected(fault.code) => {
                self.0.report_end(&fault);
                Ok(())
            }
            outcome => outcome,
        }
    }
}

fn is_expected(code: ErrorCode) -> bool {
    matches!(
        code,
        ErrorCode::OPERATION_CANCELLED | ErrorCode::WORKER_REMOVED
    )
}

pub async fn hold_office(office: impl ResolverOffice) -> Result<(), Fault> {
    let office = Rc::new(office);
    let desk = Rc::new(Desk(office.clone()));
    serve_term(desk, work(office.clone()), await_removal(office)).await
}

async fn receive_state<O: ResolverOffice>(
    office: Rc<O>,
    assembly: Rc<RefCell<Assembly>>,
    part: O::Part,
) -> Result<(), Fault> {
    let kind = assembly.borrow_mut().receive(part.sequence(), part.place());
    match kind {
        Part::Repeated(_) => {}
        Part::New(progress) => {
            office.keep(&part);
            match progress {
                Progress::Partial => {}
                Progress::Whole => restore(office.as_ref()).await?,
            }
        }
    }
    office.pass_on(part);
    give_way(office.host()).await
}

async fn restore(office: &impl ResolverOffice) -> Result<(), Fault> {
    if let Some(ciphers) = office.system_ciphers() {
        ciphers.await?;
    }
    let mut rows = next_rows(office, &[]).await?;
    while let Some(last) = rows.last() {
        let begin = [&last.key, &b"\0"[..]].concat();
        office.restore(&shards_first(rows))?;
        rows = next_rows(office, &begin).await?;
    }
    office.finish_restoring();
    Ok(())
}

async fn next_rows(office: &impl ResolverOffice, begin: &[u8]) -> Result<Vec<Row>, Fault> {
    give_way(office.host()).await?;
    Ok(office.rows_from(begin))
}

async fn give_way(host: &impl Host) -> Result<(), Fault> {
    match host.give_way(Priority::DEFAULT_YIELD) {
        Some(turn) => turn.await,
        None => Ok(()),
    }
}
