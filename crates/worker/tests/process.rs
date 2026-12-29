use std::{cell::RefCell, rc::Rc};

use crustacean_core::error::ErrorCode;
use crustacean_runtime::{fault::Fault, host::Operation};
use crustacean_worker::process::{Ambition, Process, run_process};
use futures::{
    FutureExt,
    future::{pending, ready},
};

struct Machine {
    work: Option<Fault>,
    journal: Rc<RefCell<Vec<String>>>,
}

impl Machine {
    fn note(&self, note: impl Into<String>) {
        self.journal.borrow_mut().push(note.into());
    }
}

fn done() -> Operation<()> {
    ready(Ok(())).boxed_local()
}

impl Process for Machine {
    fn prepare(&self) -> Result<(), Fault> {
        self.note("prepare");
        Ok(())
    }
    fn begin(&self) -> Result<(), Fault> {
        self.note("begin");
        Ok(())
    }
    fn lock_folder(&self) -> Operation<()> {
        self.note("lock");
        done()
    }
    fn check_software(&self) -> Operation<()> {
        self.note("check");
        done()
    }
    fn configuration(&self) -> Option<Operation<()>> {
        None
    }
    fn introduce(&self) -> Result<(), Fault> {
        self.note("introduce");
        Ok(())
    }
    fn ambition(&self) -> Ambition {
        Ambition::Reluctant
    }
    fn watch_leader(&self, ambition: Ambition) {
        self.note(format!("{ambition:?}"));
    }
    fn serve(&self) -> Result<(), Fault> {
        self.note("serve");
        Ok(())
    }
    fn work(&self) -> Operation<()> {
        self.work.map_or(pending().boxed_local(), |fault| {
            ready(Err(fault)).boxed_local()
        })
    }
    fn dismiss(&self) {
        self.note("dismiss");
    }
    fn explained(&self, fault: Fault) -> Fault {
        match fault.code {
            ErrorCode::IO_ERROR => Fault::genuine(ErrorCode::IO_TIMEOUT),
            _ => fault,
        }
    }
    fn report_zombie(&self, _: &Fault) {
        self.note("zombie");
    }
}

fn life(work: Option<ErrorCode>) -> (Option<Result<(), Fault>>, Vec<String>) {
    let journal = Rc::<RefCell<Vec<_>>>::default();
    let machine = Machine {
        work: work.map(Fault::genuine),
        journal: journal.clone(),
    };
    let ended = run_process(machine).now_or_never();
    (ended, journal.take())
}

#[test]
fn a_process_dismisses_its_roles_when_it_is_stopped() {
    let (ended, journal) = life(None);
    assert_eq!(ended, None);
    let expected = [
        "prepare",
        "begin",
        "lock",
        "check",
        "introduce",
        "Reluctant",
        "serve",
        "dismiss",
    ];
    assert_eq!(journal, expected);
}

#[test]
fn a_failure_is_explained_and_a_foreign_cluster_makes_a_zombie() {
    let (ended, journal) = life(Some(ErrorCode::IO_ERROR));
    assert_eq!(ended, Some(Err(Fault::genuine(ErrorCode::IO_TIMEOUT))));
    assert_eq!(journal.last().unwrap(), "dismiss");
    let (ended, journal) = life(Some(ErrorCode::INVALID_CLUSTER_ID));
    assert_eq!(ended, None);
    assert_eq!(journal[7..], ["dismiss", "zombie"]);
}
