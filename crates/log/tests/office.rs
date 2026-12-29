use std::{
    cell::{Cell, RefCell},
    rc::Rc,
};

use crustacean_bench::{bench::Bench, dice::Dice};
use crustacean_core::error::ErrorCode;
use crustacean_log::office::{Activity, Beginning, Call, Fate, SharedLogOffice, hold_office};
use crustacean_runtime::{fault::Fault, host::Operation};
use futures::{
    FutureExt,
    future::{pending, ready},
};

#[derive(Default)]
struct Building {
    journal: RefCell<Vec<String>>,
    changes: Cell<u32>,
    failure: Cell<Option<Fault>>,
}

struct Office {
    host: Bench,
    beginning: Beginning,
    building: Rc<Building>,
}

impl Office {
    fn note(&self, note: impl Into<String>) {
        self.building.journal.borrow_mut().push(note.into());
    }
}

fn done() -> Operation<()> {
    ready(Ok(())).boxed_local()
}

impl SharedLogOffice for Office {
    type Host = Bench;

    fn host(&self) -> &Bench {
        &self.host
    }
    fn open_storage(&self) -> Operation<()> {
        done()
    }
    fn beginning(&self) -> Beginning {
        self.beginning
    }
    fn restore(&self) -> Operation<()> {
        self.note("restore");
        done()
    }
    fn found(&self) -> Operation<()> {
        self.note("found");
        done()
    }
    fn announce_recovery(&self) {
        self.note("announce");
    }
    fn begin_work(&self) {
        self.note("work");
    }
    fn listen(&self, call: Call) -> Operation<()> {
        match (
            call,
            self.building.changes.get(),
            self.building.failure.get(),
        ) {
            (Call::Failure, _, Some(fault)) => ready(Err(fault)).boxed_local(),
            (Call::Activity, 1.., _) => done(),
            _ => pending().boxed_local(),
        }
    }
    fn recruit(&self) -> Result<(), Fault> {
        Ok(())
    }
    fn activity(&self) -> Activity {
        match self.building.changes.get() {
            1 => Activity::Superseded,
            _ => Activity::Active,
        }
    }
    fn take_over(&self) {
        self.note("take over");
    }
    fn step_back(&self) {
        self.note("step back");
    }
    fn follow_activity(&self) {
        self.building.changes.set(self.building.changes.get() - 1);
    }
    fn terminate(&self, fault: &Fault) {
        self.note(format!("terminate {}", fault.code.0));
    }
    fn refuse_recruits(&self) {
        self.note("refuse");
    }
    fn abandon_recoveries(&self) {
        self.note("abandon");
    }
    fn close_storage(&self, fate: Fate) {
        self.note(format!("{fate:?}"));
    }
    fn report_end(&self, _: &Fault) {
        self.note("end");
    }
}

fn life(beginning: Beginning, building: &Rc<Building>) -> (Option<Result<(), Fault>>, Vec<String>) {
    let host = Bench::new(Dice::seeded(1));
    let office = Office {
        host: host.clone(),
        beginning,
        building: building.clone(),
    };
    let mut life = hold_office(office).boxed_local();
    let ended = (&mut life).now_or_never().or_else(|| {
        host.run_for(1.0);
        (&mut life).now_or_never()
    });
    drop(life);
    (ended, building.journal.take())
}

#[test]
fn a_shared_log_follows_who_is_active() {
    let building = Rc::<Building>::default();
    building.changes.set(2);
    let (ended, journal) = life(Beginning::Fresh, &building);
    assert_eq!(ended, None);
    let expected = [
        "found",
        "announce",
        "work",
        "take over",
        "step back",
        "terminate 1101",
        "announce",
        "refuse",
        "abandon",
        "Kept",
    ];
    assert_eq!(journal, expected);
}

#[test]
fn only_a_final_removal_destroys_the_storage() {
    let ended_by = |code| {
        let building = Rc::<Building>::default();
        building.failure.set(Some(Fault::genuine(code)));
        let (ended, journal) = life(Beginning::Restored, &building);
        assert_eq!(journal[0], "restore");
        (ended.unwrap(), journal[7..].to_vec())
    };
    let removed = ended_by(ErrorCode::WORKER_REMOVED);
    assert_eq!(removed, (Ok(()), vec!["Destroyed".into(), "end".into()]));
    let missing = ended_by(ErrorCode::FILE_NOT_FOUND);
    assert_eq!(missing, (Ok(()), vec!["Kept".into(), "end".into()]));
    let fault = Fault::genuine(ErrorCode::IO_ERROR);
    assert_eq!(
        ended_by(ErrorCode::IO_ERROR),
        (Err(fault), vec!["Kept".into()])
    );
}
