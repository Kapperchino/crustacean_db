use std::{cell::RefCell, fs, rc::Rc};

use crustacean_bench::{bench::Bench, dice::Dice};
use crustacean_coordination::{
    bureau::{Bureau, coordinate},
    folders::coordinators_within,
};
use crustacean_core::error::ErrorCode;
use crustacean_runtime::{fault::Fault, host::Operation};
use futures::{
    FutureExt,
    future::{pending, ready},
};

struct Room {
    ending: Option<Result<(), Fault>>,
    reported: Rc<RefCell<Vec<i32>>>,
}

impl Bureau for Room {
    fn work(&self) -> Operation<()> {
        match self.ending {
            None => pending().boxed_local(),
            Some(ending) => ready(ending).boxed_local(),
        }
    }
    fn report_failure(&self, fault: &Fault) {
        self.reported.borrow_mut().push(fault.code.0);
    }
}

fn end_of(ending: Option<Result<(), Fault>>) -> (Option<Fault>, Vec<i32>) {
    let reported = Rc::<RefCell<Vec<i32>>>::default();
    let room = Room {
        ending,
        reported: reported.clone(),
    };
    let ended = coordinate(room).now_or_never();
    (ended.map(|ended| ended.unwrap_err()), reported.take())
}

#[test]
fn every_end_of_a_coordinator_is_reported_once() {
    let fault = Fault::genuine(ErrorCode::IO_ERROR);
    assert_eq!(end_of(Some(Err(fault))), (Some(fault), vec![fault.code.0]));
    let internal = Fault::INTERNAL;
    assert_eq!(
        end_of(Some(Ok(()))),
        (Some(internal), vec![internal.code.0])
    );
    assert_eq!(end_of(None), (None, vec![1101]));
}

#[test]
fn coordinators_are_the_processes_with_a_coordination_file() {
    let root = std::env::temp_dir().join(format!("crustacean-bureau-{}", std::process::id()));
    let place = |process: &str, file: &str| {
        fs::create_dir_all(root.join(process)).unwrap();
        fs::write(root.join(process).join(file), b"").unwrap();
    };
    place("4501", "coordination-0.fdq");
    place("4500", "storage-1.sqlite");
    place("4499", "coordination-0.fdq");
    fs::write(root.join("coordination-stray"), b"").unwrap();
    let bench = Bench::new(Dice::seeded(1));
    let found = coordinators_within(&bench, &root).unwrap();
    fs::remove_dir_all(&root).unwrap();
    assert_eq!(found, [root.join("4499"), root.join("4501")]);
    assert_eq!(bench.events().len(), 3);
}
