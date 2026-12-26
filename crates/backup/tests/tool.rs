mod bench;

use std::{cell::RefCell, collections::BTreeMap, rc::Rc};

use bytes::Bytes;
use crustacean_backup::{
    actor::Actor,
    file::{
        agency::{DUPLICATE, UNNEEDED},
        records::{BACKUP_AGENT, BackupRecords, Claim, Standing, claims_of},
        schema::Stored,
        status::BackupState,
    },
    tool::{
        console::Console,
        modifying::{Changes, Modification},
        refusing::{Command, FAILED},
        tags::list_tags,
    },
    uid::Uid,
};
use crustacean_core::version::Version;
use crustacean_runtime::fault::Fault;

use bench::{Bench, Dice, store::Store};

const JOB: Uid = Uid([3, 4]);

#[derive(Clone, Default)]
struct Paper(Rc<RefCell<String>>);

impl Console for Paper {
    fn say(&self, line: &str) {
        self.0.borrow_mut().push_str(line);
    }

    fn complain(&self, line: &str) {
        self.say(line);
    }

    fn reason(&self, fault: Fault) -> String {
        format!("code {}", fault.code.0)
    }
}

struct Office {
    bench: Bench,
    store: Store,
    paper: Paper,
}

impl Office {
    fn with(standing: Standing, state: BackupState) -> Self {
        let bench = Bench::new(&Dice::seeded(5));
        let store = Store::new(&bench);
        let claim = Claim { job: JOB, standing };
        let tag = Bytes::from("nightly");
        let records = BackupRecords::of(JOB);
        store.fill(&BTreeMap::from([
            (claims_of(BACKUP_AGENT).key(&tag), claim.packed()),
            (records.state().key, state.packed()),
            (records.snapshot_begin().key, Version(500).packed()),
        ]));
        Self {
            bench,
            store,
            paper: Paper::default(),
        }
    }

    fn modify(&self, tag: &'static str, changes: Changes) -> (Result<(), Fault>, String) {
        let (store, paper) = (self.store.clone(), self.paper.clone());
        let modifying = Actor::launch(async move {
            let modification = Modification {
                database: &store,
                console: &paper,
                tag,
                changes,
                versions_per_second: 1_000,
            };
            modification.run().await
        });
        let outcome = self.bench.finish(&modifying);
        (outcome, self.paper.0.take())
    }
}

fn changes() -> Changes {
    Changes {
        interval_seconds: Some(60),
        active_interval_seconds: Some(2),
        ..Changes::default()
    }
}

#[test]
fn a_running_backup_gets_new_intervals() {
    let office = Office::with(Standing::Active, BackupState::Running);
    let (outcome, told) = office.modify("nightly", changes());
    assert_eq!((outcome, told.as_str()), (Ok(()), ""));
    let records = BackupRecords::of(JOB);
    let stored = |key: &Bytes| office.store.row(key).expect("a stored value");
    assert_eq!(
        i64::unpacked(&stored(&records.interval_seconds().key)),
        Ok(60)
    );
    let end = stored(&records.snapshot_target_end().key);
    assert_eq!(Version::unpacked(&end), Ok(Version(2_500)));
}

#[test]
fn modifying_is_refused_with_a_reason() {
    let running = Office::with(Standing::Active, BackupState::Running);
    let aborted = Office::with(Standing::Aborted, BackupState::Running);
    let idle = Office::with(Standing::Active, BackupState::Completed);
    let mistaken = Changes {
        expected_job: Some("other".into()),
        ..changes()
    };
    let refusals = [
        running.modify("nightly", Changes::default()),
        running.modify("weekly", changes()),
        aborted.modify("nightly", changes()),
        idle.modify("nightly", changes()),
        running.modify("nightly", mistaken),
    ];
    let reasons = [
        "No changes were specified",
        "No backup exists on tag 'weekly'",
        "Cannot modify aborted backup",
        "is not runnable",
        "UID verification failed",
    ];
    for ((outcome, told), reason) in refusals.into_iter().zip(reasons) {
        assert_eq!(outcome, Err(FAILED));
        assert!(told.contains(reason), "{told}");
    }
}

#[test]
fn tags_are_listed_by_name() {
    let office = Office::with(Standing::Active, BackupState::Running);
    let (store, paper) = (office.store.calm(), office.paper.clone());
    let listing = Actor::launch(async move { list_tags(&store, &paper).await });
    assert_eq!(office.bench.finish(&listing), Ok(()));
    assert_eq!(office.paper.0.take(), "nightly\n");
}

#[test]
fn faults_are_told_as_the_command_words_them() {
    let refused = |command: Command, fault| {
        let paper = Paper::default();
        let passed = command.refuse(&paper, "t", fault);
        (passed, paper.0.take())
    };
    let duplicate = refused(Command::SubmitBackup, DUPLICATE);
    let words = "ERROR: A backup is already running on tag `t'\n";
    assert_eq!(duplicate, (FAILED, words.into()));
    let unneeded = refused(Command::AbortReplica, UNNEEDED);
    let words = "ERROR: A DR was not running on tag `t'\n";
    assert_eq!(unneeded, (UNNEEDED, words.into()));
    let other = refused(Command::Other, DUPLICATE);
    assert_eq!(other, (DUPLICATE, "ERROR: code 2311\n".into()));
    let cancelled = refused(Command::SubmitBackup, Fault::CANCELLED);
    assert_eq!(cancelled, (Fault::CANCELLED, String::new()));
}
