use std::{cell::RefCell, collections::VecDeque, rc::Rc};

use crustacean_cluster_controller::{
    incumbents::Stage,
    log_recovery::{Census, Finality, LogKeeper, LogRecovery, Survey},
};
use crustacean_runtime::{fault::Fault, host::Operation};
use futures::{FutureExt, executor::block_on, future::ready};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Deed {
    Write(Finality),
    DeclareDurable,
    AwaitMinimum,
    ReleaseOldLogs,
    Advance(Stage),
    Register,
    Retire,
}

#[derive(Default)]
struct Diary {
    deeds: Vec<Deed>,
    surveys: VecDeque<Census>,
    stage: Option<Stage>,
    failure: Option<Fault>,
}

#[derive(Clone, Default)]
struct Clerk(Rc<RefCell<Diary>>);

impl Clerk {
    fn expecting(surveys: impl IntoIterator<Item = Census>) -> Self {
        let clerk = Self::default();
        clerk.0.borrow_mut().surveys = surveys.into_iter().collect();
        clerk
    }

    fn note(&self, deed: Deed) {
        self.0.borrow_mut().deeds.push(deed);
    }

    fn deeds(&self) -> Vec<Deed> {
        self.0.borrow().deeds.clone()
    }
}

fn done(outcome: Result<(), Fault>) -> Operation<()> {
    ready(outcome).boxed_local()
}

impl LogKeeper for Clerk {
    fn survey(&self) -> Result<Survey, Fault> {
        let mut diary = self.0.borrow_mut();
        let census = diary.surveys.pop_front();
        Ok(Survey {
            census: census.expect("the logs were surveyed too often"),
            change: done(match diary.surveys.is_empty() {
                true => Err(Fault::CANCELLED),
                false => Ok(()),
            }),
        })
    }

    fn write(&self, finality: Finality) -> Operation<()> {
        self.note(Deed::Write(finality));
        done(self.0.borrow().failure.map_or(Ok(()), Err))
    }

    fn declare_durable(&self) {
        self.note(Deed::DeclareDurable);
    }

    fn minimum_duration(&self) -> Operation<()> {
        self.note(Deed::AwaitMinimum);
        done(Ok(()))
    }

    fn release_old_logs(&self) -> Result<(), Fault> {
        self.note(Deed::ReleaseOldLogs);
        Ok(())
    }

    fn stage(&self) -> Stage {
        self.0.borrow().stage.unwrap_or(Stage::AcceptingCommits)
    }

    fn advance(&self, stage: Stage) {
        self.0.borrow_mut().stage = Some(stage);
        self.note(Deed::Advance(stage));
    }

    fn register(&self) {
        self.note(Deed::Register);
    }

    fn retire(&self) {
        self.note(Deed::Retire);
    }
}

fn census(log_sets: usize, old_generations: usize) -> Census {
    Census {
        log_sets,
        expected_log_sets: 3,
        old_generations,
    }
}

const STAGES: [Stage; 10] = [
    Stage::Uninitialized,
    Stage::ReadingState,
    Stage::LockingState,
    Stage::Recruiting,
    Stage::RecoveryTransaction,
    Stage::WritingState,
    Stage::AcceptingCommits,
    Stage::AllLogsRecruited,
    Stage::StorageRecovered,
    Stage::FullyRecovered,
];

#[test]
fn stages_only_advance() {
    STAGES.into_iter().for_each(|stage| {
        [census(2, 1), census(2, 0), census(3, 1), census(3, 0)]
            .into_iter()
            .filter_map(|census| census.stage_after(stage))
            .for_each(|next| assert!(next > stage || next == Stage::FullyRecovered));
    });
}

#[test]
fn only_a_complete_recovery_is_final() {
    assert_eq!(census(3, 0).finality(), Finality::Final);
    [census(2, 0), census(3, 1), census(2, 1), census(4, 0)]
        .into_iter()
        .for_each(|census| assert_eq!(census.finality(), Finality::Interim));
}

#[test]
fn nothing_is_announced_before_it_is_durable() {
    let clerk = Clerk::expecting([census(2, 1), census(3, 1), census(3, 0)]);
    let recovery = LogRecovery {
        keeper: clerk.clone(),
    };
    assert_eq!(block_on(recovery.track()), Ok(()));
    let written = |finality| {
        [
            Deed::Write(finality),
            Deed::DeclareDurable,
            Deed::AwaitMinimum,
            Deed::ReleaseOldLogs,
        ]
    };
    let expected: Vec<Deed> = written(Finality::Interim)
        .into_iter()
        .chain([Deed::Register])
        .chain(written(Finality::Interim))
        .chain([Deed::Advance(Stage::AllLogsRecruited), Deed::Register])
        .chain(written(Finality::Final))
        .chain([
            Deed::Advance(Stage::FullyRecovered),
            Deed::Register,
            Deed::Retire,
        ])
        .collect();
    assert_eq!(clerk.deeds(), expected);
}

#[test]
fn a_rejected_write_ends_the_recovery_silently() {
    let clerk = Clerk::expecting([census(3, 0)]);
    clerk.0.borrow_mut().failure = Some(Fault::INTERNAL);
    let recovery = LogRecovery {
        keeper: clerk.clone(),
    };
    assert_eq!(block_on(recovery.track()), Err(Fault::INTERNAL));
    assert_eq!(clerk.deeds(), vec![Deed::Write(Finality::Final)]);
}
