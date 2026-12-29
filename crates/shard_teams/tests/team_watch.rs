use std::{
    cell::{Cell, RefCell},
    rc::Rc,
};

use crustacean_bench::{bench::Bench, dice::Dice};
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
};
use crustacean_shard_teams::{
    team_watch::{Condition, Ward, watch_team},
    tracker::{Answer, Duty, Holder, Priorities, Trouble},
};
use futures::FutureExt;

const PRIORITIES: Priorities = Priorities {
    healthy: 140,
    wiggling: 139,
    undesired: 150,
    redundant: 200,
    populate_region: 600,
    unhealthy: 700,
    two_left: 709,
    one_left: 800,
    failed: 805,
    none_left: 809,
};

#[derive(Default)]
struct Yard {
    troubles: RefCell<Vec<Trouble>>,
    healthy_teams: Cell<i64>,
    optimal_teams: Cell<i64>,
    none_healthy: Cell<bool>,
    healthy: Cell<bool>,
    priority: Cell<i32>,
    notes: RefCell<Vec<String>>,
}

impl Yard {
    fn note(&self, note: impl Into<String>) {
        self.notes.borrow_mut().push(note.into());
    }
}

struct Team {
    host: Bench,
    yard: Rc<Yard>,
}

impl Ward for Team {
    type Host = Bench;

    fn host(&self) -> &Bench {
        &self.host
    }
    fn duty(&self) -> Duty {
        Duty::Serving
    }
    fn size(&self) -> usize {
        3
    }
    fn usual_size(&self) -> usize {
        3
    }
    fn name(&self) -> String {
        "team".into()
    }
    fn label(&self) -> String {
        "label".into()
    }
    fn is_primary(&self) -> Answer {
        Answer::Yes
    }
    fn priorities(&self) -> Priorities {
        PRIORITIES
    }
    fn is_misconfigured(&self) -> Answer {
        Answer::No
    }
    fn misconfigure(&self, _: Answer) {}
    fn is_healthy(&self) -> Answer {
        self.yard.healthy.get().into()
    }
    fn assess(&self, healthy: Answer) {
        self.yard.healthy.set(healthy == Answer::Yes);
    }
    fn priority(&self) -> i32 {
        self.yard.priority.get()
    }
    fn prioritize(&self, priority: i32) {
        self.yard.priority.set(priority);
    }
    fn count_priority(&self, priority: i32, step: i32) {
        self.yard.note(format!("{priority}: {step}"));
    }
    fn is_settled(&self) -> Answer {
        Answer::Yes
    }
    fn none_healthy(&self) -> Answer {
        self.yard.none_healthy.get().into()
    }
    fn signal_none_healthy(&self, none_healthy: Answer) {
        self.yard.none_healthy.set(none_healthy == Answer::Yes);
    }
    fn signal_none_optimal(&self, _: Answer) {}
    fn count_healthy(&self, step: i32) -> i64 {
        let count = self.yard.healthy_teams.get() + i64::from(step);
        self.yard.healthy_teams.set(count);
        count
    }
    fn count_optimal(&self, step: i32) -> i64 {
        let count = self.yard.optimal_teams.get() + i64::from(step);
        self.yard.optimal_teams.set(count);
        count
    }
    fn describe_collection(&self) {}
    fn examine(&self) -> Condition {
        Condition {
            troubles: self.yard.troubles.borrow().clone(),
            condemned: Answer::No,
            fit: Answer::Yes,
        }
    }
    fn trust(&self, _: usize) -> Result<(), Fault> {
        Ok(())
    }
    fn changed(&self) -> Operation<()> {
        self.host.pause(1.0, Priority::DEFAULT_DELAY)
    }
    fn mourn(&self) {
        self.yard.note("mourn");
    }
    fn stop_mourning(&self) {
        self.yard.note("stop mourning");
    }
    fn shards(&self) -> usize {
        1
    }
    fn holders(&self, _: usize) -> Result<Vec<Holder>, Fault> {
        Ok(vec![Holder::Team(807)])
    }
    fn relocate(&self, _: usize, priority: i32, left: usize) {
        self.yard.note(format!("relocate {priority} {left}"));
    }
}

#[test]
fn a_team_is_followed_from_health_to_loss_and_back() {
    let host = Bench::new(Dice::seeded(1));
    let yard = Rc::new(Yard {
        none_healthy: Cell::new(true),
        priority: Cell::new(PRIORITIES.healthy),
        healthy_teams: Cell::new(1),
        ..Yard::default()
    });
    let mut life = watch_team(Team {
        host: host.clone(),
        yard: yard.clone(),
    })
    .boxed_local();
    let mut advance = |troubles: &[Trouble]| {
        *yard.troubles.borrow_mut() = troubles.to_vec();
        host.run_for(1.5);
        assert_eq!((&mut life).now_or_never(), None);
        yard.notes.take()
    };
    assert_eq!(advance(&[]), ["140: 1"]);
    assert_eq!((yard.healthy_teams.get(), yard.optimal_teams.get()), (2, 1));
    assert!(!yard.none_healthy.get());

    assert_eq!(
        advance(&[Trouble::Failed]),
        ["140: -1", "709: 1", "relocate 807 2"]
    );
    assert_eq!((yard.healthy_teams.get(), yard.optimal_teams.get()), (1, 0));
    assert_eq!(
        advance(&[Trouble::Failed; 3]),
        ["709: -1", "809: 1", "mourn", "relocate 809 0"]
    );
    assert_eq!(
        advance(&[]),
        ["809: -1", "140: 1", "stop mourning", "relocate 807 3"]
    );

    yard.healthy_teams.set(1);
    drop(life);
    assert_eq!(yard.notes.take(), ["140: -1"]);
    assert_eq!((yard.healthy_teams.get(), yard.optimal_teams.get()), (0, 0));
    assert!(yard.none_healthy.get());
}
