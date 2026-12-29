use std::{
    cell::{Cell, RefCell},
    collections::VecDeque,
    rc::Rc,
};

use crustacean_bench::{bench::Bench, dice::Dice};
use crustacean_runtime::{fault::Fault, host::Operation, trigger::Trigger};
use crustacean_worker::leadership::{
    Answer, Contact, Coordinators, Delay, Leader, News, Patience, Record, Substitute,
    follow_leader, stand_when_needed,
};
use futures::{
    FutureExt,
    future::{pending, ready},
};

struct Council {
    host: Bench,
    answers: RefCell<VecDeque<Answer>>,
    current: Cell<Answer>,
    record: Cell<Record>,
    journal: Rc<RefCell<Vec<String>>>,
}

impl Council {
    fn note(&self, note: impl Into<String>) {
        self.journal.borrow_mut().push(note.into());
    }
}

impl Coordinators for Council {
    type Host = Bench;

    fn host(&self) -> &Bench {
        &self.host
    }
    fn gather(&self) -> usize {
        self.note("gather");
        3
    }
    fn ask(&self, coordinator: usize) -> Operation<()> {
        let answer = self.answers.borrow_mut().pop_front();
        answer.map_or(pending().boxed_local(), |answer| {
            self.note(format!("ask {coordinator}"));
            self.current.set(answer);
            ready(Ok(())).boxed_local()
        })
    }
    fn answer(&self) -> Answer {
        self.current.get()
    }
    fn follow(&self) {
        self.record.set(Record::Intermediate);
    }
    fn record(&self) -> Record {
        self.record.get()
    }
    fn contact(&self) -> Contact {
        Contact::First
    }
    fn report_wrong_file(&self) {
        self.note("wrong file");
    }
    fn keep_record(&self) -> Operation<()> {
        self.note("keep");
        ready(Ok(())).boxed_local()
    }
    fn adopt_record(&self) {
        self.record.set(Record::Original);
    }
    fn adopt_leader(&self) {
        self.note("leader");
    }
    fn reconnection_delay(&self) -> f64 {
        1.0
    }
}

fn followed(answers: impl IntoIterator<Item = Answer>, seconds: f64) -> Vec<String> {
    let (host, journal) = (
        Bench::new(Dice::seeded(1)),
        Rc::<RefCell<Vec<_>>>::default(),
    );
    let council = Council {
        host: host.clone(),
        answers: RefCell::new(answers.into_iter().collect()),
        current: Cell::new(Answer::Undecided),
        record: Cell::new(Record::Original),
        journal: journal.clone(),
    };
    let mut watch = follow_leader(council).boxed_local();
    assert!((&mut watch).now_or_never().is_none());
    host.run_for(seconds);
    assert!((&mut watch).now_or_never().is_none());
    journal.take()
}

#[test]
fn silent_coordinators_are_asked_in_turn_with_a_pause_after_each_round() {
    let silent = [Answer::Unreachable; 4];
    let first = ["gather", "ask 0", "ask 1", "ask 2"];
    assert_eq!(followed(silent, 0.5), first);
    assert_eq!(followed(silent, 1.5).last().unwrap(), "ask 0");
}

#[test]
fn a_forwarded_cluster_file_is_replaced_once_a_leader_is_known() {
    let journal = followed([Answer::Forwarded, Answer::Elected, Answer::Elected], 0.0);
    let expected = [
        "gather",
        "ask 0",
        "gather",
        "ask 0",
        "wrong file",
        "keep",
        "leader",
        "ask 0",
        "leader",
    ];
    assert_eq!(journal, expected);
}

struct Reserve {
    host: Bench,
    leader: Rc<Cell<Leader>>,
    news: Rc<Trigger>,
    deadline: Cell<Option<f64>>,
    journal: Rc<RefCell<Vec<String>>>,
}

impl Substitute for Reserve {
    type Host = Bench;

    fn host(&self) -> &Bench {
        &self.host
    }
    fn leader(&self) -> Leader {
        self.leader.get()
    }
    fn patience(&self) -> Patience {
        match self.deadline.get() {
            None => Patience::Unlimited,
            Some(_) => Patience::Limited,
        }
    }
    fn be_patient(&self) {
        self.deadline.set(None);
    }
    fn delay(&self) -> Delay {
        Delay {
            least: 10.0,
            most: 20.0,
        }
    }
    fn lose_patience_in(&self, seconds: f64) {
        assert!((10.0..=20.0).contains(&seconds));
        self.deadline.set(Some(seconds));
    }
    fn listen(&self, news: News) -> Operation<()> {
        match (news, self.deadline.get()) {
            (News::Leader, _) => self.news.next().boxed_local(),
            (News::Timeout, Some(_)) if self.leader.get() == Leader::Missing => {
                ready(Ok(())).boxed_local()
            }
            _ => pending().boxed_local(),
        }
    }
    fn stop_watching(&self) {
        self.journal.borrow_mut().push("stop".into());
    }
    fn stand(&self) -> Operation<()> {
        self.journal.borrow_mut().push("stand".into());
        ready(Ok(())).boxed_local()
    }
}

#[test]
fn a_reluctant_candidate_stands_only_without_a_reachable_leader() {
    let (leader, news) = (
        Rc::new(Cell::new(Leader::Reachable)),
        Rc::<Trigger>::default(),
    );
    let journal = Rc::<RefCell<Vec<_>>>::default();
    let reserve = Reserve {
        host: Bench::new(Dice::seeded(1)),
        leader: leader.clone(),
        news: news.clone(),
        deadline: Cell::new(None),
        journal: journal.clone(),
    };
    let mut waiting = stand_when_needed(reserve).boxed_local();
    news.fire();
    assert!((&mut waiting).now_or_never().is_none());
    news.fire();
    assert!((&mut waiting).now_or_never().is_none());
    leader.set(Leader::Missing);
    news.fire();
    let ended: Option<Result<(), Fault>> = waiting.now_or_never();
    assert_eq!(ended, Some(Ok(())));
    assert_eq!(journal.take(), ["stop", "stand"]);
}
