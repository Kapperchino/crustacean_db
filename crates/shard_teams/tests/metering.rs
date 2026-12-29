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
use crustacean_shard_teams::metering::{
    Alarm, Call, Change, Lag, LagRule, Meter, QueueNews, QueueRelief, QueueReport, QueueRule,
    QueueWatch, Reach, Reply, Rhythm, Rounds, Standing, keep_measuring, measure,
};
use futures::{
    FutureExt,
    future::{pending, ready},
};

const RULE: LagRule = LagRule {
    stuck_after: 60.0,
    failing: 1000,
    allowed: 100,
};

fn change(last_update: f64, versions: i64, standing: Standing) -> Option<Change> {
    RULE.change(
        100.0,
        Lag {
            last_update,
            versions,
        },
        standing,
    )
}

#[test]
fn a_server_changes_its_standing_once() {
    assert_eq!(change(39.0, 0, Standing::Timely), Some(Change::Stuck));
    assert_eq!(change(39.0, 0, Standing::Lagging), None);
    assert_eq!(
        change(99.0, 1001, Standing::Timely),
        Some(Change::FellBehind)
    );
    assert_eq!(change(99.0, 1001, Standing::Lagging), None);
    assert_eq!(change(99.0, 99, Standing::Lagging), Some(Change::CaughtUp));
    assert_eq!(change(99.0, 99, Standing::Timely), None);
    assert_eq!(change(99.0, 500, Standing::Lagging), None);
}

const QUEUE: QueueRule = QueueRule {
    long: 100,
    short: 10,
    patience: 5.0,
    interval: 20.0,
};

#[test]
fn a_queue_is_long_until_it_is_short() {
    let mut watch = QueueWatch::default();
    let mut news = |size, now| {
        watch
            .note(&QUEUE, size, now)
            .map(|report| (report.news, report.duration))
    };
    assert_eq!(news(50, 1.0), None);
    assert_eq!(news(5, 1.0), None);
    assert_eq!(news(101, 2.0), Some((QueueNews::BecameLong, 0.0)));
    assert_eq!(news(200, 3.0), Some((QueueNews::RemainsLong, 1.0)));
    assert_eq!(news(50, 4.0), Some((QueueNews::RemainsLong, 2.0)));
    assert_eq!(news(5, 5.0), Some((QueueNews::BecameShort, 0.0)));
    assert_eq!(news(50, 6.0), None);
}

#[test]
fn an_alarm_needs_patience_and_keeps_its_distance() {
    let mut watch = QueueWatch::default();
    let mut alarm = |now| {
        watch.note(&QUEUE, 101, now);
        watch.alarm(&QUEUE, now)
    };
    assert_eq!(alarm(0.0), Alarm::Silent);
    assert_eq!(alarm(5.0), Alarm::Silent);
    assert_eq!(alarm(5.5), Alarm::Due);
    assert_eq!(alarm(25.0), Alarm::Silent);
    assert_eq!(alarm(26.0), Alarm::Due);
}

type Journal = Rc<RefCell<Vec<String>>>;

struct Server {
    host: Bench,
    calls: RefCell<Vec<Call>>,
    replies: RefCell<Vec<Reply>>,
    reach: Reach,
    journal: Journal,
}

impl Server {
    fn note(&self, note: impl Into<String>) {
        self.journal.borrow_mut().push(note.into());
    }
}

macro_rules! notes {
    ($($name:ident)*) => { $(fn $name(&self) { self.note(stringify!($name)); })* };
}

impl Meter for Server {
    type Host = Bench;

    fn host(&self) -> &Bench {
        &self.host
    }
    fn listen(&self, call: Call) -> Operation<()> {
        let next = self.calls.borrow().first().copied();
        match next == Some(call) {
            true => {
                self.calls.borrow_mut().remove(0);
                ready(Ok(())).boxed_local()
            }
            false => pending().boxed_local(),
        }
    }
    fn reply(&self) -> Reply {
        self.replies.borrow_mut().remove(0)
    }
    fn reach(&self) -> Reach {
        self.reach
    }
    fn lag(&self) -> Lag {
        Lag {
            last_update: self.host.now(),
            versions: 5000,
        }
    }
    fn lag_rule(&self) -> LagRule {
        RULE
    }
    fn standing(&self) -> Standing {
        Standing::Timely
    }
    fn change_standing(&self, change: Change) {
        self.note(format!("{change:?}"));
    }
    fn relief(&self) -> QueueRelief {
        QueueRelief::Enabled
    }
    fn queue_size(&self) -> i64 {
        500
    }
    fn queue_rule(&self) -> QueueRule {
        QUEUE
    }
    fn queue_watch(&self) -> QueueWatch {
        QueueWatch {
            long_since: Some(self.host.now() - 6.0),
            notified: None,
        }
    }
    fn keep_queue_watch(&self, watch: QueueWatch) {
        assert_eq!(watch.notified, Some(self.host.now()));
    }
    fn report_queue(&self, report: QueueReport, size: i64) {
        self.note(format!("{:?} {size}", report.news));
    }
    fn raise_alarm(&self, size: i64) {
        self.note(format!("alarm {size}"));
    }
    notes! { keep_metrics ask_later follow_interface await_availability ask_again }
}

fn measured(calls: &[Call], replies: &[Reply], reach: Reach) -> Vec<String> {
    let journal = Journal::default();
    let server = Server {
        host: Bench::new(Dice::seeded(1)),
        calls: RefCell::new(calls.to_vec()),
        replies: RefCell::new(replies.to_vec()),
        reach,
        journal: journal.clone(),
    };
    assert_eq!(measure(server).now_or_never(), Some(Ok(())));
    journal.take()
}

#[test]
fn a_measured_server_is_judged() {
    assert_eq!(
        measured(&[Call::Metrics], &[Reply::Arrived], Reach::Available),
        ["keep_metrics", "FellBehind", "RemainsLong 500", "alarm 500"]
    );
}

#[test]
fn a_lost_request_is_repeated_when_the_server_can_be_reached() {
    let calls = [Call::Metrics, Call::Reset, Call::Interface, Call::Removal];
    let replies = [Reply::Missing];
    assert_eq!(
        measured(&calls, &replies, Reach::Available),
        ["ask_later", "ask_again", "follow_interface"]
    );
    assert_eq!(
        measured(&calls, &replies, Reach::Failed),
        ["ask_later", "await_availability", "follow_interface"]
    );
}

struct Polling(Bench, Rc<Cell<u32>>);

impl Rounds for Polling {
    type Host = Bench;

    fn host(&self) -> &Bench {
        &self.0
    }
    fn rhythm(&self) -> Rhythm {
        Rhythm {
            steady: 1.0,
            random: 0.0,
        }
    }
    fn refresh(&self) -> Operation<()> {
        self.1.set(self.1.get() + 1);
        self.0.pause(0.6, Priority::DEFAULT_DELAY)
    }
}

#[test]
fn rounds_start_a_second_apart_however_long_they_take() {
    let host = Bench::new(Dice::seeded(1));
    let rounds = Rc::new(Cell::new(0));
    let mut life = keep_measuring(Polling(host.clone(), rounds.clone())).boxed_local();
    for _ in 0..100 {
        let ended: Option<Result<_, Fault>> = (&mut life).now_or_never();
        assert!(ended.is_none());
        host.run_for(0.1);
    }
    assert!((9..=11).contains(&rounds.get()), "{}", rounds.get());
}
