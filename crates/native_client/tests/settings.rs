use std::{
    cell::{Cell, RefCell},
    collections::VecDeque,
    rc::Rc,
};

use bytes::Bytes;
use crustacean_bench::{bench::Bench, dice::Dice};
use crustacean_core::{error::ErrorCode, key::KeyRange, tuple};
use crustacean_native_client::settings::{
    Cabinet, Change, Patience, Record, Setting, Settings, Snapshot, Stored,
};
use crustacean_runtime::{
    fault::Fault,
    host::{Hosted, Operation},
    promise::Promise,
    tasks::TaskId,
};
use futures::{
    FutureExt,
    future::{pending, ready},
};

const LOST: Fault = Fault::genuine(ErrorCode::TIMED_OUT);
const SEED: u64 = 5;

#[derive(Default)]
struct Desk {
    snapshots: RefCell<VecDeque<Result<Snapshot, Fault>>>,
    asked: RefCell<Vec<i64>>,
    history: RefCell<Vec<Record>>,
    renewal: RefCell<Promise<()>>,
    told: RefCell<Vec<String>>,
    refusal: Cell<Option<Fault>>,
}

#[derive(Clone)]
struct Client {
    bench: Bench,
    desk: Rc<Desk>,
    settings: Rc<Settings>,
}

impl Client {
    fn new() -> Self {
        Self {
            bench: Bench::new(Dice::seeded(SEED)),
            desk: Rc::default(),
            settings: Rc::default(),
        }
    }

    fn answer<const N: usize>(&self, snapshots: [Result<Snapshot, Fault>; N]) {
        self.desk.snapshots.borrow_mut().extend(snapshots);
    }

    fn follow(&self) -> TaskId {
        let following = self.settings.clone().follow(self.clone());
        TaskId::detach(following.map(drop).boxed_local())
    }

    fn publish(&self, history: Vec<Record>) {
        self.desk.history.replace(history);
        let renewal = self.desk.renewal.take();
        renewal.settle(Ok(()));
        self.bench.run_for(0.0);
    }

    fn say(&self, text: impl Into<String>) {
        self.desk.told.borrow_mut().push(text.into());
    }

    fn told(&self) -> String {
        self.desk.told.take().join(" ")
    }

    fn integer(&self, name: &str) -> Option<i64> {
        match self.settings.find(name.as_bytes()) {
            Some(Setting::Integer(number)) => Some(number),
            _ => None,
        }
    }

    fn asked(&self) -> Vec<i64> {
        self.desk.asked.borrow().clone()
    }
}

impl Hosted for Client {
    type Host = Bench;

    fn host(&self) -> &Bench {
        &self.bench
    }
}

impl Cabinet for Client {
    fn patience(&self) -> Patience {
        Patience {
            first: 0.5,
            growth: 2.0,
            longest: 60.0,
        }
    }

    fn connected(&self) -> Operation<()> {
        ready(Ok(())).boxed_local()
    }

    fn snapshot(&self, known: i64) -> Operation<Snapshot> {
        self.desk.asked.borrow_mut().push(known);
        let answer = self.desk.snapshots.borrow_mut().pop_front();
        match answer {
            Some(answer) => ready(answer).boxed_local(),
            None => pending().boxed_local(),
        }
    }

    fn history(&self) -> Vec<Record> {
        self.desk.history.borrow().clone()
    }

    fn renewed(&self) -> Operation<()> {
        self.desk.renewal.borrow().promised().boxed_local()
    }

    fn tell(&self, name: &Bytes, setting: Option<&Setting>) -> Result<(), Fault> {
        let name = String::from_utf8_lossy(name);
        self.say(match setting {
            Some(_) => format!("+{name}"),
            None => format!("-{name}"),
        });
        self.desk.refusal.take().map_or(Ok(()), Err)
    }

    fn doubt(&self, fault: Fault) {
        self.say(format!("doubt:{}", fault.code.0));
    }

    fn complain(&self, fault: Fault) {
        self.say(format!("complain:{}", fault.code.0));
    }

    fn open(&self) {
        self.say("open");
    }

    fn announce(&self) {
        self.say("announce");
    }
}

fn snapshot<const N: usize>(version: i64, rows: [(&str, i64); N]) -> Result<Snapshot, Fault> {
    let stored = |(name, number): (&str, i64)| Stored {
        key: [&b"\xff/globalConfig/k/"[..], name.as_bytes()]
            .concat()
            .into(),
        value: tuple::of_integer(number),
    };
    Ok(Snapshot {
        version,
        rows: rows.map(stored).into(),
    })
}

fn set(name: &'static str, number: i64) -> Change {
    Change::Set {
        name: Bytes::from_static(name.as_bytes()),
        value: tuple::of_integer(number),
    }
}

fn clear(begin: &'static str, end: &'static str) -> Change {
    let [begin, end] = [begin, end].map(|key| Bytes::from_static(key.as_bytes()));
    Change::Clear(KeyRange::new(begin, end).unwrap())
}

fn record<const N: usize>(version: i64, changes: [Change; N]) -> Record {
    Record {
        version,
        changes: changes.into(),
    }
}

fn opened<const N: usize>(version: i64, rows: [(&str, i64); N]) -> Client {
    let client = Client::new();
    client.answer([snapshot(version, rows)]);
    client.follow();
    client.bench.run_for(0.0);
    client.told();
    client
}

#[test]
fn every_kind_of_setting_is_read() {
    let single = [&[0x20][..], &(1.5_f32.to_bits() ^ (1 << 31)).to_be_bytes()].concat();
    let negative = [&[0x20][..], &(!(-1.5_f32).to_bits()).to_be_bytes()].concat();
    let stamp = [&[0x33][..], &[7; 12]].concat();
    let cases = [
        (
            Bytes::from_static(b"\x02a\0\xffb\0"),
            Setting::Text(Bytes::from_static(b"a\0b")),
        ),
        (tuple::of_integer(-300), Setting::Integer(-300)),
        (tuple::of_real(0.25), Setting::Double(0.25)),
        (tuple::of_real(-0.25), Setting::Double(-0.25)),
        (single.into(), Setting::Single(1.5)),
        (negative.into(), Setting::Single(-1.5)),
        (Bytes::from_static(b"\x26"), Setting::Boolean(false)),
        (Bytes::from_static(b"\x27\x15\x01"), Setting::Boolean(true)),
        (stamp.into(), Setting::Stamp([7; 12])),
    ];
    for (packed, setting) in cases {
        assert_eq!(Setting::parse(&packed), Ok(setting));
    }
    let code = |packed: &'static [u8]| {
        let parsed = Setting::parse(&Bytes::from_static(packed));
        parsed.map_err(|fault| fault.code)
    };
    assert_eq!(code(b""), Err(ErrorCode::INVALID_TUPLE_INDEX));
    assert_eq!(code(b"\x7f"), Err(ErrorCode::INVALID_TUPLE_TYPE));
}

#[test]
fn settings_open_after_the_first_reading() {
    let client = Client::new();
    client.answer([Err(LOST), Err(LOST), snapshot(10, [("b", 2), ("a", 1)])]);
    client.follow();
    client.bench.run_for(0.0);
    assert_eq!(client.told(), "");
    client.bench.run_for(1.5);
    assert_eq!(client.told(), "+b +a open");
    assert_eq!(client.asked(), [-1, -1, -1]);
    let every = KeyRange::new(Bytes::new(), Bytes::from_static(b"\xff")).unwrap();
    let within = client.settings.within(&every);
    let names: Vec<Bytes> = within.into_iter().map(|(name, _)| name).collect();
    assert_eq!(names, ["a", "b"]);
}

#[test]
fn only_newer_records_are_replayed() {
    let client = opened(10, [("a", 1), ("b", 2)]);
    client.publish(vec![record(10, [set("a", 9)]), record(20, [set("c", 3)])]);
    assert_eq!(client.told(), "+c announce");
    assert_eq!(client.integer("a"), Some(1));
    client.publish(vec![
        record(10, [set("a", 9)]),
        record(20, [set("c", 9)]),
        record(30, [clear("a", "c"), set("b", 5)]),
    ]);
    assert_eq!(client.told(), "-a -b +b announce");
    assert_eq!(client.integer("a"), None);
    assert_eq!(client.integer("b"), Some(5));
    assert_eq!(client.integer("c"), Some(3));
    client.publish(Vec::new());
    assert_eq!(client.told(), "");
    assert_eq!(client.asked(), [-1]);
}

#[test]
fn everything_is_read_again_after_missed_records() {
    let client = opened(10, [("a", 1)]);
    client.answer([snapshot(15, [("a", 2)]), snapshot(30, [("b", 3)])]);
    client.publish(vec![record(20, []), record(30, [set("b", 4)])]);
    assert_eq!(client.told(), "-a +a");
    client.bench.run_for(0.25);
    assert_eq!(client.told(), "+b announce");
    assert_eq!(client.integer("b"), Some(3));
    assert_eq!(client.asked(), [-1, 10, 10]);
}

#[test]
fn a_reset_history_is_read_only_once() {
    let client = opened(10, [("a", 1)]);
    client.answer([snapshot(12, [("a", 2)])]);
    client.publish(vec![record(i64::MAX, [])]);
    assert_eq!(client.told(), "-a +a announce");
    client.bench.run_for(5.0);
    assert_eq!(client.asked(), [-1, 10]);
}

#[test]
fn a_flawed_setting_is_forgotten() {
    let client = opened(10, [("a", 1)]);
    let flawed = Change::Set {
        name: Bytes::from_static(b"a"),
        value: Bytes::from_static(b"\x7f"),
    };
    client.publish(vec![record(10, []), record(20, [flawed, set("b", 1)])]);
    assert_eq!(client.told(), "doubt:2250 +b announce");
    assert_eq!(client.integer("a"), None);
}

#[test]
fn a_broken_listener_restarts_the_follower() {
    let client = opened(10, [("a", 1)]);
    client.desk.refusal.set(Some(LOST));
    client.publish(vec![record(10, []), record(20, [clear("a", "b")])]);
    let complaint = format!("-a complain:{}", LOST.code.0);
    assert_eq!(client.told(), complaint);
    assert_eq!(client.integer("a"), Some(1));
    client.bench.run_for(1.0);
    assert_eq!(client.told(), "-a announce");
    assert_eq!(client.integer("a"), None);
    assert_eq!(client.asked(), [-1]);
}

#[test]
fn a_cancelled_reading_still_draws_its_pause() {
    let client = Client::new();
    let following = client.follow();
    let expected = Dice::seeded(SEED);
    following.cancel();
    expected.below(1 << 20);
    assert_eq!(client.bench.dice.roll(), expected.roll());
    assert_eq!(client.told(), "");
}
