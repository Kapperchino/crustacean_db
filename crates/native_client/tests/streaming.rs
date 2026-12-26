use std::{cell::RefCell, rc::Rc};

use bytes::Bytes;
use crustacean_bench::{bench::Bench, dice::Dice};
use crustacean_core::error::ErrorCode;
use crustacean_native_client::{
    chart::{Direction, END},
    journey::Shard,
    streaming::{
        Arrival, Condition, Fragment, Parcel, Portion, Route, Turn, pieces, stream_fragment,
    },
};
use crustacean_runtime::{
    fault::Fault,
    host::{Hosted, Operation},
};
use futures::{
    FutureExt,
    executor::block_on,
    future::{pending, ready},
};

fn key(text: &'static str) -> Bytes {
    Bytes::from_static(text.as_bytes())
}

fn shard(begin: &'static str, end: &'static str) -> Shard {
    Shard {
        begin: key(begin),
        end: key(end),
    }
}

fn portion(rows: i32, last: &'static str, more: bool) -> Portion {
    Portion {
        rows,
        last: key(last),
        more,
    }
}

#[test]
fn a_fragment_ends_where_its_keys_end() {
    let mut route = Route::new(shard("", "m"), Direction::Forward);
    route.enter(vec![shard("", "f"), shard("f", "m")]).unwrap();
    let (parcel, turn) = route.digest(&portion(2, "c", true)).unwrap();
    assert_eq!((parcel.through, turn), (None, Turn::Stay));
    assert!(parcel.from_start);
    assert_eq!(route.shard(), &shard("c\0", "f"));
    let (parcel, turn) = route.digest(&portion(0, "", false)).unwrap();
    assert_eq!((parcel.through, turn), (Some(key("f")), Turn::NextShard));
    let (parcel, turn) = route.digest(&portion(1, "g", false)).unwrap();
    assert_eq!((parcel.through, turn), (Some(key("m")), Turn::Finish));
    assert!(!parcel.from_start && !parcel.to_end);
}

#[test]
fn a_reply_that_reaches_the_first_key_ends_a_backward_shard() {
    let mut route = Route::new(
        Shard {
            begin: key("a"),
            end: END,
        },
        Direction::Backward,
    );
    let reached = Shard {
        begin: key("f"),
        end: END,
    };
    route.enter(vec![reached]).unwrap();
    let (parcel, turn) = route.digest(&portion(3, "f", true)).unwrap();
    assert_eq!((parcel.through, turn), (Some(key("f")), Turn::Relocate));
    assert_eq!(route.keys(), &shard("a", "f"));
}

#[test]
fn a_promise_of_more_needs_a_row() {
    let mut route = Route::new(shard("a", "b"), Direction::Forward);
    route.enter(vec![shard("a", "b")]).unwrap();
    assert!(route.digest(&portion(0, "", true)).is_err());
    assert!(route.enter(Vec::new()).is_err());
}

#[test]
fn split_points_divide_a_shard_in_reading_order() {
    let points = vec![key("a"), key("c"), key("e")];
    assert_eq!(
        pieces(&shard("a", "e"), points.clone(), Direction::Forward),
        [shard("a", "c"), shard("c", "e")]
    );
    assert_eq!(
        pieces(&shard("a", "f"), points, Direction::Backward),
        [shard("e", "f"), shard("c", "e"), shard("a", "c")]
    );
}

struct Model {
    dice: Dice,
    rows: Vec<Bytes>,
    direction: Direction,
    asked: Shard,
    reply: Vec<Bytes>,
    more: bool,
    delivered: Vec<Bytes>,
    through: Option<Bytes>,
    ending: Option<Result<(), Fault>>,
}

#[derive(Clone)]
struct Desk {
    bench: Bench,
    model: Rc<RefCell<Model>>,
}

impl Hosted for Desk {
    type Host = Bench;

    fn host(&self) -> &Bench {
        &self.bench
    }
}

fn done<T: 'static>(outcome: Result<T, Fault>) -> Operation<T> {
    ready(outcome).boxed_local()
}

impl Model {
    fn within(&self, keys: &Shard) -> Vec<Bytes> {
        let inside = |row: &&Bytes| keys.begin <= **row && **row < keys.end;
        let mut rows: Vec<_> = self.rows.iter().filter(inside).cloned().collect();
        match self.direction {
            Direction::Forward => rows,
            Direction::Backward => {
                rows.reverse();
                rows
            }
        }
    }

    fn answer(&mut self) -> Result<(), Fault> {
        let left = self.within(&self.asked);
        let count = self.dice.below(left.len() as u64 + 1) as usize;
        self.more = count > 0 && (count < left.len() || self.dice.below(2) == 0);
        self.reply = match self.more {
            true => left[..count].to_vec(),
            false => left,
        };
        match self.dice.below(6) {
            0 => Err(ErrorCode::WRONG_SHARD_SERVER),
            1 => Err(ErrorCode::BROKEN_PROMISE),
            2 if self.reply.is_empty() => Err(ErrorCode::END_OF_STREAM),
            _ => Ok(()),
        }
        .map_err(Fault::genuine)
    }

    fn take(&mut self) {
        self.delivered.append(&mut self.reply);
        let last = self.delivered.last().cloned();
        let more = self.more;
        let narrowed = last.filter(|_| more);
        match (self.direction, narrowed) {
            (Direction::Forward, Some(last)) => {
                self.asked.begin = [&last[..], b"\0"].concat().into();
            }
            (Direction::Backward, Some(last)) => self.asked.end = last,
            (_, None) => {}
        }
    }
}

impl Fragment for Desk {
    fn locate(&self, keys: &Shard) -> Operation<Vec<Shard>> {
        let model = self.model.borrow();
        let middle = Bytes::from(vec![b'a' + model.dice.below(26) as u8]);
        let shards = match keys.begin < middle && middle < keys.end {
            true => pieces(keys, vec![middle], model.direction),
            false => vec![keys.clone()],
        };
        let served = shards.len() - model.dice.below(shards.len() as u64) as usize;
        done(Ok(shards[..served].to_vec()))
    }
    fn prepare(&self, _shard: usize, keys: &Shard) -> Result<(), Fault> {
        self.model.borrow_mut().asked = keys.clone();
        Ok(())
    }
    fn begin(&self) {}
    fn replicas(&self) -> Vec<Condition> {
        let model = self.model.borrow();
        let condition = |_| match model.dice.below(3) {
            0 => Condition::Failed,
            _ => Condition::Healthy,
        };
        (0..3).map(condition).collect()
    }
    fn await_replica(&self) -> Operation<()> {
        done(Ok(()))
    }
    fn replaced(&self) -> Operation<()> {
        pending().boxed_local()
    }
    fn open(&self, replica: usize) {
        assert!(replica < 3);
    }
    fn drained(&self) -> Operation<()> {
        done(Ok(()))
    }
    fn next(&self) -> Operation<()> {
        done(self.model.borrow_mut().answer())
    }
    fn count_reply(&self) {}
    fn accept(&self, arrival: Arrival) -> Portion {
        let model = self.model.borrow();
        assert!(arrival == Arrival::Reply || model.reply.is_empty());
        Portion {
            rows: model.reply.len() as i32,
            last: model.reply.last().cloned().unwrap_or_default(),
            more: model.more,
        }
    }
    fn send(&self, parcel: &Parcel) {
        let mut model = self.model.borrow_mut();
        model.take();
        model.through = parcel.through.clone();
    }
    fn finish(&self) {
        self.model.borrow_mut().ending = Some(Ok(()));
    }
    fn fail(&self, fault: Fault) {
        self.model.borrow_mut().ending = Some(Err(fault));
    }
    fn tell_twin(&self, _fault: Fault) {}
    fn forget(&self, _keys: &Shard) {}
    fn wait_out(&self) -> Operation<()> {
        done(Ok(()))
    }
}

fn delivers_every_row_once(seed: u64, direction: Direction) {
    let dice = Dice::seeded(seed);
    let keys = shard("b", "y");
    let mut rows: Vec<_> = (0..dice.below(40))
        .map(|_| {
            Bytes::from(vec![
                b'a' + dice.below(26) as u8,
                b'a' + dice.below(3) as u8,
            ])
        })
        .collect();
    rows.sort();
    rows.dedup();
    let bench = Bench::new(dice.clone());
    let model = Model {
        dice,
        rows,
        direction,
        asked: keys.clone(),
        reply: Vec::new(),
        more: false,
        delivered: Vec::new(),
        through: None,
        ending: None,
    };
    let expected = model.within(&keys);
    let desk = Desk {
        bench,
        model: Rc::new(RefCell::new(model)),
    };
    block_on(stream_fragment(desk.clone(), keys, direction)).unwrap();
    let model = desk.model.borrow();
    assert_eq!(model.delivered, expected, "seed {seed}");
    assert_eq!(model.ending, Some(Ok(())));
    let edge = match direction {
        Direction::Forward => key("y"),
        Direction::Backward => key("b"),
    };
    assert_eq!(model.through, Some(edge));
}

#[test]
fn every_row_is_delivered_once_whatever_the_shards_do() {
    for seed in 0..2000 {
        delivers_every_row_once(seed, Direction::Forward);
        delivers_every_row_once(seed, Direction::Backward);
    }
}
