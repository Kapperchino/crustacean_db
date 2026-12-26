use std::{
    cell::{Cell, RefCell},
    collections::VecDeque,
    rc::Rc,
};

use bytes::Bytes;
use crustacean_bench::{bench::Bench, dice::Dice};
use crustacean_core::error::ErrorCode;
use crustacean_native_client::profiling::{
    Chunk, Excess, Lot, Opening, Profiling, Report, Slicing, Terms, batch, upload,
};
use crustacean_runtime::{
    eventual::Eventual,
    fault::Fault,
    host::{Hosted, Operation},
};
use futures::{FutureExt, future::ready};

const TOO_LARGE: Fault = Fault::genuine(ErrorCode::TRANSACTION_TOO_LARGE);
const CONFLICT: Fault = Fault::genuine(ErrorCode::NOT_COMMITTED);

fn chunk(size: usize) -> Chunk {
    Chunk {
        key: Bytes::from_static(b"12345"),
        value: Bytes::from(vec![0; size - 5]),
    }
}

#[test]
fn reports_are_cut_into_stamped_chunks() {
    let report = Report {
        name: Bytes::from_static(b"me"),
        body: Bytes::from_static(b"abcde"),
    };
    let slicing = Slicing {
        bytes: 2,
        id: Bytes::from_static(b"ID"),
    };
    let chunks = report.chunks(b"pre", &slicing);
    let values: Vec<&[u8]> = chunks.iter().map(|chunk| chunk.value.as_ref()).collect();
    assert_eq!(values, [b"ab".as_slice(), b"cd", b"e"]);
    assert_eq!(
        chunks[1].key.as_ref(),
        b"pre\0\0\0\0\0\0\0\0\0\0/ID/\0\0\0\x02\0\0\0\x03/me/\x03\0\0\0"
    );
    let nameless = Report {
        name: Bytes::new(),
        body: Bytes::from_static(b"a"),
    };
    assert_eq!(
        nameless.chunks(b"pre", &slicing)[0].key.as_ref(),
        b"pre\0\0\0\0\0\0\0\0\0\0/ID/\0\0\0\x01\0\0\0\x01/\x03\0\0\0"
    );
}

#[test]
fn batches_fill_a_transaction() {
    let chunks = [chunk(20), chunk(10), chunk(10)];
    assert_eq!(batch(&chunks, 30, Opening::Checked).len(), 2);
    assert_eq!(batch(&chunks, 15, Opening::Checked).len(), 0);
    assert_eq!(batch(&chunks, 15, Opening::Forced).len(), 1);
    assert_eq!(batch(&chunks, 99, Opening::Checked).len(), 3);
}

#[test]
fn the_oldest_rows_cover_the_excess() {
    let rows = [10, 20, 30];
    assert_eq!(Excess::of(&rows, 25), Excess { rows: 2, bytes: 30 });
    assert_eq!(Excess::of(&rows, 30), Excess { rows: 2, bytes: 30 });
    assert_eq!(Excess::of(&rows, 99), Excess { rows: 3, bytes: 60 });
    assert_eq!(Excess::of(&[], 5), Excess { rows: 0, bytes: 0 });
}

#[derive(Clone)]
struct Client {
    bench: Bench,
    commits: Rc<RefCell<VecDeque<Result<(), Fault>>>>,
    refreshes: Rc<Cell<usize>>,
    lot: Lot,
    total: Rc<Cell<i64>>,
    told: Rc<RefCell<Vec<String>>>,
    rest: Rc<Cell<f64>>,
}

impl Client {
    fn new(commits: impl IntoIterator<Item = Result<(), Fault>>, lot: Lot) -> Self {
        Self {
            bench: Bench::new(Dice::seeded(1)),
            commits: Rc::new(RefCell::new(commits.into_iter().collect())),
            refreshes: Rc::default(),
            lot,
            total: Rc::new(Cell::new(100)),
            told: Rc::default(),
            rest: Rc::new(Cell::new(1.0)),
        }
    }

    fn tell(&self, step: impl Into<String>) {
        self.told.borrow_mut().push(step.into());
    }

    fn told(&self) -> String {
        self.told.borrow().join(" ")
    }
}

impl Hosted for Client {
    type Host = Bench;

    fn host(&self) -> &Bench {
        &self.bench
    }
}

impl Profiling for Client {
    fn refresh(&self) -> Operation<()> {
        self.refreshes.set(self.refreshes.get() + 1);
        ready(Ok(())).boxed_local()
    }

    fn rest(&self) -> f64 {
        self.rest.replace(self.rest.get() * 2.0)
    }

    fn reports(&self) -> Vec<Report> {
        vec![Report {
            name: Bytes::new(),
            body: Bytes::from_static(b"abcd"),
        }]
    }

    fn slicing(&self) -> Slicing {
        Slicing {
            bytes: 2,
            id: Bytes::from_static(b"ID"),
        }
    }

    fn capacity(&self) -> usize {
        100
    }

    fn forget_reports(&self) {
        self.tell("forget");
    }

    fn configured(&self) -> Operation<()> {
        ready(Ok(())).boxed_local()
    }

    fn lot(&self) -> Lot {
        self.lot
    }

    fn most_kept(&self) -> i64 {
        70
    }

    fn begin(&self) {}

    fn put(&self, chunk: &Chunk) {
        self.tell(String::from_utf8_lossy(&chunk.value));
    }

    fn count(&self, bytes: i64) {
        self.tell(bytes.to_string());
        self.total.set(self.total.get() + bytes.min(0));
    }

    fn commit(&self) -> Operation<()> {
        let outcome = self.commits.borrow_mut().pop_front().unwrap_or(Ok(()));
        ready(outcome).boxed_local()
    }

    fn recover(&self, fault: Fault) -> Operation<()> {
        self.tell("again");
        ready(match fault == CONFLICT {
            true => Ok(()),
            false => Err(fault),
        })
        .boxed_local()
    }

    fn lament(&self, _fault: Fault, bytes: usize) {
        self.tell(format!("lost {bytes}"));
    }

    fn give_up(&self, _fault: Fault) {
        self.tell("give up");
    }

    fn announce_trim(&self) {
        self.tell("trim");
    }

    fn read_total(&self) -> Operation<()> {
        ready(Ok(())).boxed_local()
    }

    fn total(&self) -> Option<i64> {
        Some(self.total.get())
    }

    fn read_oldest(&self, bytes: i64) -> Operation<()> {
        self.tell(format!("read {bytes}"));
        ready(Ok(())).boxed_local()
    }

    fn oldest(&self) -> Vec<i64> {
        vec![20]
    }

    fn clear_oldest(&self, rows: usize, bytes: i64) {
        self.tell(format!("clear {rows} {bytes}"));
    }
}

fn terms(least_capacity: usize) -> Terms {
    Terms {
        prefix: Bytes::from_static(b"pre"),
        least_capacity,
        most_read: 25,
    }
}

#[test]
fn reports_are_sent_in_smaller_parts_when_they_are_too_large() {
    let commits = [Err(CONFLICT), Err(TOO_LARGE)];
    let client = Client::new(commits, Lot::Lost);
    let _work = Eventual::launch(upload(client.clone(), terms(10)));
    assert_eq!(
        client.told(),
        "ab cd 56 again ab cd 56 again ab 28 cd 28 forget"
    );
}

#[test]
fn a_part_is_never_smaller_than_one_value() {
    let client = Client::new([Err(TOO_LARGE)], Lot::Lost);
    let _work = Eventual::launch(upload(client.clone(), terms(90)));
    assert_eq!(client.told(), "ab cd 56 again forget give up");
}

#[test]
fn lost_reports_are_given_up_after_ten_failures() {
    let client = Client::new([Err(CONFLICT); 10], Lot::Lost);
    let _work = Eventual::launch(upload(client.clone(), terms(10)));
    let told = client.told();
    assert_eq!(told.matches("again").count(), 9);
    assert!(told.ends_with("ab cd 56 lost 64 forget give up"));
}

#[test]
fn old_reports_are_trimmed_until_they_fit() {
    let client = Client::new([], Lot::Won);
    let _work = Eventual::launch(upload(client.clone(), terms(10)));
    assert_eq!(
        client.told(),
        "ab cd 56 forget trim read 25 clear 1 20 -20 read 10 clear 1 20 -20"
    );
}

#[test]
fn the_rest_is_asked_for_anew_after_every_upload() {
    let client = Client::new([], Lot::Lost);
    let _work = Eventual::launch(upload(client.clone(), terms(10)));
    let uploads = [1.5, 1.0, 1.0].map(|seconds| {
        client.bench.run_for(seconds);
        client.refreshes.get()
    });
    assert_eq!(uploads, [2, 2, 3]);
}
