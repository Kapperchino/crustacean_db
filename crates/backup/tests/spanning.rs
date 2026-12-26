mod bench;

use std::{cell::RefCell, collections::VecDeque, ops::Range, rc::Rc};

use bytes::Bytes;
use crustacean_backup::{
    actor::Actor,
    container::spanning::{Blocks, RangeSource, span_of},
    database::Row,
};
use crustacean_core::{error::ErrorCode, key::KeyRange};
use crustacean_runtime::{fault::Fault, host::Operation};
use futures::FutureExt;

use bench::{Bench, Dice};

const DISCONNECTED: Fault = Fault::genuine(ErrorCode(1026));
const DAMAGED: Fault = Fault::genuine(ErrorCode(2368));
const BLOCKS: Blocks = Blocks {
    file_bytes: 25,
    block_bytes: 10,
};

#[derive(Clone)]
struct Tape {
    bench: Bench,
    faults: Rc<RefCell<VecDeque<Fault>>>,
    read: Rc<RefCell<Vec<Range<i64>>>>,
}

impl RangeSource for Tape {
    type Host = Bench;
    type File = ();

    fn host(&self) -> &Bench {
        &self.bench
    }

    fn open(&self) -> Operation<()> {
        async { Ok(()) }.boxed_local()
    }

    fn rows(&self, _: &(), extent: Range<i64>) -> Operation<Vec<Row>> {
        let rows = [extent.start, extent.end].map(|position| Row {
            key: Bytes::from(format!("{position:02}")),
            value: Bytes::new(),
        });
        let fault = self.faults.borrow_mut().pop_front();
        self.read.borrow_mut().push(extent);
        async move { fault.map_or(Ok(rows.into()), Err) }.boxed_local()
    }
}

fn span(faults: &[Fault]) -> (Result<KeyRange, Fault>, usize) {
    let bench = Bench::new(&Dice::seeded(1));
    let tape = Tape {
        bench: bench.clone(),
        faults: Rc::new(RefCell::new(faults.iter().copied().collect())),
        read: Rc::default(),
    };
    let source = tape.clone();
    let measured = Actor::launch(async move { span_of(&source, BLOCKS).await });
    let outcome = bench.finish(&measured);
    let read = tape.read.borrow().len();
    (outcome, read)
}

#[test]
fn a_span_reaches_from_the_first_to_the_last_block() {
    let (span, read) = span(&[]);
    assert_eq!(
        span,
        Ok(KeyRange::new(Bytes::from("00"), Bytes::from("25")).expect("an ordered range"))
    );
    assert_eq!(read, 3);
}

#[test]
fn a_lost_connection_starts_the_file_again() {
    let (span, read) = span(&[DISCONNECTED, DISCONNECTED]);
    assert!(span.is_ok());
    assert_eq!(read, 5);
}

#[test]
fn a_damaged_block_ends_the_search() {
    let (span, read) = span(&[DAMAGED]);
    assert_eq!(span, Err(DAMAGED));
    assert_eq!(read, 1);
}
