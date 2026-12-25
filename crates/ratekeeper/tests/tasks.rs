use std::{cell::RefCell, rc::Rc};

use crustacean_ratekeeper::{channel::Channel, nursery::Nursery};
use crustacean_runtime::{
    fault::Fault,
    promise::{Promise, Promised},
};

type Record = Rc<RefCell<Vec<u32>>>;

struct Mark {
    number: u32,
    record: Record,
}

impl Drop for Mark {
    fn drop(&mut self) {
        self.record.borrow_mut().push(self.number);
    }
}

#[test]
fn unfinished_work_ends_in_the_order_it_was_added() {
    let record = Record::default();
    let nursery = Nursery::default();
    let gate = Promise::<()>::default();
    (0..4).for_each(|number| {
        let mark = Mark {
            number,
            record: record.clone(),
        };
        let wait = match number {
            1 => gate.promised(),
            _ => Promised::never(),
        };
        nursery.add(async move {
            let _mark = mark;
            wait.await
        });
    });
    gate.settle(Ok(()));
    assert_eq!(*record.borrow(), [1]);
    drop(nursery);
    assert_eq!(*record.borrow(), [1, 0, 2, 3]);
}

#[test]
fn the_first_fault_is_the_failure_of_the_nursery() {
    let nursery = Nursery::default();
    let failure = nursery.failure();
    nursery.add(async { Ok(()) });
    nursery.add(async { Err(Fault::CANCELLED) });
    assert_eq!(failure.outcome(), None);
    nursery.add(async { Err(Fault::INTERNAL) });
    nursery.add(async { Err(Fault::IO) });
    assert_eq!(failure.outcome(), Some(Err(Fault::INTERNAL)));
}

#[test]
fn a_failed_assertion_is_a_failure_of_the_nursery() {
    let nursery = Nursery::default();
    nursery.add(async { panic!("the work asserts something") });
    assert_eq!(nursery.failure().outcome(), Some(Err(Fault::INTERNAL)));
}

#[test]
fn letters_are_received_in_order_and_at_once() {
    let record = Record::default();
    let channel = Rc::new(Channel::default());
    channel.send(1);
    channel.send(2);
    let nursery = Nursery::default();
    let (reader, received) = (channel.clone(), record.clone());
    nursery.add(async move {
        loop {
            let letter = reader.receive().await;
            received.borrow_mut().push(letter);
        }
    });
    assert_eq!(*record.borrow(), [1, 2]);
    channel.send(3);
    assert_eq!(*record.borrow(), [1, 2, 3]);
}
