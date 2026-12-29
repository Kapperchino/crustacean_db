use std::{cell::RefCell, rc::Rc};

use crustacean_core::error::ErrorCode;
use crustacean_runtime::{
    fault::Fault,
    last_first::{LastFirst, every, gathered, settled},
};
use futures::{FutureExt, executor::block_on, future::pending};

struct Leaving(u8, Rc<RefCell<Vec<u8>>>);

impl Drop for Leaving {
    fn drop(&mut self) {
        self.1.borrow_mut().push(self.0);
    }
}

#[test]
fn the_last_item_leaves_first() {
    let left = Rc::new(RefCell::new(Vec::new()));
    let leaving = |number| Leaving(number, left.clone());
    let mut items: LastFirst<_> = [1, 2, 3].map(leaving).into_iter().collect();
    items.clear();
    assert_eq!(left.take(), [3, 2, 1]);
    items.push(leaving(4));
    items.push(leaving(5));
    drop(items);
    assert_eq!(left.take(), [5, 4]);
}

#[test]
fn abandoned_works_leave_from_last_to_first() {
    let left = Rc::new(RefCell::new(Vec::new()));
    let stuck = |number| {
        let leaving = Leaving(number, left.clone());
        async move {
            let _leaving = leaving;
            pending::<Result<(), Fault>>().await
        }
    };
    let mut works = every([1, 2, 3].map(stuck)).boxed_local();
    assert!(works.as_mut().now_or_never().is_none());
    drop(works);
    assert_eq!(left.take(), [3, 2, 1]);
}

#[test]
fn every_work_tells_its_value_in_order() {
    let told = block_on(every([1, 2, 3].map(|number| async move { Ok(number) })));
    let failure = Fault::genuine(ErrorCode::TIMED_OUT);
    let failed = [Ok(1), Err(failure)].map(|outcome| async move { outcome });
    assert_eq!(told, Ok(vec![1, 2, 3]));
    assert_eq!(block_on(every(failed)), Err(failure));
}

#[test]
fn borrowed_works_leave_from_last_to_first() {
    let left = Rc::new(RefCell::new(Vec::new()));
    let numbers = [1, 2, 3];
    let held = |number: &u8| {
        let leaving = Leaving(*number, left.clone());
        async move {
            let _leaving = leaving;
            pending::<Result<(), Fault>>().await
        }
    };
    let mut works = gathered(numbers.iter().map(held)).boxed_local();
    assert!(works.as_mut().now_or_never().is_none());
    drop(works);
    assert_eq!(left.take(), [3, 2, 1]);
    let mut works = settled(numbers.iter().map(held)).boxed_local();
    assert!(works.as_mut().now_or_never().is_none());
    drop(works);
    assert_eq!(left.take(), [3, 2, 1]);
}

#[test]
fn borrowed_works_tell_their_values_in_order() {
    let numbers = [1, 2, 3];
    let told = block_on(gathered(
        numbers.iter().map(|number| async move { Ok(*number) }),
    ));
    let failure = Fault::genuine(ErrorCode::TIMED_OUT);
    let outcomes = [Ok(1), Err(failure)];
    let failed = block_on(gathered(
        outcomes.iter().map(|outcome| async move { *outcome }),
    ));
    let endured = block_on(settled(
        outcomes.iter().map(|outcome| async move { *outcome }),
    ));
    assert_eq!(told, Ok(vec![1, 2, 3]));
    assert_eq!(failed, Err(failure));
    assert_eq!(endured, outcomes);
}
