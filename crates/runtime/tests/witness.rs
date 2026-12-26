use std::{cell::RefCell, future::pending};

use crustacean_core::error::ErrorCode;
use crustacean_runtime::{fault::Fault, witness::witnessed};
use futures::FutureExt;

const FAULT: Fault = Fault::genuine(ErrorCode::TIMED_OUT);

#[test]
fn failed_and_abandoned_work_is_told() {
    let told = RefCell::new(Vec::new());
    let tell = |fault| told.borrow_mut().push(fault);
    let done = witnessed(tell, async { Ok(1) });
    assert_eq!(done.now_or_never(), Some(Ok(1)));
    assert!(told.borrow().is_empty());
    let failed = witnessed(tell, async { Err::<(), _>(FAULT) });
    assert_eq!(failed.now_or_never(), Some(Err(FAULT)));
    let abandoned = witnessed(tell, pending::<Result<(), Fault>>());
    assert_eq!(abandoned.now_or_never(), None);
    assert_eq!(*told.borrow(), [FAULT, Fault::CANCELLED]);
}
