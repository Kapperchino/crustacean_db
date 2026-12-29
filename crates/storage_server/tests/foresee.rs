use std::{cell::RefCell, rc::Rc};

use crustacean_runtime::{fault::Fault, host::Operation};
use crustacean_storage_server::foresight::{ClearPolicy, Gaze, Seer, foresee};
use futures::{FutureExt, future::ready};

struct Eyes(Rc<RefCell<Vec<String>>>);

impl Seer for Eyes {
    fn look(&self, gaze: Gaze) -> Operation<()> {
        self.0.borrow_mut().push(format!("look {gaze:?}"));
        ready(Ok(())).boxed_local()
    }
    fn learn(&self, gaze: Gaze) {
        self.0.borrow_mut().push(format!("learn {gaze:?}"));
    }
}

fn seen(policy: ClearPolicy) -> Vec<String> {
    let notes = Rc::new(RefCell::new(Vec::new()));
    let outcome: Option<Result<(), Fault>> = foresee(Eyes(notes.clone()), policy).now_or_never();
    assert_eq!(outcome, Some(Ok(())));
    notes.take()
}

#[test]
fn next_keys_are_read_only_when_clears_widen() {
    assert_eq!(seen(ClearPolicy::Exact), ["look Values", "learn Values"]);
    assert_eq!(
        seen(ClearPolicy::Widening),
        [
            "look NextKeys",
            "learn NextKeys",
            "look Values",
            "learn Values"
        ]
    );
}
