use std::{cell::RefCell, rc::Rc};

use crustacean_log_cursor::launched::Launched;
use futures::FutureExt;

struct Watch(Rc<RefCell<Vec<&'static str>>>, &'static str);

impl Drop for Watch {
    fn drop(&mut self) {
        self.0.borrow_mut().push(self.1);
    }
}

#[test]
fn what_work_holds_goes_after_its_waiters_are_told() {
    let events = Rc::new(RefCell::new(Vec::new()));
    let (open, gate) = futures::channel::oneshot::channel::<()>();
    let held = Watch(events.clone(), "released");
    let work = Launched::holding(async move {
        let _opened = gate.await;
        Ok(((), held))
    });
    let told = events.clone();
    let mut waiter = Launched::start(async move {
        work.await?;
        told.borrow_mut().push("told");
        Ok(())
    });
    assert!(open.send(()).is_ok());
    assert!((&mut waiter).now_or_never().is_some());
    assert_eq!(*events.borrow(), ["told", "released"]);
}
