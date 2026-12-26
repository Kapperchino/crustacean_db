use std::{cell::RefCell, rc::Rc};

use crustacean_bench::{bench::Bench, dice::Dice};
use crustacean_core::error::ErrorCode;
use crustacean_native_client::departure::{Afterlife, Committing, Watches, commit};
use crustacean_runtime::{
    eventual::Eventual,
    fault::Fault,
    host::{Hosted, Operation},
};
use futures::{FutureExt, future::ready};

const CONFLICT: Fault = Fault::genuine(ErrorCode::NOT_COMMITTED);

#[derive(Clone)]
struct Client {
    bench: Bench,
    outcome: Result<(), Fault>,
    watches: Watches,
    afterlife: Afterlife,
    told: Rc<RefCell<Vec<&'static str>>>,
}

impl Client {
    fn tell(&self, step: &'static str) {
        self.told.borrow_mut().push(step);
    }
}

impl Hosted for Client {
    type Host = Bench;

    fn host(&self) -> &Bench {
        &self.bench
    }
}

impl Committing for Client {
    fn commit(&self) -> Operation<()> {
        ready(self.outcome).boxed_local()
    }

    fn sample(&self) {
        self.tell("sample");
    }

    fn watches(&self) -> Watches {
        self.watches
    }

    fn set_up_watches(&self) {
        self.tell("watch");
    }

    fn cancel_watches(&self, _fault: Fault) {
        self.tell("unwatch");
    }

    fn spoil_stamp(&self) {
        self.tell("spoil");
    }

    fn afterlife(&self) -> Afterlife {
        self.afterlife
    }

    fn reset(&self) {
        self.tell("reset");
    }
}

#[test]
fn commits_settle_watches_and_stamps() {
    let cases = [
        (Ok(()), Watches::Waiting, Afterlife::Kept, "sample watch"),
        (Ok(()), Watches::None, Afterlife::Reset, "sample reset"),
        (Err(CONFLICT), Watches::None, Afterlife::Kept, "spoil"),
        (
            Err(CONFLICT),
            Watches::Waiting,
            Afterlife::Reset,
            "unwatch spoil reset",
        ),
    ];
    for (outcome, watches, afterlife, told) in cases {
        let client = Client {
            bench: Bench::new(Dice::seeded(1)),
            outcome,
            watches,
            afterlife,
            told: Rc::default(),
        };
        let work = Eventual::launch(commit(client.clone()));
        assert_eq!(work.outcome(), Some(&outcome));
        assert_eq!(client.told.borrow().join(" "), told);
    }
}
