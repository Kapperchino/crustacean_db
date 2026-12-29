mod bench;

use std::{
    cell::{Cell, RefCell},
    collections::BTreeSet,
    rc::Rc,
};

use bench::{Bench, Dice};
use crustacean_backup::{
    actor::Actor,
    restore::batch_requests::{Chatter, Circular, Profiling, RequestKnobs, Requests},
    uid::Uid,
};
use crustacean_core::error::ErrorCode;
use crustacean_runtime::{fault::Fault, host::Operation};
use futures::FutureExt;

const OUTAGE: Fault = Fault::genuine(ErrorCode(1100));

#[derive(Clone)]
struct Round {
    bench: Bench,
    count: usize,
    failing: Rc<RefCell<BTreeSet<usize>>>,
    renewals: Rc<Cell<usize>>,
    sent: Rc<RefCell<Vec<usize>>>,
}

impl Requests for Round {
    type Answer = usize;

    fn count(&self) -> usize {
        self.count
    }

    fn recipient(&self, index: usize) -> Uid {
        Uid([index as u64 % 3, 7])
    }

    fn describe(&self, index: usize) -> String {
        format!("request {index}")
    }

    fn send(&self, index: usize) -> Operation<usize> {
        self.sent.borrow_mut().push(index);
        let failure = self.failing.borrow_mut().remove(&index);
        let pause = self.bench.soon();
        async move {
            pause.await?;
            match failure {
                true => Err(OUTAGE),
                false => Ok(index * 10),
            }
        }
        .boxed_local()
    }

    fn renew(&self) {
        self.renewals.set(self.renewals.get() + 1);
    }

    fn unique_id(&self) -> Uid {
        Uid([self.bench.dice.roll(), 0])
    }
}

fn round(bench: &Bench, count: usize) -> Round {
    Round {
        bench: bench.clone(),
        count,
        failing: Rc::default(),
        renewals: Rc::default(),
        sent: Rc::default(),
    }
}

fn answers(bench: &Bench, requests: Round) -> Result<Vec<usize>, Fault> {
    let knobs = RequestKnobs {
        parallel_replies: 1 + bench.dice.below(6) as i64,
        straggler_seconds: 0,
        chatter: Chatter::Logged,
        profiling: Profiling::On,
    };
    let host = bench.clone();
    let answering = Actor::launch(async move {
        let circular = Circular {
            host: &host,
            knobs,
            requests,
        };
        circular.answers().await
    });
    bench.finish(&answering)
}

#[test]
fn every_answer_keeps_the_place_of_its_request() {
    (1..500).for_each(|seed| {
        let bench = Bench::new(&Dice::seeded(seed));
        let count = 1 + bench.dice.below(12) as usize;
        let requests = round(&bench, count);
        let expected: Vec<usize> = (0..count).map(|index| index * 10).collect();
        assert_eq!(answers(&bench, requests.clone()), Ok(expected));
        assert_eq!(requests.renewals.get(), 0);
        assert!(requests.sent.borrow().iter().copied().eq(0..count));
        let profiled = bench.events(c"ProfileSendRequestBatchLatency");
        assert_eq!(profiled.len(), count);
    });
}

#[test]
fn a_lost_answer_renews_and_repeats_the_whole_batch() {
    (1..500).for_each(|seed| {
        let bench = Bench::new(&Dice::seeded(seed));
        let count = 1 + bench.dice.below(12) as usize;
        let requests = round(&bench, count);
        requests
            .failing
            .borrow_mut()
            .insert(bench.dice.below(count as u64) as usize);
        let expected: Vec<usize> = (0..count).map(|index| index * 10).collect();
        assert_eq!(
            answers(&bench, requests.clone()),
            Ok(expected),
            "seed {seed}"
        );
        assert_eq!(requests.renewals.get(), 1, "seed {seed}");
        assert_eq!(requests.sent.borrow().len(), 2 * count);
        let complaints = bench.events(c"FastRestoreSendBatchRequests");
        assert_eq!(complaints.len(), 1 + count);
    });
}

#[test]
fn an_empty_batch_is_answered_at_once() {
    let bench = Bench::new(&Dice::seeded(1));
    assert_eq!(answers(&bench, round(&bench, 0)), Ok(Vec::new()));
}
