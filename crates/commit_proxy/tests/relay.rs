use std::{
    cell::{Cell, RefCell},
    rc::Rc,
};

use crustacean_commit_proxy::relay::{Broadcast, Receipt, Relay, broadcast, relays};
use crustacean_core::error::ErrorCode;
use crustacean_runtime::{fault::Fault, host::Operation, promise::Promise, tasks::TaskId};
use futures::FutureExt;

#[test]
fn every_listener_is_told_by_exactly_one_other() {
    for listeners in 0..60 {
        for fanout in 0..9 {
            let relays: Vec<_> = relays(listeners, fanout).collect();
            assert!(relays.len() <= fanout);
            let told: Vec<_> = relays
                .iter()
                .flat_map(|relay| [relay.to].into_iter().chain(relay.onwards.clone()))
                .collect();
            let expected: Vec<_> = (0..listeners).filter(|_| fanout > 0).collect();
            assert_eq!(told, expected);
        }
    }
    let onwards = |to, end| Relay {
        to,
        onwards: to + 1..end,
    };
    let split: Vec<_> = relays(10, 4).collect();
    assert_eq!(
        split,
        [onwards(0, 2), onwards(2, 5), onwards(5, 7), onwards(7, 10)]
    );
}

#[derive(Clone, Default)]
struct Letter {
    sent: Rc<RefCell<Vec<Promise<()>>>>,
    acknowledged: Rc<Cell<usize>>,
}

impl Broadcast for Letter {
    fn listeners(&self) -> usize {
        5
    }

    fn send(&self, _relay: Relay) -> Operation<()> {
        let answer = Promise::default();
        self.sent.borrow_mut().push(answer.clone());
        answer.promised().boxed_local()
    }

    fn acknowledge(&self) {
        self.acknowledged.set(self.acknowledged.get() + 1);
    }
}

#[test]
fn a_broadcast_is_acknowledged_after_everyone_answered() {
    let start = |receipt| {
        let letter = Letter::default();
        let outcome = Rc::new(Cell::new(None));
        let ended = outcome.clone();
        TaskId::spawn(broadcast(letter.clone(), 2, receipt), move |result| {
            ended.set(Some(result));
        });
        (letter, outcome)
    };
    let (letter, outcome) = start(Receipt::Expected);
    let sent = letter.sent.take();
    assert_eq!(sent.len(), 2);
    sent[1].settle(Ok(()));
    assert_eq!((letter.acknowledged.get(), outcome.get()), (0, None));
    sent[0].settle(Ok(()));
    assert_eq!(
        (letter.acknowledged.get(), outcome.get()),
        (1, Some(Ok(())))
    );
    let (letter, outcome) = start(Receipt::Omitted);
    letter
        .sent
        .take()
        .iter()
        .for_each(|answer| answer.settle(Ok(())));
    assert_eq!(
        (letter.acknowledged.get(), outcome.get()),
        (0, Some(Ok(())))
    );
    let (letter, outcome) = start(Receipt::Expected);
    let failed = Fault::genuine(ErrorCode::IO_ERROR);
    letter.sent.take()[1].settle(Err(failed));
    assert_eq!(
        (letter.acknowledged.get(), outcome.get()),
        (0, Some(Err(failed)))
    );
}
