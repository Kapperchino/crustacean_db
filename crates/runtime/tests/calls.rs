use std::{cell::RefCell, ops::ControlFlow};

use crustacean_core::error::ErrorCode;
use crustacean_runtime::{
    calls::{Duty, next_call, serve},
    eventual::Settler,
    fault::Fault,
    host::Operation,
};
use futures::{
    FutureExt,
    executor::block_on,
    future::{pending, ready},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Call {
    Failure,
    Request,
    Tick,
}

const CALLS: &[Call] = &[Call::Failure, Call::Request, Call::Tick];

#[test]
fn a_later_call_is_not_opened_while_an_earlier_one_is_ready() {
    let opened = RefCell::new(Vec::new());
    let listen = |call| {
        opened.borrow_mut().push(call);
        match call {
            Call::Failure => pending().boxed_local(),
            Call::Request | Call::Tick => ready(Ok(())).boxed_local(),
        }
    };
    let arrived = block_on(next_call(CALLS, listen));
    assert_eq!(arrived, (Call::Request, Ok(())));
    assert_eq!(*opened.borrow(), [Call::Failure, Call::Request]);
}

#[test]
fn the_first_of_several_arrivals_in_order_is_taken() {
    let settlers = [
        Settler::<()>::default(),
        Settler::default(),
        Settler::default(),
    ];
    let listen = |call: Call| {
        settlers[call as usize]
            .eventual()
            .into_future()
            .boxed_local()
    };
    let mut waiting = next_call(CALLS, listen).boxed_local();
    assert!((&mut waiting).now_or_never().is_none());
    settlers[2].settle(Ok(()));
    settlers[1].settle(Ok(()));
    assert_eq!(waiting.now_or_never(), Some((Call::Request, Ok(()))));
}

struct Desk {
    answered: RefCell<Vec<Call>>,
    script: RefCell<Vec<(Call, Result<(), Fault>)>>,
}

impl Duty for Desk {
    type Call = Call;

    const CALLS: &'static [Call] = CALLS;

    fn listen(&self, call: Call) -> Operation<()> {
        let mut script = self.script.borrow_mut();
        match script.first() {
            Some((next, _)) if *next == call => {
                let (_, arrived) = script.remove(0);
                ready(arrived).boxed_local()
            }
            _ => pending().boxed_local(),
        }
    }

    fn answer(&self, call: Call) -> Result<ControlFlow<()>, Fault> {
        self.answered.borrow_mut().push(call);
        Ok(match call {
            Call::Failure | Call::Request => ControlFlow::Continue(()),
            Call::Tick => ControlFlow::Break(()),
        })
    }
}

fn desk(script: impl IntoIterator<Item = (Call, Result<(), Fault>)>) -> Desk {
    Desk {
        answered: RefCell::default(),
        script: RefCell::new(script.into_iter().collect()),
    }
}

#[test]
fn a_duty_answers_until_an_answer_ends_it() {
    let desk = desk([(Call::Request, Ok(())), (Call::Tick, Ok(()))]);
    assert_eq!(block_on(serve(&desk)), Ok(()));
    assert_eq!(*desk.answered.borrow(), [Call::Request, Call::Tick]);
}

#[test]
fn a_failed_arrival_ends_the_duty_unanswered() {
    let fault = Fault::genuine(ErrorCode::BROKEN_PROMISE);
    let desk = desk([(Call::Request, Err(fault))]);
    assert_eq!(block_on(serve(&desk)), Err(fault));
    assert!(desk.answered.borrow().is_empty());
}
