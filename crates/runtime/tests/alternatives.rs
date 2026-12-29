use std::{cell::RefCell, rc::Rc};

use crustacean_core::error::ErrorCode;
use crustacean_runtime::{
    alternatives::Alternatives, eventual::Settler, fault::Fault, host::Operation,
};
use futures::FutureExt;

type Journal = Rc<RefCell<Vec<usize>>>;

struct Farewell(Journal, usize);

impl Drop for Farewell {
    fn drop(&mut self) {
        self.0.borrow_mut().push(self.1);
    }
}

fn chain(journal: &Journal, settlers: &[Settler<()>]) -> Operation<()> {
    settlers
        .iter()
        .enumerate()
        .map(|(place, settler)| {
            let (farewell, signal) = (Farewell(journal.clone(), place), settler.eventual());
            async move {
                let _farewell = farewell;
                signal.await
            }
            .boxed_local()
        })
        .reduce(|earlier, later| Alternatives::of(earlier, later).boxed_local())
        .expect("the chain has links")
}

fn settlers() -> Vec<Settler<()>> {
    (0..5).map(|_| Settler::default()).collect()
}

#[test]
fn a_cancelled_chain_releases_the_last_alternative_first() {
    let journal = Journal::default();
    let mut chain = chain(&journal, &settlers());
    assert_eq!((&mut chain).now_or_never(), None);
    drop(chain);
    assert_eq!(*journal.borrow(), [4, 3, 2, 1, 0]);
}

#[test]
fn a_settled_chain_releases_from_the_inside_outwards() {
    let journal = Journal::default();
    let settlers = settlers();
    let mut chain = chain(&journal, &settlers);
    assert_eq!((&mut chain).now_or_never(), None);
    settlers[2].settle(Ok(()));
    assert_eq!((&mut chain).now_or_never(), Some(Ok(())));
    assert_eq!(*journal.borrow(), [2, 1, 0, 3, 4]);
}

#[test]
fn the_earlier_alternative_wins_and_errors_pass() {
    let fault = Fault::genuine(ErrorCode::IO_ERROR);
    let settlers = settlers();
    settlers[1].settle(Ok(()));
    settlers[0].settle(Err(fault));
    let chain = chain(&Journal::default(), &settlers);
    assert_eq!(chain.now_or_never(), Some(Err(fault)));
}
