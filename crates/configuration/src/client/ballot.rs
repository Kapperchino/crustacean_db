use std::{
    cell::{Cell, RefCell},
    rc::Rc,
};

use bytes::Bytes;
use crustacean_core::error::ErrorCode;
use crustacean_runtime::{
    crew::Crew,
    fault::Fault,
    promise::{Promise, Promised},
};

use crate::{
    client::{
        draft::{Amendment, Draft},
        nodes::Nodes,
    },
    generation::Generation,
};

const UNCERTAIN: Fault = Fault::genuine(ErrorCode::COMMIT_UNKNOWN_RESULT);
const BROKEN: Fault = Fault::genuine(ErrorCode::BROKEN_PROMISE);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Vote {
    InFavour,
    Against,
    Unclear,
}

impl From<Result<(), Fault>> for Vote {
    fn from(answer: Result<(), Fault>) -> Self {
        match answer.map_err(|fault| fault.code) {
            Ok(()) => Self::InFavour,
            Err(ErrorCode::NOT_COMMITTED | ErrorCode::TIMED_OUT) => Self::Against,
            Err(_) => Self::Unclear,
        }
    }
}

#[derive(Clone, Copy, Debug)]
struct Count {
    members: usize,
    outstanding: usize,
    in_favour: usize,
    against: usize,
}

impl Count {
    fn of(members: usize) -> Self {
        Self {
            members,
            outstanding: members,
            in_favour: 0,
            against: 0,
        }
    }

    fn with(self, vote: Vote) -> Self {
        Self {
            members: self.members,
            outstanding: self.outstanding.saturating_sub(1),
            in_favour: self.in_favour + usize::from(vote == Vote::InFavour),
            against: self.against + usize::from(vote == Vote::Against),
        }
    }

    fn verdict(self) -> Option<Result<(), Fault>> {
        let quorum = self.members / 2 + 1;
        let is_reachable = |votes: usize| votes + self.outstanding >= quorum;
        let is_open = is_reachable(self.in_favour) || is_reachable(self.against);
        match (self.in_favour >= quorum, self.against >= quorum, is_open) {
            (true, _, _) => Some(Ok(())),
            (false, false, true) => None,
            (false, _, _) => Some(Err(UNCERTAIN)),
        }
    }
}

struct Urn {
    count: Cell<Count>,
    verdict: Promise<()>,
}

impl Urn {
    fn drop_in(&self, vote: Vote) {
        let count = self.count.get().with(vote);
        self.count.set(count);
        count
            .verdict()
            .into_iter()
            .for_each(|verdict| self.verdict.settle(verdict));
    }
}

pub struct Ballot<N> {
    nodes: Rc<N>,
    draft: RefCell<Draft>,
    urn: Rc<Urn>,
    requests: Crew,
}

impl<N: Nodes> Ballot<N> {
    pub fn new(nodes: Rc<N>) -> Self {
        Self {
            draft: RefCell::default(),
            urn: Rc::new(Urn {
                count: Cell::new(Count::of(nodes.count())),
                verdict: Promise::default(),
            }),
            requests: Crew::default(),
            nodes,
        }
    }

    pub fn amend(&self, amendment: Amendment) {
        self.draft.borrow_mut().amend(amendment);
    }

    pub fn describe(&self, description: Bytes) {
        self.draft.borrow_mut().describe(description);
    }

    pub fn size(&self) -> i64 {
        self.draft.borrow().size()
    }

    pub fn commit(&self, generation: Generation, timestamp: f64) -> Promised<()> {
        let proposal = self.draft.borrow().proposed(generation, timestamp);
        (0..self.nodes.count()).for_each(|node| {
            let (urn, answer) = (self.urn.clone(), self.nodes.commit(node, &proposal));
            self.requests.add(async move {
                urn.drop_in(Vote::from(answer.await));
                Ok(())
            });
        });
        self.urn.verdict.promised()
    }

    pub fn has_passed(&self) -> bool {
        self.urn.verdict.promised().outcome() == Some(Ok(()))
    }
}

impl<N> Drop for Ballot<N> {
    fn drop(&mut self) {
        self.requests.dismiss();
        self.urn.verdict.settle(Err(BROKEN));
    }
}
