use std::{cell::Cell, rc::Rc};

use crustacean_backup::uid::Uid;
use crustacean_blob::{
    evaluation::Stamp,
    manager::{self, Dispatch, Recall},
    workforce::{Coin, Failure, Refusal, WorkerId},
};
use crustacean_core::{error::ErrorCode, key::KeyRange};
use crustacean_runtime::{
    event::Severity, eventual::Eventual, fault::Fault, host::Odds, priority::Priority,
    witness::witnessed,
};
use futures::future::{Either, select};

use crate::{
    manager::{
        desk::{Desk, REPLACED},
        world::{Keeping, Peer, World},
    },
    worker::world::{Assigning, Assignment, Revocation},
};

const RARE: Odds = Odds::Chance(0.05);
const FIRST_FULL_REST: f64 = 1.0;
const LATER_FULL_REST: f64 = 10.0;
const HIRING_REST: f64 = 0.1;
const NO_MORE_SERVERS: Fault = Fault::genuine(ErrorCode::NO_MORE_SERVERS);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Setback {
    worker: Uid,
    fault: Fault,
}

impl Setback {
    fn was_fullness(self) -> bool {
        self.fault.code == ErrorCode::BLOB_WORKER_FULL
    }
}

impl From<Setback> for Failure {
    fn from(setback: Setback) -> Self {
        Self {
            worker: WorkerId(setback.worker.0),
            refusal: match setback.was_fullness() {
                true => Refusal::Full,
                false => Refusal::Failed,
            },
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Placement {
    range: KeyRange,
    assigning: Assigning,
    worker: Option<Uid>,
    setback: Option<Setback>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Withdrawal {
    range: KeyRange,
    keeping: Keeping,
    worker: Uid,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reception {
    Accepted,
    Outdated,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Remedy {
    None,
    Retry,
}

impl<W: World> Desk<W> {
    pub fn assign(self: &Rc<Self>, range: &KeyRange, worker: Option<Uid>) -> Result<(), Fault> {
        self.place(Placement {
            range: range.clone(),
            assigning: Assigning::Normal,
            worker,
            setback: None,
        })
        .map(|_| ())
    }

    pub fn prolong(self: &Rc<Self>, range: &KeyRange, worker: Uid) -> Result<Reception, Fault> {
        match worker.is_valid() {
            true => self.place(Placement {
                range: range.clone(),
                assigning: Assigning::Continue,
                worker: Some(worker),
                setback: None,
            }),
            false => Err(Fault::violated("a granule continues at its worker")),
        }
    }

    pub fn revoke(self: &Rc<Self>, range: &KeyRange, keeping: Keeping) -> Result<(), Fault> {
        let recall = self
            .tell(|manager| manager.recall(range))
            .map_err(Fault::genuine)?;
        self.withdraw(range, keeping, recall);
        Ok(())
    }

    pub fn revoke_from(self: &Rc<Self>, range: &KeyRange, worker: Uid, keeping: Keeping) {
        let recall = self.tell(|manager| manager.recall_from(range, WorkerId(worker.0)));
        self.withdraw(range, keeping, recall);
    }

    fn withdraw(self: &Rc<Self>, range: &KeyRange, keeping: Keeping, recall: Recall) {
        recall.owners.iter().for_each(|owner| {
            let stamp = Stamp {
                epoch: self.epoch.get(),
                seqno: recall.seqno,
            };
            self.send_revocation(range, Uid(owner.0), keeping, stamp);
        });
        self.supersede_assignment(range, None);
    }

    pub fn send_revocation(
        self: &Rc<Self>,
        range: &KeyRange,
        worker: Uid,
        keeping: Keeping,
        stamp: Stamp,
    ) {
        let withdrawal = Withdrawal {
            range: range.clone(),
            keeping,
            worker,
        };
        self.crew
            .rely_on(carry_out_withdrawal(self.clone(), withdrawal, stamp));
    }

    fn place(self: &Rc<Self>, placement: Placement) -> Result<Reception, Fault> {
        let range = placement.range.clone();
        let worker = WorkerId(placement.worker.unwrap_or_default().0);
        let assignment = match placement.assigning {
            Assigning::Normal => manager::Assignment::Normal,
            Assigning::Continue => manager::Assignment::Continue,
        };
        let order = self
            .tell(|manager| manager.assign(&range, worker, assignment))
            .map_err(Fault::genuine)?;
        let stamp = Stamp {
            epoch: self.epoch.get(),
            seqno: order.seqno,
        };
        match order.dispatch {
            Dispatch::Outdated => {}
            Dispatch::Withheld => {
                if placement.setback.is_some() {
                    self.block(-1);
                }
            }
            Dispatch::Replacing => {
                let placing = Eventual::launch(carry_out_placement(self.clone(), placement, stamp));
                self.supersede_assignment(&range, Some(placing));
            }
            Dispatch::Alongside => {
                self.crew
                    .rely_on(carry_out_placement(self.clone(), placement, stamp));
            }
        }
        Ok(match order.dispatch {
            Dispatch::Outdated => Reception::Outdated,
            Dispatch::Withheld | Dispatch::Replacing | Dispatch::Alongside => Reception::Accepted,
        })
    }

    async fn settle_in(&self) -> Result<(), Fault> {
        match self.stumbles(1, RARE) {
            true => {
                let seconds = self.world.uniform();
                self.world.pause(seconds, Priority::DEFAULT_DELAY).await
            }
            false => self.world.pause(0.0, Priority::DEFAULT_DELAY).await,
        }
    }

    async fn wait_for_peers(&self) -> Result<(), Fault> {
        while self.peers.borrow().is_empty() {
            while self.peers.borrow().is_empty() {
                self.restaffing.fire();
                let recruited = self.recruits.next_change();
                match select(recruited, self.found_peers().promised()).await {
                    Either::Left((changed, _)) | Either::Right((changed, _)) => changed?,
                }
            }
            self.world
                .pause(HIRING_REST, Priority::DEFAULT_DELAY)
                .await?;
        }
        Ok(())
    }

    async fn pick_worker(&self, setback: Option<Setback>) -> Result<Uid, Fault> {
        self.wait_for_peers().await?;
        let order: Vec<WorkerId> = self
            .peers
            .borrow()
            .keys()
            .map(|worker| WorkerId(worker.0))
            .collect();
        let failure = setback.map(Failure::from);
        let avoidable = self.ask(|manager| manager.workforce.may_avoid(failure));
        let coin = match avoidable && self.world.uniform() < 0.5 {
            true => Coin::Heads,
            false => Coin::Tails,
        };
        let candidates = self.ask(|manager| manager.workforce.candidates(&order, failure, coin));
        let chosen = self.world.between(0..candidates.len() as i64);
        Ok(Uid(candidates[chosen as usize].0))
    }

    async fn employ(&self, placement: &Placement, waiting: &Cell<Waiting>) -> Result<Uid, Fault> {
        self.settle_in().await?;
        match (placement.worker, placement.assigning) {
            (Some(worker), _) => Ok(worker),
            (None, Assigning::Continue) => {
                Err(Fault::violated("a granule continues at its worker"))
            }
            (None, Assigning::Normal) => {
                waiting.set(Waiting::ForWorker);
                if placement.setback.is_none() {
                    self.block(1);
                }
                let worker = self.pick_worker(placement.setback).await?;
                self.tell(|manager| manager.appoint(&placement.range, WorkerId(worker.0)));
                if placement.setback.is_none() {
                    self.block(-1);
                }
                Ok(worker)
            }
        }
    }

    async fn deliver(&self, placement: &Placement, worker: Uid, stamp: Stamp) -> Result<(), Fault> {
        let peer = self.peers.borrow().get(&worker).cloned();
        let assigned = peer.ok_or(NO_MORE_SERVERS)?.assign(&Assignment {
            range: placement.range.clone(),
            stamp,
            assigning: placement.assigning,
        });
        if self.stumbles(2, Odds::Usual) {
            self.world.pause(0.0, Priority::DEFAULT_DELAY).await?;
            match self.injects_restart() {
                true => Err(REPLACED),
                false => Ok(()),
            }?;
        }
        assigned.await
    }

    fn remedy(&self, fault: Fault) -> Result<Remedy, Fault> {
        match fault.code {
            ErrorCode::OPERATION_CANCELLED => Err(fault),
            ErrorCode::BLOB_MANAGER_REPLACED => {
                self.step_down();
                Ok(Remedy::None)
            }
            ErrorCode::GRANULE_ASSIGNMENT_CONFLICT => {
                self.doubt_lock();
                Ok(Remedy::None)
            }
            ErrorCode::BROKEN_PROMISE
            | ErrorCode::NO_MORE_SERVERS
            | ErrorCode::BLOB_WORKER_FULL => Ok(Remedy::Retry),
            _ => {
                let kind = c"BlobManagerUnexpectedErrorDoRangeAssignment";
                Err(self.unexpected(self.alarm(Severity::Warning, kind), fault))
            }
        }
    }

    async fn wait_for_room(&self, placement: &Placement) -> Result<(), Fault> {
        let seconds = match placement.setback.is_some_and(Setback::was_fullness) {
            true => LATER_FULL_REST,
            false => FIRST_FULL_REST,
        };
        witnessed(
            |_| self.block(-1),
            self.world.pause_about(seconds, Priority::DEFAULT_DELAY),
        )
        .await
    }

    async fn place_elsewhere(
        self: &Rc<Self>,
        placement: Placement,
        worker: Uid,
        fault: Fault,
    ) -> Result<(), Fault> {
        self.block(1);
        if fault.code == ErrorCode::BLOB_WORKER_FULL {
            self.wait_for_room(&placement).await?;
        }
        self.revoke_from(&placement.range, worker, Keeping::Kept);
        self.place(Placement {
            assigning: Assigning::Normal,
            worker: None,
            setback: Some(Setback { worker, fault }),
            ..placement
        })
        .map(|_| ())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Waiting {
    ToStart,
    ForWorker,
}

async fn carry_out_placement<W: World>(
    desk: Rc<Desk<W>>,
    placement: Placement,
    stamp: Stamp,
) -> Result<(), Fault> {
    let waiting = Cell::new(Waiting::ToStart);
    let abandoned = |_| {
        if placement.setback.is_some() || waiting.get() == Waiting::ForWorker {
            desk.block(-1);
        }
    };
    let worker = witnessed(abandoned, desk.employ(&placement, &waiting)).await?;
    let settle = || {
        if placement.setback.is_some() {
            desk.block(-1);
        }
    };
    let delivered = witnessed(|_| settle(), desk.deliver(&placement, worker, stamp)).await;
    match delivered {
        Ok(()) => {
            settle();
            Ok(())
        }
        Err(fault) => match desk.remedy(fault)? {
            Remedy::None => Ok(()),
            Remedy::Retry => desk.place_elsewhere(placement, worker, fault).await,
        },
    }
}

async fn carry_out_withdrawal<W: World>(
    desk: Rc<Desk<W>>,
    withdrawal: Withdrawal,
    stamp: Stamp,
) -> Result<(), Fault> {
    desk.settle_in().await?;
    let peer = desk.peers.borrow().get(&withdrawal.worker).cloned();
    let revocation = Revocation {
        range: withdrawal.range.clone(),
        stamp,
    };
    let revoked = match peer {
        Some(peer) => peer.revoke(&revocation, withdrawal.keeping).await,
        None => Ok(()),
    };
    match revoked {
        Ok(()) => Ok(()),
        Err(fault) => match (desk.remedy(fault)?, fault.code, withdrawal.keeping) {
            (Remedy::None, _, _) | (Remedy::Retry, _, Keeping::Kept) => Ok(()),
            (Remedy::Retry, ErrorCode::BLOB_WORKER_FULL, _) => {
                Err(Fault::violated("only assignments fill a worker"))
            }
            (Remedy::Retry, _, Keeping::Disposed) => {
                desk.revoke(&withdrawal.range, Keeping::Disposed)
            }
        },
    }
}
