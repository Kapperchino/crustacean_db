use std::rc::Rc;

use crustacean_backup::database::{Attempt, Database, Dialect, Privilege, Transaction};
use crustacean_blob::{
    evaluation::Stamp,
    fence::{Change, Extent, Holding, Outcome, Request, Resumption},
    lineage::{Record, Walk},
};
use crustacean_core::{error::ErrorCode, key::KeyRange};
use crustacean_runtime::{
    event::{Event, Severity},
    eventual::Eventual,
    fault::Fault,
    priority::Priority,
};

use crate::{
    records::{decoded_history, history_key},
    tenants::Source,
    worker::{
        desk::{Desk, Place, Room, Shift, give_way, may_answer_with},
        granule::{Granule, Opened},
        opening::open,
        roster::{Post, Serving, Tenure},
        updating::update,
        world::{Answer, Assigning, Assignment, Counter, Gauge, Revocation, World},
    },
};

const CONFLICT: Fault = Fault::genuine(ErrorCode::GRANULE_ASSIGNMENT_CONFLICT);
const READER: &[Privilege] = &[Privilege::FirstInLine, Privilege::LockAware];

pub enum Client<A> {
    Manager(A),
    Ourselves,
}

struct Duty<W: World> {
    desk: Rc<Desk<W>>,
    client: Client<Option<W::Done>>,
}

impl<W: World> Duty<W> {
    fn answer(&mut self, outcome: Result<(), Fault>) {
        if let Client::Manager(answer) = &mut self.client
            && let Some(answer) = answer.take()
        {
            answer.send(outcome);
        }
    }

    fn forfeit(&mut self) {
        if let Client::Manager(answer) = &mut self.client {
            *answer = None;
        }
    }

    fn request(&self) -> Request {
        match self.client {
            Client::Manager(_) => Request::Assign,
            Client::Ourselves => Request::Reassign,
        }
    }

    fn cancel(&mut self) {
        match self.desk.shift.get() {
            Shift::Working => self.answer(Err(CONFLICT)),
            Shift::Leaving => self.forfeit(),
        }
    }
}

impl<W: World> Drop for Duty<W> {
    fn drop(&mut self) {
        self.cancel();
    }
}

enum Changed<W: World> {
    Applied,
    Outranked,
    Repeated(Option<Rc<Serving<W>>>),
}

impl<W: World> Desk<W> {
    fn change(&self, range: &KeyRange, request: Request, stamp: Stamp) -> Changed<W> {
        let posts = self.roster.within(range);
        let holdings: Vec<Holding> = posts.iter().map(|post| post.tenure.holding()).collect();
        let change = Change::new(&holdings, request, stamp);
        for index in change.cancelled {
            if request == Request::Revoke {
                self.world.shift(Gauge::Ranges, -1);
            }
            self.roster.dismiss(&posts[index]);
        }
        match change.outcome {
            Outcome::Repeated(index) => Changed::Repeated(posts[index].tenure.serving.clone()),
            Outcome::Outranked(newer) => {
                self.roster.assign(range, Tenure::idle(stamp));
                newer.into_iter().for_each(|index| {
                    let Post { range, tenure } = &posts[index];
                    self.roster.assign(range, tenure.clone());
                });
                Changed::Outranked
            }
            Outcome::Applied => {
                let tenure = match request {
                    Request::Revoke => Tenure::idle(stamp),
                    Request::Assign | Request::Reassign => Tenure::serving(range.clone(), stamp),
                };
                self.roster.assign(range, tenure);
                Changed::Applied
            }
        }
    }

    fn resume(&self, range: &KeyRange, stamp: Stamp) {
        let post = self.roster.containing(range);
        let extent = match post.range == *range {
            true => Extent::Same,
            false => Extent::Different,
        };
        let resumption = post.tenure.holding().resume(extent, stamp);
        if let (Resumption::Renewed, Some(serving)) = (resumption, &post.tenure.serving) {
            let serving = serving.clone();
            serving.granule.continued.set(stamp);
            let granule = serving.granule.clone();
            let tenure = Tenure {
                stamp,
                serving: Some(serving),
            };
            self.roster.amend(range, tenure);
            granule.resume();
        }
    }
}

async fn finished<W: World>(serving: &Serving<W>) -> Result<(), Fault> {
    let opened = serving.opened.borrow().clone();
    match opened {
        Some(opened) => opened.await.map(drop),
        None => Err(Fault::violated("a served granule was opened")),
    }
}

async fn start<W: World>(
    desk: &Rc<Desk<W>>,
    assignment: &Assignment,
    serving: Rc<Serving<W>>,
) -> Result<(), Fault> {
    let place: Eventual<Place<W>> = match desk.tenants.source() {
        Source::Shared => {
            let shared = desk.shared.borrow().clone();
            Eventual::settled(
                shared.ok_or_else(|| Fault::violated("a shared location was opened first")),
            )
        }
        Source::Tenant => Eventual::launch(desk.clone().place_of(assignment.range.clone())),
    };
    let opened = Eventual::launch(open(desk.clone(), assignment.clone()));
    serving.opened.replace(Some(opened.clone()));
    let updates = Eventual::launch(update(
        desk.clone(),
        serving.granule.clone(),
        opened.clone(),
        place,
    ));
    serving.updates.replace(Some(updates));
    let history = Eventual::launch(load_history(
        desk.clone(),
        serving.granule.clone(),
        opened.clone(),
    ));
    serving.history.replace(Some(history));
    drop(serving);
    opened.await.map(drop)
}

async fn carry_out<W: World>(
    desk: &Rc<Desk<W>>,
    assignment: &Assignment,
    request: Request,
) -> Result<(), Fault> {
    let range = &assignment.range;
    match desk.change(range, request, assignment.stamp) {
        Changed::Outranked | Changed::Repeated(None) => Ok(()),
        Changed::Repeated(Some(serving)) => finished(&serving).await,
        Changed::Applied => {
            if request == Request::Assign {
                desk.world.shift(Gauge::Ranges, 1);
            }
            let post = desk.roster.containing(range);
            match (post.range == *range, post.tenure.serving) {
                (true, Some(serving)) => start(desk, assignment, serving).await,
                (true, None) => Ok(()),
                (false, _) => Err(Fault::violated("a new assignment holds its range")),
            }
        }
    }
}

pub async fn assign<W: World>(
    desk: Rc<Desk<W>>,
    assignment: Assignment,
    client: Client<W::Done>,
) -> Result<(), Fault> {
    let mut duty = Duty {
        desk: desk.clone(),
        client: match client {
            Client::Manager(answer) => Client::Manager(Some(answer)),
            Client::Ourselves => Client::Ourselves,
        },
    };
    let request = duty.request();
    let crowded = assignment.assigning == Assigning::Normal
        && request == Request::Assign
        && desk.room() == Room::Full;
    let outcome = match (assignment.assigning, crowded) {
        (Assigning::Continue, _) => {
            desk.resume(&assignment.range, assignment.stamp);
            Ok(())
        }
        (Assigning::Normal, true) => {
            desk.world.count(Counter::FullRejections, 1);
            duty.answer(Err(Fault::genuine(ErrorCode::BLOB_WORKER_FULL)));
            Ok(())
        }
        (Assigning::Normal, false) => carry_out(&desk, &assignment, request).await,
    };
    match (outcome, request) {
        (Ok(()), _) => {
            duty.answer(Ok(()));
            Ok(())
        }
        (Err(Fault::CANCELLED), _) => {
            duty.cancel();
            Err(Fault::CANCELLED)
        }
        (Err(CONFLICT), Request::Reassign) => {
            desk.world.report(
                Event::new(Severity::Warning, c"BlobWorkerConflictOnReassign")
                    .unnamed()
                    .detail(c"Range", &assignment.range)
                    .detail(c"ManagerEpoch", assignment.stamp.epoch)
                    .detail(c"SeqNo", assignment.stamp.seqno),
            );
            Ok(())
        }
        (Err(CONFLICT), _) => {
            duty.answer(Err(CONFLICT));
            desk.world.shift(Gauge::Ranges, -1);
            Ok(())
        }
        (Err(fault), _) => {
            match may_answer_with(fault) {
                true => duty.answer(Err(fault)),
                false => duty.forfeit(),
            }
            let ours = i64::from(request == Request::Reassign);
            desk.world.report(
                Event::error(c"BlobWorkerUnexpectedErrorRangeAssign")
                    .because(fault)
                    .detail(c"IsSelfReassign", ours)
                    .detail(c"Range", &assignment.range)
                    .detail(c"ManagerEpoch", assignment.stamp.epoch)
                    .detail(c"SeqNo", assignment.stamp.seqno),
            );
            desk.unexpected(fault)
        }
    }
}

pub fn revoke<W: World>(desk: &Desk<W>, revocation: &Revocation, answer: W::Done) {
    desk.change(&revocation.range, Request::Revoke, revocation.stamp);
    answer.send(Ok(()));
}

async fn load_history<W: World>(
    desk: Rc<Desk<W>>,
    granule: Rc<Granule<W>>,
    opened: Eventual<Rc<Opened>>,
) -> Result<(), Fault> {
    desk.world.database().discard_unbound(Dialect::Native);
    let loaded = async {
        let opened = opened.clone().await?;
        let ancestry = opened
            .history
            .as_ref()
            .filter(|record| !record.parents().is_empty());
        if let Some(record) = ancestry {
            trace_history(&desk, record.clone()).await?;
        }
        granule.history_loaded.settle(Ok(()));
        Ok(())
    };
    match loaded.await {
        Ok(()) | Err(CONFLICT) => Ok(()),
        Err(Fault::CANCELLED) => Err(Fault::CANCELLED),
        Err(fault) => {
            desk.world.report(
                Event::error(c"BlobWorkerUnexpectedErrorLoadGranuleHistory").because(fault),
            );
            desk.unexpected(fault)
        }
    }
}

async fn trace_history<W: World>(desk: &Desk<W>, record: Record) -> Result<(), Fault> {
    let transaction = desk.world.database().begin(Dialect::Native);
    let mut walk = Walk::from_active(record);
    let mut wanted = walk.wanted(&desk.lineage.borrow()).cloned();
    while let Some(place) = wanted {
        let read = async {
            READER
                .iter()
                .try_for_each(|privilege| transaction.claim(*privilege))?;
            transaction
                .get(&history_key(&place.range, place.since))
                .await?
                .map(|stored| decoded_history(place.clone(), &stored))
                .transpose()
        };
        match Attempt::on(&transaction).settle(read).await {
            Ok(parent) => walk.supply(parent).map_err(Fault::genuine)?,
            Err(fault) => transaction.recover(fault).await?,
        }
        wanted = walk.wanted(&desk.lineage.borrow()).cloned();
    }
    while walk.place_next(&mut desk.lineage.borrow_mut()).is_some() {
        give_way(&desk.world, Priority::DEFAULT_YIELD).await?;
    }
    Ok(())
}
