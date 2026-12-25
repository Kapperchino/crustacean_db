use crustacean_core::{key::KeyRange, version::Version};
use crustacean_runtime::fault::Fault;

use crate::{clock::LATEST, feed_copy::Custody};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Cause {
    Update,
    Restore,
    Empty,
    FallBack,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Reassignment {
    pub custody: Custody,
    pub cause: Cause,
    pub version: Version,
    pub founded: Version,
}

impl Reassignment {
    fn is_founding(&self) -> bool {
        self.version.next() == self.founded
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Availability {
    Absent,
    Present,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum Holding {
    Unassigned,
    Arriving,
    MovingIn,
    Readable,
}

pub trait Territory {
    fn validate(&self) -> Result<(), Fault>;
    fn count(&self);
    fn pieces(&self) -> usize;
    fn piece(&self, index: usize) -> Option<Holding>;
    fn check_removal(&self, range: &KeyRange) -> Result<(), Fault>;
    fn offer(&self, range: &KeyRange, newest: Version);
    fn deny_metrics(&self);
    fn merge(&self) -> Result<(), Fault>;
    fn release(&self);
    fn remove(&self, range: &KeyRange) -> Result<(), Fault>;
    fn mark(&self, range: &KeyRange, availability: Availability) -> Result<(), Fault>;
    fn clear(&self, range: &KeyRange) -> Result<(), Fault>;
    fn feeds(&self) -> usize;
    fn feed_custody(&self, feed: usize) -> Custody;
    fn remove_feed(&self, feed: usize);
    fn move_feed(&self, feed: usize);
    fn tracked_from(&self) -> Option<Version>;
    fn remember(&self);
    fn forget_history(&self);
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Difference {
    Same,
    Different,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Fetching {
    Underway,
    Missing,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Stretch {
    pub range: KeyRange,
    pub newest: Version,
}

pub trait Shards: Territory {
    fn difference(&self) -> Difference;
    fn check_piece(&self, index: usize) -> Result<(), Fault>;
    fn split(&self, index: usize, holding: Holding) -> Result<(), Fault>;
    fn stretches(&self) -> Result<Vec<Stretch>, Fault>;
    fn place(&self, range: &KeyRange, holding: Holding) -> Result<(), Fault>;
    fn fetching(&self, range: &KeyRange) -> Fetching;
    fn trigger_watches(&self, range: &KeyRange);
    fn report_empty(&self, range: &KeyRange);
    fn report_founding(&self, range: &KeyRange);
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum Complaint {
    RangeDiffers,
    UnassignsNothing,
    UpdatesArriving,
    UpdatesMovingIn,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Agreement {
    SameTarget,
    Conflicting,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Parcel {
    pub range: KeyRange,
    pub holding: Holding,
}

pub trait PhysicalShards: Territory {
    fn report_change(&self);
    fn check_version(&self) -> Result<(), Fault>;
    fn report_piece(&self, index: usize);
    fn piece_extent(&self, index: usize) -> Difference;
    fn complain(&self, index: usize, complaint: Complaint);
    fn cancel_piece(&self, index: usize);
    fn resize(&self, index: usize, holding: Holding) -> Result<(), Fault>;
    fn parcels(&self) -> Result<Vec<Parcel>, Fault>;
    fn report_parcel(&self, range: &KeyRange) -> Result<(), Fault>;
    fn empty(&self, range: &KeyRange);
    fn cancel_move(&self, range: &KeyRange);
    fn unassign(&self, range: &KeyRange);
    fn found(&self, range: &KeyRange) -> Result<(), Fault>;
    fn acquire(&self, range: &KeyRange) -> Result<(), Fault>;
    fn agreement(&self, range: &KeyRange) -> Agreement;
    fn conflict(&self, range: &KeyRange) -> Result<(), Fault>;
    fn report_agreement(&self, range: &KeyRange);
    fn fall_back(&self, range: &KeyRange);
    fn keep(&self, range: &KeyRange);
    fn place_all(&self) -> Result<(), Fault>;
}

impl Stretch {
    fn availability(&self, version: Version) -> Availability {
        match self.newest {
            LATEST => Availability::Present,
            newest if newest >= version => Availability::Present,
            _ => Availability::Absent,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Offer {
    range: KeyRange,
    newest: Version,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct Consequences {
    offers: Vec<Offer>,
    removed: Vec<KeyRange>,
    emptied: Vec<KeyRange>,
}

impl Consequences {
    fn offer(&mut self, range: &KeyRange, newest: Version) {
        self.offers.push(Offer {
            range: range.clone(),
            newest,
        });
    }

    fn remove(&mut self, range: &KeyRange, version: Version) {
        self.offer(range, version);
        self.removed.push(range.clone());
    }

    fn settle(self, shards: &impl Territory, change: &Reassignment) -> Result<(), Fault> {
        for offer in &self.offers {
            shards.offer(&offer.range, offer.newest);
        }
        if let Custody::Leaving = change.custody {
            shards.deny_metrics();
        }
        shards.merge()?;
        shards.release();
        for range in &self.removed {
            shards.remove(range)?;
            shards.mark(range, Availability::Absent)?;
        }
        for range in &self.emptied {
            shards.clear(range)?;
            shards.offer(range, LATEST);
            shards.mark(range, Availability::Present)?;
        }
        shards.validate()?;
        if let Custody::Leaving = change.custody {
            clean_feeds(shards);
        }
        match shards.tracked_from() {
            Some(from) if from <= change.version => shards.remember(),
            Some(_) | None => shards.forget_history(),
        }
        Ok(())
    }
}

fn clean_feeds(shards: &impl Territory) {
    for feed in 0..shards.feeds() {
        match shards.feed_custody(feed) {
            Custody::Kept => shards.move_feed(feed),
            Custody::Leaving => shards.remove_feed(feed),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Transition {
    Empty,
    Leave,
    LeaveAbsent,
    Found,
    Fetch,
    Keep,
}

impl Transition {
    fn new(change: &Reassignment, availability: Availability) -> Result<Self, Fault> {
        use Availability::{Absent, Present};
        match (change.cause, change.custody, availability) {
            (Cause::Empty, Custody::Kept, Absent) => Ok(Self::Empty),
            (Cause::Empty, Custody::Leaving, Absent) => {
                Err(Fault::violated("only an assigned shard is made empty"))
            }
            (_, Custody::Leaving, Present) => Ok(Self::Leave),
            (_, Custody::Leaving, Absent) => Ok(Self::LeaveAbsent),
            (_, Custody::Kept, Absent) if change.is_founding() => Ok(Self::Found),
            (_, Custody::Kept, Absent) => Ok(Self::Fetch),
            (_, Custody::Kept, Present) => Ok(Self::Keep),
        }
    }
}

pub fn reassign(shards: &impl Shards, change: &Reassignment) -> Result<(), Fault> {
    shards.validate()?;
    match shards.difference() {
        Difference::Same => Ok(()),
        Difference::Different => {
            shards.count();
            for index in 0..shards.pieces() {
                match shards.piece(index) {
                    None => shards.check_piece(index)?,
                    Some(holding) => shards.split(index, holding)?,
                }
            }
            let mut consequences = Consequences::default();
            for stretch in shards.stretches()? {
                move_stretch(shards, change, &stretch, &mut consequences)?;
            }
            consequences.settle(shards, change)
        }
    }
}

fn move_stretch(
    shards: &impl Shards,
    change: &Reassignment,
    stretch: &Stretch,
    consequences: &mut Consequences,
) -> Result<(), Fault> {
    let range = &stretch.range;
    match Transition::new(change, stretch.availability(change.version))? {
        Transition::Empty => {
            shards.report_empty(range);
            consequences.emptied.push(range.clone());
            shards.place(range, Holding::Readable)
        }
        Transition::Leave => {
            shards.check_removal(range)?;
            consequences.remove(range, change.version);
            leave(shards, range)
        }
        Transition::LeaveAbsent => leave(shards, range),
        Transition::Found => {
            shards.report_founding(range);
            consequences.offer(range, LATEST);
            shards.place(range, Holding::Readable)?;
            shards.mark(range, Availability::Present)
        }
        Transition::Fetch => match shards.fetching(range) {
            Fetching::Underway => Ok(()),
            Fetching::Missing => shards.place(range, Holding::Arriving),
        },
        Transition::Keep => {
            consequences.offer(range, LATEST);
            shards.place(range, Holding::Readable)
        }
    }
}

fn leave(shards: &impl Shards, range: &KeyRange) -> Result<(), Fault> {
    shards.place(range, Holding::Unassigned)?;
    shards.trigger_watches(range);
    Ok(())
}

pub fn reassign_physical(shards: &impl PhysicalShards, change: &Reassignment) -> Result<(), Fault> {
    shards.report_change();
    shards.validate()?;
    shards.count();
    shards.check_version()?;
    for index in 0..shards.pieces() {
        resize_piece(shards, change.custody, index)?;
    }
    let mut consequences = Consequences::default();
    for parcel in shards.parcels()? {
        move_parcel(shards, change, &parcel, &mut consequences)?;
    }
    shards.place_all()?;
    consequences.settle(shards, change)
}

fn resize_piece(shards: &impl PhysicalShards, custody: Custody, index: usize) -> Result<(), Fault> {
    let refuse = |complaint| {
        shards.complain(index, complaint);
        Err(Fault::INTERNAL)
    };
    match (shards.piece(index), custody) {
        (None, _) => match shards.piece_extent(index) {
            Difference::Same => Ok(()),
            Difference::Different => refuse(Complaint::RangeDiffers),
        },
        (Some(holding), custody) => {
            shards.report_piece(index);
            match (holding, custody) {
                (Holding::Unassigned, Custody::Leaving) => refuse(Complaint::UnassignsNothing),
                (Holding::Arriving, Custody::Kept) => refuse(Complaint::UpdatesArriving),
                (Holding::MovingIn, Custody::Kept) => refuse(Complaint::UpdatesMovingIn),
                (Holding::MovingIn, Custody::Leaving) => {
                    shards.cancel_piece(index);
                    shards.resize(index, holding)
                }
                (Holding::Unassigned | Holding::Arriving | Holding::Readable, _) => {
                    shards.resize(index, holding)
                }
            }
        }
    }
}

fn move_parcel(
    shards: &impl PhysicalShards,
    change: &Reassignment,
    parcel: &Parcel,
    consequences: &mut Consequences,
) -> Result<(), Fault> {
    let range = &parcel.range;
    let availability = match parcel.holding {
        Holding::Readable => Availability::Present,
        Holding::Unassigned | Holding::Arriving | Holding::MovingIn => Availability::Absent,
    };
    shards.report_parcel(range)?;
    match Transition::new(change, availability)? {
        Transition::Empty => {
            consequences.emptied.push(range.clone());
            shards.empty(range);
            Ok(())
        }
        Transition::Leave => {
            shards.check_removal(range)?;
            consequences.remove(range, change.version);
            shards.unassign(range);
            Ok(())
        }
        Transition::LeaveAbsent => {
            if let Holding::MovingIn = parcel.holding {
                shards.cancel_move(range);
                consequences.removed.push(range.clone());
            }
            shards.unassign(range);
            Ok(())
        }
        Transition::Found => {
            consequences.offer(range, LATEST);
            shards.found(range)
        }
        Transition::Fetch => fetch_parcel(shards, change.cause, parcel),
        Transition::Keep => {
            consequences.offer(range, LATEST);
            shards.keep(range);
            Ok(())
        }
    }
}

fn fetch_parcel(shards: &impl PhysicalShards, cause: Cause, parcel: &Parcel) -> Result<(), Fault> {
    let range = &parcel.range;
    match parcel.holding {
        Holding::Unassigned => shards.acquire(range),
        Holding::Arriving | Holding::MovingIn | Holding::Readable => {
            match (shards.agreement(range), cause) {
                (Agreement::Conflicting, _) => shards.conflict(range),
                (Agreement::SameTarget, Cause::FallBack) => {
                    shards.report_agreement(range);
                    shards.fall_back(range);
                    Ok(())
                }
                (Agreement::SameTarget, Cause::Update | Cause::Restore | Cause::Empty) => {
                    shards.report_agreement(range);
                    Ok(())
                }
            }
        }
    }
}
