use crustacean_blob::{
    evaluation::{Activity, Stamp, Verdict},
    lineage::GranuleId,
    manager::{Assignment, Manager, Order, Report, Request},
    merging::{Candidate, Identity, Limits, Weight, Window},
    purge::{Batch, Excavation, Expired, Intent, Purge, Reach},
    recovery::{Holding, Reconciliation, Settlement},
    splitting::{Heat, Occasion, thin_out, threshold},
    territory::{Change, Listing, Standing},
    tiling::Tile,
    workforce::{Coin, Failure, Refusal, WorkerId},
};
use crustacean_core::{key::KeyRange, version::Version};
use crustacean_exported::exported;

use crate::{
    granule::{Sink, answer},
    lineage::{RawAncestor, RawRecord},
    memory::{Items, Span},
};

fn standing(blobbed: i32) -> Standing {
    match blobbed {
        0 => Standing::Outside,
        _ => Standing::Blobbed,
    }
}

fn give_ranges(sink: &Sink<Span>, ranges: &[KeyRange]) {
    let spans: Vec<Span> = ranges.iter().map(Span::from).collect();
    sink.give(&spans);
}

fn give_change(added: &Sink<Span>, removed: &Sink<Span>, change: &Change) {
    give_ranges(added, &change.added);
    give_ranges(removed, &change.removed);
}

#[repr(C)]
pub struct RawListing {
    begin: Items<u8>,
    blobbed: i32,
}

impl RawListing {
    unsafe fn to_listing(&self) -> Listing {
        Listing {
            begin: unsafe { self.begin.to_bytes() },
            standing: standing(self.blobbed),
        }
    }
}

impl From<&Listing> for RawListing {
    fn from(listing: &Listing) -> Self {
        Self {
            begin: Items::from(listing.begin.as_ref()),
            blobbed: match listing.standing {
                Standing::Outside => 0,
                Standing::Blobbed => 1,
            },
        }
    }
}

#[repr(C)]
pub struct RawHolding {
    range: Span,
    worker: WorkerId,
}

impl From<&Holding> for RawHolding {
    fn from(holding: &Holding) -> Self {
        Self {
            range: Span::from(&holding.range),
            worker: holding.worker,
        }
    }
}

impl From<&Tile<'_, WorkerId>> for RawHolding {
    fn from(tile: &Tile<'_, WorkerId>) -> Self {
        Self {
            range: Span::from(&tile.range),
            worker: *tile.value,
        }
    }
}

#[repr(C)]
pub struct RawSettlement {
    range: Span,
    worker: WorkerId,
    affinity: WorkerId,
    stamp: Stamp,
}

impl From<&Settlement> for RawSettlement {
    fn from(settlement: &Settlement) -> Self {
        Self {
            range: Span::from(&settlement.range),
            worker: settlement.claim.worker,
            affinity: settlement.claim.affinity,
            stamp: settlement.claim.stamp,
        }
    }
}

#[repr(C)]
pub struct RawCandidate {
    range: Span,
    granule: GranuleId,
    since: Version,
}

impl RawCandidate {
    unsafe fn to_candidate(&self) -> Candidate {
        Candidate {
            range: unsafe { self.range.to_range() },
            granule: Identity {
                id: self.granule,
                since: self.since,
            },
        }
    }
}

impl From<&Candidate> for RawCandidate {
    fn from(candidate: &Candidate) -> Self {
        Self {
            range: Span::from(&candidate.range),
            granule: candidate.granule.id,
            since: candidate.granule.since,
        }
    }
}

#[repr(C)]
pub struct RawReport {
    range: Span,
    granule: GranuleId,
    since: Version,
    current: Stamp,
    assigned: Stamp,
    blocked: Version,
    split: i32,
}

impl RawReport {
    unsafe fn to_report(&self) -> Report {
        Report {
            range: unsafe { self.range.to_range() },
            current: self.current,
            assigned: self.assigned,
            request: match self.split {
                0 => Request::Merge(Identity {
                    id: self.granule,
                    since: self.since,
                }),
                _ => Request::Split {
                    blocked: self.blocked,
                },
            },
        }
    }
}

#[repr(C)]
pub struct RawFailure {
    worker: WorkerId,
    refusal: Refusal,
}

impl From<&RawFailure> for Failure {
    fn from(raw: &RawFailure) -> Self {
        Self {
            worker: raw.worker,
            refusal: raw.refusal,
        }
    }
}

#[exported]
pub extern "C-unwind" fn crustacean_manager_new() -> *mut Manager {
    Box::into_raw(Box::default())
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_manager_drop(manager: *mut Manager) {
    drop(unsafe { Box::from_raw(manager) });
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_manager_list(
    manager: &mut Manager,
    listings: Items<RawListing>,
    added: Sink<Span>,
    removed: Sink<Span>,
) {
    let listings: Vec<Listing> = unsafe { listings.as_slice() }
        .iter()
        .map(|listing| unsafe { listing.to_listing() })
        .collect();
    give_change(&added, &removed, &manager.list(&listings));
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_manager_relist(
    manager: &mut Manager,
    range: Span,
    blobbed: i32,
    added: Sink<Span>,
    removed: Sink<Span>,
) {
    let range = unsafe { range.to_range() };
    let change = manager.relist(&range, standing(blobbed));
    give_change(&added, &removed, &change);
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_manager_note(
    manager: &mut Manager,
    range: Span,
    blobbed: i32,
) {
    let range = unsafe { range.to_range() };
    manager.territory.note(&range, standing(blobbed));
}

#[exported]
pub extern "C-unwind" fn crustacean_manager_listings(
    manager: &Manager,
    listings: Sink<RawListing>,
) {
    let segments = manager.territory.segments();
    let raw: Vec<RawListing> = segments.iter().map(RawListing::from).collect();
    listings.give(&raw);
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_manager_blobbed(
    manager: &Manager,
    range: Span,
    blobbed: Sink<Span>,
) {
    let range = unsafe { range.to_range() };
    give_ranges(&blobbed, &manager.territory.within(&range));
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_manager_found(
    manager: &mut Manager,
    range: Span,
) -> i32 {
    answer(manager.found(&unsafe { range.to_range() }), |()| ())
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_manager_owned(
    manager: &Manager,
    range: Span,
    owned: Sink<RawHolding>,
) {
    let tiles = manager.owned(&unsafe { range.to_range() });
    let raw: Vec<RawHolding> = tiles.iter().map(RawHolding::from).collect();
    owned.give(&raw);
}

#[exported]
pub extern "C-unwind" fn crustacean_manager_owned_by(
    manager: &Manager,
    worker: &WorkerId,
    owned: Sink<Span>,
) {
    give_ranges(&owned, &manager.owned_by(*worker));
}

#[exported]
pub extern "C-unwind" fn crustacean_manager_granules(manager: &Manager) -> usize {
    manager.granules()
}

#[exported]
pub extern "C-unwind" fn crustacean_manager_granule(
    manager: &Manager,
    index: usize,
    granule: Sink<RawHolding>,
) {
    let tile = manager.granule(index);
    let raw: Vec<RawHolding> = tile.iter().map(RawHolding::from).collect();
    granule.give(&raw);
}

#[exported]
pub extern "C-unwind" fn crustacean_manager_next_seqno(manager: &Manager) -> i64 {
    manager.next_seqno()
}

#[exported]
pub extern "C-unwind" fn crustacean_manager_take_seqno(manager: &mut Manager) -> i64 {
    manager.take_seqno()
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_manager_assign(
    manager: &mut Manager,
    range: Span,
    worker: &WorkerId,
    assignment: Assignment,
    order: &mut Order,
) -> i32 {
    let range = unsafe { range.to_range() };
    answer(manager.assign(&range, *worker, assignment), |given| {
        *order = given;
    })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_manager_appoint(
    manager: &mut Manager,
    range: Span,
    worker: &WorkerId,
) {
    manager.appoint(&unsafe { range.to_range() }, *worker);
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_manager_recall(
    manager: &mut Manager,
    range: Span,
    worker: Option<&WorkerId>,
    seqno: &mut i64,
    owners: Sink<WorkerId>,
) -> i32 {
    let range = unsafe { range.to_range() };
    let recall = match worker {
        Some(worker) => Ok(manager.recall_from(&range, *worker)),
        None => manager.recall(&range),
    };
    answer(recall, |recall| {
        *seqno = recall.seqno;
        owners.give(&recall.owners);
    })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_manager_adopt(
    manager: &mut Manager,
    range: Span,
    worker: &WorkerId,
) {
    manager.adopt(&unsafe { range.to_range() }, *worker);
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_manager_guard_recovered(
    manager: &mut Manager,
    range: Span,
    epoch: i64,
) {
    manager.guard_recovered(&unsafe { range.to_range() }, epoch);
}

#[exported]
pub extern "C-unwind" fn crustacean_manager_hire(manager: &mut Manager, worker: &WorkerId) {
    manager.workforce.hire(*worker);
}

#[exported]
pub extern "C-unwind" fn crustacean_manager_dismiss(manager: &mut Manager, worker: &WorkerId) {
    manager.workforce.dismiss(*worker);
}

#[exported]
pub extern "C-unwind" fn crustacean_manager_weigh(
    manager: &mut Manager,
    worker: &WorkerId,
    granules: i64,
) {
    manager.workforce.weigh(*worker, granules);
}

#[exported]
pub extern "C-unwind" fn crustacean_manager_may_avoid(
    manager: &Manager,
    failure: Option<&RawFailure>,
) -> i32 {
    i32::from(manager.workforce.may_avoid(failure.map(Failure::from)))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_manager_candidates(
    manager: &Manager,
    order: Items<WorkerId>,
    failure: Option<&RawFailure>,
    coin: Coin,
    candidates: Sink<WorkerId>,
) {
    let order = unsafe { order.as_slice() };
    let failure = failure.map(Failure::from);
    candidates.give(&manager.workforce.candidates(order, failure, coin));
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_manager_purge(manager: &mut Manager, range: Span) {
    manager.purge(&unsafe { range.to_range() });
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_manager_is_purging(
    manager: &Manager,
    range: Span,
) -> i32 {
    i32::from(manager.is_purging(&unsafe { range.to_range() }))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_manager_judge(
    manager: &mut Manager,
    report: &RawReport,
    activities: Items<Activity>,
    verdict: &mut Verdict,
) -> i32 {
    let (report, activities) = unsafe { (report.to_report(), activities.as_slice()) };
    answer(manager.judge(&report, activities), |given| *verdict = given)
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_manager_evaluated(
    manager: &mut Manager,
    range: Span,
    current: &Stamp,
    assigned: &Stamp,
) {
    manager.finish_split(&unsafe { range.to_range() }, *current, *assigned);
}

#[exported]
pub extern "C-unwind" fn crustacean_manager_boundaries(
    manager: &Manager,
    hard: &mut usize,
    soft: &mut usize,
) {
    *hard = manager.mergers.hard_boundaries();
    *soft = manager.mergers.soft_boundaries();
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_manager_is_hard(
    manager: &Manager,
    key: Items<u8>,
) -> i32 {
    i32::from(manager.mergers.is_hard(&unsafe { key.to_bytes() }))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_manager_soften(manager: &mut Manager, key: Items<u8>) {
    manager.mergers.soften(unsafe { key.to_bytes() });
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_manager_dissolve(manager: &mut Manager, key: Items<u8>) {
    manager.mergers.dissolve(&unsafe { key.to_bytes() });
}

#[exported]
pub extern "C-unwind" fn crustacean_manager_survey(
    manager: &mut Manager,
    most: usize,
    runs: Sink<Items<RawCandidate>>,
) {
    let found = manager.mergers.survey(most);
    let raw: Vec<Vec<RawCandidate>> = found
        .iter()
        .map(|run| run.iter().map(RawCandidate::from).collect())
        .collect();
    let items: Vec<Items<RawCandidate>> =
        raw.iter().map(|run| Items::from(run.as_slice())).collect();
    runs.give(&items);
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_manager_is_merging(
    manager: &Manager,
    range: Span,
) -> i32 {
    i32::from(manager.mergers.is_merging(&unsafe { range.to_range() }))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_manager_start_merge(
    manager: &mut Manager,
    run: Items<RawCandidate>,
    merged: Sink<Span>,
) -> i32 {
    let run: Vec<Candidate> = unsafe { run.as_slice() }
        .iter()
        .map(|candidate| unsafe { candidate.to_candidate() })
        .collect();
    answer(manager.start_merge(&run), |range| {
        give_ranges(&merged, range.as_slice());
    })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_manager_merge_until(
    manager: &mut Manager,
    range: Span,
    until: i64,
) {
    let range = unsafe { range.to_range() };
    manager.mergers.persist(&range, Version(until));
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_manager_forget_merge(
    manager: &mut Manager,
    range: Span,
) {
    manager.mergers.forget(&unsafe { range.to_range() });
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_manager_finish_merge(
    manager: &mut Manager,
    range: Span,
    stamp: &Stamp,
) {
    manager.finish_merge(&unsafe { range.to_range() }, *stamp);
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_manager_resume_merge(
    manager: &mut Manager,
    range: Span,
    until: i64,
) -> i32 {
    let range = unsafe { range.to_range() };
    answer(manager.resume_merge(&range, Version(until)), |()| ())
}

#[exported]
pub extern "C-unwind" fn crustacean_window_new(limits: &Limits) -> *mut Window {
    Box::into_raw(Box::new(Window::new(*limits)))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_window_drop(window: *mut Window) {
    drop(unsafe { Box::from_raw(window) });
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_window_offer(
    window: &mut Window,
    candidate: Option<&RawCandidate>,
    weight: &Weight,
    ready: Sink<RawCandidate>,
) {
    let run = match candidate {
        Some(candidate) => window.offer(unsafe { candidate.to_candidate() }, *weight),
        None => window.finish(),
    };
    let raw: Vec<RawCandidate> = run.iter().map(RawCandidate::from).collect();
    ready.give(&raw);
}

#[exported]
pub extern "C-unwind" fn crustacean_reconciliation_new() -> *mut Reconciliation {
    Box::into_raw(Box::default())
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_reconciliation_drop(
    reconciliation: *mut Reconciliation,
) {
    drop(unsafe { Box::from_raw(reconciliation) });
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_reconciliation_report(
    reconciliation: &mut Reconciliation,
    range: Span,
    worker: &WorkerId,
    stamp: &Stamp,
) -> i32 {
    let range = unsafe { range.to_range() };
    answer(reconciliation.report(range, *worker, *stamp), |()| ())
}

#[exported]
pub extern "C-unwind" fn crustacean_reconciliation_settle(
    reconciliation: &Reconciliation,
    outdated: Sink<RawHolding>,
    settlements: Sink<RawSettlement>,
) {
    let holdings: Vec<RawHolding> = reconciliation
        .outdated()
        .iter()
        .map(RawHolding::from)
        .collect();
    let settled = reconciliation.settlements();
    let raw: Vec<RawSettlement> = settled.iter().map(RawSettlement::from).collect();
    outdated.give(&holdings);
    settlements.give(&raw);
}

#[repr(C)]
pub struct RawPurge {
    until: Version,
    everything: u32,
}

impl From<&RawPurge> for Purge {
    fn from(raw: &RawPurge) -> Self {
        Self {
            until: raw.until,
            reach: match raw.everything {
                0 => Reach::Expired,
                _ => Reach::Everything,
            },
        }
    }
}

impl From<&Purge> for RawPurge {
    fn from(purge: &Purge) -> Self {
        Self {
            until: purge.until,
            everything: match purge.reach {
                Reach::Expired => 0,
                Reach::Everything => 1,
            },
        }
    }
}

#[repr(C)]
pub struct RawIntent {
    range: Span,
    purge: RawPurge,
}

impl RawIntent {
    unsafe fn to_intent(&self) -> Intent {
        Intent {
            range: unsafe { self.range.to_range() },
            purge: Purge::from(&self.purge),
        }
    }
}

impl From<&Intent> for RawIntent {
    fn from(intent: &Intent) -> Self {
        Self {
            range: Span::from(&intent.range),
            purge: RawPurge::from(&intent.purge),
        }
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_purges_gather(
    intents: Items<RawIntent>,
    purges: Sink<RawIntent>,
) -> usize {
    let intents: Vec<Intent> = unsafe { intents.as_slice() }
        .iter()
        .map(|intent| unsafe { intent.to_intent() })
        .collect();
    let batch = Batch::gather(&intents);
    let raw: Vec<RawIntent> = batch.purges.iter().map(RawIntent::from).collect();
    purges.give(&raw);
    batch.taken
}

#[repr(C)]
pub struct RawRemoval {
    granule: GranuleId,
    place: RawAncestor,
    merged_into: Option<Box<GranuleId>>,
    after: Items<usize>,
}

#[repr(C)]
pub struct RawTrim {
    granule: GranuleId,
    range: Span,
}

#[exported]
pub extern "C-unwind" fn crustacean_excavation_new(purge: &RawPurge) -> *mut Excavation {
    Box::into_raw(Box::new(Excavation::new(Purge::from(purge))))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_excavation_drop(excavation: *mut Excavation) {
    drop(unsafe { Box::from_raw(excavation) });
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_excavation_begin_at(
    excavation: &mut Excavation,
    active: &RawAncestor,
) {
    excavation.begin_at(unsafe { active.to_ancestor() });
}

#[exported]
pub extern "C-unwind" fn crustacean_excavation_wanted(
    excavation: &Excavation,
    wanted: &mut RawAncestor,
) -> i32 {
    match excavation.wanted() {
        None => 0,
        Some(ancestor) => {
            *wanted = ancestor.into();
            1
        }
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_excavation_supply(
    excavation: &mut Excavation,
    record: Option<&RawRecord>,
) -> i32 {
    let supplied = record
        .map(|record| unsafe { record.to_record() })
        .transpose()
        .and_then(|record| excavation.supply(record));
    answer(supplied, |()| ())
}

#[exported]
pub extern "C-unwind" fn crustacean_excavation_plan(
    excavation: &Excavation,
    visited: &mut usize,
    removals: Sink<RawRemoval>,
    trims: Sink<RawTrim>,
) -> i32 {
    *visited = excavation.visited();
    let raw: Vec<RawTrim> = excavation
        .trims()
        .map(|trim| RawTrim {
            granule: trim.granule,
            range: Span::from(&trim.range),
        })
        .collect();
    trims.give(&raw);
    answer(excavation.removals(), |ordered| {
        let raw: Vec<RawRemoval> = ordered
            .iter()
            .map(|removal| RawRemoval {
                granule: removal.granule,
                place: RawAncestor::from(&removal.place),
                merged_into: removal.merged_into.map(Box::new),
                after: Items::from(removal.after.as_slice()),
            })
            .collect();
        removals.give(&raw);
    })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_expired_files(
    snapshots: Items<Version>,
    deltas: Items<Version>,
    until: i64,
    expired: &mut Expired,
) -> i32 {
    let (snapshots, deltas) = unsafe { (snapshots.as_slice(), deltas.as_slice()) };
    let found = Expired::among(snapshots, deltas, Version(until));
    found.into_iter().for_each(|found| *expired = found);
    i32::from(found.is_some())
}

#[exported]
pub extern "C-unwind" fn crustacean_split_threshold(
    target: i64,
    heat: Heat,
    occasion: Occasion,
) -> i64 {
    threshold(target, heat, occasion)
}

#[exported]
pub extern "C-unwind" fn crustacean_split_thin_out(
    points: usize,
    kept: usize,
    chosen: Sink<usize>,
) -> i32 {
    answer(thin_out(points, kept), |indices| chosen.give(&indices))
}
