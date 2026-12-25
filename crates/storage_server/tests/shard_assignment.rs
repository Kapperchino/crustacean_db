use std::cell::RefCell;

use bytes::Bytes;
use crustacean_core::{key::KeyRange, version::Version};
use crustacean_runtime::fault::Fault;
use crustacean_storage_server::{
    feed_copy::Custody,
    shard_assignment::{
        Agreement, Availability, Cause, Complaint, Difference, Fetching, Holding, Parcel,
        PhysicalShards, Reassignment, Shards, Stretch, Territory, reassign, reassign_physical,
    },
};

struct Land {
    notes: RefCell<Vec<String>>,
    difference: Difference,
    pieces: Vec<Option<Holding>>,
    stretches: Vec<(Holding, i64)>,
    fetching: Fetching,
    agreement: Agreement,
    feeds: Vec<Custody>,
    tracked: Option<i64>,
}

impl Default for Land {
    fn default() -> Self {
        Self {
            notes: RefCell::default(),
            difference: Difference::Different,
            pieces: vec![],
            stretches: vec![],
            fetching: Fetching::Missing,
            agreement: Agreement::SameTarget,
            feeds: vec![],
            tracked: None,
        }
    }
}

impl Land {
    fn note(&self, entry: impl Into<String>) {
        self.notes.borrow_mut().push(entry.into());
    }

    fn on(&self, entry: &str, range: &KeyRange) {
        self.note(format!("{entry} {}", range.begin()[0] - b'a'));
    }

    fn done(&self, entry: &str, range: &KeyRange) -> Result<(), Fault> {
        self.on(entry, range);
        Ok(())
    }

    fn range(index: usize) -> KeyRange {
        let key = |offset| Bytes::copy_from_slice(&[b'a' + (index + offset) as u8]);
        KeyRange::new(key(0), key(1)).unwrap()
    }
}

impl Territory for Land {
    fn validate(&self) -> Result<(), Fault> {
        Ok(())
    }
    fn count(&self) {
        self.note("count");
    }
    fn pieces(&self) -> usize {
        self.pieces.len()
    }
    fn piece(&self, index: usize) -> Option<Holding> {
        self.pieces[index]
    }
    fn check_removal(&self, _: &KeyRange) -> Result<(), Fault> {
        Ok(())
    }
    fn offer(&self, range: &KeyRange, newest: Version) {
        let newest = Some(newest.0).filter(|&newest| newest != NEWEST);
        self.on(&format!("offer {newest:?}"), range);
    }
    fn deny_metrics(&self) {
        self.note("deny");
    }
    fn merge(&self) -> Result<(), Fault> {
        self.note("merge");
        Ok(())
    }
    fn release(&self) {
        self.note("release");
    }
    fn remove(&self, range: &KeyRange) -> Result<(), Fault> {
        self.done("remove", range)
    }
    fn mark(&self, range: &KeyRange, availability: Availability) -> Result<(), Fault> {
        self.done(&format!("{availability:?}"), range)
    }
    fn clear(&self, range: &KeyRange) -> Result<(), Fault> {
        self.done("clear", range)
    }
    fn feeds(&self) -> usize {
        self.feeds.len()
    }
    fn feed_custody(&self, feed: usize) -> Custody {
        self.feeds[feed]
    }
    fn remove_feed(&self, feed: usize) {
        self.note(format!("remove feed {feed}"));
    }
    fn move_feed(&self, feed: usize) {
        self.note(format!("move feed {feed}"));
    }
    fn tracked_from(&self) -> Option<Version> {
        self.tracked.map(Version)
    }
    fn remember(&self) {
        self.note("remember");
    }
    fn forget_history(&self) {
        self.note("forget");
    }
}

impl Shards for Land {
    fn difference(&self) -> Difference {
        self.difference
    }
    fn check_piece(&self, _: usize) -> Result<(), Fault> {
        Ok(())
    }
    fn split(&self, index: usize, holding: Holding) -> Result<(), Fault> {
        self.note(format!("split {index} {holding:?}"));
        Ok(())
    }
    fn stretches(&self) -> Result<Vec<Stretch>, Fault> {
        let stretches = self.stretches.iter().enumerate();
        Ok(stretches
            .map(|(index, &(_, newest))| Stretch {
                range: Self::range(index),
                newest: Version(newest),
            })
            .collect())
    }
    fn place(&self, range: &KeyRange, holding: Holding) -> Result<(), Fault> {
        self.done(&format!("{holding:?}"), range)
    }
    fn fetching(&self, _: &KeyRange) -> Fetching {
        self.fetching
    }
    fn trigger_watches(&self, range: &KeyRange) {
        self.on("watches", range);
    }
    fn report_empty(&self, _: &KeyRange) {}
    fn report_founding(&self, _: &KeyRange) {}
}

impl PhysicalShards for Land {
    fn report_change(&self) {}
    fn check_version(&self) -> Result<(), Fault> {
        Ok(())
    }
    fn report_piece(&self, _: usize) {}
    fn piece_extent(&self, _: usize) -> Difference {
        self.difference
    }
    fn complain(&self, index: usize, complaint: Complaint) {
        self.note(format!("{complaint:?} {index}"));
    }
    fn cancel_piece(&self, index: usize) {
        self.note(format!("cancel piece {index}"));
    }
    fn resize(&self, index: usize, holding: Holding) -> Result<(), Fault> {
        self.note(format!("resize {index} {holding:?}"));
        Ok(())
    }
    fn parcels(&self) -> Result<Vec<Parcel>, Fault> {
        let parcels = self.stretches.iter().enumerate();
        Ok(parcels
            .map(|(index, &(holding, _))| Parcel {
                range: Self::range(index),
                holding,
            })
            .collect())
    }
    fn report_parcel(&self, _: &KeyRange) -> Result<(), Fault> {
        Ok(())
    }
    fn empty(&self, range: &KeyRange) {
        self.on("empty", range);
    }
    fn cancel_move(&self, range: &KeyRange) {
        self.on("cancel move", range);
    }
    fn unassign(&self, range: &KeyRange) {
        self.on("unassign", range);
    }
    fn found(&self, range: &KeyRange) -> Result<(), Fault> {
        self.done("found", range)
    }
    fn acquire(&self, range: &KeyRange) -> Result<(), Fault> {
        self.done("acquire", range)
    }
    fn agreement(&self, _: &KeyRange) -> Agreement {
        self.agreement
    }
    fn conflict(&self, range: &KeyRange) -> Result<(), Fault> {
        self.on("conflict", range);
        Err(Fault::INTERNAL)
    }
    fn report_agreement(&self, range: &KeyRange) {
        self.on("agree", range);
    }
    fn fall_back(&self, range: &KeyRange) {
        self.on("fall back", range);
    }
    fn keep(&self, range: &KeyRange) {
        self.on("keep", range);
    }
    fn place_all(&self) -> Result<(), Fault> {
        self.note("place all");
        Ok(())
    }
}

fn change(custody: Custody, cause: Cause) -> Reassignment {
    Reassignment {
        custody,
        cause,
        version: Version(20),
        founded: Version(1),
    }
}

const NEWEST: i64 = -2;

#[test]
fn an_unchanged_assignment_does_nothing() {
    let land = Land {
        difference: Difference::Same,
        ..Land::default()
    };
    reassign(&land, &change(Custody::Kept, Cause::Update)).unwrap();
    assert!(land.notes.borrow().is_empty());
}

#[test]
fn a_new_shard_is_fetched_unless_it_is_still_available() {
    let land = Land {
        pieces: vec![Some(Holding::Unassigned), None, Some(Holding::Readable)],
        stretches: vec![
            (Holding::Unassigned, 19),
            (Holding::Unassigned, 20),
            (Holding::Unassigned, NEWEST),
        ],
        ..Land::default()
    };
    reassign(&land, &change(Custody::Kept, Cause::Update)).unwrap();
    assert_eq!(
        *land.notes.borrow(),
        [
            "count",
            "split 0 Unassigned",
            "split 2 Readable",
            "Arriving 0",
            "Readable 1",
            "Readable 2",
            "offer None 1",
            "offer None 2",
            "merge",
            "release",
            "forget"
        ]
    );
}

#[test]
fn a_fetch_that_is_underway_is_not_restarted() {
    let land = Land {
        stretches: vec![(Holding::Arriving, 3)],
        fetching: Fetching::Underway,
        ..Land::default()
    };
    reassign(&land, &change(Custody::Kept, Cause::Update)).unwrap();
    assert_eq!(
        *land.notes.borrow(),
        ["count", "merge", "release", "forget"]
    );
}

#[test]
fn a_leaving_shard_loses_its_data_and_feeds() {
    let land = Land {
        stretches: vec![(Holding::Readable, NEWEST), (Holding::Arriving, 4)],
        feeds: vec![Custody::Kept, Custody::Leaving],
        tracked: Some(20),
        ..Land::default()
    };
    reassign(&land, &change(Custody::Leaving, Cause::Update)).unwrap();
    assert_eq!(
        *land.notes.borrow(),
        [
            "count",
            "Unassigned 0",
            "watches 0",
            "Unassigned 1",
            "watches 1",
            "offer Some(20) 0",
            "deny",
            "merge",
            "release",
            "remove 0",
            "Absent 0",
            "move feed 0",
            "remove feed 1",
            "remember"
        ]
    );
}

#[test]
fn an_empty_shard_is_cleared_and_served() {
    let land = Land {
        stretches: vec![(Holding::Unassigned, 4)],
        tracked: Some(21),
        ..Land::default()
    };
    reassign(&land, &change(Custody::Kept, Cause::Empty)).unwrap();
    assert_eq!(
        *land.notes.borrow(),
        [
            "count",
            "Readable 0",
            "merge",
            "release",
            "clear 0",
            "offer None 0",
            "Present 0",
            "forget"
        ]
    );
    assert!(reassign(&land, &change(Custody::Leaving, Cause::Empty)).is_err());
}

#[test]
fn a_founding_server_starts_with_empty_shards() {
    let founding = Reassignment {
        founded: Version(21),
        ..change(Custody::Kept, Cause::Update)
    };
    let land = Land {
        stretches: vec![(Holding::Unassigned, 0)],
        ..Land::default()
    };
    reassign(&land, &founding).unwrap();
    reassign_physical(&land, &founding).unwrap();
    assert_eq!(
        *land.notes.borrow(),
        [
            "count",
            "Readable 0",
            "Present 0",
            "offer None 0",
            "merge",
            "release",
            "forget",
            "count",
            "found 0",
            "place all",
            "offer None 0",
            "merge",
            "release",
            "forget"
        ]
    );
}

#[test]
fn a_physical_change_refuses_impossible_pieces() {
    for (custody, piece, complaint) in [
        (Custody::Kept, None, "RangeDiffers 0"),
        (
            Custody::Leaving,
            Some(Holding::Unassigned),
            "UnassignsNothing 0",
        ),
        (Custody::Kept, Some(Holding::Arriving), "UpdatesArriving 0"),
        (Custody::Kept, Some(Holding::MovingIn), "UpdatesMovingIn 0"),
    ] {
        let land = Land {
            pieces: vec![piece],
            ..Land::default()
        };
        let outcome = reassign_physical(&land, &change(custody, Cause::Update));
        assert_eq!(outcome, Err(Fault::INTERNAL));
        assert_eq!(*land.notes.borrow(), ["count", complaint]);
    }
}

#[test]
fn a_leaving_physical_shard_cancels_its_move() {
    let land = Land {
        pieces: vec![Some(Holding::MovingIn)],
        stretches: vec![(Holding::MovingIn, 0), (Holding::Readable, 0)],
        ..Land::default()
    };
    reassign_physical(&land, &change(Custody::Leaving, Cause::Update)).unwrap();
    assert_eq!(
        *land.notes.borrow(),
        [
            "count",
            "cancel piece 0",
            "resize 0 MovingIn",
            "cancel move 0",
            "unassign 0",
            "unassign 1",
            "place all",
            "offer Some(20) 1",
            "deny",
            "merge",
            "release",
            "remove 0",
            "Absent 0",
            "remove 1",
            "Absent 1",
            "forget"
        ]
    );
}

#[test]
fn a_physical_shard_is_acquired_once() {
    let moved = |holding, agreement, cause| {
        let land = Land {
            stretches: vec![(holding, 0)],
            agreement,
            ..Land::default()
        };
        let outcome = reassign_physical(&land, &change(Custody::Kept, cause));
        let notes = land.notes.into_inner();
        (outcome.is_ok(), notes[1..].join(", "))
    };
    use Agreement::{Conflicting, SameTarget};
    let end = "place all, merge, release, forget";
    for (holding, agreement, cause, expected) in [
        (Holding::Unassigned, SameTarget, Cause::Update, "acquire 0"),
        (Holding::Arriving, SameTarget, Cause::Update, "agree 0"),
        (
            Holding::MovingIn,
            SameTarget,
            Cause::FallBack,
            "agree 0, fall back 0",
        ),
    ] {
        assert_eq!(
            moved(holding, agreement, cause),
            (true, format!("{expected}, {end}"))
        );
    }
    assert_eq!(
        moved(Holding::Arriving, Conflicting, Cause::Update),
        (false, "conflict 0".into())
    );
    assert_eq!(
        moved(Holding::Readable, Conflicting, Cause::Update),
        (
            true,
            "keep 0, place all, offer None 0, merge, release, forget".into()
        )
    );
}
