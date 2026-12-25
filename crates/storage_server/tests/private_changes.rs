use std::cell::{Cell, RefCell};

use crustacean_core::{error::ErrorCode, key::KeyRange, version::Version};
use crustacean_runtime::fault::Fault;
use crustacean_storage_server::{
    feed_change::{FeedKeeper, FeedOrder, Known, Standing, Status, change_feed},
    feed_copy::Custody,
    updater::{
        Assignment, Contents, Epochs, Keeper, Kind, Method, Mutation, Role, TagOwner, Updater,
    },
};

struct Shelf {
    notes: RefCell<Vec<String>>,
    role: Role,
    owner: TagOwner,
    order: FeedOrder,
    feed: Cell<Option<Known>>,
}

impl Default for Shelf {
    fn default() -> Self {
        Self {
            notes: RefCell::default(),
            role: Role::Serving,
            owner: TagOwner::Stranger,
            order: FeedOrder {
                popped: None,
                status: Status::Created,
            },
            feed: Cell::new(None),
        }
    }
}

impl Shelf {
    fn note(&self, entry: impl Into<String>) {
        self.notes.borrow_mut().push(entry.into());
    }

    fn noted(&self, entry: &str) -> Result<(), Fault> {
        self.note(entry);
        Ok(())
    }
}

const FEED: Known = Known {
    emptied: Version(10),
    stored: None,
    stopped: Version(i64::MAX),
    standing: Standing::Present,
};

impl FeedKeeper for Shelf {
    fn feed_order(&self, _: Version) -> Result<FeedOrder, Fault> {
        Ok(self.order)
    }
    fn feed(&self) -> Option<Known> {
        self.feed.get()
    }
    fn create_feed(&self, emptied: Version, _: Version) {
        self.note(format!("create {}", emptied.0));
        self.feed.set(Some(Known { emptied, ..FEED }));
    }
    fn revive_feed(&self, _: Version) {
        self.note("revive");
    }
    fn date_feed(&self, _: Version) {
        self.note("date");
    }
    fn pop_feed(&self, popped: Version) {
        self.note(format!("pop {}", popped.0));
    }
    fn forget_stored_feed(&self) {
        self.note("forget");
    }
    fn report_created_feed(&self, _: Version) {
        self.note("created");
    }
    fn stop_feed(&self, version: Version) {
        self.note(format!("stop {}", version.0));
    }
    fn destroy_feed(&self, _: Version) {
        self.note("destroy");
    }
    fn announce_destroyed_feed(&self) {
        self.note("announce");
    }
    fn record_feed(&self, cleared: Option<Version>) {
        self.note(format!("record {:?}", cleared.map(|version| version.0)));
    }
}

impl Keeper for Shelf {
    fn role(&self) -> Role {
        self.role
    }
    fn boundaries(&self) -> &[u8] {
        b"\xff\xff/serverKeys/me/"
    }
    fn start_version(&self, version: Version) {
        self.note(format!("version {}", version.0));
    }
    fn apply(&self, _: Version) -> Result<(), Fault> {
        self.noted("apply")
    }
    fn report(&self, _: Version) {
        self.note("report");
    }
    fn cache(&self, range: &KeyRange) {
        self.note(format!("cache {:?} {:?}", range.begin(), range.end()));
    }
    fn change_checkpoint(&self, _: Version) -> Result<(), Fault> {
        self.noted("checkpoint")
    }
    fn assignment(&self) -> Result<Assignment, Fault> {
        Ok(Assignment {
            custody: Custody::Kept,
            contents: Contents::Fetched,
            method: Method::Logical,
            movement: [1, 2],
        })
    }
    fn assign(&self, range: &KeyRange, _: &Assignment, version: Version) -> Result<(), Fault> {
        self.note(format!(
            "assign {:?} {:?} at {}",
            range.begin(),
            range.end(),
            version.0
        ));
        Ok(())
    }
    fn report_rollback(&self, _: &Epochs) -> Result<(), Fault> {
        self.noted("rollback")
    }
    fn report_skipped_rollback(&self, _: &Epochs) {
        self.note("skip");
    }
    fn end_epoch(&self, _: &Epochs) {
        self.note("end");
    }
    fn report_kill(&self) {
        self.note("kill");
    }
    fn tag_owner(&self) -> TagOwner {
        self.owner
    }
    fn report_lost_tag(&self) {
        self.note("lost");
    }
    fn reboot_after(&self, version: Version) {
        self.note(format!("reboot {}", version.0));
    }
    fn change_locality(&self) {
        self.note("locality");
    }
    fn insert_tenant(&self, _: Version) -> Result<(), Fault> {
        self.noted("insert tenant")
    }
    fn clear_tenants(&self, _: Version) -> Result<(), Fault> {
        self.noted("clear tenants")
    }
    fn expect_itself(&self) -> Result<(), Fault> {
        Ok(())
    }
    fn join_partner(&self) -> Result<(), Fault> {
        self.noted("join")
    }
    fn leave_partner(&self) {
        self.note("leave");
    }
    fn start_quarantine(&self) {
        self.note("quarantine");
    }
    fn report_quarantine_end(&self) {
        self.note("quarantine end");
    }
    fn construct_data(&self) -> Result<(), Fault> {
        self.noted("construct")
    }
}

fn mutation<'a>(kind: Kind, key: &'a [u8], value: &'a [u8]) -> Mutation<'a> {
    Mutation { kind, key, value }
}

fn apply(shelf: &Shelf, kind: Kind, key: &[u8]) -> Result<(), Fault> {
    Updater::new(Version(20), Version(5)).apply(shelf, &mutation(kind, key, b""), Version(20))
}

fn updated(shelf: Shelf, kind: Kind, key: &[u8]) -> (Result<(), Fault>, Vec<String>) {
    let outcome = apply(&shelf, kind, key);
    (outcome, shelf.notes.into_inner())
}

const REMOVED: Result<(), Fault> = Err(Fault::genuine(ErrorCode::WORKER_REMOVED));

#[test]
fn a_new_version_is_started_once() {
    let shelf = Shelf::default();
    let mut updater = Updater::new(Version(20), Version(5));
    for version in [20, 21, 21, 25] {
        updater
            .apply(&shelf, &mutation(Kind::Other, b"a", b"b"), Version(version))
            .unwrap();
    }
    assert_eq!(updater.version(), Version(25));
    assert_eq!(
        *shelf.notes.borrow(),
        [
            "apply",
            "version 21",
            "apply",
            "apply",
            "version 25",
            "apply"
        ]
    );
}

#[test]
fn a_shard_changes_hands_between_two_boundaries() {
    let shelf = Shelf::default();
    let mut updater = Updater::new(Version(20), Version(5));
    let mut send = |key: &[u8]| updater.apply(&shelf, &mutation(Kind::Set, key, b""), Version(20));
    send(b"\xff\xff/serverKeys/me/a").unwrap();
    send(b"\xff\xff/serverKeys/me/c").unwrap();
    send(b"\xff\xff/serverKeys/me/c").unwrap();
    assert_eq!(
        send(b"\xff\xff/globals/killStorage"),
        Err(Fault::violated(""))
    );
    assert_eq!(
        *shelf.notes.borrow(),
        [
            "report",
            "report",
            "assign b\"a\" b\"c\" at 19",
            "report",
            "report"
        ]
    );
}

#[test]
fn a_quarantined_server_ignores_shard_changes() {
    let shelf = Shelf {
        role: Role::Quarantined,
        ..Shelf::default()
    };
    let mut updater = Updater::new(Version(20), Version(5));
    for key in [b"\xff\xff/serverKeys/me/a", b"\xff\xff/serverKeys/me/c"] {
        updater
            .apply(&shelf, &mutation(Kind::Set, key, b""), Version(20))
            .unwrap();
    }
    assert_eq!(*shelf.notes.borrow(), ["report", "report"]);
}

#[test]
fn an_epoch_end_rolls_back_only_within_the_restored_history() {
    let end = |to: i64| {
        let shelf = Shelf::default();
        let outcome = Updater::new(Version(20), Version(5)).apply(
            &shelf,
            &mutation(
                Kind::Set,
                b"\xff\xff/globals/lastEpochEnd",
                &to.to_le_bytes(),
            ),
            Version(30),
        );
        (outcome, shelf.notes.into_inner().split_off(2))
    };
    let reboot = Err(Fault::genuine(ErrorCode::PLEASE_REBOOT));
    assert_eq!(end(19), (reboot, vec!["rollback".into()]));
    assert_eq!(end(6), (reboot, vec!["rollback".into()]));
    assert_eq!(end(5), (Ok(()), vec!["skip".into(), "end".into()]));
    assert_eq!(end(20), (Ok(()), vec!["skip".into(), "end".into()]));
}

#[test]
fn a_server_leaves_when_its_tag_is_lost() {
    use Role::{Quarantined, Serving, Testing};
    use TagOwner::{Itself, Partner, Stranger};
    for (kind, role, owner, expected) in [
        (Kind::Set, Serving, Itself, None),
        (Kind::Set, Serving, Partner, Some("lost")),
        (Kind::Set, Serving, Stranger, Some("lost")),
        (Kind::Set, Testing, Partner, None),
        (Kind::Set, Testing, Itself, Some("lost")),
        (Kind::Clear, Serving, Itself, Some("lost")),
        (Kind::Clear, Serving, Partner, Some("leave")),
        (Kind::Clear, Serving, Stranger, None),
        (Kind::Clear, Testing, Itself, Some("lost")),
        (Kind::Clear, Testing, Partner, Some("lost")),
        (Kind::Clear, Quarantined, Itself, None),
        (Kind::Clear, Quarantined, Partner, Some("lost")),
    ] {
        let shelf = Shelf {
            role,
            owner,
            ..Shelf::default()
        };
        let (outcome, notes) = updated(shelf, kind, b"\xff\xff/serverTag/x");
        assert_eq!(notes.get(1).map(String::as_str), expected);
        assert_eq!(outcome == REMOVED, expected == Some("lost"));
    }
}

#[test]
fn each_private_key_has_its_own_meaning() {
    for (kind, key, expected) in [
        (
            Kind::Set,
            b"\xff\xff/globals/rebootWhenDurable".as_slice(),
            "reboot 20",
        ),
        (Kind::Set, b"\xff\xff/globals/primaryLocality", "locality"),
        (Kind::Set, b"\xff\xff/tenant/map/x", "insert tenant"),
        (Kind::Clear, b"\xff\xff/tenant/map/x", "clear tenants"),
        (Kind::Set, b"\xff\xff/tss/x", "join"),
        (Kind::Clear, b"\xff\xff/tss/x", "leave"),
        (Kind::Set, b"\xff\xff/globals/constructData", "construct"),
    ] {
        let (outcome, notes) = updated(Shelf::default(), kind, key);
        assert_eq!((outcome, notes[1].as_str()), (Ok(()), expected));
    }
    assert_eq!(
        updated(Shelf::default(), Kind::Set, b"\xff\xff/checkpoint/x"),
        (Ok(()), vec!["checkpoint".into()])
    );
    assert_eq!(
        updated(
            Shelf::default(),
            Kind::Set,
            b"\xff\xff/accumulativeChecksum"
        ),
        (Ok(()), vec!["report".into()])
    );
    assert!(apply(&Shelf::default(), Kind::Clear, b"\xff\xff/checkpoint/x").is_err());
    assert!(apply(&Shelf::default(), Kind::Set, b"\xff\xff/unheard").is_err());
}

#[test]
fn only_a_testing_server_can_be_quarantined() {
    let key = b"\xff\xff/tssQ/x";
    let testing = || Shelf {
        role: Role::Testing,
        ..Shelf::default()
    };
    assert_eq!(
        updated(Shelf::default(), Kind::Set, key),
        (Ok(()), vec!["report".into()])
    );
    assert_eq!(
        updated(testing(), Kind::Set, key),
        (Ok(()), vec!["report".into(), "quarantine".into()])
    );
    assert_eq!(
        updated(testing(), Kind::Clear, key),
        (REMOVED, vec!["report".into(), "quarantine end".into()])
    );
}

fn feed(feed: Option<Known>, status: Status, popped: Option<i64>) -> Vec<String> {
    let shelf = Shelf {
        order: FeedOrder {
            popped: popped.map(Version),
            status,
        },
        feed: Cell::new(feed),
        ..Shelf::default()
    };
    change_feed(&shelf, Version(20)).unwrap();
    shelf.notes.into_inner()
}

#[test]
fn a_feed_is_created_empty_unless_it_was_popped() {
    assert_eq!(
        feed(None, Status::Created, None),
        ["create 19", "date", "created", "record None"]
    );
    assert_eq!(
        feed(None, Status::Created, Some(15)),
        ["create -1", "date", "pop 15", "record None"]
    );
    assert_eq!(
        feed(None, Status::Stopped, None),
        ["create -1", "date", "stop 20", "record None"]
    );
    assert_eq!(feed(Some(FEED), Status::Created, None), ["date"]);
}

#[test]
fn a_popped_feed_forgets_what_is_stored_below() {
    let stored = |version| {
        Some(Known {
            stored: Some(Version(version)),
            ..FEED
        })
    };
    assert_eq!(
        feed(stored(14), Status::Created, Some(15)),
        ["date", "pop 15", "forget", "record Some(15)"]
    );
    assert_eq!(
        feed(stored(15), Status::Created, Some(15)),
        ["date", "pop 15", "record Some(15)"]
    );
    assert_eq!(feed(stored(14), Status::Created, Some(11)), ["date"]);
}

#[test]
fn a_destroyed_feed_is_not_recorded_again() {
    let destroyed = Some(Known {
        standing: Standing::Destroyed,
        ..FEED
    });
    assert_eq!(
        feed(destroyed, Status::Created, Some(15)),
        ["date", "pop 15"]
    );
    assert_eq!(
        feed(Some(FEED), Status::Destroyed, Some(15)),
        ["date", "destroy", "announce"]
    );
    assert_eq!(feed(None, Status::Destroyed, None), ["announce"]);
}

#[test]
fn a_leaving_feed_is_revived_by_a_change() {
    let leaving = Some(Known {
        standing: Standing::Removing,
        ..FEED
    });
    assert_eq!(
        feed(leaving, Status::Created, None),
        ["revive", "date", "record None"]
    );
}
