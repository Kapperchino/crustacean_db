use std::{cell::RefCell, future::pending, rc::Rc};

use bytes::Bytes;
use crustacean_backup::{
    database::{Database, Dialect, Privilege, Transaction, persevere_unless},
    uid::Uid,
};
use crustacean_blob::{
    inheritance::Stage,
    lineage::{Ancestor, GranuleId, Record},
    opening::{Bid, ChangeFeed, Files as FilesPlan, Lease as Claimed, Mode, Opening},
};
use crustacean_core::{error::ErrorCode, version::Version};
use crustacean_management::{
    feed::{self, Change},
    office::Office,
};
use crustacean_runtime::{event::Event, eventual::Eventual, fault::Fault};

use crate::{
    paging::PageRows,
    records::{
        Inheritance, Lease, MAPPING, SplitKey, decoded_history, encoded_owner, feed_key,
        history_key,
    },
    regions::assign,
    restoration::Restoration,
    shelves::{Files, Purging, files_of, latest_history, purging},
    worker::{
        desk::Desk,
        granule::{Opened, Snapshotting, Split},
        world::{Assignment, Work, World},
        writing::inherit,
    },
};

const PRIVILEGES: &[Privilege] = &[
    Privilege::SystemKeys,
    Privilege::FirstInLine,
    Privilege::LockAware,
];
const CONFLICT: Fault = Fault::genuine(ErrorCode::GRANULE_ASSIGNMENT_CONFLICT);

struct Draft {
    granule: GranuleId,
    feed_since: Option<Version>,
    durable: Option<Version>,
    parent: Option<Split>,
    sources: Vec<Files>,
    existing: Option<Files>,
}

struct Reads {
    owner: Option<Eventual<Option<Bytes>>>,
    purged: Option<Eventual<Purging>>,
    restoring: Option<Eventual<bool>>,
    mapped: Option<Eventual<()>>,
    parents: Vec<Eventual<Files>>,
}

fn started<T: Clone + 'static>(
    kept: &mut Option<Eventual<T>>,
    work: impl Future<Output = Result<T, Fault>> + 'static,
) -> Eventual<T> {
    let started = Eventual::launch(work);
    *kept = Some(started.clone());
    started
}

fn latest(files: &Files) -> Option<Version> {
    let last = files.deltas.last().or(files.snapshots.last());
    last.map(|file| file.version)
}

pub async fn open<W: World>(
    desk: Rc<Desk<W>>,
    assignment: Assignment,
) -> Result<Rc<Opened>, Fault> {
    let world = &desk.world;
    world.database().discard_unbound(Dialect::Native);
    let transaction = world.database().begin(Dialect::Native);
    let unused = GranuleId(world.office().unique_id().0);
    let reads = RefCell::new(Reads {
        owner: None,
        purged: None,
        restoring: None,
        mapped: None,
        parents: Vec::new(),
    });
    persevere_unless(
        &transaction,
        PRIVILEGES,
        |fault| fault.code == ErrorCode::GRANULE_ASSIGNMENT_CONFLICT,
        async |transaction| {
            let opened = attempt(&desk, &assignment, transaction, unused, &reads).await?;
            Ok(Rc::new(opened))
        },
    )
    .await
}

async fn attempt<W: World>(
    desk: &Rc<Desk<W>>,
    assignment: &Assignment,
    transaction: &Work<W>,
    unused: GranuleId,
    reads: &RefCell<Reads>,
) -> Result<Opened, Fault> {
    let world = &desk.world;
    let range = &assignment.range;
    let lock = Lease::key(range);
    let (owner, purged, restoring, mapped) = {
        let mut reads = reads.borrow_mut();
        let owner = started(&mut reads.owner, transaction.get(&lock));
        let (reader, place) = (transaction.clone(), range.clone());
        let purged = async move { purging(&reader, &place).await };
        let purged = started(&mut reads.purged, purged);
        let restoration = Restoration {
            host: world.clone(),
            database: world.database().clone(),
            range: range.clone(),
            page: PageRows(desk.knobs.restore_page),
        };
        let restoring = async move { restoration.is_running().await };
        let restoring = started(&mut reads.restoring, restoring);
        let owned = encoded_owner(desk.id());
        let mapped = assign(transaction.clone(), MAPPING, range.clone(), owned);
        let mapped = started(&mut reads.mapped, mapped);
        (owner, purged, restoring, mapped)
    };
    let history = latest_history(transaction, range).await?;
    match purged.await? {
        Purging::Untouched => Ok(()),
        Purging::Partial | Purging::Complete => Err(CONFLICT),
    }?;
    let mode = match restoring.await? {
        true => Mode::Restoring,
        false => Mode::Serving,
    };
    desk.mode.set(mode);
    let owner = owner.await?;
    let owner = owner.as_deref().map(Lease::decoded).transpose()?;
    let plan = Opening::new(
        &Bid {
            stamp: assignment.stamp,
            unused,
            mode,
        },
        owner
            .map(|owner| Claimed {
                stamp: owner.stamp,
                granule: owner.granule,
            })
            .as_ref(),
        history.as_ref().map(|record| record.id),
    )
    .map_err(Fault::genuine)?;
    let mut draft = Draft {
        granule: plan.granule,
        feed_since: None,
        durable: None,
        parent: None,
        sources: Vec::new(),
        existing: None,
    };
    if plan.files != FilesPlan::Unneeded {
        let files = files_of(world, transaction, plan.granule).await?;
        let [snapshot, delta] =
            [&files.snapshots, &files.deltas].map(|files| files.last().map(|file| file.version));
        draft.durable = Opening::durable(plan.files, snapshot, delta).map_err(Fault::genuine)?;
        draft.feed_since = draft.durable;
        draft.existing = Some(files);
    }
    let snapshotting = match draft.durable {
        None => Snapshotting::Needed,
        Some(_) => Snapshotting::Unneeded,
    };
    if plan.change_feed == ChangeFeed::Created && mode == Mode::Serving {
        let id = feed_key(plan.granule);
        feed::update(world.office(), transaction, &id, Change::Create, range).await?;
    }
    let lease = Lease {
        stamp: assignment.stamp,
        granule: plan.granule,
    };
    transaction.set(&lock, &lease.encoded())?;
    mapped.await?;
    match history.as_ref().map(|record| (record, record.parents())) {
        Some((_, [parent])) => {
            let former = match owner {
                Some(_) => Ownership::Taken,
                None => Ownership::New,
            };
            descend(desk, transaction, parent, former, snapshotting, &mut draft).await?;
        }
        Some((record, [_, _, ..])) if snapshotting == Snapshotting::Needed => {
            unite(desk, transaction, record, reads, &mut draft).await?;
        }
        _ => {}
    }
    transaction.commit().await?;
    desk.note_grv(transaction.read_version().await?);
    let feed_since = draft
        .feed_since
        .unwrap_or_else(|| transaction.committed_version());
    let event = Event::info(c"GranuleOpen")
        .detail(c"GranuleID", Uid(draft.granule.0))
        .detail(c"Granule", range)
        .detail(c"Epoch", assignment.stamp.epoch)
        .detail(c"Seqno", assignment.stamp.seqno)
        .detail(c"CFStartVersion", feed_since.0)
        .detail(
            c"PreviousDurableVersion",
            draft.durable.map_or(-1, |version| version.0),
        );
    let struck = desk.is_struck(12);
    world.report(match &draft.parent {
        Some(split) => event.detail(c"SplitParentGranuleID", Uid(split.parent.0)),
        None => event,
    });
    if struck {
        pending::<()>().await;
    }
    Ok(Opened {
        granule: draft.granule,
        feed_since,
        durable: draft.durable,
        parent: draft.parent,
        snapshotting,
        sources: draft.sources,
        existing: draft.existing,
        history,
    })
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Ownership {
    New,
    Taken,
}

async fn descend<W: World>(
    desk: &Rc<Desk<W>>,
    transaction: &Work<W>,
    parent: &Ancestor,
    ownership: Ownership,
    snapshotting: Snapshotting,
    draft: &mut Draft,
) -> Result<(), Fault> {
    let stored = transaction
        .get(&history_key(&parent.range, parent.since))
        .await?;
    if let Some(stored) = stored {
        let parent = decoded_history(parent.clone(), &stored)?.id;
        draft.parent = Some(Split { parent });
        let key = SplitKey {
            parent,
            child: draft.granule,
        };
        let inheritance = match ownership {
            Ownership::New => Some(Inheritance {
                stage: Stage::Initialized,
                since: Version(-1),
            }),
            Ownership::Taken => transaction
                .get(&key.encoded())
                .await?
                .as_deref()
                .map(Inheritance::decoded)
                .transpose()?,
        };
        let serving = desk.mode.get() == Mode::Serving;
        match inheritance {
            Some(Inheritance {
                stage: Stage::Assigned,
                since,
            }) if since > Version(0) => draft.feed_since = Some(since),
            Some(Inheritance {
                stage: Stage::Assigned,
                ..
            }) => Err(Fault::violated("an assigned heir has a version"))?,
            Some(Inheritance {
                stage: Stage::Initialized,
                ..
            }) if serving => {
                inherit(desk, transaction, parent, draft.granule, Stage::Assigned).await?;
            }
            _ if serving => draft.parent = None,
            _ => {}
        }
    }
    match (snapshotting, &draft.parent) {
        (Snapshotting::Unneeded, _) => Ok(()),
        (Snapshotting::Needed, None) => {
            Err(Fault::violated("a new split granule copies its parent"))
        }
        (Snapshotting::Needed, Some(split)) => {
            let files = files_of(&desk.world, transaction, split.parent).await?;
            draft.durable = latest(&files);
            match draft.durable {
                None => Err(Fault::violated("a parent granule has files")),
                Some(_) => {
                    draft.sources.push(files);
                    Ok(())
                }
            }
        }
    }
}

async fn unite<W: World>(
    desk: &Rc<Desk<W>>,
    transaction: &Work<W>,
    record: &Record,
    reads: &RefCell<Reads>,
    draft: &mut Draft,
) -> Result<(), Fault> {
    let since = record.born.since;
    draft.durable = Some(since);
    draft.feed_since = Some(since);
    let loading: Vec<Eventual<Files>> = record
        .parents()
        .iter()
        .map(|parent| {
            let (world, transaction, parent) =
                (desk.world.clone(), transaction.clone(), parent.clone());
            Eventual::launch(async move {
                let key = history_key(&parent.range, parent.since);
                let stored: Option<Bytes> = transaction.get(&key).await?;
                let stored = stored
                    .ok_or_else(|| Fault::violated("a merged granule has recorded parents"))?;
                let parent = decoded_history(parent, &stored)?.id;
                files_of(&world, &transaction, parent).await
            })
        })
        .collect();
    reads.borrow_mut().parents = loading.clone();
    for files in loading {
        let files = files.await?;
        match files.deltas.last() {
            Some(last) if last.version >= since => draft.sources.push(files),
            _ => Err(Fault::violated("a merged parent is flushed to the merge"))?,
        }
    }
    Ok(())
}
