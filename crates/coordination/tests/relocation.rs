mod town;

use std::{
    cell::{Cell, RefCell},
    ffi::CStr,
    rc::Rc,
};

use bytes::Bytes;
use crustacean_coordination::{
    codec::{Coded, Document, ProtocolVersion},
    coordinators::Coordinators,
    identity::Identity,
    leader::{Leader, Route},
    movable::{Movable, MovableState, Residence},
    register::Register,
    renaming::Renaming,
    state::{CoordinatedState, Lag, Slowness, StateSettings},
    store::Store,
};
use crustacean_core::error::ErrorCode;
use crustacean_runtime::{event::Severity, fault::Fault, host::Host, tasks::TaskId};
use town::{Cabinet, Cluster, Mood, Town, for_each_seed};

const CONFLICT: Fault = Fault::genuine(ErrorCode::COORDINATED_STATE_CONFLICT);
const MOVED: Fault = Fault::genuine(ErrorCode::COORDINATORS_CHANGED);
const TIMED_OUT: Fault = Fault::genuine(ErrorCode::NEW_COORDINATORS_TIMED_OUT);
const UNREADABLE: Fault = Fault::genuine(ErrorCode::INCOMPATIBLE_PROTOCOL_VERSION);
const OLD: &str = "test:old@1.0.0.1:1";
const NEW: &str = "test:new@1.0.0.2:1";
const VALUE: Bytes = Bytes::from_static(b"core state");
const SETTINGS: StateSettings = StateSettings {
    lag: Lag {
        slowness: Slowness::Occasional,
        longest: 1.0,
    },
    conflict_interval: 1.0,
};

async fn write(cluster: &Cluster) -> Result<Rc<MovableState<Cluster>>, Fault> {
    let state = MovableState::new(cluster.clone(), SETTINGS);
    state.clone().read().await?;
    state.replace(VALUE).await?;
    Ok(state)
}

async fn forwarded_to(cluster: &Cluster, coordinator: usize) -> Option<Bytes> {
    let candidate = Leader {
        change: cluster.town.fresh_identity(),
        information: Bytes::from_static(b"candidate"),
        route: Route::Here,
    };
    let nominee = cluster
        .stand(coordinator, &candidate, Identity::NONE, candidate.change)
        .await
        .expect("coordinators answer");
    nominee
        .filter(|nominee| nominee.route == Route::Elsewhere)
        .map(|nominee| nominee.information)
}

fn played(town: &Town, until: f64, scene: impl Future<Output = ()> + 'static) {
    let finished = Rc::new(Cell::new(0));
    let steps = finished.clone();
    let task = TaskId::detach(Box::pin(async move {
        scene.await;
        steps.set(1);
    }));
    town.live_until(until);
    assert_eq!(finished.get(), 1, "the scene never ends");
    task.cancel();
}

#[test]
fn a_moved_state_is_found_through_the_old_coordinators() {
    for_each_seed(1..=100, |seed| {
        let town = Town::founded(seed, Mood::Mischievous);
        let (old, new) = (town.found_cluster(OLD, 3), town.found_cluster(NEW, 5));
        played(&town, 200.0, async move {
            let state = write(&old).await.expect("nobody interferes");
            let moved = state.relocate(new.connection.clone()).await;
            assert_eq!(moved, Err(MOVED));
            let arrived = MovableState::new(new.clone(), SETTINGS);
            assert_eq!(arrived.read().await, Ok(VALUE));
            let mut forwarded = 0;
            for coordinator in 0..old.desks.len() {
                old.desks[coordinator].crash();
                old.desks[coordinator].open();
                let next = forwarded_to(&old, coordinator).await;
                forwarded += usize::from(next == Some(new.connection.clone()));
            }
            assert!(forwarded >= 2, "seed {seed}: {forwarded}");
        });
    });
}

#[test]
fn an_interrupted_move_is_finished_by_the_next_reader() {
    let finished = std::sync::atomic::AtomicUsize::new(0);
    for_each_seed(1..=300, |seed| {
        let town = Town::founded(seed, Mood::Mischievous);
        let (old, new) = (town.found_cluster(OLD, 3), town.found_cluster(NEW, 3));
        let state = Rc::new(RefCell::new(None));
        let writer = (old.clone(), state.clone());
        played(&town, 60.0, async move {
            *writer.1.borrow_mut() = Some(write(&writer.0).await.expect("nobody interferes"));
        });
        let state = state.take().expect("the state was written");
        let destination = new.connection.clone();
        let mover = TaskId::detach(Box::pin(async move {
            state.relocate(destination).await.expect_err("movers leave");
        }));
        town.live_until(60.0 + 12.0 * town.uniform());
        mover.cancel();
        let intention = |cluster: &Cluster, desk| {
            let value = cluster.register(desk).value.unwrap_or_default();
            Movable::stored(value, &town).expect("states are stored whole")
        };
        let intended = (0..3).all(|desk| intention(&old, desk).residence == Residence::MaybeTo);
        let next = MovableState::new(old.clone(), SETTINGS);
        let outcome = Rc::new(RefCell::new(None));
        let heard = outcome.clone();
        played(&town, 200.0, async move {
            *heard.borrow_mut() = Some(next.read().await);
        });
        let outcome = outcome.take().expect("the reader finished");
        match intended {
            true => assert_eq!(outcome, Err(MOVED), "seed {seed}"),
            false => assert!([Ok(VALUE), Err(MOVED)].contains(&outcome), "seed {seed}"),
        }
        if outcome == Err(MOVED) {
            finished.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let arrived = (0..3).filter(|desk| intention(&new, *desk).value == VALUE);
            assert!(arrived.count() >= 2, "seed {seed}");
        }
    });
    assert!((1..300).contains(&finished.into_inner()));
}

#[test]
fn a_move_yields_to_a_newer_write_and_to_silent_coordinators() {
    for_each_seed(1..=50, |seed| {
        let town = Town::founded(seed, Mood::Calm);
        let (old, new) = (town.found_cluster(OLD, 3), town.found_cluster(NEW, 3));
        let silent = town.found_cluster("test:silent@1.0.0.3:1", 3);
        silent.desks.iter().for_each(town::Desk::crash);
        played(&town, 200.0, async move {
            let state = write(&old).await.expect("nobody interferes");
            let begun = old.town.now();
            let stuck = state.clone().relocate(silent.connection.clone()).await;
            assert_eq!(stuck, Err(TIMED_OUT));
            assert_eq!(old.town.now() - begun, 30.0);
            let successor = MovableState::new(old.clone(), SETTINGS);
            successor.clone().read().await.expect("states are readable");
            let newer = Bytes::from_static(b"newer");
            successor.replace(newer).await.expect("nobody interferes");
            let beaten = state.relocate(new.connection.clone()).await;
            assert_eq!(beaten, Err(CONFLICT));
        });
    });
}

#[test]
fn stored_documents_have_the_layout_of_the_original() {
    let register = Register {
        value: Some(Bytes::from_static(b"ab")),
        ..Register::default()
    };
    let mut expected = 0x0fdb_00b0_6201_0001_u64.to_le_bytes().to_vec();
    expected.extend([0; 48]);
    expected.extend([1, 2, 0, 0, 0, b'a', b'b']);
    assert_eq!(register.document(), expected);
    let movable = Movable {
        value: Bytes::from_static(b"v"),
        residence: Residence::MovingFrom,
        other: None,
    };
    let mut expected = 0x0fdb_00b0_6201_0001_u64.to_le_bytes().to_vec();
    expected.extend([1, 0, 0, 0, b'v', 3, 0, 0, 0, 0]);
    assert_eq!(movable.document(), expected);
    let town = Town::founded(1, Mood::Calm);
    assert_eq!(Movable::stored(movable.document(), &town), Ok(movable));
}

#[test]
fn documents_from_unknown_versions_are_refused() {
    const FUTURE: &CStr = c"FutureProtocolVersion";
    const INVALID: &CStr = c"InvalidSerializationVersion";
    let town = Town::founded(1, Mood::Calm);
    town.foresee(FUTURE);
    let versioned = |version: u64| Bytes::copy_from_slice(&version.to_le_bytes());
    let opened =
        |version| Document::open(versioned(version), &town).map(|document| document.version);
    let troubles = || -> Vec<(Severity, &CStr)> {
        let troubles = town.take_troubles().into_iter();
        troubles.map(|event| (event.severity, event.kind)).collect()
    };
    assert_eq!(opened(0x0fdb_00b0_6201_0001), Ok(ProtocolVersion::REGISTER));
    assert_eq!(troubles(), []);
    assert_eq!(opened(0x0fdb_00b0_7500_0000), Err(UNREADABLE));
    assert_eq!(troubles(), [(Severity::Error, FUTURE)]);
    assert_eq!(opened(0x0fdb_00a2_0006_0000), Err(UNREADABLE));
    assert_eq!(troubles(), [(Severity::Alarm, INVALID)]);
}

#[test]
fn a_state_with_an_unknown_mode_is_still_readable() {
    let town = Town::founded(1, Mood::Calm);
    let movable = Movable {
        value: VALUE,
        residence: Residence::Unrecognised(9),
        other: None,
    };
    let cluster = town.found_cluster(OLD, 3);
    let state = CoordinatedState::new(cluster.clone(), SETTINGS);
    let document = movable.document();
    played(&town, 60.0, async move {
        state.clone().read().await.expect("coordinators answer");
        state.replace(document).await.expect("nobody interferes");
        let reader = MovableState::new(cluster, SETTINGS);
        assert_eq!(reader.read().await, Ok(VALUE));
    });
}

#[test]
fn renaming_refuses_states_that_were_never_movable() {
    let town = Town::founded(1, Mood::Calm);
    let old = 0x0fdb_00a2_000c_0000_u64.to_le_bytes();
    assert_eq!(Movable::opened(Bytes::new(), &town), Err(Fault::INTERNAL));
    assert_eq!(
        Movable::opened(Bytes::copy_from_slice(&old), &town),
        Err(Fault::INTERNAL)
    );
}

#[test]
fn renaming_a_cluster_rewrites_every_mention_of_it() {
    let town = Town::founded(1, Mood::Calm);
    let cabinet = Cabinet::new(town.clone());
    let movable = |connection: &'static [u8]| Register {
        value: Some(
            Movable {
                value: VALUE,
                residence: Residence::MaybeTo,
                other: Some(Bytes::from_static(connection)),
            }
            .document(),
        ),
        ..Register::default()
    };
    let time = Bytes::from(12.5_f64.encoded());
    let rows = |old: &'static [u8], mention: &'static [u8], forward: &'static [u8]| {
        vec![
            (
                Bytes::from_static(old),
                movable(b"a:9@1.0.0.1:1").document(),
            ),
            (Bytes::from_static(b"b:2"), movable(mention).document()),
            (
                Bytes::from_static(forward),
                Bytes::from_static(b"c:3@1.0.0.1:1"),
            ),
            (
                Bytes::from_static(b"\xfffwdd:4"),
                Bytes::from_static(mention),
            ),
            (Bytes::from_static(b"\xfffwdTimed:4"), time.clone()),
        ]
    };
    rows(b"a:1", b"a:1@1.0.0.1:1", b"\xfffwda:1")
        .iter()
        .try_for_each(|(key, value)| cabinet.set(key, value))
        .expect("the store works");
    let renaming = Renaming {
        old: Bytes::from_static(b"a:1"),
        new: Bytes::from_static(b"z:7"),
    };
    let (host, store) = (town.clone(), Rc::new(cabinet.clone()));
    played(&town, 10.0, async move {
        renaming.apply(host, store).await.expect("the store works");
    });
    let expected = rows(b"z:7", b"z:7@1.0.0.1:1", b"\xfffwdz:7");
    assert_eq!(cabinet.durable(), expected.into_iter().collect());
}
