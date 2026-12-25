mod support;

use std::{collections::BTreeMap, rc::Rc};

use bytes::Bytes;
use crustacean_redwood_pager::{
    disk::Storage,
    envelope::{self, Kind},
    faults,
    ids::{PageId, Version},
    leaf::{Leaf, Link},
    meter::Origin,
    page::{Dimensions, Page},
    pager::{Address, Caching, Disposal, Pager, Request},
    queue::End,
    settings::Settings,
    shelf::{Shelf, Touch},
    space::Space,
    turns::Rank,
};
use crustacean_runtime::{eventual::Eventual, fault::Fault};
use support::{
    TestPage, World,
    lab::{Lab, Snapshot, settings},
    violations,
};

type Pages = BTreeMap<PageId, u64>;

struct Reading {
    id: PageId,
    contents: u64,
    version: Version,
    _snapshot: Rc<Snapshot>,
    page: Eventual<TestPage>,
}

struct Session {
    lab: Lab,
    settings: Settings,
    shelf: Rc<Shelf<TestPage>>,
    pager: Rc<Pager<Lab>>,
    live: Pages,
    fresh: Vec<PageId>,
    touched: Vec<PageId>,
    committed: BTreeMap<Version, Pages>,
    held: Vec<Rc<Snapshot>>,
    readings: Vec<Reading>,
    contents: u64,
}

fn open(lab: &Lab, settings: &Settings, shelf: &Rc<Shelf<TestPage>>) -> Rc<Pager<Lab>> {
    let pager = Pager::new(lab.clone(), settings.clone(), shelf.clone());
    pager.start();
    lab.world
        .finish(pager.recovered())
        .expect("the pager recovers");
    pager
}

fn write_contents(page: &TestPage, contents: u64) {
    page.write(|bytes| {
        envelope::prepare(bytes, Kind::StandaloneQueue, 0);
        let payload = envelope::payload_range(bytes);
        bytes[payload]
            .chunks_exact_mut(8)
            .for_each(|chunk| chunk.copy_from_slice(&contents.to_le_bytes()));
    });
}

fn read_contents(page: &TestPage) -> u64 {
    page.read(|bytes| {
        let start = envelope::payload_range(bytes).start;
        u64::from_le_bytes(*bytes[start..].first_chunk().expect("the page has room"))
    })
}

fn request(caching: Caching) -> Request {
    Request {
        origin: Origin::METADATA,
        rank: Rank::LEAF,
        caching,
        touch: Touch::Hit,
    }
}

impl Session {
    fn new(seed: u64, settings: Settings, cache: i64) -> Self {
        let world = World::new(seed);
        let lab = Lab::new(&world);
        let shelf = Shelf::new(cache);
        let pager = open(&lab, &settings, &shelf);
        Self {
            lab,
            settings,
            shelf,
            pager,
            live: Pages::new(),
            fresh: Vec::new(),
            touched: Vec::new(),
            committed: BTreeMap::new(),
            held: Vec::new(),
            readings: Vec::new(),
            contents: 0,
        }
    }

    fn world(&self) -> World {
        self.lab.world.clone()
    }

    fn next_version(&self) -> Version {
        Version(self.pager.last_committed().0.max(0) + 1)
    }

    fn page(&mut self) -> TestPage {
        self.contents += 1;
        let page = self.pager.blank();
        write_contents(&page, self.contents);
        page
    }

    fn choose(&self) -> Option<PageId> {
        let count = self.live.len() as u64;
        let place = (count > 0).then(|| self.world().below(count) as usize)?;
        self.live
            .keys()
            .nth(place)
            .copied()
            .filter(|page| !self.touched.contains(page))
    }

    fn add(&mut self) {
        let id = self
            .world()
            .finish(self.pager.clone().allocate())
            .expect("a page is allocated");
        assert!(!self.live.contains_key(&id), "{id:?} is in use");
        self.committed.values().for_each(|pages| {
            assert!(!pages.contains_key(&id), "{id:?} is still readable");
        });
        let page = self.page();
        self.pager.update(Origin::METADATA, vec![id], page);
        self.live.insert(id, self.contents);
        self.fresh.push(id);
        self.touched.push(id);
    }

    fn rewrite(&mut self, id: PageId) {
        let page = self.page();
        let version = self.next_version();
        let updated =
            self.world().finish(
                self.pager
                    .update_atomically(Origin::METADATA, id, page, version),
            );
        assert_eq!(updated, Ok(id));
        self.live.insert(id, self.contents);
        self.touched.push(id);
    }

    fn free(&mut self, id: PageId) {
        self.pager.free(id, self.next_version());
        self.live.remove(&id);
    }

    fn detach(&mut self, id: PageId) {
        let detached = self.pager.detach(id, self.next_version());
        let replacement = detached.expect("the page is not freed");
        if replacement.exists() {
            let contents = self.live.remove(&id).expect("the page is live");
            self.live.insert(replacement, contents);
            self.touched.push(replacement);
        }
    }

    fn begin_reading(&self, snapshot: &Rc<Snapshot>) -> Vec<Reading> {
        let version = snapshot.version;
        assert_eq!(snapshot.record, record(version));
        self.committed[&version]
            .iter()
            .map(|(id, contents)| {
                let caching = match self.world().below(2) {
                    0 => Caching::Uncached,
                    _ => Caching::Cached,
                };
                Reading {
                    id: *id,
                    contents: *contents,
                    version,
                    _snapshot: snapshot.clone(),
                    page: self.pager.read_at(*id, version, request(caching)),
                }
            })
            .collect()
    }

    fn finish_reading(&self, readings: Vec<Reading>) {
        readings.into_iter().for_each(|reading| {
            let page = self.world().finish(reading.page).expect("the page is read");
            assert_eq!(
                read_contents(&page),
                reading.contents,
                "{:?} at {:?}",
                reading.id,
                reading.version
            );
        });
    }

    fn check(&self, snapshot: &Rc<Snapshot>) {
        self.finish_reading(self.begin_reading(snapshot));
    }

    fn commit(&mut self) -> Eventual<()> {
        let version = self.next_version();
        self.committed.insert(version, self.live.clone());
        self.fresh.clear();
        self.touched.clear();
        self.pager.commit(version, record(version))
    }

    fn settle(&mut self) {
        let committing = self.commit();
        self.world()
            .finish(committing)
            .expect("the commit succeeds");
        let version = self.pager.last_committed();
        let held = self.pager.snapshot_at(version).expect("it is readable");
        assert_eq!(held.version, version);
        self.held.push(held);
        while self.held.len() > 1 && self.world().below(3) == 0 {
            self.held.remove(0);
        }
        if self.world().below(2) == 0 {
            let oldest = self.held[0].version.max(self.pager.oldest());
            self.pager
                .set_oldest(oldest)
                .expect("the version is readable");
        }
        let oldest = self
            .held
            .first()
            .map_or(version, |held| held.version)
            .min(self.pager.oldest());
        self.committed.retain(|version, _| *version >= oldest);
    }

    fn work(&mut self) {
        (0..self.world().below(12)).for_each(|_| match self.world().below(8) {
            0..=2 => self.add(),
            3..=5 => self.choose().into_iter().for_each(|id| self.rewrite(id)),
            6 => self.choose().into_iter().for_each(|id| self.free(id)),
            _ => self.choose().into_iter().for_each(|id| self.detach(id)),
        });
    }

    fn reopen(&mut self) {
        let survivor = self.pager.last_committed();
        self.held.clear();
        self.readings.clear();
        self.pager.clone().close(Disposal::Keep);
        self.world().run();
        assert_eq!(self.shelf.count(), 0);
        self.lab.volume.crash();
        self.pager = open(&self.lab, &self.settings, &self.shelf);
        let recovered = self.pager.last_committed();
        assert!(recovered >= survivor, "a finished commit is durable");
        self.live = self.committed.get(&recovered).cloned().unwrap_or_default();
        self.committed = BTreeMap::from([(recovered, self.live.clone())]);
        self.fresh.clear();
        self.touched.clear();
        if recovered > Version::INVALID {
            let snapshot = self.pager.snapshot_at(recovered).expect("it is readable");
            self.check(&snapshot);
        }
    }

    fn audit(&mut self) {
        self.held.clear();
        let drained = self.pager.clone().drain();
        self.world().finish(drained).expect("the drain succeeds");
        let counted = Eventual::launch(self.pager.clone().user_pages());
        let counted = self.world().finish(counted).expect("the pages are counted");
        assert_eq!(counted, self.live.len() as i64, "no page is lost");
        let version = self.pager.last_committed();
        self.committed = BTreeMap::from([(version, self.live.clone())]);
        let snapshot = self.pager.snapshot_at(version).expect("it is readable");
        let expected = self.committed[&version].clone();
        let reads: Vec<_> = expected
            .iter()
            .map(|(id, contents)| {
                let read = self.pager.read_at(*id, version, request(Caching::Cached));
                (*contents, read)
            })
            .collect();
        drop(snapshot);
        reads.into_iter().for_each(|(contents, read)| {
            let page = self.world().finish(read).expect("the page is read");
            assert_eq!(read_contents(&page), contents);
        });
    }
}

fn record(version: Version) -> Bytes {
    Bytes::from(format!("record {}", version.0))
}

fn exercise(seed: u64, settings: Settings, cache: i64) {
    let mut session = Session::new(seed, settings, cache);
    (0..40).for_each(|_| {
        session.work();
        match session.world().below(10) {
            0 => {
                let committing = session.commit();
                (0..session.world().below(60)).for_each(|_| session.world().step());
                drop(committing);
                session.reopen();
            }
            1 => session.reopen(),
            2..=5 => {
                session.settle();
                let held = session.held.clone();
                held.iter().for_each(|snapshot| {
                    let readings = session.begin_reading(snapshot);
                    session.readings.extend(readings);
                });
            }
            _ => {
                session.settle();
                let readings = std::mem::take(&mut session.readings);
                session.finish_reading(readings);
                let held = session.held.clone();
                held.iter().for_each(|snapshot| session.check(snapshot));
            }
        }
    });
    let readings = std::mem::take(&mut session.readings);
    session.finish_reading(readings);
    session.settle();
    session.audit();
    let lab = session.lab.clone();
    session.pager.clone().close(Disposal::Delete);
    session.world().run();
    assert!(!lab.volume.holds("pages"));
    assert_eq!(session.shelf.count(), 0);
    assert_eq!(Rc::strong_count(&session.pager), 1);
}

#[test]
fn small_pages_survive_crashes() {
    (1..40).for_each(|seed| exercise(seed, settings(400, 8192), 1 << 30));
}

#[test]
fn large_pages_survive_crashes_with_a_tiny_cache() {
    (100..130).for_each(|seed| exercise(seed, settings(8192, 40_000), 60_000));
}

#[test]
fn a_cleanup_window_keeps_remaps_for_later() {
    (200..230).for_each(|seed| {
        let settings = Settings {
            cleanup_window: 20 * 4096,
            ..settings(4096, 16_384)
        };
        exercise(seed, settings, 1 << 20);
    });
}

#[test]
fn a_damaged_primary_header_is_replaced_by_the_backup() {
    let mut session = Session::new(7, settings(4096, 16_384), 1 << 30);
    (0..3).for_each(|_| {
        session.add();
        session.settle();
    });
    session.reopen();
    session.held.clear();
    session.pager.clone().close(Disposal::Keep);
    session.world().run();
    session.lab.volume.corrupt("pages", 100);
    session.pager = open(&session.lab, &session.settings, &session.shelf);
    assert_eq!(session.pager.last_committed(), Version(2));
    let snapshot = session
        .pager
        .snapshot_at(Version(2))
        .expect("it is readable");
    assert_eq!(snapshot.record, record(Version(2)));
}

#[test]
fn a_misplaced_primary_header_is_not_repaired() {
    let mut session = Session::new(9, settings(4096, 16_384), 1 << 30);
    session.add();
    session.settle();
    session.reopen();
    session.pager.clone().close(Disposal::Keep);
    session.world().run();
    let page = TestPage::new(session.pager.geometry().page);
    write_contents(&page, 5);
    page.write(|bytes| envelope::stamp(bytes, PageId(3), Version(1), 0.0));
    envelope::seal(&page, PageId(3)).expect("the page is sealed");
    session.lab.volume.overwrite("pages", 0, &page.raw());
    let pager = Pager::new(
        session.lab.clone(),
        session.settings.clone(),
        session.shelf.clone(),
    );
    pager.start();
    assert_eq!(
        session.world().finish(pager.recovered()),
        Err(faults::WRONG_PAGE)
    );
}

fn closed_session(seed: u64) -> Session {
    let mut session = Session::new(seed, settings(4096, 16_384), 1 << 30);
    session.add();
    session.settle();
    session.reopen();
    session.held.clear();
    session.pager.clone().close(Disposal::Keep);
    session.world().run();
    session
}

fn fresh_pager(session: &Session) -> Rc<Pager<Lab>> {
    Pager::new(
        session.lab.clone(),
        session.settings.clone(),
        session.shelf.clone(),
    )
}

#[test]
fn an_unidentified_header_is_reported() {
    let session = closed_session(10);
    let mut bytes = session.lab.volume.contents("pages")[..4096].to_vec();
    let payload = envelope::payload_range(&bytes);
    bytes[payload.start + 4] ^= 1;
    let page = TestPage::from_bytes(
        Dimensions {
            logical: 4096,
            physical: 4096,
        },
        bytes,
    );
    envelope::seal(&page, PageId::PRIMARY_HEADER).expect("the page is sealed");
    session.lab.volume.overwrite("pages", 0, &page.raw());
    let pager = fresh_pager(&session);
    pager.start();
    assert_eq!(
        session.world().finish(pager.recovered()),
        Err(Fault::INTERNAL)
    );
    let events = session.world().events();
    assert_eq!(
        events.last().map(|event| event.kind),
        Some(c"MismatchedFileIdentifier")
    );
    assert_eq!(violations(), ["the commit header is identified"]);
}

#[test]
fn closing_during_recovery_reports_the_interrupted_header() {
    let session = closed_session(11);
    let before = session.world().events().len();
    let pager = fresh_pager(&session);
    pager.start();
    let steps_to_header = 2;
    (0..steps_to_header).for_each(|_| session.world().step());
    pager.clone().close(Disposal::Keep);
    session.world().run();
    let events = session.world().events();
    let interrupted: Vec<_> = events[before..]
        .iter()
        .filter(|event| event.kind == c"RedwoodRecoveryErrorPrimaryHeaderFailed")
        .map(|event| event.fault)
        .collect();
    assert_eq!(interrupted, [Some(Fault::CANCELLED)]);
}

#[test]
fn scattered_blocks_form_one_page() {
    let session = Session::new(3, settings(4096, 16_384), 0);
    let ids: Vec<PageId> = (0..3)
        .map(|_| {
            session
                .world()
                .finish(session.pager.clone().allocate())
                .expect("a page is allocated")
        })
        .collect();
    let page = TestPage::new(session.pager.geometry().block(3));
    write_contents(&page, 77);
    session.pager.update(Origin::METADATA, ids.clone(), page);
    session.world().run();
    let read = |caching| {
        let address = Address::Scattered(ids.clone());
        let read = session.pager.read(address, request(caching));
        let page = session.world().finish(read).expect("the page is read");
        page.read(|bytes| {
            let payload = envelope::payload_range(bytes);
            bytes[payload]
                .chunks_exact(8)
                .all(|chunk| chunk == 77_u64.to_le_bytes())
        })
    };
    assert!(read(Caching::Cached));
    session.shelf.set_limit(-1);
    session
        .world()
        .finish(session.pager.clone().load(PageId(1)))
        .ok();
    assert!(read(Caching::Uncached));
}

fn free_records(pages: &[u32]) -> Session {
    let session = Session::new(11, settings(4096, 16_384), 1 << 30);
    pages
        .iter()
        .for_each(|page| session.pager.queues().free.push(End::Back, PageId(*page)));
    let committed = session.pager.commit(Version(1), Bytes::new());
    session
        .world()
        .finish(committed)
        .expect("the commit succeeds");
    session
}

#[test]
fn a_header_page_is_never_allocated() {
    [0, 1, u32::MAX].into_iter().for_each(|page| {
        let session = free_records(&[page]);
        let allocated = session.pager.clone().allocate();
        assert_eq!(session.world().finish(allocated), Err(Fault::INTERNAL));
    });
    let session = free_records(&[2]);
    let allocated = session.pager.clone().allocate();
    assert_eq!(session.world().finish(allocated), Ok(PageId(2)));
}

#[test]
fn a_header_page_is_never_overwritten() {
    [0, 1, u32::MAX].into_iter().for_each(|id| {
        let mut session = Session::new(12, settings(4096, 16_384), 1 << 30);
        session.settle();
        let before = session.lab.volume.contents("pages");
        let page = session.page();
        session
            .pager
            .update(Origin::METADATA, vec![PageId(id)], page);
        let committed = session.commit();
        assert_eq!(session.world().finish(committed), Err(Fault::INTERNAL));
        session.world().run();
        let after = session.lab.volume.contents("pages");
        assert_eq!(before[..4096], after[..4096]);
    });
}

#[test]
fn a_stale_free_list_page_fails_the_allocation() {
    let mut session = free_records(&[50, 51, 52, 53]);
    let first = session.pager.clone().allocate();
    assert_eq!(session.world().finish(first), Ok(PageId(50)));
    let committed = session.pager.commit(Version(2), Bytes::new());
    session
        .world()
        .finish(committed)
        .expect("the commit succeeds");
    let head = session.pager.queues().free.state().head;
    session.pager.clone().close(Disposal::Keep);
    session.world().run();
    let block = head.page.0 as usize * 4096;
    let bytes = session.lab.volume.contents("pages")[block..block + 4096].to_vec();
    let page = TestPage::from_bytes(session.pager.geometry().page, bytes);
    let leaf = Leaf(page.clone());
    leaf.relink(&Link {
        end: 0,
        ..leaf.link()
    });
    leaf.clear(0..leaf.capacity());
    envelope::seal(&page, head.page).expect("the page is sealed");
    session.lab.volume.overwrite("pages", block, &page.raw());
    session.pager = open(&session.lab, &session.settings, &session.shelf);
    let allocated = session.pager.clone().allocate();
    assert_eq!(session.world().finish(allocated), Err(Fault::INTERNAL));
}

#[test]
fn a_read_waiting_for_its_turn_fails_when_the_pager_closes() {
    let settings = Settings {
        io_slots: 1,
        ..settings(4096, 16_384)
    };
    let mut session = Session::new(13, settings, 1 << 30);
    (0..8).for_each(|_| session.add());
    session.settle();
    session.shelf.set_limit(-1);
    let ids: Vec<PageId> = session.live.keys().copied().collect();
    let reads: Vec<_> = ids
        .iter()
        .map(|id| {
            let address = Address::Single(PageId(id.0 + 1000));
            session.pager.read(address, request(Caching::Uncached))
        })
        .collect();
    session.pager.clone().close(Disposal::Keep);
    session.world().run();
    assert!(reads.iter().all(Eventual::is_settled));
    let refused = reads
        .iter()
        .filter(|read| {
            read.outcome()
                .is_some_and(|outcome| outcome.as_ref().err() == Some(&faults::BROKEN_PROMISE))
        })
        .count();
    assert!(refused > 0);
    assert_eq!(*session.lab.closings.borrow(), 1);
    assert_eq!(Rc::strong_count(&session.pager), 1);
}

#[test]
fn a_pager_in_memory_reads_no_file() {
    let settings = Settings {
        storage: Storage::Memory,
        ..settings(4096, 16_384)
    };
    let session = Session::new(14, settings, 1 << 30);
    let reads = [
        Address::Single(PageId(900)),
        Address::Scattered(vec![PageId(901), PageId(902)]),
    ]
    .map(|address| session.pager.read(address, request(Caching::Uncached)));
    reads.into_iter().for_each(|read| {
        let read = session.world().finish(read).map(|_| ());
        assert_eq!(read, Err(Fault::INTERNAL));
    });
    assert_eq!(
        session.world().finish(session.pager.failure()),
        Err(Fault::INTERNAL)
    );
    let extent = session.pager.clone().load_extent(PageId(900));
    let extent = session.world().finish(extent).map(|_| ());
    assert_eq!(extent, Err(Fault::INTERNAL));
}

#[test]
fn misuse_fails_without_a_panic() {
    let mut session = Session::new(15, settings(4096, 16_384), 1 << 30);
    session.add();
    session.settle();
    let id = *session.live.keys().next().expect("a page is live");
    let committed = session.pager.last_committed();
    assert_eq!(
        session.pager.set_oldest(committed.next()),
        Err(Fault::INTERNAL)
    );
    let repeated = session.pager.commit(committed, Bytes::new());
    assert_eq!(session.world().finish(repeated), Err(Fault::INTERNAL));
    session.rewrite(id);
    session.free(id);
    let version = session.next_version();
    assert_eq!(session.pager.detach(id, version), Err(Fault::INTERNAL));
    let read = session.pager.read_at(id, version, request(Caching::Cached));
    let read = session.world().finish(read).map(|_| ());
    assert_eq!(read, Err(Fault::INTERNAL));
}

#[test]
fn a_failure_to_describe_the_disk_fails_recovery() {
    let world = World::new(16);
    let lab = Lab::new(&world);
    *lab.recovery.borrow_mut() = Err(Fault::IO);
    let shelf = Shelf::new(1 << 30);
    let pager = Pager::new(lab, settings(4096, 16_384), shelf);
    pager.start();
    assert_eq!(world.finish(pager.recovered()), Err(Fault::IO));
    assert_eq!(world.finish(pager.failure()), Err(Fault::IO));
}
