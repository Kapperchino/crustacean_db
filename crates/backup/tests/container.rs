mod bench;

use std::{cell::RefCell, collections::BTreeMap, pin::pin, rc::Rc};

use bytes::Bytes;
use crustacean_backup::{
    container::{
        describing::{NONE, RestorableRange, describe},
        entry::{Listed, Restorability},
        expiring::{Expiry, Insistence, Witness},
        listing::{NewLog, log_path},
        manifest::Contents as Manifest,
        path::{Folders, LogKind},
        property::Property,
        restoring::find_restorable,
        shelf::{Contents, Knobs, Presence, Shelf, write_whole},
    },
    file::depot::{Consistency, Depth, KeyMap, Wanted},
    services::LogFile,
    uid::Uid,
};
use crustacean_core::{error::ErrorCode, key::KeyRange, version::Version};
use crustacean_runtime::{fault::Fault, host::Operation};
use futures::FutureExt;

use bench::{Bench, Dice};

type Files = Rc<RefCell<BTreeMap<String, Bytes>>>;

const KNOBS: Knobs = Knobs {
    longest_log: 100,
    concurrent_deletions: 2,
};

fn settled<T: 'static>(value: Result<T, Fault>) -> Operation<T> {
    async move { value }.boxed_local()
}

#[derive(Clone)]
struct Drawer {
    host: Bench,
    files: Files,
}

#[derive(Clone)]
struct Paper {
    path: String,
    contents: Rc<RefCell<Vec<u8>>>,
    files: Files,
}

impl LogFile for Paper {
    fn name(&self) -> String {
        self.path.clone()
    }

    fn size(&self) -> i64 {
        self.contents.borrow().len() as i64
    }

    fn append(&self, contents: Bytes) -> Operation<()> {
        self.contents.borrow_mut().extend_from_slice(&contents);
        settled(Ok(()))
    }

    fn finish(&self) -> Operation<()> {
        let contents = self.contents.borrow().clone().into();
        self.files.borrow_mut().insert(self.path.clone(), contents);
        settled(Ok(()))
    }
}

struct Stored(Bytes);

impl Contents for Stored {
    fn size(&self) -> Operation<i64> {
        settled(Ok(self.0.len() as i64))
    }

    fn name(&self) -> String {
        String::new()
    }

    fn read(&self, offset: i64, bytes: i64) -> Operation<Bytes> {
        settled(Ok(self.0.slice(offset as usize..(offset + bytes) as usize)))
    }
}

impl Shelf for Drawer {
    type Host = Bench;
    type Contents = Stored;
    type File = Paper;

    fn host(&self) -> &Bench {
        &self.host
    }

    fn knobs(&self) -> &Knobs {
        &KNOBS
    }

    fn unique_id(&self) -> Uid {
        Uid([1, 2])
    }

    fn url(&self) -> String {
        "drawer".into()
    }

    fn find(&self) -> Operation<Presence> {
        settled(Ok(match self.files.borrow().is_empty() {
            true => Presence::Missing,
            false => Presence::Present,
        }))
    }

    fn list(&self, folder: &str, _: Folders) -> Operation<Vec<Listed>> {
        let files = self.files.borrow();
        let files = files.iter().filter(|(path, _)| path.starts_with(folder));
        let listed = files.map(|(path, contents)| Listed {
            path: path.clone(),
            bytes: contents.len() as i64,
        });
        settled(Ok(listed.collect()))
    }

    fn open(&self, path: &str) -> Operation<Stored> {
        let contents = self.files.borrow().get(path).cloned();
        settled(
            contents
                .map(Stored)
                .ok_or(Fault::genuine(ErrorCode::FILE_NOT_FOUND)),
        )
    }

    fn create(&self, path: &str) -> Operation<Paper> {
        settled(Ok(Paper {
            path: path.into(),
            contents: Rc::default(),
            files: self.files.clone(),
        }))
    }

    fn store(&self, path: &str, contents: Bytes) -> Operation<()> {
        let (shelf, path) = (self.clone(), path.to_string());
        async move { write_whole(&shelf, &path, contents).await }.boxed_local()
    }

    fn delete(&self, path: &str) -> Operation<()> {
        self.files.borrow_mut().remove(path);
        settled(Ok(()))
    }
}

struct Silence;

impl Witness for Silence {
    fn enter(&self, _: &'static str, _: Option<i64>) {}
    fn advance(&self) {}
}

fn run<T>(drawer: &Drawer, work: impl Future<Output = T>) -> T {
    let mut work = pin!(work);
    let mut outcome = work.as_mut().now_or_never();
    while outcome.is_none() {
        drawer.host.step();
        outcome = work.as_mut().now_or_never();
    }
    outcome.expect("the work finished")
}

fn key(text: &'static [u8]) -> Bytes {
    Bytes::from_static(text)
}

impl Drawer {
    fn new(host: Bench) -> Self {
        Self {
            host,
            files: Files::default(),
        }
    }

    fn log(&self, begin: i64, end: i64) {
        let log = NewLog {
            begin: Version(begin),
            end: Version(end),
            block_bytes: 64,
            partition: None,
        };
        run(self, async {
            let file = self.create(&log_path(self, log)).await?;
            file.finish().await
        })
        .expect("a stored log");
    }

    fn snapshot(&self, versions: [i64; 2]) {
        let bounds = [key(b"a"), key(b"m\xff\x00"), key(b"z")];
        let files: Vec<(String, KeyRange)> = versions
            .iter()
            .zip(bounds.windows(2))
            .map(|(version, bounds)| {
                let path = format!("kvranges/snapshot.000000000000000001/0/range,{version},ab,64");
                self.files.borrow_mut().insert(path.clone(), Bytes::new());
                let range = KeyRange::new(bounds[0].clone(), bounds[1].clone());
                (path, range.expect("ordered keys"))
            })
            .collect();
        let manifest = Manifest {
            files,
            bytes: 9,
            key_map: KeyMap::Included,
        };
        run(self, manifest.write(self)).expect("a stored manifest");
    }

    fn names(&self, kind: &str) -> usize {
        let files = self.files.borrow();
        files.keys().filter(|path| path.starts_with(kind)).count()
    }
}

fn wanted(version: i64, ranges: &[KeyRange]) -> Wanted<'_> {
    Wanted {
        version: Version(version),
        begin: NONE,
        ranges,
        consistency: Consistency::Complete,
    }
}

fn filled() -> Drawer {
    let drawer = Drawer::new(Bench::new(&Dice::seeded(1)));
    drawer.log(100, 200);
    drawer.log(200, 300);
    drawer.log(350, 400);
    drawer.snapshot([150, 250]);
    drawer
}

#[test]
fn a_description_ends_at_the_first_gap() {
    let drawer = filled();
    let description = run(&drawer, describe(&drawer, Depth::Surface, NONE)).expect("a description");
    let logs = description.logs.expect("logs");
    assert_eq!(
        (logs.begin.0, logs.contiguous_end.0, logs.end.0),
        (100, 300, 400)
    );
    assert_eq!(description.kind, LogKind::Whole);
    let restorable = RestorableRange {
        least: Version(250),
        most: Version(299),
    };
    assert_eq!(description.restorable, Some(restorable));
    let snapshot = &description.snapshots[0];
    assert_eq!(snapshot.restorability, Restorability::Restorable);
    let stored = run(&drawer, Property::LOG_END.read(&drawer)).expect("a property");
    assert_eq!(stored, Some(Version(300)));
}

#[test]
fn an_empty_container_is_not_a_backup() {
    let drawer = Drawer::new(Bench::new(&Dice::seeded(1)));
    let described = run(&drawer, describe(&drawer, Depth::Deep, NONE));
    assert_eq!(described.map_err(|fault| fault.code), Err(ErrorCode(2319)));
}

#[test]
fn only_overlapping_files_are_restored() {
    let drawer = filled();
    let range = KeyRange::new(key(b"n"), key(b"p")).expect("ordered keys");
    let set = run(&drawer, find_restorable(&drawer, &wanted(260, &[range])));
    let set = set.expect("a search").expect("a restorable set");
    let versions: Vec<i64> = set.ranges.iter().map(|file| file.version.0).collect();
    assert_eq!(versions, [250]);
    assert_eq!(set.logs.len(), 1);
    assert_eq!(set.continuous, Some((Version(200), Version(300))));
}

#[test]
fn a_version_behind_a_gap_cannot_be_restored() {
    let drawer = filled();
    let set = run(&drawer, find_restorable(&drawer, &wanted(380, &[])));
    assert_eq!(set.expect("a search"), None);
}

#[test]
fn a_careful_expiry_keeps_the_last_restorable_snapshot() {
    let drawer = filled();
    let expiry = Expiry {
        end: Version(260),
        restorable_from: Version(i64::MAX),
        insistence: Insistence::Careful,
    };
    let refused = run(&drawer, expiry.run(&drawer, None::<Silence>));
    assert_eq!(refused.map_err(|fault| fault.code), Err(ErrorCode(2316)));
    assert_eq!(drawer.names("logs/"), 3);
}

#[test]
fn a_forced_expiry_ends_where_the_last_log_begins() {
    let drawer = filled();
    let expiry = Expiry {
        end: Version(260),
        restorable_from: Version(i64::MAX),
        insistence: Insistence::Forced,
    };
    run(&drawer, expiry.run(&drawer, Some(Silence))).expect("an expiry");
    assert_eq!(drawer.names("logs/"), 2);
    assert_eq!(drawer.names("kvranges/"), 1);
    assert_eq!(drawer.names("snapshots/"), 1);
    let expired = run(&drawer, Property::EXPIRED_END.read(&drawer)).expect("a property");
    assert_eq!(expired, Some(Version(200)));
}
