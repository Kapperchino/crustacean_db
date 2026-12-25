#[path = "bench/mod.rs"]
mod bench;

use std::{cell::RefCell, collections::BTreeMap, rc::Rc};

use bench::Bench;
use bytes::Bytes;
use crustacean_backup::database::Row;
use crustacean_cluster_controller::{
    founding::Mandate,
    muster::Domicile,
    recollection::{Annals, Bounds, Recollection, Regions, Vantage, surviving},
};
use crustacean_core::{
    key::KeyRange,
    tag::{Locality, Tag},
    version::Version,
};
use crustacean_runtime::{
    fault::Fault,
    host::{Operation, Setting},
};
use futures::{
    FutureExt,
    future::{pending, ready},
};

const PROTOCOL: [u8; 8] = 0x0FDB_00B0_7300_0000_u64.to_le_bytes();
const END: Version = Version(1_000);

#[derive(Clone, Debug, PartialEq, Eq)]
enum Deed {
    Asked,
    Observed(i64),
    Opened,
    Settled(Bounds),
    Configured,
    Populated(Vec<Domicile>),
    EnteredMetacluster,
    Listed(Vec<Tag>),
    Concluded,
}

struct Shelf {
    bench: Bench,
    rows: BTreeMap<Bytes, Bytes>,
    committed: RefCell<Vec<i64>>,
    deeds: Rc<RefCell<Vec<Deed>>>,
}

fn tag(locality: i8, id: u16) -> Tag {
    Tag {
        locality: Locality(locality),
        id,
    }
}

fn row(key: &[u8], value: &[u8]) -> (Bytes, Bytes) {
    (Bytes::copy_from_slice(key), Bytes::copy_from_slice(value))
}

fn tagged(prefix: &str, server: u8, tag: Tag) -> (Bytes, Bytes) {
    let key = [b"\xff", prefix.as_bytes(), &[server; 16]].concat();
    row(&key, &[&PROTOCOL[..], &tag.encoded()].concat())
}

impl Shelf {
    fn note(&self, deed: Deed) {
        self.deeds.borrow_mut().push(deed);
    }
}

impl Annals for Shelf {
    type Host = Bench;

    fn host(&self) -> &Bench {
        &self.bench
    }

    fn regions(&self) -> Regions {
        Regions {
            primary: Locality(0),
            secondary: Locality::INVALID,
        }
    }

    fn committed(&self) -> Version {
        self.note(Deed::Asked);
        Version(self.committed.borrow().first().copied().unwrap_or(77))
    }

    fn observe(&self, vantage: Vantage) {
        self.note(Deed::Observed(vantage.committed.0));
    }

    fn relocation(&self) -> Operation<()> {
        match self.committed.borrow_mut().pop() {
            Some(_) => ready(Ok(())).boxed_local(),
            None => pending().boxed_local(),
        }
    }

    fn open(&self) -> Result<(), Fault> {
        self.note(Deed::Opened);
        Ok(())
    }

    fn read(&self, key: &'static [u8]) -> Operation<Option<Bytes>> {
        ready(Ok(self.rows.get(key).cloned())).boxed_local()
    }

    fn scan(&self, range: &KeyRange) -> Operation<Vec<Row>> {
        let found = self.rows.iter().filter(|(key, _)| range.contains(key));
        let found = found.map(|(key, value)| Row {
            key: key.clone(),
            value: value.clone(),
        });
        ready(Ok(found.collect())).boxed_local()
    }

    fn elapsed(&self) -> f64 {
        5_000_000.5
    }

    fn end(&self) -> Version {
        END
    }

    fn gap(&self) -> i64 {
        100
    }

    fn settle(&self, bounds: Bounds) {
        self.note(Deed::Settled(bounds));
    }

    fn configure(&self) -> Operation<()> {
        self.note(Deed::Configured);
        ready(Ok(())).boxed_local()
    }

    fn populate(&self, domiciles: &[Domicile]) {
        self.note(Deed::Populated(domiciles.to_vec()));
    }

    fn mandate(&self) -> Result<Mandate, Fault> {
        Ok(Mandate::Ordinary)
    }

    fn list(&self, tags: &[Tag]) {
        self.note(Deed::Listed(tags.to_vec()));
    }

    fn enter_metacluster(&self) -> Operation<()> {
        self.note(Deed::EnteredMetacluster);
        ready(Ok(())).boxed_local()
    }

    fn conclude(&self) {
        self.note(Deed::Concluded);
    }
}

fn recollect(setting: Setting, rows: Vec<(Bytes, Bytes)>, committed: &[i64]) -> Vec<Deed> {
    let deeds: Rc<RefCell<Vec<Deed>>> = Rc::default();
    let shelf = Shelf {
        bench: Bench::seeded(3, setting),
        rows: rows.into_iter().collect(),
        committed: RefCell::new(committed.to_vec()),
        deeds: deeds.clone(),
    };
    let recollection = Recollection {
        annals: Rc::new(shelf),
    };
    assert_eq!(recollection.run().now_or_never(), Some(Ok(())));
    deeds.take()
}

fn bounds(deeds: &[Deed]) -> Bounds {
    let settled = deeds.iter().find_map(|deed| match deed {
        Deed::Settled(bounds) => Some(*bounds),
        _ => None,
    });
    settled.expect("the versions were settled")
}

#[test]
fn the_state_is_read_in_one_order() {
    let localities = [
        row(
            b"\xff/tagLocalityList/\x01\x02\0\0\0dc",
            &[&PROTOCOL[..], &[4]].concat(),
        ),
        row(b"\xff/tagLocalityList/\0", &[&PROTOCOL[..], &[0]].concat()),
    ];
    let tags = [
        tagged("/serverTag/", 1, tag(0, 7)),
        tagged("/serverTag/", 2, tag(0, 3)),
        tagged("/serverTagHistory/", 3, tag(0, 3)),
    ];
    let rows = localities.into_iter().chain(tags).collect();
    let deeds = recollect(Setting::Real, rows, &[]);
    let known = bounds(&deeds);
    assert_eq!((known.epoch, known.end), (None, END));
    assert!(known.next.0 >= 1_100);
    let expected = [
        Deed::Asked,
        Deed::Observed(77),
        Deed::Opened,
        Deed::Settled(known),
        Deed::Configured,
        Deed::Populated(vec![
            Domicile {
                data_center: None,
                locality: Locality(0),
            },
            Domicile {
                data_center: Some(Bytes::from_static(b"dc")),
                locality: Locality(4),
            },
        ]),
        Deed::EnteredMetacluster,
        Deed::Listed(vec![Tag::CACHE, tag(0, 3), tag(0, 7)]),
        Deed::Concluded,
    ];
    assert_eq!(deeds, expected);
}

#[test]
fn a_known_committed_version_is_kept() {
    let deeds = recollect(Setting::Real, Vec::new(), &[-1, 0, 0]);
    let observed: Vec<i64> = deeds
        .iter()
        .filter_map(|deed| match deed {
            Deed::Observed(version) => Some(*version),
            _ => None,
        })
        .collect();
    assert_eq!(observed, [-1, -1, -1, 77]);
}

#[test]
fn a_required_version_and_a_version_epoch_raise_the_next_version() {
    let rows = |epoch: i64, required: i64| {
        vec![
            row(b"\xff/versionEpoch", &epoch.to_le_bytes()),
            row(b"\xff/minRequiredCommitVersion", &required.to_le_bytes()),
        ]
    };
    let next = |setting, epoch, required| {
        let known = bounds(&recollect(setting, rows(epoch, required), &[]));
        assert_eq!(known.epoch, Some(epoch));
        known.next.0
    };
    assert!((9_000..10_009_000).contains(&next(Setting::Real, 1, 9_000)));
    assert!(next(Setting::Simulated, 1, 9_000) >= 4_999_999);
    assert!(next(Setting::Simulated, 4_999_999, 20_000_000) >= 20_000_000);
}

#[test]
fn a_forced_recovery_keeps_current_tags_of_its_locality_only() {
    let rows = |tags: &[Tag]| -> Vec<Row> {
        let rows = tags.iter().map(|tag| tagged("/serverTag/", 1, *tag));
        rows.map(|(key, value)| Row { key, value }).collect()
    };
    let current = rows(&[tag(0, 1), tag(1, 1), tag(1, 0)]);
    let former = rows(&[tag(0, 9)]);
    let safe = Mandate::Forced { safe: Locality(1) };
    assert_eq!(
        surviving(END, safe, &current, &former),
        [Tag::CACHE, tag(0, 9), tag(1, 0), tag(1, 1)]
    );
    assert_eq!(
        surviving(Version(0), Mandate::Ordinary, &current, &[]),
        [tag(0, 1), tag(1, 0), tag(1, 1)]
    );
}
