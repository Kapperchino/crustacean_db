use std::{cell::RefCell, rc::Rc};

use bytes::Bytes;
use crustacean_bench::{bench::Bench, dice::Dice};
use crustacean_core::error::ErrorCode;
use crustacean_native_client::{
    granules::{
        Chunk, Directory, Extent, Fullness, Harvest, Listed, Lister, Listing, granule_ranges,
        list_granules,
    },
    journey::Shard,
};
use crustacean_runtime::{
    fault::Fault,
    host::{Hosted, Operation},
};
use futures::{
    FutureExt,
    executor::block_on,
    future::{pending, ready},
};

fn shard(begin: &'static str, end: &'static str) -> Shard {
    Shard {
        begin: Bytes::from_static(begin.as_bytes()),
        end: Bytes::from_static(end.as_bytes()),
    }
}

fn chunk(begin: &'static str, end: &'static str) -> Chunk {
    Chunk {
        keys: shard(begin, end),
        prefix: None,
    }
}

fn done<T: 'static>(value: T) -> Operation<T> {
    ready(Ok(value)).boxed_local()
}

#[test]
fn a_granule_is_read_from_where_the_last_one_ended() {
    let mut harvest = Harvest::new(shard("b", "p"), Extent::Everything);
    assert_eq!(harvest.portion(&shard("a", "f")), Some(shard("b", "f")));
    assert_eq!(harvest.gather(&chunk("a", "h")).unwrap(), 0);
    assert_eq!(harvest.portion(&shard("f", "h")), None);
    assert_eq!(harvest.portion(&shard("f", "z")), Some(shard("h", "p")));
}

#[test]
fn a_wider_chunk_replaces_the_chunks_it_covers() {
    let mut harvest = Harvest::new(shard("a", "z"), Extent::Everything);
    for kept in [chunk("a", "c"), chunk("c", "e"), chunk("e", "g")] {
        assert_eq!(harvest.gather(&kept).unwrap(), 0);
    }
    assert_eq!(harvest.gather(&chunk("c", "k")).unwrap(), 2);
    assert!(harvest.gather(&chunk("d", "f")).is_err());
    assert!(harvest.gather(&chunk("l", "m")).is_err());
}

#[test]
fn summaries_end_at_their_limit() {
    let mut harvest = Harvest::new(shard("a", "z"), Extent::Summaries(2));
    harvest.gather(&chunk("a", "c")).unwrap();
    assert_eq!(harvest.fullness(), Fullness::Open);
    harvest.gather(&chunk("c", "e")).unwrap();
    assert_eq!(harvest.fullness(), Fullness::Full);
}

#[test]
fn a_tenant_prefix_is_no_part_of_the_reached_key() {
    let mut harvest = Harvest::new(shard("a", "z"), Extent::Everything);
    let prefixed = Chunk {
        keys: shard("T/a", "T/k"),
        prefix: Some(Bytes::from_static(b"T/")),
    };
    harvest.gather(&prefixed).unwrap();
    assert_eq!(harvest.portion(&shard("a", "m")), Some(shard("k", "m")));
}

#[derive(Clone)]
struct Desk {
    bench: Bench,
    answers: Rc<RefCell<Vec<Listed>>>,
    asked: Rc<RefCell<Vec<(Shard, i32)>>>,
    kept: Rc<RefCell<Vec<(usize, Shard)>>>,
}

impl Desk {
    fn answering(answers: Vec<Listed>) -> Self {
        Self {
            bench: Bench::new(Dice::seeded(1)),
            answers: Rc::new(RefCell::new(answers)),
            asked: Rc::default(),
            kept: Rc::default(),
        }
    }

    fn answer(&self) -> Listed {
        self.answers.borrow_mut().remove(0)
    }
}

impl Hosted for Desk {
    type Host = Bench;

    fn host(&self) -> &Bench {
        &self.bench
    }
}

impl Lister for Desk {
    fn tenant_ready(&self) -> Option<Operation<()>> {
        None
    }
    fn locate(&self, keys: &Shard, limit: i32) -> Operation<Listed> {
        self.asked.borrow_mut().push((keys.clone(), limit));
        done(self.answer())
    }
}

impl Directory for Desk {
    fn count_request(&self) {}
    fn count_answer(&self) {}
    fn proxies_changed(&self) -> Operation<()> {
        pending().boxed_local()
    }
    fn ask(&self) -> Operation<()> {
        done(())
    }
    fn listed(&self) -> Listed {
        self.answer()
    }
    fn keep(&self, granule: usize, keys: &Shard) {
        self.kept.borrow_mut().push((granule, keys.clone()));
    }
}

#[test]
fn ranges_are_listed_page_by_page_up_to_the_limit() {
    let first = Listed {
        granules: vec![shard("a", "c"), shard("c", "e")],
        more: true,
    };
    let second = Listed {
        granules: vec![shard("e", "g"), shard("g", "i")],
        more: true,
    };
    let desk = Desk::answering(vec![first, second]);
    let found = block_on(granule_ranges(desk.clone(), shard("a", "z"), 3)).unwrap();
    assert_eq!(found, [shard("a", "c"), shard("c", "e"), shard("e", "g")]);
    let asked: Vec<_> = desk
        .asked
        .borrow()
        .iter()
        .map(|(keys, _)| keys.clone())
        .collect();
    assert_eq!(asked, [shard("a", "z"), shard("e", "z")]);
}

#[test]
fn a_listing_with_workers_keeps_to_the_asked_keys() {
    let listed = || Listed {
        granules: vec![shard("a", "f"), shard("f", "z")],
        more: false,
    };
    let desk = Desk::answering(vec![listed(), listed()]);
    block_on(list_granules(
        desk.clone(),
        shard("c", "k"),
        Listing::WithWorkers,
    ))
    .unwrap();
    assert_eq!(
        desk.kept.take(),
        [(0, shard("c", "f")), (1, shard("f", "k"))]
    );
    block_on(list_granules(
        desk.clone(),
        shard("c", "k"),
        Listing::JustGranules,
    ))
    .unwrap();
    assert_eq!(
        desk.kept.take(),
        [(0, shard("a", "f")), (1, shard("f", "z"))]
    );
}

#[test]
fn only_a_plain_listing_may_be_empty() {
    let empty = || Listed {
        granules: Vec::new(),
        more: false,
    };
    let list = |listing| {
        let desk = Desk::answering(vec![empty()]);
        block_on(list_granules(desk, shard("a", "b"), listing)).map_err(|fault: Fault| fault.code)
    };
    assert_eq!(list(Listing::JustGranules), Ok(()));
    assert_eq!(list(Listing::WithWorkers), Err(ErrorCode::INTERNAL_ERROR));
}
