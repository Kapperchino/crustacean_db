#![allow(dead_code)]

use std::{cell::RefCell, ops::Range, rc::Rc};

use bytes::Bytes;
use crustacean_backup::database::Row;
use crustacean_core::{error::ErrorCode, key::KeyRange, protocol::Direction};
use crustacean_runtime::{
    event::Event,
    host::{Host, Odds, Operation, Setting, Site},
    priority::Priority,
};
use crustacean_special_keys::{
    atlas::{Atlas, Module, Region, Source, Tenancy},
    limits::Limits,
    page::{Edge, Page, Remainder},
    reading::{Plan, Reach, Reader, Reading, Section, Selector, Usage},
};
use futures::{
    FutureExt,
    executor::block_on,
    future::{LocalBoxFuture, ready},
};

#[derive(Clone)]
struct Quiet;

impl Host for Quiet {
    fn setting(&self) -> Setting {
        Setting::Simulated
    }
    fn spawn(&self, _task: LocalBoxFuture<'static, ()>) {}
    fn now(&self) -> f64 {
        0.0
    }
    fn priority(&self) -> Priority {
        Priority::DEFAULT_DELAY
    }
    fn set_priority(&self, _priority: Priority) {}
    fn pause(&self, _seconds: f64, _priority: Priority) -> Operation<()> {
        ready(Ok(())).boxed_local()
    }
    fn pause_about(&self, seconds: f64, priority: Priority) -> Operation<()> {
        self.pause(seconds, priority)
    }
    fn hand_over(&self, _priority: Priority) -> Operation<()> {
        ready(Ok(())).boxed_local()
    }
    fn give_way(&self, _priority: Priority) -> Option<Operation<()>> {
        None
    }
    fn breathe(&self) -> Option<Operation<()>> {
        None
    }
    fn misbehaves(&self, _site: Site, _odds: Odds) -> bool {
        false
    }
    fn uniform(&self) -> f64 {
        0.5
    }
    fn between(&self, range: Range<i64>) -> i64 {
        range.start
    }
    fn skewed(&self, range: Range<i64>) -> i64 {
        range.start
    }
    fn report(&self, _event: Event) {}
}

type Requests = Rc<RefCell<Vec<(KeyRange, Limits)>>>;

#[derive(Clone)]
struct Shelf {
    range: KeyRange,
    source: Source,
    tenancy: Tenancy,
    rows: Vec<Row>,
    requests: Requests,
}

impl Module for Shelf {
    fn range(&self) -> KeyRange {
        self.range.clone()
    }
    fn source(&self) -> Source {
        self.source
    }
    fn tenancy(&self) -> Tenancy {
        self.tenancy
    }
    fn read(&self, range: &KeyRange, limits: Limits) -> Operation<Vec<Row>> {
        self.requests.borrow_mut().push((range.clone(), limits));
        let rows = self
            .rows
            .iter()
            .filter(|row| range.contains(&row.key))
            .cloned()
            .collect();
        ready(Ok(rows)).boxed_local()
    }
}

fn key(text: &'static str) -> Bytes {
    Bytes::from_static(text.as_bytes())
}

fn range(begin: &'static str, end: &'static str) -> KeyRange {
    KeyRange::new(key(begin), key(end)).expect("the bounds are ordered")
}

fn rows(keys: &[&'static str]) -> Vec<Row> {
    keys.iter()
        .map(|text| Row {
            key: key(text),
            value: key("v"),
        })
        .collect()
}

fn atlas(requests: &Requests, source: Source, tenancy: Tenancy) -> Atlas<Shelf> {
    let shelf = |begin, end, source, keys: &[&'static str]| Region {
        range: range(begin, end),
        module: Some(Shelf {
            range: range(begin, end),
            source,
            tenancy,
            rows: rows(keys),
            requests: requests.clone(),
        }),
    };
    let gap = |begin, end| Region {
        range: range(begin, end),
        module: None,
    };
    Atlas::new(vec![
        gap("", "b"),
        shelf("b", "c", Source::Local, &["b1", "b2", "b3"]),
        gap("c", "d"),
        shelf("d", "e", source, &["d1", "d2"]),
        gap("e", "z"),
    ])
}

fn from(text: &'static str, offset: i32) -> Selector {
    Selector {
        key: key(text),
        offset,
    }
}

fn read(begin: Selector, end: Selector, limits: Limits, direction: Direction) -> (Page, Requests) {
    let requests = Requests::default();
    let atlas = atlas(&requests, Source::Remote, Tenancy::Refused);
    let reading = Reading::new(Quiet, atlas, Reader::Cluster);
    let page = block_on(reading.read(begin, end, range("", "z"), limits, direction));
    (page.expect("the range is readable"), requests)
}

fn within(rows: Vec<Row>) -> Page {
    Page {
        rows,
        ..Page::default()
    }
}

#[test]
fn rows_of_several_modules_are_joined_in_both_directions() {
    let (page, _) = read(
        from("a", 1),
        from("y", 1),
        Limits::rows(9),
        Direction::Forward,
    );
    assert_eq!(page, within(rows(&["b1", "b2", "b3", "d1", "d2"])));
    let (page, _) = read(
        from("b2", 1),
        from("d2", 1),
        Limits::rows(9),
        Direction::Reverse,
    );
    assert_eq!(page, within(rows(&["d1", "b3", "b2"])));
}

#[test]
fn selectors_move_over_the_modules() {
    let (page, _) = read(
        from("b2", 3),
        from("d2", 0),
        Limits::rows(9),
        Direction::Forward,
    );
    assert_eq!(page, within(Vec::new()));
    let (page, _) = read(
        from("d1", -1),
        from("b1", 5),
        Limits::rows(9),
        Direction::Forward,
    );
    assert_eq!(page, within(rows(&["b2", "b3", "d1"])));
}

#[test]
fn selectors_past_the_boundary_are_marked() {
    let (page, _) = read(
        from("b2", -4),
        from("d1", 9),
        Limits::rows(9),
        Direction::Forward,
    );
    assert_eq!((page.begin, page.end), (Edge::Reached, Edge::Reached));
    let (page, _) = read(
        from("b2", -4),
        from("d1", 9),
        Limits::rows(9),
        Direction::Reverse,
    );
    assert_eq!(page.rows, rows(&["d2", "d1", "b3", "b2", "b1"]));
}

#[test]
fn a_reached_limit_leaves_more_to_read() {
    let limits = Limits::rows(2);
    let (page, requests) = read(from("a", 1), from("d2", 9), limits, Direction::Forward);
    assert_eq!(page.rows, rows(&["b1", "b2"]));
    assert_eq!((page.end, page.remainder), (Edge::Within, Remainder::More));
    assert_eq!(requests.borrow().len(), 2);
    let bytes = Limits {
        rows: None,
        least_rows: 1,
        bytes: Some(12),
    };
    let (page, _) = read(from("a", 1), from("y", 1), bytes, Direction::Forward);
    assert_eq!(page.rows, rows(&["b1", "b2"]));
}

#[test]
fn a_remote_module_is_asked_once_for_its_whole_range() {
    let (page, requests) = read(
        from("d1", 2),
        from("d2", 2),
        Limits::rows(9),
        Direction::Forward,
    );
    assert_eq!(page, within(rows(&["d2"])));
    let asked = requests.borrow().clone();
    assert_eq!(asked, vec![(range("d", "e"), Limits::rows(2))]);
}

#[test]
fn a_tenant_reads_no_module_of_the_cluster() {
    let read = |tenancy, reader| {
        let atlas = atlas(&Requests::default(), Source::Local, tenancy);
        let reading = Reading::new(Quiet, atlas, reader);
        let limits = Limits::rows(9);
        block_on(reading.read(
            from("a", 1),
            from("y", 1),
            range("", "z"),
            limits,
            Direction::Forward,
        ))
        .map(|page| page.rows.len())
        .map_err(|fault| fault.code)
    };
    assert_eq!(read(Tenancy::Supported, Reader::Tenant), Ok(5));
    assert_eq!(read(Tenancy::Refused, Reader::Cluster), Ok(5));
    assert_eq!(
        read(Tenancy::Refused, Reader::Tenant),
        Err(ErrorCode::ILLEGAL_TENANT_ACCESS)
    );
}

#[test]
fn a_read_stays_in_its_section_unless_relaxed() {
    let section = |begin, end, usage| Section {
        range: range(begin, end),
        usage,
    };
    let plan = Plan {
        whole: range("", "z"),
        sections: vec![
            section("", "b", Usage::Unassigned),
            section("b", "d", Usage::Assigned),
            section("d", "z", Usage::Unassigned),
        ],
    };
    let boundary = |reach, begin, end| {
        plan.boundary(&Quiet, reach, &from(begin, 1), &from(end, 1))
            .map_err(|fault| fault.code)
    };
    let one = Reach::OneSection;
    assert_eq!(boundary(one, "b", "d"), Ok(range("b", "d")));
    let crossed = Err(ErrorCode::SPECIAL_KEYS_CROSS_MODULE_READ);
    assert_eq!(boundary(one, "b", "e"), crossed);
    let absent = Err(ErrorCode::SPECIAL_KEYS_NO_MODULE_FOUND);
    assert_eq!(boundary(one, "d", "e"), absent);
    assert_eq!(boundary(Reach::WholeSpace, "b", "e"), Ok(range("", "z")));
}
