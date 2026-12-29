use std::{
    cell::{Cell, RefCell},
    collections::BTreeMap,
    ffi::CStr,
    ops::{Deref, Range},
    rc::Rc,
};

use bytes::Bytes;
use crustacean_core::{
    error::ErrorCode,
    key::{KeyRange, prefixed},
    mapper::Shape,
    selector::{Anchor, KeySelector},
    version::Version,
};
use crustacean_runtime::{
    event::Event,
    fault::Fault,
    host::{Host, Odds, Operation, Setting, Site},
    priority::Priority,
};
use crustacean_storage::table::{Extent, Order};
use crustacean_storage_server::{
    clock::{Clock, Pace, Place, Wanted, admit, admit_any_age, admit_at_least},
    gather::Limits,
    mapped::serve_mapped,
    scan::{Allowance, Gap, Run, Stored},
    serve::{Selected, serve_key, serve_range, serve_stream, serve_value},
    visit::{
        Bill, Enforcement, Epoch, Found, KeyRequest, MappedRequest, Mapping, RangeRequest, Reached,
        Request, Rows, Sampling, StreamRequest, Subject, Tray, Tuning, Untupled, ValueRequest,
        Visit, Whereabouts,
    },
    window::{Reach, Window},
};
use futures::{
    FutureExt,
    future::{LocalBoxFuture, pending, ready},
};

const OLDEST: Version = Version(10);
const NEWEST: Version = Version(12);
const LATEST: Version = Version(-2);
const TENANT: &[u8] = b"b";

thread_local! {
    static SEED: Cell<u64> = const { Cell::new(1) };
}

fn roll() -> u32 {
    SEED.with(|seed| {
        let mut state = seed.get();
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        seed.set(state);
        (state >> 16) as u32
    })
}

fn pick<T: Clone>(choices: &[T]) -> T {
    choices[roll() as usize % choices.len()].clone()
}

type Contents = BTreeMap<Bytes, Bytes>;

#[derive(Clone, Copy)]
struct Machine;

impl Host for Machine {
    fn setting(&self) -> Setting {
        Setting::Simulated
    }
    fn spawn(&self, _task: LocalBoxFuture<'static, ()>) {}
    fn now(&self) -> f64 {
        0.0
    }
    fn priority(&self) -> Priority {
        Priority(0)
    }
    fn set_priority(&self, _priority: Priority) {}
    fn pause(&self, _seconds: f64, _priority: Priority) -> Operation<()> {
        ready(Ok(())).boxed_local()
    }
    fn pause_about(&self, seconds: f64, priority: Priority) -> Operation<()> {
        self.pause(seconds, priority)
    }
    fn hand_over(&self, priority: Priority) -> Operation<()> {
        self.pause(0.0, priority)
    }
    fn give_way(&self, _priority: Priority) -> Option<Operation<()>> {
        None
    }
    fn breathe(&self) -> Option<Operation<()>> {
        None
    }
    fn misbehaves(&self, _site: Site, _odds: Odds) -> bool {
        roll().is_multiple_of(4)
    }
    fn scrutinizes(&self) -> bool {
        true
    }
    fn uniform(&self) -> f64 {
        0.0
    }
    fn between(&self, range: Range<i64>) -> i64 {
        range.start
    }
    fn skewed(&self, range: Range<i64>) -> i64 {
        range.start
    }
    fn report(&self, _event: Event) {}
}

struct World {
    window: Window,
    disk: Contents,
    history: BTreeMap<Version, Contents>,
    bounds: Vec<Bytes>,
    unreadable: usize,
}

fn some_key() -> Bytes {
    let length = roll() as usize % 4;
    (0..length).map(|_| pick(b"abc")).collect()
}

fn widened(window: &Window, range: &KeyRange) -> KeyRange {
    let widened = window.widen(range.begin(), range.end());
    let end = match widened.reach {
        Reach::Engulfing(end) => end,
        Reach::Unlimited | Reach::Until { .. } => range.end().clone(),
    };
    KeyRange::new(widened.begin.unwrap_or(range.begin().clone()), end).expect("ordered")
}

impl World {
    fn new() -> Rc<Self> {
        let disk: Contents = (0..24)
            .map(|_| (some_key(), Bytes::from(vec![b'v'; roll() as usize % 60])))
            .collect();
        let mut window = Window::new(roll);
        window.advance(OLDEST);
        drop(window.forget_before(OLDEST));
        let mut contents = disk.clone();
        let mut history = BTreeMap::from([(OLDEST, contents.clone())]);
        for version in [Version(11), NEWEST] {
            window.advance(version);
            for _ in 0..5 {
                let (one, other) = (some_key(), some_key());
                match pick(&[true, false]) {
                    true => {
                        let value = Bytes::from(vec![b'w'; roll() as usize % 60]);
                        window.set(one.clone(), value.clone());
                        contents.insert(one, value);
                    }
                    false => {
                        let range = KeyRange::covering(one, [other]);
                        if !range.is_empty() {
                            window.clear(&widened(&window, &range));
                        }
                        contents.retain(|key, _| key < range.begin() || key >= range.end());
                    }
                }
            }
            history.insert(version, contents.clone());
        }
        Rc::new(Self {
            window,
            disk,
            history,
            bounds: [&b""[..], b"aab", b"b", b"c", b"cbb", b"\xff\xff\xff"]
                .map(Bytes::from_static)
                .into(),
            unreadable: roll() as usize % 8,
        })
    }

    fn shards(&self) -> impl DoubleEndedIterator<Item = (usize, KeyRange)> + '_ {
        self.bounds
            .windows(2)
            .map(|pair| KeyRange::new(pair[0].clone(), pair[1].clone()).expect("ordered"))
            .enumerate()
    }

    fn served_from(&self, inside: impl Fn(&KeyRange) -> bool) -> Result<KeyRange, Fault> {
        let (at, _) = self
            .shards()
            .find(|(_, shard)| inside(shard))
            .expect("the shards cover everything");
        let readable = |index: &usize| *index != self.unreadable;
        Some(at)
            .filter(readable)
            .ok_or(Fault::genuine(ErrorCode::WRONG_SHARD_SERVER))?;
        let first = (0..=at).rev().take_while(readable).last().unwrap_or(at);
        let last = (at..self.bounds.len() - 1)
            .take_while(readable)
            .last()
            .unwrap_or(at);
        Ok(
            KeyRange::new(self.bounds[first].clone(), self.bounds[last + 1].clone())
                .expect("ordered"),
        )
    }
}

#[derive(Clone, Debug, PartialEq)]
struct Line {
    key: Bytes,
    value: Bytes,
}

impl Stored for Line {
    fn key(&self) -> &[u8] {
        &self.key
    }
    fn value(&self) -> &[u8] {
        &self.value
    }
}

struct Page {
    lines: Vec<Line>,
    extent: Extent,
}

impl Rows for Page {
    type Row = Line;
    fn rows(&self) -> &[Line] {
        &self.lines
    }
    fn extent(&self) -> Extent {
        self.extent
    }
}

struct Plate {
    lines: Vec<Line>,
    hidden: usize,
    extent: Extent,
}

impl Tray for Plate {
    type Row = Line;
    type Rows = Page;
    fn rows(&self) -> &[Line] {
        &self.lines
    }
    fn keep(&mut self, _stored: &Page) {}
    fn receive(&mut self, stored: &Page, run: Run) {
        let lines = match run {
            Run::Stored(rows) => stored.lines[rows].to_vec(),
            Run::Recent(row) => vec![Line {
                key: row.key,
                value: row.value,
            }],
        };
        let hidden = self.hidden;
        self.lines.extend(lines.into_iter().map(|line| Line {
            key: line.key.slice(hidden..),
            value: line.value,
        }));
    }
    fn close(&mut self, _version: Version, extent: Extent) {
        self.extent = extent;
    }
}

#[derive(Debug, PartialEq)]
enum Answer {
    Value(Option<Bytes>),
    Key(Reached),
    Rows(Vec<Line>, Extent),
    End,
    Refused(ErrorCode),
}

#[derive(Clone)]
struct Visitor {
    world: Rc<World>,
    wanted: Wanted,
    tenant: Option<Bytes>,
    pace: Pace,
    answers: Rc<RefCell<Vec<Answer>>>,
    left: Rc<Cell<usize>>,
    crossing: Rc<Crossing>,
}

impl Visitor {
    fn reply(&self, answer: Answer) {
        self.answers.borrow_mut().push(answer);
    }
}

impl Clock for Visitor {
    type Host = Machine;
    type Span = ();
    fn host(&self) -> &Machine {
        &Machine
    }
    fn server(&self) -> [u64; 2] {
        [1, 2]
    }
    fn newest(&self) -> Version {
        NEWEST
    }
    fn oldest(&self) -> Version {
        OLDEST
    }
    fn pace(&self) -> Pace {
        self.pace
    }
    fn patience(&self) -> f64 {
        1.0
    }
    fn reaching(&self, _version: Version) -> Operation<()> {
        pending().boxed_local()
    }
    fn span(&self, _place: Place, _parent: Option<&()>) {}
}

impl Visit for Visitor {
    type Permit = ();
    type Value = Bytes;
    type Tray = Plate;
    fn tuning(&self) -> Tuning {
        Tuning {
            sampling: Sampling::AtLeast(1),
            search_bytes: 200,
            least_search_bytes: 1,
            page_bytes: 150,
        }
    }
    fn window(&self) -> impl Deref<Target = Window> {
        &self.world.window
    }
    fn may_shrink_search(&self) -> bool {
        true
    }
    fn stored_value(&self, key: &Bytes) -> Operation<Option<Bytes>> {
        ready(Ok(self.world.disk.get(key).cloned())).boxed_local()
    }
    fn loaded(&self, _bytes: i64) {}
    fn stored_rows(&self, gap: &Gap, order: Order, allowance: Allowance) -> Operation<Page> {
        let mut found: Vec<_> = self
            .world
            .disk
            .range(gap.begin.clone()..gap.end.clone())
            .map(|(key, value)| Line {
                key: key.clone(),
                value: value.clone(),
            })
            .collect();
        if order == Order::Descending {
            found.reverse();
        }
        let mut room = allowance.bytes;
        let whole = found.len();
        let lines: Vec<_> = found
            .into_iter()
            .take(allowance.rows)
            .take_while(|line| {
                let fits = room > 0;
                room -= 24 + (line.key.len() + line.value.len()) as i64;
                fits
            })
            .collect();
        let extent = match lines.len() < whole {
            true => Extent::Limited,
            false => Extent::Exhausted,
        };
        ready(Ok(Page { lines, extent })).boxed_local()
    }
    fn scanned(&self, _stored: &Page, _allowance: Allowance) -> i64 {
        0
    }
    fn gathered(&self, _range: &KeyRange, _volume: i64, _rows: usize) {}
    fn tray(&self, _range: &KeyRange, hidden: usize) -> Plate {
        Plate {
            lines: Vec::new(),
            hidden,
            extent: Extent::Exhausted,
        }
    }
    fn sample_read(&self, _key: &Bytes, _bytes: i64) {}
}

impl Request for Visitor {
    fn wanted(&self) -> Wanted {
        self.wanted
    }
    fn tenant(&self) -> Option<Bytes> {
        self.tenant.clone()
    }
    fn enter(&self, _subject: Subject) {}
    fn turn(&self) -> Operation<()> {
        ready(Ok(())).boxed_local()
    }
    fn permit(&self) -> Operation<()> {
        ready(Ok(())).boxed_local()
    }
    fn mark(&self, _stage: &'static CStr) {}
    fn left_queue(&self) {}
    fn got_version(&self) {}
    fn admit_tenant(&self, _version: Version) -> Result<(), Fault> {
        Ok(())
    }
    fn epoch(&self) -> Epoch {
        Epoch(0)
    }
    fn serves(&self, key: &Bytes) -> bool {
        self.world.served_from(|shard| shard.contains(key)).is_ok()
    }
    fn served_around(&self, selector: &KeySelector) -> Result<KeyRange, Fault> {
        self.world
            .served_from(|shard| selector.starts_within(shard))
    }
    fn key_stayed(&self, _since: Epoch, _key: &Bytes) -> Result<(), Fault> {
        Ok(())
    }
    fn range_stayed(&self, _since: Epoch, _range: &KeyRange) -> Result<(), Fault> {
        Ok(())
    }
    fn refuse(&self, fault: Fault) -> Result<(), Fault> {
        self.reply(Answer::Refused(fault.code));
        Ok(())
    }
    fn tally(&self, _rows: usize, _bytes: i64) {}
    fn charge(&self, _bytes: i64) {}
    fn leave(&self, _bill: Bill) {
        self.left.set(self.left.get() + 1);
    }
}

impl ValueRequest for Visitor {
    fn answer(&self, _key: &Bytes, found: Found<Bytes>) {
        self.reply(Answer::Value(match found {
            Found::Nothing => None,
            Found::Recent(value) | Found::Stored(value) => Some(value),
        }));
    }
}

impl KeyRequest for Visitor {
    fn answer(&self, _found: &Bytes, reached: Reached) {
        self.reply(Answer::Key(reached));
    }
}

impl RangeRequest for Visitor {
    fn started_reading(&self) {}
    fn finished_reading(&self) {}
    fn answer(&self, tray: Plate) {
        self.reply(Answer::Rows(tray.lines, tray.extent));
    }
    fn answer_empty(&self, _version: Version) {
        self.reply(Answer::Rows(Vec::new(), Extent::Exhausted));
    }
}

impl StreamRequest for Visitor {
    fn ready(&self) -> Operation<()> {
        ready(Ok(())).boxed_local()
    }
    fn may_shrink_page(&self) -> bool {
        true
    }
    fn report_page(&self, _limits: Limits, _range: &KeyRange) {}
    fn answer(&self, tray: Plate) -> Result<(), Fault> {
        self.reply(Answer::Rows(tray.lines, tray.extent));
        Ok(())
    }
    fn answer_empty(&self, _version: Version) -> Result<(), Fault> {
        self.reply(Answer::Rows(Vec::new(), Extent::Exhausted));
        Ok(())
    }
    fn end(&self) -> Result<(), Fault> {
        self.reply(Answer::End);
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Outlook {
    Here,
    Moved,
    Elsewhere,
    Lost,
    Endless,
}

struct Crossing {
    mapping: Mapping,
    outlooks: Vec<Outlook>,
    costs: Vec<i32>,
    first: Cell<usize>,
    lines: RefCell<Vec<Line>>,
    open: Cell<i32>,
    asked_elsewhere: Cell<usize>,
}

impl Crossing {
    fn new() -> Self {
        let outlooks = [
            Outlook::Here,
            Outlook::Here,
            Outlook::Moved,
            Outlook::Elsewhere,
        ];
        Self {
            mapping: Mapping {
                index_share: 1.0,
                parallel: 1 + roll() as usize % 4,
                enforcement: pick(&[Enforcement::PerBatch, Enforcement::PerRow]),
            },
            outlooks: (0..64).map(|_| pick(&outlooks)).collect(),
            costs: (0..64).map(|_| pick(&[1, 40, 400])).collect(),
            first: Cell::default(),
            lines: RefCell::default(),
            open: Cell::default(),
            asked_elsewhere: Cell::default(),
        }
    }

    fn outlook(&self, place: usize) -> Outlook {
        self.outlooks[self.first.get() + place]
    }

    fn taken(&self, rows: usize, allowed: i32) -> usize {
        let stride = match self.mapping.enforcement {
            Enforcement::PerBatch => self.mapping.parallel,
            Enforcement::PerRow => 1,
        };
        let is_reached =
            |row: &usize| self.costs[..row / stride * stride].iter().sum::<i32>() < allowed;
        (0..rows).take_while(is_reached).count()
    }
}

impl MappedRequest for Visitor {
    fn mapping(&self) -> Mapping {
        self.crossing.mapping
    }
    fn mapper(&self) -> Bytes {
        Bytes::from_static(b"\x02row\x00")
    }
    fn report_untupled(&self, _untupled: Untupled, _text: &Bytes) {}
    fn receive(&self, tray: &Plate, _parallel: usize) {
        self.crossing.lines.replace(tray.lines.clone());
    }
    fn clear(&self, _place: usize) {}
    fn begin(&self, _place: usize, shape: Shape, mapped: &Bytes) -> Result<(), Fault> {
        assert_eq!((shape, &mapped[..]), (Shape::Point, &b"\x02row\x00"[..]));
        self.crossing.open.update(|open| open + 1);
        Ok(())
    }
    fn whereabouts(&self, place: usize) -> Whereabouts {
        match self.crossing.outlook(place) {
            Outlook::Here | Outlook::Moved | Outlook::Endless => Whereabouts::Here,
            Outlook::Elsewhere | Outlook::Lost => Whereabouts::Elsewhere,
        }
    }
    fn ask_here(&self, place: usize) -> Operation<Whereabouts> {
        match self.crossing.outlook(place) {
            Outlook::Endless => pending().boxed_local(),
            Outlook::Here => ready(Ok(Whereabouts::Here)).boxed_local(),
            _ => ready(Ok(Whereabouts::Elsewhere)).boxed_local(),
        }
    }
    fn ask_elsewhere(&self, place: usize) -> Option<Operation<()>> {
        self.crossing.asked_elsewhere.update(|asked| asked + 1);
        (self.crossing.outlook(place) != Outlook::Lost).then(|| ready(Ok(())).boxed_local())
    }
    fn finish(&self, place: usize, row: usize) {
        assert_eq!(self.crossing.first.get() + place, row);
    }
    fn end(&self, _place: usize) {
        self.crossing.open.update(|open| open - 1);
    }
    fn take(&self, place: usize, row: usize) -> i32 {
        assert_eq!(row % self.crossing.mapping.parallel, place);
        self.crossing
            .first
            .set(row - place + self.crossing.mapping.parallel);
        self.crossing.costs[row]
    }
    fn conclude(&self, taken: usize, extent: Extent) {
        let mut lines = self.crossing.lines.take();
        lines.truncate(taken);
        self.reply(Answer::Rows(lines, extent));
    }
    fn report_failure(&self, _fault: &Fault) {}
    fn tally_mapped(&self, _rows: usize, _bytes: i64) {}
    fn answer(&self) {}
    fn answer_empty(&self, version: Version) {
        RangeRequest::answer_empty(self, version);
    }
}

fn visitor(read: Version, tenant: Option<Bytes>) -> Visitor {
    Visitor {
        world: World::new(),
        wanted: Wanted {
            committed: None,
            read,
        },
        tenant,
        pace: Pace::Current,
        answers: Rc::default(),
        left: Rc::default(),
        crossing: Rc::new(Crossing::new()),
    }
}

fn answers(visitor: &Visitor, serve: impl Future<Output = Result<(), Fault>>) -> Vec<Answer> {
    serve
        .now_or_never()
        .expect("nothing is left to wait for")
        .expect("every request is answered");
    assert_eq!(visitor.left.get(), 1);
    visitor.answers.take()
}

fn some_version() -> Version {
    pick(&[OLDEST, Version(11), NEWEST, LATEST])
}

fn some_tenant() -> Option<Bytes> {
    pick(&[None, Some(Bytes::from_static(TENANT))])
}

fn some_selector() -> KeySelector {
    KeySelector {
        key: some_key(),
        anchor: pick(&[Anchor::BeforeKey, Anchor::AfterKey]),
        offset: pick(&[1, 1, 1, 0, 2, -1, 5, -4]),
    }
}

fn contents(visitor: &Visitor) -> Contents {
    let version = match visitor.wanted.read {
        LATEST => NEWEST,
        version => version,
    };
    let prefix = visitor.tenant.clone().unwrap_or_default();
    visitor.world.history[&version]
        .iter()
        .filter(|(key, _)| key.starts_with(&prefix))
        .map(|(key, value)| (key.slice(prefix.len()..), value.clone()))
        .collect()
}

fn place(contents: &Contents, selector: &KeySelector) -> i64 {
    let before = contents
        .keys()
        .filter(|key| match selector.anchor {
            Anchor::BeforeKey => **key < selector.key,
            Anchor::AfterKey => **key <= selector.key,
        })
        .count() as i64;
    before + i64::from(selector.offset) - 1
}

fn seeded(check: impl Fn()) {
    (1..=3000u64).for_each(|seed| {
        SEED.set(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1);
        check();
    });
}

#[test]
fn values_match_the_contents_at_the_version() {
    seeded(|| {
        let visitor = visitor(some_version(), some_tenant());
        let key = some_key();
        let whole = prefixed(&visitor.tenant.clone().unwrap_or_default(), &key);
        let expected = match visitor.serves(&whole) {
            true => Answer::Value(contents(&visitor).get(&key).cloned()),
            false => Answer::Refused(ErrorCode::WRONG_SHARD_SERVER),
        };
        assert_eq!(
            answers(&visitor, serve_value(visitor.clone(), key)),
            [expected]
        );
    });
}

#[test]
fn keys_found_or_passed_on_select_the_same_key() {
    seeded(|| {
        let visitor = visitor(some_version(), some_tenant());
        let selector = some_selector();
        let contents = contents(&visitor);
        match answers(&visitor, serve_key(visitor.clone(), selector.clone())).as_slice() {
            [Answer::Refused(code)] => assert_eq!(*code, ErrorCode::WRONG_SHARD_SERVER),
            [
                Answer::Key(Reached {
                    key,
                    anchor,
                    offset,
                }),
            ] => {
                let reached = KeySelector {
                    key: key.clone(),
                    anchor: *anchor,
                    offset: *offset,
                };
                assert_eq!(place(&contents, &reached), place(&contents, &selector));
            }
            other => panic!("{other:?}"),
        }
    });
}

fn selected_rows(contents: &Contents, selected: &Selected) -> Vec<Line> {
    let [begin, end] = [&selected.begin, &selected.end]
        .map(|selector| place(contents, selector).clamp(0, contents.len() as i64) as usize);
    let mut rows: Vec<_> = contents
        .iter()
        .skip(begin)
        .take(end.saturating_sub(begin))
        .map(|(key, value)| Line {
            key: key.clone(),
            value: value.clone(),
        })
        .collect();
    if selected.limits.rows < 0 {
        rows.reverse();
    }
    rows
}

fn some_selection(rows: &[i32]) -> Selected {
    Selected {
        begin: some_selector(),
        end: some_selector(),
        limits: Limits {
            rows: pick(rows),
            bytes: pick(&[1, 100, 10_000]),
        },
    }
}

#[test]
fn ranges_hold_the_first_selected_rows() {
    seeded(|| {
        let visitor = visitor(some_version(), some_tenant());
        let selected = some_selection(&[1, 3, 1000, -1, -3, -1000, 0]);
        let expected = selected_rows(&contents(&visitor), &selected);
        match answers(&visitor, serve_range(visitor.clone(), selected.clone())).as_slice() {
            [Answer::Refused(code)] => assert_eq!(*code, ErrorCode::WRONG_SHARD_SERVER),
            [Answer::Rows(rows, extent)] => {
                assert!(expected.starts_with(rows));
                assert!(rows.len() <= selected.limits.rows.unsigned_abs() as usize);
                assert!(*extent == Extent::Limited || rows.len() == expected.len());
            }
            other => panic!("{other:?}"),
        }
    });
}

#[test]
fn a_stream_delivers_every_selected_row_once_and_ends() {
    seeded(|| {
        let visitor = visitor(some_version(), some_tenant());
        let selected = some_selection(&[1, 3, 1000, -1, -3, -1000]);
        let expected = selected_rows(&contents(&visitor), &selected);
        let mut answers = answers(&visitor, serve_stream(visitor.clone(), selected));
        match answers.pop() {
            Some(Answer::Refused(code)) => {
                assert_eq!(code, ErrorCode::WRONG_SHARD_SERVER);
                assert!(answers.is_empty());
            }
            Some(Answer::End) => {
                let delivered: Vec<_> = answers
                    .into_iter()
                    .flat_map(|answer| match answer {
                        Answer::Rows(rows, _) => rows,
                        other => panic!("{other:?}"),
                    })
                    .collect();
                assert_eq!(delivered, expected);
            }
            other => panic!("{other:?}"),
        }
    });
}

#[test]
fn any_offset_and_version_a_client_sends_is_answered() {
    let offsets = [i32::MIN, i32::MIN + 1, -1, 0, 1, 2, i32::MAX - 1, i32::MAX];
    let versions = [i64::MIN, -3, -2, -1, 0, 1, 9, 10, 12].map(Version);
    seeded(|| {
        let visitor = visitor(pick(&versions), some_tenant());
        let last_key = match visitor.tenant {
            None => Bytes::from_static(b"\xff\xff"),
            Some(_) => Bytes::from_static(b"\xff\xfe"),
        };
        let extreme = |selector: KeySelector| KeySelector {
            offset: pick(&offsets),
            key: pick(&[selector.key.clone(), last_key.clone()]),
            ..selector
        };
        let selection = some_selection(&[i32::MIN, -1, 0, 1, i32::MAX]);
        let selected = Selected {
            begin: extreme(selection.begin),
            end: extreme(selection.end),
            limits: Limits {
                bytes: pick(&[i32::MIN, 0, 1, i32::MAX]),
                ..selection.limits
            },
        };
        let known = [
            ErrorCode::WRONG_SHARD_SERVER,
            ErrorCode::TRANSACTION_TOO_OLD,
        ];
        let sought = serve_key(visitor.clone(), selected.begin.clone());
        let read = serve_range(visitor.clone(), selected);
        let refused = |answer: &Answer| match answer {
            Answer::Refused(code) => known.contains(code),
            _ => true,
        };
        assert!(answers(&visitor, sought).iter().all(refused));
        visitor.left.set(0);
        assert!(answers(&visitor, read).iter().all(refused));
    });
}

fn admitted(clock: &Visitor, committed: Option<i64>, read: i64) -> Result<Version, ErrorCode> {
    let wanted = Wanted {
        committed: committed.map(Version),
        read: Version(read),
    };
    admit(clock, wanted, None)
        .now_or_never()
        .expect("the patience ends")
        .map_err(|fault| fault.code)
}

#[test]
fn a_read_is_admitted_at_a_version_with_the_same_contents() {
    let current = visitor(NEWEST, None);
    let behind = Visitor {
        pace: Pace::Behind,
        ..current.clone()
    };
    let too_old = Err(ErrorCode::TRANSACTION_TOO_OLD);
    assert_eq!(admitted(&current, None, 11), Ok(Version(11)));
    assert_eq!(admitted(&current, None, LATEST.0), Ok(NEWEST));
    assert_eq!(admitted(&current, None, 9), too_old);
    assert_eq!(admitted(&current, None, 0), too_old);
    assert_eq!(admitted(&current, None, 13), Err(ErrorCode::FUTURE_VERSION));
    assert_eq!(admitted(&behind, None, 13), Err(ErrorCode::PROCESS_BEHIND));
    assert_eq!(admitted(&behind, None, 12), Ok(NEWEST));
    assert_eq!(admitted(&current, Some(3), 9), too_old);
    assert_eq!(admitted(&current, Some(3), 11), Ok(Version(11)));
    assert_eq!(admitted(&current, Some(3), 20), Ok(NEWEST));
    assert_eq!(admitted(&current, Some(11), 20), Ok(Version(11)));
    assert_eq!(
        admitted(&behind, Some(13), 20),
        Err(ErrorCode::PROCESS_BEHIND)
    );
    assert_eq!(
        admitted(&current, Some(13), 20),
        Err(ErrorCode::FUTURE_VERSION)
    );
}

#[test]
fn callers_that_accept_old_versions_are_told_which_one_they_get() {
    let clock = visitor(NEWEST, None);
    let any_age = |version| admit_any_age(&clock, Version(version)).now_or_never();
    let at_least = |version| admit_at_least(&clock, Version(version)).now_or_never();
    let code = |outcome: Option<Result<Version, Fault>>| {
        outcome
            .expect("the patience ends")
            .map_err(|fault| fault.code)
    };
    assert_eq!(code(any_age(3)), Ok(Version(3)));
    assert_eq!(code(any_age(-2)), Ok(NEWEST));
    assert_eq!(code(any_age(13)), Err(ErrorCode::FUTURE_VERSION));
    assert_eq!(code(at_least(3)), Ok(OLDEST));
    assert_eq!(code(at_least(11)), Ok(Version(11)));
    assert_eq!(code(at_least(13)), Err(ErrorCode::FUTURE_VERSION));
}

#[test]
fn a_mapped_range_looks_up_a_prefix_of_the_range() {
    seeded(|| {
        let visitor = visitor(some_version(), some_tenant());
        let selected = some_selection(&[1, 3, 1000, -1, -3, -1000, 0]);
        let seed = SEED.get();
        let ranged = answers(&visitor, serve_range(visitor.clone(), selected.clone()));
        visitor.left.set(0);
        SEED.set(seed);
        let mapped = answers(&visitor, serve_mapped(visitor.clone(), selected.clone()));
        assert_eq!(visitor.crossing.open.get(), 0);
        match (ranged.as_slice(), mapped.as_slice()) {
            ([Answer::Rows(rows, extent)], [Answer::Rows(taken, reached)]) => {
                let count = visitor.crossing.taken(rows.len(), selected.limits.bytes);
                assert_eq!(taken[..], rows[..count]);
                let expected = match count < rows.len() {
                    true => Extent::Limited,
                    false => *extent,
                };
                assert_eq!(*reached, expected);
            }
            (ranged, mapped) => assert_eq!(ranged, mapped),
        }
    });
}

fn whole_range(outlooks: &[Outlook]) -> (Visitor, Selected) {
    let end = |key: &'static [u8]| KeySelector {
        key: Bytes::from_static(key),
        anchor: Anchor::BeforeKey,
        offset: 1,
    };
    let selected = Selected {
        begin: end(b""),
        end: end(b"\xff"),
        limits: Limits {
            rows: 1000,
            bytes: 10_000,
        },
    };
    let mut visitor = visitor(NEWEST, None);
    visitor.world = (0..)
        .map(|_| World::new())
        .find(|world| {
            let mut whole = visitor.clone();
            whole.world = Rc::clone(world);
            let rows = answers(&whole, serve_range(whole.clone(), selected.clone()));
            whole.left.set(0);
            matches!(rows.as_slice(), [Answer::Rows(rows, _)] if rows.len() >= outlooks.len())
        })
        .expect("some world serves the whole range");
    visitor.crossing = Rc::new(Crossing {
        mapping: Mapping {
            parallel: outlooks.len(),
            ..Crossing::new().mapping
        },
        outlooks: outlooks.to_vec(),
        ..Crossing::new()
    });
    (visitor, selected)
}

#[test]
fn a_lost_row_ends_every_lookup_of_its_batch() {
    let (visitor, selected) = whole_range(&[Outlook::Endless, Outlook::Lost, Outlook::Here]);
    assert_eq!(
        answers(&visitor, serve_mapped(visitor.clone(), selected)),
        [Answer::Refused(ErrorCode::QUICK_GET_VALUE_MISS)]
    );
    assert_eq!(visitor.crossing.open.get(), 0);
    assert_eq!(visitor.crossing.asked_elsewhere.get(), 2);
}

#[test]
fn a_cancelled_lookup_asks_elsewhere_once_more() {
    let (visitor, selected) = whole_range(&[Outlook::Endless, Outlook::Here]);
    assert_eq!(serve_mapped(visitor.clone(), selected).now_or_never(), None);
    assert_eq!(visitor.crossing.open.get(), 0);
    assert_eq!(visitor.crossing.asked_elsewhere.get(), 1);
}
