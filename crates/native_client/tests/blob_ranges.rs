use std::{
    cell::{Cell, RefCell},
    collections::VecDeque,
    rc::Rc,
};

use bytes::Bytes;
use crustacean_bench::{bench::Bench, dice::Dice};
use crustacean_core::{error::ErrorCode, version::Version};
use crustacean_native_client::blob_ranges::{
    Activity, Alignment, Listing, Marking, Outlasting, Presence, Purge, Remainder, Span, Verdict,
    Verifying, Wish, list, mark, outlast, purge, verify,
};
use crustacean_runtime::{
    eventual::Eventual,
    fault::Fault,
    host::{Hosted, Operation},
};
use futures::{FutureExt, future::ready};

const CONFLICT: Fault = Fault::genuine(ErrorCode::NOT_COMMITTED);
const UNSUPPORTED: Fault = Fault::genuine(ErrorCode::UNSUPPORTED_OPERATION);
const TOO_OLD: Fault = Fault::genuine(ErrorCode::BLOB_GRANULE_TRANSACTION_TOO_OLD);

#[derive(Clone)]
struct Story {
    bench: Bench,
    told: Rc<RefCell<Vec<String>>>,
    commits: Rc<RefCell<VecDeque<Result<(), Fault>>>>,
    spans: Rc<RefCell<VecDeque<Vec<Span>>>>,
    alignment: Alignment,
    checked: Result<i64, Fault>,
    reads: Rc<Cell<usize>>,
}

impl Story {
    fn new(spans: impl IntoIterator<Item = Vec<Span>>) -> Self {
        Self {
            bench: Bench::new(Dice::seeded(1)),
            told: Rc::default(),
            commits: Rc::new(RefCell::new(VecDeque::from([Err(CONFLICT)]))),
            spans: Rc::new(RefCell::new(spans.into_iter().collect())),
            alignment: Alignment::Straight,
            checked: Ok(9),
            reads: Rc::default(),
        }
    }

    fn tell(&self, step: impl Into<String>) {
        self.told.borrow_mut().push(step.into());
    }

    fn told(&self) -> String {
        self.told.borrow().join(" ")
    }

    fn done(&self) -> Operation<()> {
        ready(Ok(())).boxed_local()
    }

    fn committed(&self) -> Operation<()> {
        let outcome = self.commits.borrow_mut().pop_front().unwrap_or(Ok(()));
        ready(outcome).boxed_local()
    }

    fn recovered(&self, fault: Fault) -> Operation<()> {
        self.tell("again");
        ready(match fault == CONFLICT {
            true => Ok(()),
            false => Err(fault),
        })
        .boxed_local()
    }

    fn next_spans(&self) -> Vec<Span> {
        self.spans.borrow_mut().pop_front().unwrap_or_default()
    }
}

impl Hosted for Story {
    type Host = Bench;

    fn host(&self) -> &Bench {
        &self.bench
    }
}

fn span(begin: &'static str, end: &'static str) -> Span {
    Span {
        begin: Bytes::from(begin),
        end: Bytes::from(end),
    }
}

impl Purge for Story {
    fn prefer(&self) {}

    fn read_version(&self) -> Operation<i64> {
        ready(Ok(7)).boxed_local()
    }

    fn reset(&self) {}

    fn reject_version(&self, version: Version) {
        self.tell(format!("version {}", version.0));
    }

    fn tenant_ready(&self) -> Option<Operation<()>> {
        None
    }

    fn enter_tenant(&self) {}

    fn find_edges(&self) -> Operation<()> {
        self.done()
    }

    fn alignment(&self) -> Alignment {
        self.alignment
    }

    fn reject_range(&self, _version: Version) {
        self.tell("crooked");
    }

    fn write(&self, version: Version) {
        self.tell(format!("write {}", version.0));
    }

    fn commit(&self) -> Operation<()> {
        self.committed()
    }

    fn learn_key(&self) -> Operation<()> {
        self.done()
    }

    fn recover(&self, fault: Fault) -> Operation<()> {
        self.recovered(fault)
    }
}

#[test]
fn purges_need_a_version_and_whole_ranges() {
    let story = Story::new([]);
    let work = Eventual::launch(purge(story.clone(), Version(-2)));
    assert_eq!(work.outcome(), Some(&Ok(())));
    assert_eq!(story.told(), "write 7 again write 7");

    let story = Story::new([]);
    let work = Eventual::launch(purge(story.clone(), Version(0)));
    assert_eq!(work.outcome(), Some(&Err(UNSUPPORTED)));
    assert_eq!(story.told(), "version 0");

    let story = Story {
        alignment: Alignment::Crooked,
        ..Story::new([])
    };
    let work = Eventual::launch(purge(story.clone(), Version(5)));
    assert_eq!(work.outcome(), Some(&Err(UNSUPPORTED)));
    assert_eq!(story.told(), "crooked again");
}

impl Outlasting for Story {
    fn read(&self) -> Operation<()> {
        self.reads.set(self.reads.get() + 1);
        self.done()
    }

    fn presence(&self) -> Presence {
        match self.reads.get() {
            3 => Presence::Absent,
            _ => Presence::Present,
        }
    }

    fn watch(&self) {
        self.tell("watch");
    }

    fn commit(&self) -> Operation<()> {
        self.committed()
    }

    fn changed(&self) -> Operation<()> {
        self.done()
    }

    fn reset(&self) {
        self.tell("reset");
    }

    fn recover(&self, fault: Fault) -> Operation<()> {
        self.recovered(fault)
    }
}

#[test]
fn purge_keys_are_watched_until_they_are_gone() {
    let story = Story::new([]);
    let work = Eventual::launch(outlast(story.clone()));
    assert_eq!(work.outcome(), Some(&Ok(())));
    assert_eq!(story.told(), "watch again watch reset");
}

impl Verifying for Story {
    fn read_version(&self) -> Operation<i64> {
        ready(Ok(7)).boxed_local()
    }

    fn reject_version(&self, version: Version) {
        self.tell(format!("version {}", version.0));
    }

    fn tenant_ready(&self) -> Option<Operation<()>> {
        None
    }

    fn enter_tenant(&self) {}

    fn range(&self) -> Span {
        span("a", "d")
    }

    fn load(&self, _begin: &Bytes) -> Operation<()> {
        self.done()
    }

    fn granules(&self) -> Vec<Span> {
        self.next_spans()
    }

    fn check(&self, span: &Span, _version: Option<Version>) {
        self.tell(format!(
            "{}{}",
            String::from_utf8_lossy(&span.begin),
            String::from_utf8_lossy(&span.end)
        ));
    }

    fn checked(&self) -> Operation<i64> {
        ready(self.checked).boxed_local()
    }

    fn recover(&self, fault: Fault) -> Operation<()> {
        self.recovered(fault)
    }

    fn settle(&self, version: Version) {
        self.tell(format!("={}", version.0));
    }
}

#[test]
fn ranges_are_verified_to_their_end() {
    let whole = || [vec![span("a", "b"), span("b", "c")], vec![span("c", "d")]];
    let cases = [
        (Story::new(whole()), "ac cd =9"),
        (Story::new([vec![span("a", "b")]]), "ab =-1"),
        (Story::new([vec![span("b", "c")]]), "=-1"),
        (
            Story {
                checked: Err(TOO_OLD),
                ..Story::new(whole())
            },
            "ac =-1",
        ),
    ];
    for (story, told) in cases {
        let work = Eventual::launch(verify(story.clone(), None, 5));
        assert_eq!(work.outcome(), Some(&Ok(())));
        assert_eq!(story.told(), told);
    }
}

impl Listing for Story {
    fn read(&self) -> Operation<()> {
        self.tell("read");
        self.done()
    }

    fn activities(&self) -> Vec<Activity> {
        vec![Activity::Active, Activity::Inactive, Activity::Active]
    }

    fn keep(&self, row: usize) {
        self.tell(row.to_string());
    }

    fn remainder(&self) -> Remainder {
        Remainder::Some
    }
}

#[test]
fn listing_stops_at_its_limit() {
    let story = Story::new([]);
    let work = Eventual::launch(list(story.clone(), 2));
    assert_eq!(work.outcome(), Some(&Ok(())));
    assert_eq!(story.told(), "read 0 read 0");
}

impl Marking for Story {
    fn tenant_ready(&self) -> Option<Operation<()>> {
        None
    }

    fn enter_tenant(&self) {}

    fn range(&self) -> Span {
        span("b", "d")
    }

    fn find_begin(&self) -> Operation<()> {
        self.done()
    }

    fn find_end(&self) -> Operation<()> {
        self.done()
    }

    fn found(&self) -> Option<Span> {
        self.next_spans().pop()
    }

    fn write(&self) -> Operation<()> {
        self.tell("write");
        self.done()
    }

    fn write_log(&self) {}

    fn commit(&self) -> Operation<()> {
        self.done()
    }

    fn recover(&self, fault: Fault) -> Operation<()> {
        self.recovered(fault)
    }

    fn settle(&self, verdict: Verdict) {
        self.tell(format!("{verdict:?}"));
    }
}

#[test]
fn ranges_are_marked_only_along_their_borders() {
    let cases = [
        (Wish::Mark, vec![], "write Done"),
        (Wish::Mark, vec![vec![span("b", "d")]], "Done"),
        (Wish::Mark, vec![vec![span("b", "e")]], "Refused"),
        (Wish::Clear, vec![], "Done"),
        (Wish::Clear, vec![vec![span("a", "c")]], "Refused"),
        (
            Wish::Clear,
            vec![vec![span("b", "c")], vec![span("c", "e")]],
            "Refused",
        ),
        (
            Wish::Clear,
            vec![vec![span("b", "c")], vec![span("d", "e")]],
            "write Done",
        ),
    ];
    for (wish, spans, told) in cases {
        let story = Story::new(spans);
        let work = Eventual::launch(mark(story.clone(), wish));
        assert_eq!(work.outcome(), Some(&Ok(())));
        assert_eq!(story.told(), told);
    }
}
