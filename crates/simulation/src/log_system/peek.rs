use std::ffi::c_void;

use crustacean_core::{
    tag::{Locality, Tag},
    version::Version,
};
use crustacean_exported::exported;
use crustacean_log_system::{
    history::Uid,
    peek::{
        Fidelity, ForWorker, FormerTag, Popped, Regional, Removed, Retagged, Source, Tagged,
        TransactionState,
    },
    program::{Cursor, Gathering, Leg, Pace, Program, Reading, Slot, Step, Stretch},
};
use crustacean_runtime::host::Host;

use crate::{
    host::FlowHost,
    log_system::{
        history::{RawHistory, known},
        placement::RawTag,
    },
    memory::Items,
};

#[derive(Clone, Copy)]
#[repr(i32)]
enum Kind {
    Nothing,
    Server,
    Quorum,
    Sets,
    Routers,
    Chain,
    Gather,
}

#[repr(C)]
pub struct RawCursor {
    kind: Kind,
    generation: i32,
    best: i32,
    server: i32,
    parallel: i32,
    with_tags: i32,
    collect_tags: i32,
    discard_popped: i32,
    begin: i64,
    end: i64,
    parts: Items<i32>,
    ends: Items<i64>,
    tag: RawTag,
}

impl RawCursor {
    fn blank(kind: Kind) -> Self {
        Self {
            kind,
            generation: 0,
            best: 0,
            server: 0,
            parallel: 0,
            with_tags: 0,
            collect_tags: 0,
            discard_popped: 0,
            begin: 0,
            end: 0,
            parts: Items::from([].as_slice()),
            ends: Items::from([].as_slice()),
            tag: Tag::INVALID.into(),
        }
    }

    fn along(kind: Kind, stretch: Stretch, pace: Pace) -> Self {
        Self {
            begin: stretch.begin.0,
            end: stretch.end.0,
            tag: stretch.tag.into(),
            parallel: i32::from(pace == Pace::Parallel),
            ..Self::blank(kind)
        }
    }

    fn leg(leg: &Leg, sets: &[i32]) -> Self {
        let (kind, server) = match leg.reading {
            Reading::Server(server) => (Kind::Server, server),
            Reading::Quorum(server) => (Kind::Quorum, server),
            Reading::Sets(server) => (Kind::Sets, server),
            Reading::Routers => (Kind::Routers, 0),
        };
        Self {
            generation: leg.generation as i32,
            best: leg.best as i32,
            server: server as i32,
            parts: Items::from(sets),
            ..Self::along(kind, leg.stretch, leg.pace)
        }
    }

    fn gathered(gathering: Gathering, begin: Version, end: Version, parts: &[i32]) -> Self {
        let (with_tags, collect_tags, discard_popped) = match gathering {
            Gathering::Tagged => (1, 0, 0),
            Gathering::TaggedAcrossUpgrade => (1, 1, 0),
            Gathering::TransactionState => (0, 0, 0),
            Gathering::DiscardableTransactionState => (0, 0, 1),
        };
        Self {
            with_tags,
            collect_tags,
            discard_popped,
            begin: begin.0,
            end: end.0,
            parts: Items::from(parts),
            ..Self::blank(Kind::Gather)
        }
    }
}

#[repr(C)]
pub struct Viewer {
    id: [u64; 2],
    context: *mut c_void,
    open: extern "C-unwind" fn(*mut c_void, *const RawCursor),
}

impl Viewer {
    fn follow(&self, program: Program) {
        let host = FlowHost { id: self.id };
        program
            .into_steps()
            .into_iter()
            .for_each(|step| match step {
                Step::Report(event) => host.report(event),
                Step::Open(cursor) => self.open(&cursor),
            });
    }

    fn open(&self, cursor: &Cursor) {
        let slots =
            |slots: &[Slot]| -> Vec<i32> { slots.iter().map(|slot| slot.0 as i32).collect() };
        let open = |raw: RawCursor| (self.open)(self.context, &raw);
        match cursor {
            Cursor::Nothing(stretch, pace) => {
                open(RawCursor::along(Kind::Nothing, *stretch, *pace));
            }
            Cursor::Leg(leg) => {
                let sets: Vec<i32> = leg.sets.iter().map(|set| *set as i32).collect();
                open(RawCursor::leg(leg, &sets));
            }
            Cursor::Chain { links, ends } => {
                let links = slots(links);
                let ends: Vec<i64> = ends.iter().map(|end| end.0).collect();
                open(RawCursor {
                    parts: Items::from(links.as_slice()),
                    ends: Items::from(ends.as_slice()),
                    ..RawCursor::blank(Kind::Chain)
                });
            }
            Cursor::Gather {
                parts,
                begin,
                end,
                gathering,
            } => {
                let parts = slots(parts);
                open(RawCursor::gathered(*gathering, *begin, *end, &parts));
            }
        }
    }

    fn attempt(&self, peek: impl FnOnce(&mut Program) -> Result<Slot, Removed>) -> i32 {
        let mut program = Program::default();
        let opened = peek(&mut program);
        self.follow(program);
        i32::from(opened.is_ok())
    }

    fn always(&self, peek: impl FnOnce(&mut Program) -> Slot) {
        self.attempt(|program| Ok(peek(program)));
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_peek_tags(
    history: &RawHistory,
    viewer: Viewer,
    tags: Items<RawTag>,
    begin: i64,
    last: i64,
    parallel: i32,
) {
    let tags: Vec<Tag> = unsafe { tags.as_slice() }
        .iter()
        .copied()
        .map(Tag::from)
        .collect();
    let peek = Tagged {
        history: &unsafe { history.view() },
        begin: Version(begin),
        last: known(last),
        pace: match parallel {
            0 => Pace::Sequential,
            _ => Pace::Parallel,
        },
    };
    viewer.always(|program| peek.open_all(&tags, program));
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_peek_region(
    history: &RawHistory,
    viewer: Viewer,
    tag: RawTag,
    begin: i64,
    end: i64,
    region: i8,
    quorum: i32,
) -> i32 {
    let history = unsafe { history.view() };
    let stretch = Stretch {
        tag: tag.into(),
        begin: Version(begin),
        end: Version(end),
    };
    let fidelity = match quorum {
        0 => Fidelity::OneServer,
        _ => Fidelity::Quorum,
    };
    let peek = Regional::new(&history, stretch, Locality(region), fidelity);
    viewer.attempt(|program| peek.open(program))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_peek_transaction_state(
    history: &RawHistory,
    viewer: Viewer,
    begin: i64,
    region: i8,
    region_end: i64,
    discard_popped: i32,
) {
    let peek = TransactionState {
        history: &unsafe { history.view() },
        begin: Version(begin),
        region: Locality(region),
        region_end: known(region_end),
        popped: match discard_popped {
            0 => Popped::Kept,
            _ => Popped::Discardable,
        },
    };
    viewer.always(|program| peek.open(program));
}

#[repr(C)]
pub struct RawFormerTag {
    until: i64,
    tag: RawTag,
}

impl From<&RawFormerTag> for FormerTag {
    fn from(former: &RawFormerTag) -> Self {
        Self {
            until: Version(former.until),
            tag: former.tag.into(),
        }
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_peek_retagged(
    history: &RawHistory,
    viewer: Viewer,
    tag: RawTag,
    begin: i64,
    former: Items<RawFormerTag>,
) -> i32 {
    let former: Vec<FormerTag> = unsafe { former.as_slice() }
        .iter()
        .map(FormerTag::from)
        .collect();
    let peek = Retagged {
        history: &unsafe { history.view() },
        tag: tag.into(),
        begin: Version(begin),
        former: &former,
    };
    viewer.attempt(|program| peek.open(program))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_peek_for_worker(
    history: &RawHistory,
    viewer: Viewer,
    tag: RawTag,
    begin: i64,
    satellite: i32,
) {
    let peek = ForWorker {
        history: &unsafe { history.view() },
        worker: Uid(viewer.id),
        tag: tag.into(),
        begin: Version(begin),
        source: match satellite {
            0 => Source::Primary,
            _ => Source::Satellite,
        },
    };
    viewer.always(|program| peek.open(program));
}
