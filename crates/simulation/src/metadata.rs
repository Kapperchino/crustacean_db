use std::{
    collections::BTreeSet,
    ffi::{CStr, c_char},
};

use crustacean_commit_proxy::{
    change::Change,
    metadata::{Application, Occasion, Outcome, Viewer},
    outbox::{Assignment, Audience, Notice, Outbox},
    shards::{Holders, Placement},
    uid::Uid,
    world::Row,
};
use crustacean_core::{
    error::ErrorCode, interval::Interval, key::KeyRange, tag::Tag, version::Version,
};
use crustacean_exported::exported;
use crustacean_runtime::fault::Fault;

use crate::{
    memory::{Collector, Items, Span, collected, settled},
    mutation::RawMutation,
    store::Store,
    world::FlowWorld,
};

pub type EncodedTag = [u8; Tag::ENCODED_SIZE];

pub fn encoded<'a>(tags: impl IntoIterator<Item = &'a Tag>) -> Vec<EncodedTag> {
    tags.into_iter().map(|tag| tag.encoded()).collect()
}

#[repr(C)]
pub struct RawOutbox {
    opaque: [u8; 0],
}

#[repr(C)]
pub struct RawPlacement {
    opaque: [u8; 0],
}

#[repr(C)]
struct RawNotice {
    form: i32,
    event: *const c_char,
    server: Uid,
    position: usize,
    checkpoint: Items<u8>,
}

impl From<Notice<'_>> for RawNotice {
    fn from(notice: Notice) -> Self {
        let silent = Self {
            form: 0,
            event: std::ptr::null(),
            server: Uid::default(),
            position: 0,
            checkpoint: Items::from([].as_slice()),
        };
        match notice {
            Notice::Silent => silent,
            Notice::Privatized(event) => Self {
                form: 1,
                event: event.as_ptr(),
                ..silent
            },
            Notice::ServerKeys { server, position } => Self {
                form: 2,
                server,
                position,
                ..silent
            },
            Notice::Checkpoint {
                server,
                position,
                checkpoint,
            } => Self {
                form: 3,
                server,
                position,
                checkpoint: Items::from(checkpoint),
                ..silent
            },
        }
    }
}

#[repr(C)]
struct RawAssignment {
    key: Items<u8>,
    value: Items<u8>,
}

impl From<Assignment<'_>> for RawAssignment {
    fn from(assignment: Assignment) -> Self {
        Self {
            key: Items::from(assignment.key),
            value: Items::from(assignment.value),
        }
    }
}

unsafe extern "C-unwind" {
    fn crustacean_outbox_open(outbox: *mut RawOutbox);
    fn crustacean_outbox_set(
        outbox: *mut RawOutbox,
        notice: RawNotice,
        tags: Items<EncodedTag>,
        assignment: RawAssignment,
    ) -> i32;
    fn crustacean_outbox_clear(
        outbox: *mut RawOutbox,
        notice: RawNotice,
        tags: Items<EncodedTag>,
        span: Span,
    ) -> i32;
    fn crustacean_outbox_cached_range(
        outbox: *mut RawOutbox,
        tags: Items<EncodedTag>,
        begin: RawAssignment,
        end: RawAssignment,
    ) -> i32;
    fn crustacean_outbox_protocol(
        outbox: *mut RawOutbox,
        event: *const c_char,
        tags: Items<EncodedTag>,
    ) -> i32;
    fn crustacean_placement_assign(
        placement: *mut RawPlacement,
        begin: Items<u8>,
        sources: Items<Uid>,
        destinations: Items<Uid>,
    ) -> i32;
    fn crustacean_placement_merge(placement: *mut RawPlacement, span: Span);
    fn crustacean_placement_tags(
        placement: *mut RawPlacement,
        span: Span,
        tags: Collector<EncodedTag>,
    );
    fn crustacean_placement_retag(
        placement: *mut RawPlacement,
        server: Uid,
        tag: Items<EncodedTag>,
    ) -> i32;
    fn crustacean_placement_relist(
        placement: *mut RawPlacement,
        server: Uid,
        listing: Items<u8>,
    ) -> i32;
    fn crustacean_placement_forget(placement: *mut RawPlacement, server: Uid);
}

pub struct FlowOutbox(*mut RawOutbox);

impl FlowOutbox {
    pub fn new(outbox: *mut RawOutbox) -> Option<Self> {
        (!outbox.is_null()).then_some(Self(outbox))
    }
}

impl Outbox for FlowOutbox {
    fn open(&mut self) {
        unsafe { crustacean_outbox_open(self.0) };
    }

    fn send(
        &mut self,
        notice: Notice,
        audience: &Audience,
        change: Change,
    ) -> Result<(), ErrorCode> {
        let tags = encoded(audience);
        let tags = Items::from(tags.as_slice());
        let notice = RawNotice::from(notice);
        settled(match change {
            Change::Set { key, value } => unsafe {
                crustacean_outbox_set(self.0, notice, tags, Assignment { key, value }.into())
            },
            Change::Clear(interval) => unsafe {
                crustacean_outbox_clear(self.0, notice, tags, Span::from(interval))
            },
            Change::InvertedClear { .. }
            | Change::Update { .. }
            | Change::StampKey { .. }
            | Change::Other { .. } => {
                Fault::violated("only sets and clears are sent to storage servers")
                    .code
                    .0
            }
        })
    }

    fn send_cached_range(
        &mut self,
        audience: &Audience,
        begin: Assignment,
        end: Assignment,
    ) -> Result<(), ErrorCode> {
        let tags = encoded(audience);
        let tags = Items::from(tags.as_slice());
        settled(unsafe { crustacean_outbox_cached_range(self.0, tags, begin.into(), end.into()) })
    }

    fn send_protocol(&mut self, kind: &'static CStr, audience: &Audience) -> Result<(), ErrorCode> {
        let tags = encoded(audience);
        let tags = Items::from(tags.as_slice());
        settled(unsafe { crustacean_outbox_protocol(self.0, kind.as_ptr(), tags) })
    }
}

struct ForeignPlacement(*mut RawPlacement);

pub unsafe fn restore_on_resolver(
    store: *const Store,
    id: [u64; 2],
    placement: *mut RawPlacement,
    rows: &[Row],
) -> Result<(), Fault> {
    let mutations: Vec<_> = rows
        .iter()
        .map(|row| RawMutation::set(&row.key, &row.value))
        .collect();
    let world = unsafe { FlowWorld::applying(store, id, &Items::from(mutations.as_slice())) };
    let changes = rows.iter().map(|row| Change::Set {
        key: &row.key,
        value: &row.value,
    });
    let mut placement = ForeignPlacement(placement);
    Application::new(
        &world,
        Occasion::Recovery,
        Viewer::Resolver(&mut placement),
        None,
    )
    .apply(changes)
    .map(drop)
    .map_err(Fault::genuine)
}

impl Placement for ForeignPlacement {
    fn assign(&mut self, begin: &[u8], holders: Holders) -> Result<(), ErrorCode> {
        settled(unsafe {
            crustacean_placement_assign(
                self.0,
                Items::from(begin),
                Items::from(holders.sources.as_slice()),
                Items::from(holders.destinations.as_slice()),
            )
        })
    }

    fn merge(&mut self, range: &KeyRange) {
        unsafe { crustacean_placement_merge(self.0, Span::from(Interval::from(range))) };
    }

    fn tags_within(&self, interval: Interval) -> BTreeSet<Tag> {
        let tags: Vec<Tag> = collected(|tags| unsafe {
            crustacean_placement_tags(self.0, Span::from(interval), tags)
        });
        tags.into_iter().collect()
    }

    fn retag(&mut self, server: Uid, tag: Tag) -> Result<(), ErrorCode> {
        let tag = [tag.encoded()];
        settled(unsafe { crustacean_placement_retag(self.0, server, Items::from(tag.as_slice())) })
    }

    fn relist(&mut self, server: Uid, listing: &[u8]) -> Result<(), ErrorCode> {
        settled(unsafe { crustacean_placement_relist(self.0, server, Items::from(listing)) })
    }

    fn forget(&mut self, server: Uid) {
        unsafe { crustacean_placement_forget(self.0, server) };
    }
}

#[repr(C)]
pub struct RawOccasion {
    recovering: i32,
    retiring_at: i64,
}

impl From<RawOccasion> for Occasion {
    fn from(raw: RawOccasion) -> Self {
        match raw.recovering {
            0 => Self::Commit {
                retiring_at: Some(Version(raw.retiring_at)).filter(|version| version.0 != 0),
            },
            _ => Self::Recovery,
        }
    }
}

#[repr(C)]
pub struct Applied {
    error: i32,
    reconfigured: i32,
}

impl From<Result<Outcome, ErrorCode>> for Applied {
    fn from(outcome: Result<Outcome, ErrorCode>) -> Self {
        let (error, reconfigured) = match outcome {
            Ok(Outcome::Applied) => (ErrorCode::SUCCESS, 0),
            Ok(Outcome::Reconfigured) => (ErrorCode::SUCCESS, 1),
            Err(error) => (error, 0),
        };
        Self {
            error: error.0,
            reconfigured,
        }
    }
}

#[repr(C)]
pub struct Batch {
    store: *const Store,
    id: [u64; 2],
    mutations: Items<RawMutation>,
    occasion: RawOccasion,
    outbox: *mut RawOutbox,
}

impl Batch {
    pub unsafe fn apply(self, viewer: Viewer<FlowWorld>) -> Applied {
        let world = unsafe { FlowWorld::applying(self.store, self.id, &self.mutations) };
        let mut outbox = FlowOutbox::new(self.outbox);
        let outbox = outbox.as_mut().map(|outbox| -> &mut dyn Outbox { outbox });
        let changes = unsafe { self.mutations.as_slice() }
            .iter()
            .map(|mutation| unsafe { mutation.as_change() });
        let application = Application::new(&world, self.occasion.into(), viewer, outbox);
        application.apply(changes).into()
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_metadata_apply_on_master(batch: Batch) -> Applied {
    unsafe { batch.apply(Viewer::Master) }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_metadata_apply_on_resolver(
    batch: Batch,
    placement: *mut RawPlacement,
) -> Applied {
    unsafe { batch.apply(Viewer::Resolver(&mut ForeignPlacement(placement))) }
}
