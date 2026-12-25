use crustacean_exported::exported;
use std::{
    ffi::c_void,
    fmt::{Display, Formatter},
    ptr::NonNull,
    rc::Rc,
};

use crustacean_core::{
    tag::{Locality, Tag},
    version::Version,
};
use crustacean_log_cursor::{
    buffered::{BufferedCursor, Intake, PoppedData, Sources},
    cursor::Shared,
    epochs::{Epoch, EpochCursor},
    message::Page,
    network::{
        Address, Door, Eagerness, Emptiness, Health, Identity, LogServer, Request, Settings,
        Signal, SmallReplies, Stream, Transport, Turn,
    },
    position::LogVersion,
    reader::{Known, Protocol, Reply, Spill},
    replicas::{Arrangement, Fleet, Policy, ReplicaCursor, Team},
    server::{Manner, ServerCursor, Stretch},
};
use crustacean_runtime::{fault::Fault, host::Operation, priority::Priority};
use futures::{FutureExt, TryFutureExt};

use crate::{
    flow::{Outcome, RawCompletion, RawOperation, Text, finished},
    host::FlowHost,
    memory::Items,
};

type RawLog = c_void;
type RawPage = c_void;
type RawSignal = c_void;
type RawAddress = c_void;
type RawStream = c_void;
type RawLogSet = c_void;

pub type Handle = Shared<FlowPage>;

#[derive(Clone, Copy)]
#[repr(C)]
pub struct RawRequest {
    begin: i64,
    cursor: [u64; 2],
    sequence: i32,
    sequenced: i32,
    answer_when_empty: i32,
    only_spilled: i32,
    tag: RawTag,
}

#[repr(C)]
pub struct RawReply {
    contents: Items<u8>,
    begin: i64,
    end: i64,
    popped: i64,
    latest: i64,
    committed: i64,
    has_begin: i32,
    has_popped: i32,
    only_spilled: i32,
}

impl From<&Reply<Vec<u8>>> for RawReply {
    fn from(reply: &Reply<Vec<u8>>) -> Self {
        Self {
            contents: Items::from(reply.page.as_slice()),
            begin: reply.begin.map_or(0, |begin| begin.0),
            end: reply.end.0,
            popped: reply.popped.map_or(0, |popped| popped.0),
            latest: reply.known.latest.0,
            committed: reply.known.committed.0,
            has_begin: i32::from(reply.begin.is_some()),
            has_popped: i32::from(reply.popped.is_some()),
            only_spilled: match reply.spill {
                Spill::Partial => 0,
                Spill::Only => 1,
            },
        }
    }
}

unsafe extern "C-unwind" {
    fn crustacean_page_create() -> *mut RawPage;
    fn crustacean_page_compose(contents: Items<u8>) -> *mut RawPage;
    fn crustacean_page_retain(page: *mut RawPage);
    fn crustacean_page_release(page: *mut RawPage);
    fn crustacean_page_reply(page: *mut RawPage) -> RawReply;
    fn crustacean_log_retain(log: *mut RawLog);
    fn crustacean_log_release(log: *mut RawLog);
    fn crustacean_log_identity(log: *mut RawLog, identity: &mut [u64; 2]) -> i32;
    fn crustacean_log_change(log: *mut RawLog) -> *mut RawSignal;
    fn crustacean_log_address(log: *mut RawLog, streams: i32) -> Outcome;
    fn crustacean_log_request(
        log: *mut RawLog,
        request: RawRequest,
        priority: i32,
        landing: *mut RawPage,
    ) -> *mut RawOperation;
    fn crustacean_log_stream(log: *mut RawLog, request: RawRequest) -> Outcome;
    fn crustacean_log_available(log: *mut RawLog, streams: i32) -> i32;
    fn crustacean_log_becomes(log: *mut RawLog, streams: i32, failed: i32) -> *mut RawOperation;
    fn crustacean_signal_wait(signal: *mut RawSignal) -> *mut RawOperation;
    fn crustacean_reader_signal_drop(signal: *mut RawSignal);
    fn crustacean_address_text(address: *mut RawAddress) -> *mut c_void;
    fn crustacean_address_reset(address: *mut RawAddress);
    fn crustacean_address_drop(address: *mut RawAddress);
    fn crustacean_stream_next(stream: *mut RawStream, landing: *mut RawPage) -> *mut RawOperation;
    fn crustacean_stream_drop(stream: *mut RawStream);
    fn crustacean_log_set_retain(set: *mut RawLogSet);
    fn crustacean_log_set_release(set: *mut RawLogSet);
    fn crustacean_log_set_satisfied(set: *mut RawLogSet, servers: Items<usize>) -> i32;
}

struct Hold(NonNull<RawPage>);

impl Hold {
    unsafe fn on(raw: *mut RawPage) -> Self {
        Self(NonNull::new(raw).expect("pages are allocated"))
    }

    fn reply(&self) -> RawReply {
        unsafe { crustacean_page_reply(self.0.as_ptr()) }
    }

    fn into_page(self) -> FlowPage {
        let reply = self.reply();
        let contents = NonNull::from(unsafe { reply.contents.as_slice() });
        FlowPage {
            hold: self,
            contents,
        }
    }
}

impl Clone for Hold {
    fn clone(&self) -> Self {
        unsafe { crustacean_page_retain(self.0.as_ptr()) };
        Self(self.0)
    }
}

impl Drop for Hold {
    fn drop(&mut self) {
        unsafe { crustacean_page_release(self.0.as_ptr()) };
    }
}

#[derive(Clone)]
pub struct FlowPage {
    hold: Hold,
    contents: NonNull<[u8]>,
}

impl FlowPage {
    fn land(request: impl FnOnce(*mut RawPage) -> *mut RawOperation) -> Operation<Reply<FlowPage>> {
        let landing = unsafe { Hold::on(crustacean_page_create()) };
        let operation = request(landing.0.as_ptr());
        finished(operation)
            .map_ok(move |()| Self::received(landing))
            .boxed_local()
    }

    fn received(landing: Hold) -> Reply<Self> {
        let raw = landing.reply();
        Reply {
            page: landing.into_page(),
            begin: (raw.has_begin != 0).then_some(Version(raw.begin)),
            end: Version(raw.end),
            popped: (raw.has_popped != 0).then_some(Version(raw.popped)),
            known: Known {
                latest: Version(raw.latest),
                committed: Version(raw.committed),
            },
            spill: match raw.only_spilled {
                0 => Spill::Partial,
                _ => Spill::Only,
            },
        }
    }
}

impl Page for FlowPage {
    fn compose(contents: &[u8]) -> Self {
        unsafe { Hold::on(crustacean_page_compose(Items::from(contents))) }.into_page()
    }

    fn bytes(&self) -> &[u8] {
        unsafe { self.contents.as_ref() }
    }
}

pub struct FlowSignal(*mut RawSignal);

impl FlowSignal {
    pub fn on(signal: *mut RawSignal) -> Self {
        Self(signal)
    }
}

impl Signal for FlowSignal {
    fn wait(&self) -> Operation<()> {
        finished(unsafe { crustacean_signal_wait(self.0) })
    }
}

impl Drop for FlowSignal {
    fn drop(&mut self) {
        unsafe { crustacean_reader_signal_drop(self.0) };
    }
}

pub struct FlowAddress(*mut RawAddress);

impl FlowAddress {
    pub unsafe fn owning(address: *mut RawAddress) -> Self {
        Self(address)
    }
}

impl Display for FlowAddress {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        let text = Text::received(unsafe { crustacean_address_text(self.0) });
        formatter.write_str(&String::from_utf8_lossy(&text.to_vec()))
    }
}

impl Address for FlowAddress {
    fn reset_connection(&self) {
        unsafe { crustacean_address_reset(self.0) };
    }
}

impl Drop for FlowAddress {
    fn drop(&mut self) {
        unsafe { crustacean_address_drop(self.0) };
    }
}

pub struct FlowStream(*mut RawStream);

impl Stream<FlowPage> for FlowStream {
    fn next(&self) -> Operation<Reply<FlowPage>> {
        FlowPage::land(|landing| unsafe { crustacean_stream_next(self.0, landing) })
    }
}

impl Drop for FlowStream {
    fn drop(&mut self) {
        unsafe { crustacean_stream_drop(self.0) };
    }
}

pub struct FlowLog(*mut RawLog);

impl FlowLog {
    unsafe fn sharing(log: *mut RawLog) -> Self {
        unsafe { crustacean_log_retain(log) };
        Self(log)
    }
}

impl Clone for FlowLog {
    fn clone(&self) -> Self {
        unsafe { Self::sharing(self.0) }
    }
}

impl Drop for FlowLog {
    fn drop(&mut self) {
        unsafe { crustacean_log_release(self.0) };
    }
}

fn raw_door(door: Door) -> i32 {
    match door {
        Door::Requests => 0,
        Door::Streams => 1,
    }
}

impl LogServer for FlowLog {
    type Page = FlowPage;
    type Signal = FlowSignal;
    type Stream = FlowStream;
    type Address = FlowAddress;

    fn identity(&self) -> Option<Identity> {
        let mut identity = Identity::default();
        let present = unsafe { crustacean_log_identity(self.0, &mut identity.0) };
        (present != 0).then_some(identity)
    }

    fn next_change(&self) -> FlowSignal {
        FlowSignal(unsafe { crustacean_log_change(self.0) })
    }

    fn address(&self, door: Door) -> Result<FlowAddress, Fault> {
        let address = unsafe { crustacean_log_address(self.0, raw_door(door)) }.result()?;
        Ok(FlowAddress(address as *mut RawAddress))
    }

    fn request(&self, request: Request, priority: Priority) -> Operation<Reply<FlowPage>> {
        FlowPage::land(|landing| unsafe {
            crustacean_log_request(self.0, RawRequest::from(request), priority.0, landing)
        })
    }

    fn open_stream(&self, request: Request) -> Result<FlowStream, Fault> {
        let request = RawRequest::from(request);
        let stream = unsafe { crustacean_log_stream(self.0, request) }.result()?;
        Ok(FlowStream(stream as *mut RawStream))
    }

    fn health(&self, door: Door) -> Health {
        match unsafe { crustacean_log_available(self.0, raw_door(door)) } {
            0 => Health::Failed,
            _ => Health::Available,
        }
    }

    fn becomes(&self, door: Door, health: Health) -> Operation<()> {
        let failed = match health {
            Health::Available => 0,
            Health::Failed => 1,
        };
        finished(unsafe { crustacean_log_becomes(self.0, raw_door(door), failed) })
    }
}

struct FlowPolicy(*mut RawLogSet);

impl FlowPolicy {
    unsafe fn sharing(set: *mut RawLogSet) -> Rc<dyn Policy> {
        unsafe { crustacean_log_set_retain(set) };
        Rc::new(Self(set))
    }
}

impl Policy for FlowPolicy {
    fn is_satisfied_by(&self, servers: &[usize]) -> bool {
        unsafe { crustacean_log_set_satisfied(self.0, Items::from(servers)) != 0 }
    }
}

impl Drop for FlowPolicy {
    fn drop(&mut self) {
        unsafe { crustacean_log_set_release(self.0) };
    }
}

#[derive(Clone, Copy)]
#[repr(C)]
pub struct RawTag {
    locality: i32,
    id: i32,
}

impl RawTag {
    pub fn decoded(self) -> Tag {
        Tag {
            locality: Locality(self.locality as i8),
            id: self.id as u16,
        }
    }
}

impl From<Tag> for RawTag {
    fn from(tag: Tag) -> Self {
        Self {
            locality: i32::from(tag.locality.0),
            id: i32::from(tag.id),
        }
    }
}

impl RawRequest {
    pub fn decoded(self) -> Request {
        Request {
            begin: Version(self.begin),
            tag: self.tag.decoded(),
            emptiness: match self.answer_when_empty {
                0 => Emptiness::Awaited,
                _ => Emptiness::Reported,
            },
            spill: match self.only_spilled {
                0 => Spill::Partial,
                _ => Spill::Only,
            },
            turn: (self.sequenced != 0).then_some(Turn {
                cursor: Identity(self.cursor),
                sequence: self.sequence,
            }),
        }
    }
}

impl From<Request> for RawRequest {
    fn from(request: Request) -> Self {
        let turn = request.turn;
        Self {
            begin: request.begin.0,
            cursor: turn.map_or([0; 2], |turn| turn.cursor.0),
            sequence: turn.map_or(0, |turn| turn.sequence),
            sequenced: i32::from(turn.is_some()),
            answer_when_empty: match request.emptiness {
                Emptiness::Awaited => 0,
                Emptiness::Reported => 1,
            },
            only_spilled: match request.spill {
                Spill::Partial => 0,
                Spill::Only => 1,
            },
            tag: RawTag::from(request.tag),
        }
    }
}

#[repr(C)]
pub struct RawSettings {
    tracker_expiration: f64,
    reset_interval: f64,
    longest_latency: f64,
    stats_interval: f64,
    slow_replies: f64,
    slow_ratio: f64,
    gathering_delay: f64,
    parallel_requests: i32,
    full_reply_bytes: i32,
    outstanding_messages: i32,
    prefetched_epochs: i32,
    streaming: i32,
    count_small_replies: i32,
}

impl RawSettings {
    fn decoded(&self) -> Settings {
        Settings {
            transport: match self.streaming {
                0 => Transport::Requests,
                _ => Transport::Streams,
            },
            parallel_requests: self.parallel_requests as usize,
            tracker_expiration: self.tracker_expiration,
            reset_interval: self.reset_interval,
            longest_latency: self.longest_latency,
            full_reply_bytes: self.full_reply_bytes as usize,
            small_replies: match self.count_small_replies {
                0 => SmallReplies::Ignored,
                _ => SmallReplies::Counted,
            },
            stats_interval: self.stats_interval,
            slow_replies: self.slow_replies,
            slow_ratio: self.slow_ratio,
            outstanding_messages: self.outstanding_messages as usize,
            gathering_delay: self.gathering_delay,
            prefetched_epochs: self.prefetched_epochs as usize,
        }
    }
}

#[derive(Clone, Copy)]
#[repr(C)]
pub struct RawStretch {
    begin: i64,
    end: i64,
    tag: RawTag,
    answer_when_empty: i32,
    parallel: i32,
}

impl RawStretch {
    fn decoded(self) -> Stretch {
        Stretch {
            tag: self.tag.decoded(),
            begin: Version(self.begin),
            end: Version(self.end),
        }
    }
}

impl RawStretch {
    fn eagerness(self) -> Eagerness {
        match self.parallel {
            0 => Eagerness::OnDemand,
            _ => Eagerness::Parallel,
        }
    }

    fn manner(self) -> Manner {
        Manner {
            emptiness: match self.answer_when_empty {
                0 => Emptiness::Awaited,
                _ => Emptiness::Reported,
            },
            eagerness: self.eagerness(),
        }
    }
}

#[repr(C)]
pub struct RawTeam {
    servers: Items<*mut RawLog>,
    policy: *mut RawLogSet,
    read_quorum: i32,
    replication: i32,
}

impl RawTeam {
    unsafe fn team(&self) -> Team<FlowLog> {
        Team {
            servers: unsafe { shared_logs(&self.servers) },
            read_quorum: self.read_quorum as usize,
            replication: self.replication as usize,
            policy: (!self.policy.is_null()).then(|| unsafe { FlowPolicy::sharing(self.policy) }),
        }
    }
}

#[repr(C)]
pub struct RawFleet {
    teams: Items<RawTeam>,
    home: i32,
    favourite: i32,
    layered: i32,
}

impl RawFleet {
    unsafe fn fleet(&self) -> Fleet<FlowLog> {
        Fleet {
            teams: unsafe { self.teams.as_slice() }
                .iter()
                .map(|team| unsafe { team.team() })
                .collect(),
            home: self.home as usize,
            favourite: usize::try_from(self.favourite).ok(),
            arrangement: match self.layered {
                0 => Arrangement::Flat,
                _ => Arrangement::Layered,
            },
        }
    }
}

unsafe fn shared_logs(logs: &Items<*mut RawLog>) -> Vec<FlowLog> {
    unsafe { logs.as_slice() }
        .iter()
        .map(|log| unsafe { FlowLog::sharing(*log) })
        .collect()
}

unsafe fn shared_cursors(cursors: &Items<*const Handle>) -> Vec<Handle> {
    unsafe { cursors.as_slice() }
        .iter()
        .map(|cursor| unsafe { &**cursor }.clone())
        .collect()
}

const NETWORK: FlowHost = FlowHost { id: [0; 2] };

fn handed_over(cursor: Handle) -> *mut Handle {
    Box::into_raw(Box::new(cursor))
}

#[derive(Clone, Copy)]
#[repr(C)]
pub struct RawLogVersion {
    version: i64,
    sub: u32,
    has_message: i32,
}

impl RawLogVersion {
    fn decoded(self) -> LogVersion {
        LogVersion {
            version: Version(self.version),
            sub: self.sub,
        }
    }
}

#[repr(C)]
pub struct RawIntake {
    begin: i64,
    end: i64,
    split: i32,
    discard_popped: i32,
}

impl RawIntake {
    fn decoded(&self) -> Intake {
        Intake {
            span: Version(self.begin)..Version(self.end),
            sources: match self.split {
                0 => Sources::Overlapping,
                _ => Sources::Split,
            },
            popped_data: match self.discard_popped {
                0 => PoppedData::Kept,
                _ => PoppedData::Discarded,
            },
        }
    }
}

#[repr(C)]
pub struct RawMessage {
    page: *mut RawPage,
    start: usize,
    header: usize,
    length: usize,
}

#[repr(C)]
pub struct RawKnown {
    latest: i64,
    committed: i64,
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_cursor_of_server(
    settings: &RawSettings,
    log: *mut RawLog,
    stretch: RawStretch,
) -> *mut Handle {
    handed_over(ServerCursor::new(
        NETWORK,
        unsafe { FlowLog::sharing(log) },
        Rc::new(settings.decoded()),
        stretch.decoded(),
        stretch.manner(),
    ))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_cursor_of_replicas(
    settings: &RawSettings,
    fleet: &RawFleet,
    stretch: RawStretch,
) -> *mut Handle {
    handed_over(ReplicaCursor::open(
        NETWORK,
        &Rc::new(settings.decoded()),
        unsafe { fleet.fleet() },
        stretch.decoded(),
        stretch.eagerness(),
    ))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_cursor_of_epochs(
    settings: &RawSettings,
    cursors: Items<*const Handle>,
    ends: Items<RawLogVersion>,
) -> *mut Handle {
    let mut cursors = unsafe { shared_cursors(&cursors) };
    let ends = unsafe { ends.as_slice() };
    let earlier = cursors.split_off(1);
    let unpaired = ends.len() - earlier.len();
    let earlier = earlier
        .into_iter()
        .zip(&ends[unpaired..])
        .map(|(cursor, end)| Epoch {
            cursor,
            end: end.decoded(),
        })
        .collect();
    let latest = cursors.remove(0);
    let prefetched = settings.decoded().prefetched_epochs;
    handed_over(EpochCursor::new(latest, earlier, prefetched))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_cursor_of_servers(
    settings: &RawSettings,
    logs: Items<*mut RawLog>,
    stretch: RawStretch,
) -> *mut Handle {
    handed_over(BufferedCursor::over_servers(
        NETWORK,
        Rc::new(settings.decoded()),
        unsafe { shared_logs(&logs) },
        stretch.decoded(),
        stretch.eagerness(),
    ))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_cursor_of_cursors(
    settings: &RawSettings,
    cursors: Items<*const Handle>,
    intake: &RawIntake,
) -> *mut Handle {
    handed_over(BufferedCursor::over_cursors(
        NETWORK,
        Rc::new(settings.decoded()),
        unsafe { shared_cursors(&cursors) },
        intake.decoded(),
    ))
}

#[exported]
pub extern "C-unwind" fn crustacean_cursor_share(cursor: &Handle) -> *mut Handle {
    handed_over(cursor.clone())
}

#[exported]
pub extern "C-unwind" fn crustacean_cursor_snapshot(cursor: &Handle) -> *mut Handle {
    handed_over(cursor.snapshot())
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_cursor_close(cursor: *mut Handle) {
    drop(unsafe { Box::from_raw(cursor) });
}

#[exported]
pub extern "C-unwind" fn crustacean_cursor_position(cursor: &Handle) -> RawLogVersion {
    let position = cursor.position();
    let version = position.version();
    RawLogVersion {
        version: version.version.0,
        sub: version.sub,
        has_message: i32::from(position.has_message()),
    }
}

#[exported]
pub extern "C-unwind" fn crustacean_cursor_message(cursor: &Handle) -> RawMessage {
    let message = cursor.message().expect("the cursor has a message");
    let frame = message.frame();
    RawMessage {
        page: message.page().hold.0.as_ptr(),
        start: frame.start,
        header: frame.header,
        length: frame.length,
    }
}

#[exported]
pub extern "C-unwind" fn crustacean_cursor_protocol(cursor: &Handle) -> u64 {
    cursor.protocol().0
}

#[exported]
pub extern "C-unwind" fn crustacean_cursor_set_protocol(cursor: &Handle, protocol: u64) {
    cursor.set_protocol(Protocol(protocol));
}

#[exported]
pub extern "C-unwind" fn crustacean_cursor_advance(cursor: &Handle) {
    cursor.advance();
}

#[exported]
pub extern "C-unwind" fn crustacean_cursor_advance_to(cursor: &Handle, target: RawLogVersion) {
    cursor.advance_to(target.decoded());
}

#[exported]
pub extern "C-unwind" fn crustacean_reader_more(
    cursor: &Handle,
    priority: i32,
    completion: RawCompletion,
) -> u64 {
    completion.run(cursor.more(Priority(priority)))
}

#[exported]
pub extern "C-unwind" fn crustacean_cursor_failure(
    cursor: &Handle,
    completion: RawCompletion,
) -> u64 {
    completion.run(cursor.failure())
}

#[exported]
pub extern "C-unwind" fn crustacean_cursor_active(cursor: &Handle) -> i32 {
    i32::from(cursor.is_active())
}

#[exported]
pub extern "C-unwind" fn crustacean_cursor_exhausted(cursor: &Handle) -> i32 {
    i32::from(cursor.is_exhausted())
}

#[exported]
pub extern "C-unwind" fn crustacean_reader_popped(cursor: &Handle) -> i64 {
    cursor.popped().0
}

#[exported]
pub extern "C-unwind" fn crustacean_cursor_known(cursor: &Handle) -> RawKnown {
    let known = cursor.known();
    RawKnown {
        latest: known.latest.0,
        committed: known.committed.0,
    }
}

fn hand_out(server: Option<Identity>, identity: &mut [u64; 2]) -> i32 {
    *identity = server.unwrap_or_default().0;
    i32::from(server.is_some())
}

#[exported]
pub extern "C-unwind" fn crustacean_cursor_preferred_server(
    cursor: &Handle,
    identity: &mut [u64; 2],
) -> i32 {
    hand_out(cursor.preferred_server(), identity)
}

#[exported]
pub extern "C-unwind" fn crustacean_cursor_current_server(
    cursor: &Handle,
    identity: &mut [u64; 2],
) -> i32 {
    hand_out(cursor.current_server(), identity)
}
