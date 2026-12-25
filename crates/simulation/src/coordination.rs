use std::{ffi::c_void, ops::Range, rc::Rc};

use bytes::Bytes;
use crustacean_coordination::{
    ask::Ask,
    chamber::{Admission, Call, Chamber, ChamberSettings},
    codec::Coded,
    election::{ElectionRequest, Inquiry, Lookup, Visit},
    identity::Identity,
    leader::Leader,
    nomination::Tempo,
    office::{Audience, Bulletin, Departure, Office, Visitor},
    registry::{RegisterRequest, Registry},
    renaming::Renaming,
    seat::SeatSettings,
    store::{Presence, Row, Store},
};
use crustacean_exported::exported;
use crustacean_runtime::{fault::Fault, host::Operation};
use futures::{FutureExt, TryFutureExt, future::ready};

use crate::{
    flow::{Outcome, RawCompletion, RawOperation, Text, fetched, finished, sought},
    host::FlowHost,
    identity::RawIdentity,
    memory::{Items, Span},
    message::{FlowReply, Listener, Message, RawReply, in_order},
};

pub const NOBODY: FlowHost = FlowHost { id: [0, 0] };

#[repr(C)]
pub struct RawShelf {
    opaque: [u8; 0],
}

#[repr(C)]
pub struct RawOffice {
    opaque: [u8; 0],
}

#[repr(C)]
struct RawAudience {
    opaque: [u8; 0],
}

#[repr(C)]
struct RawContacts {
    opaque: [u8; 0],
}

#[repr(C)]
struct RawPursuit {
    opaque: [u8; 0],
}

#[repr(C)]
struct RawBulletin {
    id: RawIdentity,
    redirection: i32,
}

impl From<RawBulletin> for Bulletin {
    fn from(bulletin: RawBulletin) -> Self {
        let id = Identity::from(bulletin.id);
        match (id.is_known(), bulletin.redirection) {
            (false, _) => Self::Unwritten,
            (true, 0) => Self::Current(id),
            (true, _) => Self::Redirection,
        }
    }
}

unsafe extern "C-unwind" {
    fn crustacean_shelf_exists(shelf: *mut RawShelf) -> i32;
    fn crustacean_shelf_read(shelf: *mut RawShelf, key: Items<u8>) -> *mut RawOperation;
    fn crustacean_shelf_scan(shelf: *mut RawShelf, range: Span) -> *mut RawOperation;
    fn crustacean_shelf_set(shelf: *mut RawShelf, key: Items<u8>, value: Items<u8>) -> Outcome;
    fn crustacean_shelf_clear(shelf: *mut RawShelf, key: Items<u8>) -> Outcome;
    fn crustacean_shelf_clear_range(shelf: *mut RawShelf, range: Span) -> Outcome;
    fn crustacean_shelf_commit(shelf: *mut RawShelf) -> *mut RawOperation;
    fn crustacean_shelf_failure(shelf: *mut RawShelf) -> *mut RawOperation;

    fn crustacean_fresh_identity() -> RawIdentity;
    fn crustacean_connection_normalize(connection: Items<u8>) -> Outcome;
    fn crustacean_office_drop(office: *mut RawOffice);
    fn crustacean_office_connection(office: *mut RawOffice) -> *mut c_void;
    fn crustacean_office_cluster_name(office: *mut RawOffice) -> *mut c_void;
    fn crustacean_office_cluster_key(office: *mut RawOffice) -> *mut c_void;
    fn crustacean_office_take_role(office: *mut RawOffice);
    fn crustacean_office_keep_role(office: *mut RawOffice) -> *mut RawOperation;
    fn crustacean_office_leave_role(office: *mut RawOffice, outcome: Outcome);

    fn crustacean_audience_open() -> *mut RawAudience;
    fn crustacean_audience_drop(audience: *mut RawAudience);
    fn crustacean_audience_pursue(
        audience: *mut RawAudience,
        contacts: *mut RawContacts,
    ) -> *mut RawPursuit;
    fn crustacean_audience_admit(audience: *mut RawAudience, visitor: *mut RawReply);
    fn crustacean_audience_dismiss(audience: *mut RawAudience, visitor: *mut RawReply);
    fn crustacean_audience_inform(audience: *mut RawAudience, visitor: *mut RawReply);
    fn crustacean_audience_bulletin(audience: *mut RawAudience) -> RawBulletin;
    fn crustacean_audience_next_bulletin(audience: *mut RawAudience) -> *mut RawOperation;
    fn crustacean_audience_redirect(
        audience: *mut RawAudience,
        bulletin: RawIdentity,
        connection: Items<u8>,
    );
    fn crustacean_audience_leader(audience: *mut RawAudience) -> *mut c_void;
    fn crustacean_audience_next_leader(audience: *mut RawAudience) -> *mut RawOperation;
    fn crustacean_pursuit_drop(pursuit: *mut RawPursuit);
    fn crustacean_contacts_of(guest: *mut RawReply) -> *mut RawContacts;
    fn crustacean_contacts_coordinators(contacts: *mut RawContacts) -> *mut c_void;
    fn crustacean_contacts_drop(contacts: *mut RawContacts);
    fn crustacean_visitor_redirect(
        visitor: *mut RawReply,
        bulletin: RawIdentity,
        connection: Items<u8>,
    );
}

pub fn fresh_identity() -> Identity {
    unsafe { crustacean_fresh_identity() }.into()
}

pub fn normalized(connection: &Bytes) -> Result<Bytes, Fault> {
    let connection = Items::from(connection.as_ref());
    unsafe { crustacean_connection_normalize(connection) }
        .result()
        .map(|text| Text::received(text as *mut c_void).to_vec().into())
}

pub struct Shelf(pub *mut RawShelf);

impl Store for Shelf {
    fn presence(&self) -> Presence {
        match unsafe { crustacean_shelf_exists(self.0) } {
            0 => Presence::Absent,
            _ => Presence::Present,
        }
    }

    fn read(&self, key: &Bytes) -> Operation<Option<Bytes>> {
        sought(unsafe { crustacean_shelf_read(self.0, Items::from(key.as_ref())) })
            .map_ok(|value| value.map(Bytes::from))
            .boxed_local()
    }

    fn scan(&self, range: Range<Bytes>) -> Operation<Vec<Row>> {
        fetched(unsafe { crustacean_shelf_scan(self.0, Span::from(&range)) })
            .and_then(|rows| ready(Vec::decoded(rows.into())))
            .boxed_local()
    }

    fn set(&self, key: &Bytes, value: &Bytes) -> Result<(), Fault> {
        let (key, value) = (Items::from(key.as_ref()), Items::from(value.as_ref()));
        unsafe { crustacean_shelf_set(self.0, key, value) }.finished()
    }

    fn clear(&self, key: &Bytes) -> Result<(), Fault> {
        unsafe { crustacean_shelf_clear(self.0, Items::from(key.as_ref())) }.finished()
    }

    fn commit(&self) -> Operation<()> {
        finished(unsafe { crustacean_shelf_commit(self.0) })
    }

    fn clear_range(&self, range: Range<Bytes>) -> Result<(), Fault> {
        unsafe { crustacean_shelf_clear_range(self.0, Span::from(&range)) }.finished()
    }

    fn failure(&self) -> Operation<()> {
        finished(unsafe { crustacean_shelf_failure(self.0) })
    }
}

pub struct Contacts(*mut RawContacts);

impl Drop for Contacts {
    fn drop(&mut self) {
        unsafe { crustacean_contacts_drop(self.0) };
    }
}

pub struct Pursuit(*mut RawPursuit);

impl Drop for Pursuit {
    fn drop(&mut self) {
        unsafe { crustacean_pursuit_drop(self.0) };
    }
}

pub struct FlowVisitor(FlowReply);

impl Visitor for FlowVisitor {
    fn redirect(self, bulletin: Identity, connection: &Bytes) {
        let connection = Items::from(connection.as_ref());
        unsafe { crustacean_visitor_redirect(self.0.0, bulletin.into(), connection) };
    }

    fn refuse(self, fault: Fault) {
        self.0.fail(fault);
    }
}

pub struct FlowAudience(*mut RawAudience);

impl Drop for FlowAudience {
    fn drop(&mut self) {
        unsafe { crustacean_audience_drop(self.0) };
    }
}

impl Audience for FlowAudience {
    type Visitor = FlowVisitor;
    type Contacts = Contacts;
    type Pursuit = Pursuit;

    fn pursue(&self, contacts: &Contacts) -> Pursuit {
        Pursuit(unsafe { crustacean_audience_pursue(self.0, contacts.0) })
    }

    fn admit(&self, visitor: &FlowVisitor) {
        unsafe { crustacean_audience_admit(self.0, visitor.0.0) };
    }

    fn dismiss(&self, visitor: &FlowVisitor) {
        unsafe { crustacean_audience_dismiss(self.0, visitor.0.0) };
    }

    fn inform(&self, visitor: FlowVisitor) {
        unsafe { crustacean_audience_inform(self.0, visitor.0.0) };
    }

    fn bulletin(&self) -> Bulletin {
        unsafe { crustacean_audience_bulletin(self.0) }.into()
    }

    fn next_bulletin(&self) -> Operation<()> {
        finished(unsafe { crustacean_audience_next_bulletin(self.0) })
    }

    fn redirect(&self, bulletin: Identity, connection: &Bytes) {
        let connection = Items::from(connection.as_ref());
        unsafe { crustacean_audience_redirect(self.0, bulletin.into(), connection) };
    }

    fn leader(&self) -> Option<Leader> {
        let text = Text::received(unsafe { crustacean_audience_leader(self.0) });
        Option::decoded(text.to_vec().into()).expect("a leader is encoded in full")
    }

    fn next_leader(&self) -> Operation<()> {
        finished(unsafe { crustacean_audience_next_leader(self.0) })
    }
}

struct Record(*mut RawOffice);

impl Drop for Record {
    fn drop(&mut self) {
        unsafe { crustacean_office_drop(self.0) };
    }
}

#[derive(Clone)]
pub struct FlowOffice(Rc<Record>);

impl Office for FlowOffice {
    type Host = FlowHost;
    type Audience = FlowAudience;

    fn host(&self) -> &FlowHost {
        &NOBODY
    }

    fn fresh_identity(&self) -> Identity {
        fresh_identity()
    }

    fn audience(&self) -> FlowAudience {
        FlowAudience(unsafe { crustacean_audience_open() })
    }

    fn connection(&self) -> Bytes {
        let text = unsafe { crustacean_office_connection(self.0.0) };
        Text::received(text).to_vec().into()
    }

    fn cluster_name(&self) -> Bytes {
        let text = unsafe { crustacean_office_cluster_name(self.0.0) };
        Text::received(text).to_vec().into()
    }

    fn cluster_key(&self) -> Bytes {
        let text = unsafe { crustacean_office_cluster_key(self.0.0) };
        Text::received(text).to_vec().into()
    }

    fn coordinators_in(&self, contacts: &Contacts) -> Bytes {
        let text = unsafe { crustacean_contacts_coordinators(contacts.0) };
        Text::received(text).to_vec().into()
    }

    fn normalized(&self, connection: &Bytes) -> Result<Bytes, Fault> {
        normalized(connection)
    }

    fn take_role(&self) {
        unsafe { crustacean_office_take_role(self.0.0) };
    }

    fn keep_role(&self) -> Operation<()> {
        finished(unsafe { crustacean_office_keep_role(self.0.0) })
    }

    fn leave_role(&self, departure: Departure) {
        let outcome = match departure {
            Departure::Changed => Ok(0),
            Departure::Failed(fault) => Err(fault),
            Departure::Cancelled => Err(Fault::CANCELLED),
        };
        unsafe { crustacean_office_leave_role(self.0.0, Outcome::from(outcome)) };
    }
}

fn election<Q: Coded, A: Coded + 'static>(
    message: Message,
    request: fn(Ask<Q, A>) -> ElectionRequest<FlowOffice>,
) -> Result<Call<FlowOffice>, Fault> {
    message.into_ask().map(request).map(Call::Election)
}

fn visit(message: Message) -> Result<Call<FlowOffice>, Fault> {
    let contacts = Contacts(unsafe { crustacean_contacts_of(message.reply.0) });
    Ok(Call::Election(ElectionRequest::Visit(Visit {
        lookup: Lookup::decoded(message.contents)?,
        contacts,
        visitor: FlowVisitor(message.reply),
    })))
}

fn inquiry(message: Message) -> Result<Call<FlowOffice>, Fault> {
    let contacts = Contacts(unsafe { crustacean_contacts_of(message.reply.0) });
    Ok(Call::Election(ElectionRequest::Inquiry(Inquiry {
        lookup: Lookup::decoded(message.contents)?,
        contacts,
        reply: message.reply.into(),
    })))
}

type Door = fn(Message) -> Result<Call<FlowOffice>, Fault>;

const DOORS: [Door; 7] = [
    |message| Ok(Call::Mutability(message.reply.into())),
    visit,
    inquiry,
    |message| election(message, ElectionRequest::Nominee),
    |message| election(message, ElectionRequest::Candidacy),
    |message| election(message, ElectionRequest::Pulse),
    |message| election(message, ElectionRequest::Forward),
];

#[repr(C)]
pub struct RawChamberSettings {
    shortest_wait: f64,
    longest_wait: f64,
    growth: f64,
    polling: f64,
    clearing_time: f64,
    contact_patience: f64,
    visit_interval: f64,
    forward_patience: f64,
    crowd_limit: i32,
    usual_crowd: i32,
    any_cluster: i32,
}

impl From<RawChamberSettings> for ChamberSettings {
    fn from(raw: RawChamberSettings) -> Self {
        Self {
            seat: SeatSettings {
                tempo: Tempo {
                    shortest_wait: raw.shortest_wait,
                    longest_wait: raw.longest_wait,
                    growth: raw.growth,
                    polling: raw.polling,
                },
                crowd_limit: raw.crowd_limit as usize,
                usual_crowd: f64::from(raw.usual_crowd),
                clearing_time: raw.clearing_time,
                contact_patience: raw.contact_patience,
                visit_interval: raw.visit_interval,
            },
            admission: match raw.any_cluster {
                0 => Admission::OwnCluster,
                _ => Admission::AnyCluster,
            },
            forward_patience: raw.forward_patience,
        }
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_registry_serve(
    shelf: *mut RawShelf,
    reads: *mut RawOperation,
    writes: *mut RawOperation,
    completion: RawCompletion,
) -> u64 {
    let requests = in_order(vec![
        unsafe {
            Listener::new(reads, |read: Message| {
                read.into_ask().map(RegisterRequest::Read)
            })
        },
        unsafe {
            Listener::new(writes, |write: Message| {
                write.into_ask().map(RegisterRequest::Write)
            })
        },
    ]);
    completion.run(Registry::new(NOBODY, Rc::new(Shelf(shelf))).serve(requests))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_chamber_serve(
    office: *mut RawOffice,
    shelf: *mut RawShelf,
    doors: Items<*mut RawOperation>,
    settings: RawChamberSettings,
    completion: RawCompletion,
) -> u64 {
    let calls = unsafe { doors.as_slice() }
        .iter()
        .zip(DOORS)
        .map(|(door, translate)| unsafe { Listener::new(*door, translate) })
        .collect();
    let office = FlowOffice(Rc::new(Record(office)));
    let chamber = Chamber::new(office, Rc::new(Shelf(shelf)), settings.into());
    completion.run(chamber.serve(in_order(calls)))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_shelf_rename(
    shelf: *mut RawShelf,
    old: Items<u8>,
    new: Items<u8>,
    completion: RawCompletion,
) -> u64 {
    let (old, new) = unsafe { (old.to_bytes(), new.to_bytes()) };
    completion.run(Renaming { old, new }.apply(NOBODY, Rc::new(Shelf(shelf))))
}
