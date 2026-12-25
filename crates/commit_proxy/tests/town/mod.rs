use std::{cell::RefCell, collections::BTreeMap, ffi::CStr, rc::Rc};

use bytes::Bytes;
use crustacean_commit_proxy::{
    catalog::Catalog,
    change::Change,
    metadata::{Application, Attendant, Occasion, Outcome, Viewer},
    outbox::{Assignment, Audience, Notice, Outbox},
    server::{listing_key, tag_key},
    system::DATABASE_END,
    tenants::{TenantEntry, TenantIds, TenantLock},
    uid::Uid,
    world::{Checkpoint, Contact, Formats, Occurrence, Restore, Restores, Row, StateStore, World},
};
use crustacean_core::{
    error::ErrorCode,
    interval::Interval,
    tag::{Locality, Tag},
    version::Version,
};
use crustacean_runtime::event::{Event, Reporter, Value};

const PROTOCOL: u64 = 0x0FDB00B073000000;
pub const GARBLED: ErrorCode = ErrorCode::IO_ERROR;
pub const JAMMED: ErrorCode = ErrorCode::KEY_TOO_LARGE;

#[derive(Clone, Default)]
pub struct Town {
    rows: Rc<RefCell<BTreeMap<Bytes, Bytes>>>,
    gazette: Rc<RefCell<Vec<String>>>,
}

impl Town {
    pub fn gazette(&self) -> Vec<String> {
        self.gazette.take()
    }

    pub fn publish(&self, story: String) {
        self.gazette.borrow_mut().push(story);
    }
}

fn told(value: &Value) -> String {
    match value {
        Value::Number(number) => number.to_string(),
        Value::Real(number) => number.to_string(),
        Value::Text(text) => text.escape_ascii().to_string(),
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Card {
    id: Uid,
    original: Option<Uid>,
}

impl Contact for Card {
    fn id(&self) -> Uid {
        self.id
    }

    fn original(&self) -> Option<Uid> {
        self.original
    }
}

impl StateStore for Town {
    fn get(&self, key: &[u8]) -> Option<Bytes> {
        self.rows.borrow().get(key).cloned()
    }

    fn scan(&self, interval: Interval) -> Vec<Row> {
        self.rows
            .borrow()
            .iter()
            .filter(|(key, _)| interval.begin() <= key.as_ref() && key.as_ref() < interval.end())
            .map(|(key, value)| Row {
                key: key.clone(),
                value: value.clone(),
            })
            .collect()
    }

    fn set(&self, key: &[u8], value: &[u8]) {
        self.rows
            .borrow_mut()
            .insert(Bytes::copy_from_slice(key), Bytes::copy_from_slice(value));
    }

    fn clear(&self, interval: Interval) {
        self.rows
            .borrow_mut()
            .retain(|key, _| !(interval.begin() <= key.as_ref() && key.as_ref() < interval.end()));
    }
}

impl Formats for Town {
    type Contact = Card;

    fn blank_contact(&self) -> Card {
        Card {
            id: Uid::default(),
            original: None,
        }
    }

    fn contact(&self, listing: &[u8]) -> Result<Card, ErrorCode> {
        let (id, rest) = listing.split_first_chunk().ok_or(GARBLED)?;
        Ok(Card {
            id: Uid::from(*id),
            original: Some(rest).filter(|rest| !rest.is_empty()).map(Uid::leading),
        })
    }

    fn tenant(&self, entry: &[u8]) -> Result<TenantEntry, ErrorCode> {
        let (id, name) = entry.split_first_chunk().ok_or(GARBLED)?;
        Ok(TenantEntry {
            id: i64::from_be_bytes(*id),
            name: Bytes::copy_from_slice(name),
            lock: match name.starts_with(b"locked") {
                true => TenantLock::Restricted,
                false => TenantLock::Open,
            },
            stored: Bytes::copy_from_slice(&[b"stored", entry].concat()),
        })
    }

    fn stored_tenant(&self, entry: &[u8]) -> Result<TenantEntry, ErrorCode> {
        self.tenant(entry.strip_prefix(b"stored").ok_or(GARBLED)?)
    }

    fn checkpoint(&self, encoded: &[u8]) -> Result<Checkpoint, ErrorCode> {
        let servers = encoded.chunks(Uid::LEN);
        let servers = servers.map(|id| Ok(Uid::from(*id.first_chunk().ok_or(GARBLED)?)));
        Ok(Checkpoint {
            servers: servers.collect::<Result<_, _>>()?,
            description: Bytes::from_static(b"checkpoint"),
        })
    }
}

impl World for Town {
    fn report(&self, event: Event) {
        let reporter = match event.reporter {
            Reporter::Host => String::new(),
            Reporter::Nobody => "anonymous ".to_owned(),
            Reporter::Entity(id) => format!("{id:x?} "),
        };
        let details = event.details.iter().map(|detail| {
            let name = detail.name.to_string_lossy();
            format!(" {name}={}", told(&detail.value))
        });
        let kind = event.kind.to_string_lossy();
        self.publish(format!("{reporter}{kind}{}", String::from_iter(details)));
    }

    fn report_change(&self, position: usize, occurrence: Occurrence) -> Result<(), ErrorCode> {
        self.publish(format!("{position} {occurrence:?}"));
        Ok(())
    }

    fn validates(&self) -> bool {
        true
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Letter {
    Set(Vec<Tag>, Vec<u8>, Vec<u8>),
    Clear(Vec<Tag>, Vec<u8>, Vec<u8>),
    Protocol(Vec<Tag>),
}

#[derive(Default)]
pub struct Letters {
    letters: Vec<Letter>,
    notices: Vec<String>,
}

impl Outbox for Letters {
    fn open(&mut self) {}

    fn send(
        &mut self,
        notice: Notice,
        audience: &Audience,
        change: Change,
    ) -> Result<(), ErrorCode> {
        self.notices.push(format!("{notice:?}"));
        let tags = audience.iter().copied().collect();
        self.letters.push(match change {
            Change::Set { value: b"jam", .. } => Err(JAMMED)?,
            Change::Set { key, value } => Letter::Set(tags, key.to_vec(), value.to_vec()),
            Change::Clear(interval) => {
                Letter::Clear(tags, interval.begin().to_vec(), interval.end().to_vec())
            }
            Change::InvertedClear { .. }
            | Change::Update { .. }
            | Change::StampKey { .. }
            | Change::Other { .. } => panic!("only sets and clears are sent"),
        });
        Ok(())
    }

    fn send_cached_range(
        &mut self,
        audience: &Audience,
        begin: Assignment,
        end: Assignment,
    ) -> Result<(), ErrorCode> {
        [begin, end]
            .into_iter()
            .try_for_each(|Assignment { key, value }| {
                self.send(Notice::Silent, audience, Change::Set { key, value })
            })
    }

    fn send_protocol(&mut self, kind: &'static CStr, audience: &Audience) -> Result<(), ErrorCode> {
        self.notices.push(format!("{kind:?}"));
        self.letters
            .push(Letter::Protocol(audience.iter().copied().collect()));
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Errand {
    Retired {
        tag: Tag,
        version: Version,
    },
    TenantAdded {
        id: i64,
        name: Vec<u8>,
    },
    TenantsRemoved(TenantIds),
    RestoreAdvanced {
        name: Vec<u8>,
        begin: Version,
        end: Version,
        added_prefix: Vec<u8>,
        removed_prefix: Vec<u8>,
    },
    VersionSet {
        name: Vec<u8>,
        key: Vec<u8>,
        version: Version,
    },
    VersionsCleared {
        name: Vec<u8>,
        begin: Vec<u8>,
        end: Vec<u8>,
    },
    RestoresForgotten {
        first: Vec<u8>,
        end: Option<Vec<u8>>,
    },
}

#[derive(Default)]
pub struct Clerk(RefCell<Vec<Errand>>);

impl Clerk {
    fn note(&self, errand: Errand) {
        self.0.borrow_mut().push(errand);
    }

    pub fn errands(&self) -> Vec<Errand> {
        self.0.take()
    }
}

impl Attendant for Clerk {
    fn retire(&self, tag: Tag, version: Version) {
        self.note(Errand::Retired { tag, version });
    }

    fn tenant_added(&self, id: i64, name: &[u8]) {
        let name = name.to_vec();
        self.note(Errand::TenantAdded { id, name });
    }

    fn tenants_removed(&self, ids: TenantIds) {
        self.note(Errand::TenantsRemoved(ids));
    }

    fn restores(&self) -> Option<&dyn Restores> {
        Some(self)
    }
}

impl Restores for Clerk {
    fn advance(&self, restore: Restore) {
        self.note(Errand::RestoreAdvanced {
            name: restore.name.to_vec(),
            begin: restore.begin,
            end: restore.end,
            added_prefix: restore.added_prefix.to_vec(),
            removed_prefix: restore.removed_prefix.to_vec(),
        });
    }

    fn set_version(&self, name: &[u8], key: &[u8], version: Version) {
        self.note(Errand::VersionSet {
            name: name.to_vec(),
            key: key.to_vec(),
            version,
        });
    }

    fn clear_versions(&self, name: &[u8], keys: Interval) {
        self.note(Errand::VersionsCleared {
            name: name.to_vec(),
            begin: keys.begin().to_vec(),
            end: keys.end().to_vec(),
        });
    }

    fn forget(&self, first: &[u8], end: Option<&[u8]>) {
        self.note(Errand::RestoresForgotten {
            first: first.to_vec(),
            end: end.map(<[u8]>::to_vec),
        });
    }
}

pub const COMMIT: Occasion = Occasion::Commit {
    retiring_at: Some(Version(100)),
};

#[derive(Debug, PartialEq, Eq)]
pub struct Reply {
    pub outcome: Outcome,
    pub letters: Vec<Letter>,
    pub notices: Vec<String>,
}

pub fn apply(
    town: &Town,
    occasion: Occasion,
    viewer: Viewer<Town>,
    changes: &[Change],
) -> Result<Reply, ErrorCode> {
    let mut letters = Letters::default();
    let application = Application::new(town, occasion, viewer, Some(&mut letters));
    let outcome = application.apply(changes.iter().copied())?;
    Ok(Reply {
        outcome,
        letters: letters.letters,
        notices: letters.notices,
    })
}

pub struct Office {
    pub town: Town,
    pub catalog: Catalog<Town>,
    pub clerk: Clerk,
}

impl Office {
    pub fn new() -> Self {
        let town = Town::default();
        Self {
            catalog: Catalog::new(town.clone()),
            clerk: Clerk::default(),
            town,
        }
    }

    pub fn attempt(&mut self, occasion: Occasion, changes: &[Change]) -> Result<Reply, ErrorCode> {
        let viewer = Viewer::Proxy {
            catalog: &mut self.catalog,
            attendant: &self.clerk,
            version: Version(99),
        };
        apply(&self.town, occasion, viewer, changes)
    }

    pub fn commit(&mut self, changes: &[Change]) -> Reply {
        self.attempt(COMMIT, changes)
            .expect("the changes are valid")
    }

    pub fn failure(&mut self, changes: &[Change]) -> ErrorCode {
        self.attempt(COMMIT, changes)
            .expect_err("the changes are invalid")
    }
}

pub fn hired(number: u16) -> [(Vec<u8>, Vec<u8>); 2] {
    [
        (tag_key(server(number)), tag_value(tag(number))),
        (listing_key(server(number)), server(number).encoded().into()),
    ]
}

pub fn staff() -> Vec<(Vec<u8>, Vec<u8>)> {
    let shard = |begin: &[u8]| [b"\xff/keyServers/", begin].concat();
    (1..=5)
        .flat_map(hired)
        .chain([
            (shard(b""), holders(&[1, 2], &[])),
            (shard(b"m"), holders(&[2, 3], &[4])),
            (shard(DATABASE_END), Vec::new()),
        ])
        .collect()
}

pub fn sets(rows: &[(Vec<u8>, Vec<u8>)]) -> Vec<Change<'_>> {
    rows.iter().map(|(key, value)| set(key, value)).collect()
}

pub fn staffed() -> Office {
    let mut office = Office::new();
    office.commit(&sets(&staff()));
    office
}

pub fn private(key: &[u8]) -> Vec<u8> {
    [b"\xff", key].concat()
}

pub fn set<'a>(key: &'a [u8], value: &'a [u8]) -> Change<'a> {
    Change::Set { key, value }
}

pub fn clear<'a>(begin: &'a [u8], end: &'a [u8]) -> Change<'a> {
    Change::clear(begin, end)
}

pub fn server(number: u16) -> Uid {
    Uid::new(u64::from(number), u64::from(number) << 8)
}

pub fn tag(number: u16) -> Tag {
    Tag {
        locality: Locality(0),
        id: number,
    }
}

pub fn versioned(fields: &[&[u8]]) -> Vec<u8> {
    [&PROTOCOL.to_le_bytes()[..], &fields.concat()].concat()
}

pub fn tag_value(tag: Tag) -> Vec<u8> {
    versioned(&[&tag.encoded()])
}

pub fn text(contents: &[u8]) -> Vec<u8> {
    [&(contents.len() as u32).to_le_bytes(), contents].concat()
}

pub fn holders(sources: &[u16], destinations: &[u16]) -> Vec<u8> {
    let list = |numbers: &[u16]| {
        let servers: Vec<u8> = numbers
            .iter()
            .flat_map(|number| server(*number).encoded())
            .collect();
        [&(numbers.len() as u32).to_le_bytes()[..], &servers].concat()
    };
    versioned(&[
        &list(sources),
        &list(destinations),
        &server(0).encoded(),
        &server(0).encoded(),
    ])
}

pub fn packed(id: Uid) -> Vec<u8> {
    let escaped = id.encoded().into_iter().flat_map(|byte| match byte {
        0 => vec![0, 0xff],
        _ => vec![byte],
    });
    [1].into_iter().chain(escaped).chain([0]).collect()
}
