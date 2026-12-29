#[path = "../../tenancy/tests/shelf/mod.rs"]
mod shelf;

use std::{cell::RefCell, rc::Rc};

use bytes::Bytes;
use crustacean_backup::database::{Isolation, Privilege, Rows, Selection, Transaction};
use crustacean_core::{
    error::ErrorCode,
    key::{KeyRange, successor},
    selector::KeySelector,
    tuple,
    version::Version,
};
use crustacean_runtime::{
    fault::Fault,
    host::{Hosted, Operation},
};
use crustacean_special_keys::{
    draft::{Change, Draft},
    tenants::{Bounds, Petitioner, commit, read},
};
use crustacean_tenancy::{
    creation::Limits,
    deed::{Candour, Deed, Deferred},
    entry::TenantEntry,
    stored::stored,
};
use futures::executor::block_on;
use shelf::{Fate, Shelf, text};

const BOUNDS: Bounds = Bounds {
    tenants: Limits {
        tenants: 3,
        tombstone_versions: 10,
    },
    most_removed: 3,
};

#[derive(Clone, Default)]
struct Desk {
    fate: Fate,
    complaint: Rc<RefCell<String>>,
}

impl Hosted for Desk {
    type Host = Fate;

    fn host(&self) -> &Fate {
        &self.fate
    }
}

impl Petitioner for Desk {
    fn complain(&self, refusal: &[u8]) {
        self.complaint
            .replace(String::from_utf8(refusal.to_vec()).unwrap());
    }
}

#[derive(Clone)]
struct Blind {
    seen: shelf::Draft,
    written: shelf::Draft,
}

impl Transaction for Blind {
    fn claim(&self, privilege: Privilege) -> Result<(), Fault> {
        self.seen.claim(privilege)
    }
    fn get(&self, key: &[u8]) -> Operation<Option<Bytes>> {
        self.seen.get(key)
    }
    fn property(&self, key: &[u8]) -> Operation<Option<Bytes>> {
        self.seen.property(key)
    }
    fn glance(&self, key: &[u8]) -> Operation<Option<Bytes>> {
        self.seen.glance(key)
    }
    fn scan(&self, range: &KeyRange, rows: usize) -> Operation<Rows> {
        self.seen.scan(range, rows)
    }
    fn select(&self, selection: &Selection) -> Operation<Rows> {
        self.seen.select(selection)
    }
    fn resolve(&self, selector: &KeySelector, isolation: Isolation) -> Operation<Bytes> {
        self.seen.resolve(selector, isolation)
    }
    fn read_version(&self) -> Operation<Version> {
        self.seen.read_version()
    }
    fn watch(&self, key: &[u8]) -> Operation<()> {
        self.seen.watch(key)
    }
    fn set(&self, key: &[u8], value: &[u8]) -> Result<(), Fault> {
        self.written.set(key, value)
    }
    fn add(&self, key: &[u8], amount: i64) -> Result<(), Fault> {
        self.written.add(key, amount)
    }
    fn stamp(&self, key: &[u8], value: &[u8]) -> Result<(), Fault> {
        self.written.stamp(key, value)
    }
    fn clear(&self, range: &KeyRange) -> Result<(), Fault> {
        self.written.clear(range)
    }
    fn guard_reads(&self, range: &KeyRange) -> Result<(), Fault> {
        self.written.guard_reads(range)
    }
    fn guard_writes(&self, range: &KeyRange) -> Result<(), Fault> {
        self.written.guard_writes(range)
    }
    fn commit(&self) -> Operation<()> {
        self.written.commit()
    }
    fn committed_version(&self) -> Version {
        self.written.committed_version()
    }
    fn recover(&self, fault: Fault) -> Operation<()> {
        self.written.recover(fault)
    }
    fn reset(&self) -> Result<(), Fault> {
        self.written.reset()
    }
    fn renew(&self) -> Result<(), Fault> {
        self.written.renew()
    }
}

impl Deed for Blind {
    fn span(&self, begin: Bytes, end: Bytes) -> Result<KeyRange, Fault> {
        self.seen.span(begin, end)
    }
    fn defer(&self, key: &[u8]) -> Deferred<Option<Bytes>> {
        self.seen.defer(key)
    }
    fn defer_rows(&self, range: &KeyRange, rows: usize) -> Deferred<Rows> {
        self.seen.defer_rows(range, rows)
    }
    fn erase(&self, key: &[u8]) -> Result<(), Fault> {
        self.written.erase(key)
    }
    fn commit_with(&self, candour: Candour) -> Operation<()> {
        self.written.commit_with(candour)
    }
}

fn place(rest: &[u8]) -> Bytes {
    [b"\xff\xff/management/tenant/", rest].concat().into()
}

fn draft(rest: &[u8], change: Change) -> Draft {
    let key = place(rest);
    Draft {
        range: KeyRange::new(key.clone(), successor(&key)).unwrap(),
        change: Some(change),
    }
}

fn set(rest: &[u8], value: &'static str) -> Draft {
    draft(rest, Change::Set(text(value)))
}

fn clear(begin: &[u8], end: &[u8]) -> Draft {
    Draft {
        range: KeyRange::new(place(begin), place(end)).unwrap(),
        change: Some(Change::Clear),
    }
}

fn grouped(tenant: &[u8], group: &'static str) -> Draft {
    let setting = [tuple::bytes(tenant), tuple::bytes(b"tenant_group")].concat();
    set(&[b"configure/", &setting[..]].concat(), group)
}

fn space() -> Shelf {
    let shelf = Shelf::default();
    shelf.put(b"\xff/conf/tenant_mode", text("1"));
    shelf
}

fn change(shelf: &Shelf, drafts: Vec<Draft>) -> Result<(), (ErrorCode, String)> {
    let desk = Desk::default();
    let transaction = Blind {
        seen: shelf.draft(&desk.fate),
        written: shelf.draft(&desk.fate),
    };
    let changed: Result<(), Fault> = block_on(async {
        commit(desk.clone(), transaction.clone(), drafts, BOUNDS).await?;
        transaction.commit().await
    });
    changed.map_err(|fault| (fault.code, desk.complaint.take()))
}

fn tenants(shelf: &Shelf) -> Vec<(Bytes, Option<Bytes>)> {
    let keys = shelf.keys().into_iter();
    keys.filter(|key| key.starts_with(b"\xff/tenant/map/"))
        .map(|key| stored::<TenantEntry>(&shelf.row(&key).unwrap()).unwrap())
        .map(|tenant| (tenant.name, tenant.group))
        .collect()
}

fn groups(shelf: &Shelf) -> usize {
    let keys = shelf.keys().into_iter();
    keys.filter(|key| key.starts_with(b"\xff/tenant/tenantGroup/map/"))
        .count()
}

#[test]
fn tenants_are_created_in_order_with_their_settings() {
    let shelf = space();
    let drafts = vec![grouped(b"b", "g"), set(b"map/a", ""), set(b"map/b", "")];
    change(&shelf, drafts).unwrap();
    let expected = [(text("a"), None), (text("b"), Some(text("g")))];
    assert_eq!(tenants(&shelf), expected);
    assert_eq!(groups(&shelf), 1);
    let last = shelf.row(b"\xff/tenant/lastId").unwrap();
    let first = shelf
        .keys()
        .into_iter()
        .find(|key| key.starts_with(b"\xff/tenant/map/"));
    let first = i64::from_be_bytes(first.unwrap()[13..].try_into().unwrap());
    assert_eq!(tuple::integer(&last), Some(first + 1));
}

#[test]
fn a_group_ends_with_its_last_tenant() {
    let shelf = space();
    let drafts = vec![
        grouped(b"a", "g"),
        grouped(b"b", "g"),
        set(b"map/a", ""),
        set(b"map/b", ""),
    ];
    change(&shelf, drafts).unwrap();
    change(&shelf, vec![clear(b"map/a", b"map/a\0")]).unwrap();
    assert_eq!((tenants(&shelf).len(), groups(&shelf)), (1, 1));
    change(&shelf, vec![clear(b"map/", b"map0")]).unwrap();
    assert_eq!((tenants(&shelf).len(), groups(&shelf)), (0, 0));
}

#[test]
fn a_tenant_is_renamed_or_configured_but_not_both() {
    let shelf = space();
    change(&shelf, vec![set(b"map/a", "")]).unwrap();
    let conflict = change(&shelf, vec![grouped(b"a", "g"), set(b"rename/a", "b")]);
    let (code, complaint) = conflict.unwrap_err();
    assert_eq!(code, ErrorCode::SPECIAL_KEYS_API_FAILURE);
    assert!(complaint.contains("tenant rename conflict"));
    let chained = change(&shelf, vec![set(b"rename/a", "b"), set(b"rename/b", "c")]);
    assert!(chained.is_err());
    change(&shelf, vec![set(b"rename/a", "b")]).unwrap();
    change(&shelf, vec![grouped(b"b", "g")]).unwrap();
    assert_eq!(tenants(&shelf), [(text("b"), Some(text("g")))]);
}

#[test]
fn too_many_tenants_are_neither_created_nor_removed_at_once() {
    let shelf = space();
    let names: [&[u8]; 4] = [b"map/a", b"map/b", b"map/c", b"map/d"];
    let every = names.map(|name| set(name, "")).to_vec();
    let crowded = change(&shelf, every.clone()).unwrap_err();
    assert_eq!(crowded.0, ErrorCode::CLUSTER_NO_CAPACITY);
    change(&shelf, every[..3].to_vec()).unwrap();
    let (_, complaint) = change(&shelf, vec![clear(b"map/", b"map0")]).unwrap_err();
    assert!(complaint.contains("too many tenants to range delete"));
}

#[test]
fn an_unknown_setting_is_refused() {
    let shelf = space();
    let misnamed = change(&shelf, vec![set(b"configure/\x01a\0", "g")]);
    assert!(
        misnamed
            .unwrap_err()
            .1
            .contains("invalid tenant configuration key")
    );
    let setting = [tuple::bytes(b"a"), tuple::bytes(b"color")].concat();
    let setting = set(&[b"configure/", &setting[..]].concat(), "red");
    let unknown = change(&shelf, vec![setting, set(b"map/a", "")]).unwrap_err();
    assert_eq!(unknown.0, ErrorCode::INVALID_TENANT_CONFIGURATION);
}

#[test]
fn tenants_are_listed_as_json() {
    let shelf = space();
    change(&shelf, vec![grouped(b"a", "g"), set(b"map/a", "")]).unwrap();
    let transaction = shelf.draft(&Fate::default());
    let range = KeyRange::new(place(b"map/"), place(b"map0")).unwrap();
    let rows = block_on(read(transaction.clone(), range, 9)).unwrap();
    assert_eq!(rows[0].key, place(b"map/a"));
    let value = String::from_utf8(rows[0].value.to_vec()).unwrap();
    assert!(value.contains(r#""lock_state":"unlocked","name":{"base64":"YQ==","printable":"a"}"#));
    assert!(value.ends_with(r#""tenant_group":{"base64":"Zw==","printable":"g"}}"#));
    let elsewhere = KeyRange::new(place(b"rename/"), place(b"rename0")).unwrap();
    assert_eq!(block_on(read(transaction, elsewhere, 9)), Ok(Vec::new()));
}
