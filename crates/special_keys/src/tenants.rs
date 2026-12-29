use std::{
    cell::RefCell,
    collections::{BTreeMap, BTreeSet},
    rc::Rc,
};

use base64::{Engine, prelude::BASE64_STANDARD};
use bytes::Bytes;
use crustacean_backup::database::Row;
use crustacean_core::{
    error::ErrorCode,
    key::{KeyRange, successor},
    tuple::{self, printable},
};
use crustacean_encryption::json::Json;
use crustacean_runtime::{
    event::{Event, Severity},
    eventual::Eventual,
    fault::Fault,
    host::Host,
    last_first::{LastFirst, every},
};
use crustacean_tenancy::{
    book::{Book, Handle, Local, Span},
    configuration::configure,
    creation::{Creation, Limits, create, id_after, next_id},
    deed::Deed,
    entry::{Latch, TenantEntry},
    kind::confirm_kind,
    registration::ClusterKind,
    removal::remove,
    renaming::{Renaming, Subject, rename},
};

use crate::{
    draft::{Change, Draft},
    refusal::{REFUSED, Refusal},
};

const PLACE: &[u8] = b"\xff\xff/management/tenant/";
const MAP: &[u8] = b"map/";
const SETTINGS: &[u8] = b"configure/";
const RENAMES: &[u8] = b"rename/";
const BEYOND_NAMES: &[u8] = b"\xff";
const GROUP_SETTING: &[u8] = b"tenant_group";
const BYTES_OF_A_LINE: usize = 54;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Bounds {
    pub tenants: Limits,
    pub most_removed: usize,
}

pub trait Petitioner: Host {
    fn complain(&self, refusal: &[u8]);
}

type Changes = BTreeMap<Bytes, Vec<Setting>>;

#[derive(Clone)]
struct Setting {
    name: Bytes,
    value: Option<Bytes>,
}

fn cut(key: &Bytes, length: usize) -> Bytes {
    key.slice(length.min(key.len())..)
}

fn beneath(transaction: &impl Deed, range: &KeyRange) -> Result<KeyRange, Fault> {
    let [begin, end] = [range.begin(), range.end()].map(|key| cut(key, PLACE.len()));
    transaction.span(begin, end)
}

fn meets(range: &KeyRange, place: &'static [u8]) -> bool {
    let whole = KeyRange::starting_with(Bytes::from_static(place));
    range.begin() < whole.end() && whole.begin() < range.end()
}

fn within(
    transaction: &impl Deed,
    range: &KeyRange,
    place: &'static [u8],
) -> Result<Option<KeyRange>, Fault> {
    let begin = match range.begin().starts_with(place) {
        true => cut(range.begin(), place.len()),
        false => Bytes::new(),
    };
    let end = match range.end().starts_with(place) {
        true => cut(range.end(), place.len()),
        false => Bytes::from_static(BEYOND_NAMES),
    };
    let names = meets(range, place).then(|| transaction.span(begin, end));
    names.transpose()
}

fn is_single(range: &KeyRange) -> bool {
    *range.end() == successor(range.begin())
}

fn encoded(text: &[u8]) -> String {
    let lines = text.chunks(BYTES_OF_A_LINE);
    lines
        .map(|line| {
            let written = BASE64_STANDARD.encode(line);
            match line.len() {
                BYTES_OF_A_LINE => written + "\n",
                _ => written,
            }
        })
        .collect()
}

fn text(written: impl Into<Vec<u8>>) -> Json {
    Json::Text(written.into())
}

fn binary(contents: &[u8]) -> Json {
    Json::object([
        ("base64", text(encoded(contents))),
        ("printable", text(printable(contents))),
    ])
}

fn described(tenant: &TenantEntry) -> Vec<u8> {
    let holder = tenant.holder;
    let holder = holder.map(|holder| text(format!("{:016x}{:016x}", holder.first, holder.second)));
    let latch = match tenant.latch {
        Latch::Unlocked => "unlocked",
        Latch::ReadOnly => "read only",
        Latch::Locked => "locked",
    };
    Json::object([("id", Json::Integer(tenant.id.into()))])
        .with("lock_id", holder)
        .with("lock_state", Some(text(latch)))
        .with("name", Some(binary(&tenant.name)))
        .with("prefix", Some(binary(&tenant.prefix())))
        .with("tenant_group", tenant.group.as_deref().map(binary))
        .to_bytes()
}

pub async fn read<X: Deed>(
    transaction: X,
    range: KeyRange,
    rows: usize,
) -> Result<Vec<Row>, Fault> {
    match within(&transaction, &beneath(&transaction, &range)?, MAP)? {
        Some(names) => {
            let span = Span {
                begin: names.begin().clone(),
                end: names.end().clone(),
                rows,
            };
            let tenants = Book::<X, Local>::of(&transaction).tenants(span).await?;
            let row = |tenant: &TenantEntry| Row {
                key: [PLACE, MAP, &tenant.name].concat().into(),
                value: described(tenant).into(),
            };
            Ok(tenants.iter().map(row).collect())
        }
        None => Ok(Vec::new()),
    }
}

struct Assignment {
    names: KeyRange,
    change: Change,
}

#[derive(Default)]
struct Petition {
    assignments: Vec<Assignment>,
    settings: Changes,
    renamed: BTreeSet<Bytes>,
    renames: Vec<Renaming>,
}

struct Clash;

const CLASH: &str = "tenant rename conflict";

fn setting_of(key: &Bytes) -> Result<[Bytes; 2], Fault> {
    let refused = Fault::genuine(ErrorCode::INVALID_TUPLE_TYPE);
    let elements = tuple::elements(key).ok_or(refused)?;
    let texts = |element: &Bytes| tuple::text(element).map(Bytes::from).ok_or(refused);
    match &elements[..] {
        [tenant, name] => Ok([texts(tenant)?, texts(name)?]),
        _ => Err(Fault::genuine(ErrorCode::INVALID_TUPLE_INDEX)),
    }
}

fn refused(petitioner: &impl Petitioner, command: &str, message: &str) -> Fault {
    petitioner.complain(Refusal::of(command, message).text());
    REFUSED
}

impl Petition {
    fn read(
        petitioner: &impl Petitioner,
        transaction: &impl Deed,
        drafts: Vec<Draft>,
    ) -> Result<Self, Fault> {
        let changes = drafts
            .into_iter()
            .filter_map(|draft| draft.change.map(|change| (draft.range, change)));
        let mut petition = Self::default();
        for (range, change) in changes {
            let range = beneath(transaction, &range)?;
            let names = within(transaction, &range, MAP)?;
            petition.add(petitioner, &range, names, change)?;
        }
        Ok(petition)
    }

    fn add(
        &mut self,
        petitioner: &impl Petitioner,
        range: &KeyRange,
        names: Option<KeyRange>,
        change: Change,
    ) -> Result<(), Fault> {
        let is_setting = meets(range, SETTINGS) && is_single(range);
        match (names, is_setting, meets(range, RENAMES)) {
            (Some(names), ..) => {
                self.assignments.push(Assignment { names, change });
                Ok(())
            }
            (None, true, _) => self.configure(petitioner, range.begin(), change),
            (None, false, true) => self
                .rename(&cut(range.begin(), RENAMES.len()), change)?
                .map_err(|Clash| refused(petitioner, "rename tenant", CLASH)),
            (None, false, false) => Ok(()),
        }
    }

    fn configure(
        &mut self,
        petitioner: &impl Petitioner,
        key: &Bytes,
        change: Change,
    ) -> Result<(), Fault> {
        let [tenant, name] = setting_of(&cut(key, SETTINGS.len())).map_err(|fault| {
            let invalid = Event::new(Severity::Warning, c"InvalidTenantConfigurationKey");
            petitioner.report(invalid.because(fault).detail(c"Key", key));
            let message = "invalid tenant configuration key";
            refused(petitioner, "configure tenant", message)
        })?;
        let value = match change {
            Change::Set(value) => Some(value),
            Change::Clear => None,
        };
        let settings = self.settings.entry(tenant).or_default();
        settings.push(Setting { name, value });
        Ok(())
    }

    fn rename(&mut self, from: &Bytes, change: Change) -> Result<Result<(), Clash>, Fault> {
        match change {
            Change::Clear => Err(Fault::violated("a renamed tenant has a new name")),
            Change::Set(to) => {
                let is_taken = self.renamed.contains(from) || self.renamed.contains(&to);
                Ok((!is_taken && *from != to)
                    .then(|| {
                        self.renamed.extend([from.clone(), to.clone()]);
                        self.renames.push(Renaming {
                            from: from.clone(),
                            to,
                        });
                    })
                    .ok_or(Clash))
            }
        }
    }

    fn take_settings(&mut self, names: &KeyRange) {
        self.settings.retain(|tenant, _| !names.contains(tenant));
    }
}

struct Officer<X: Deed, P: Petitioner> {
    petitioner: P,
    transaction: X,
    book: Book<X, Local>,
    bounds: Bounds,
    group_changes: Rc<RefCell<BTreeMap<Bytes, i64>>>,
}

impl<X: Deed, P: Petitioner> Clone for Officer<X, P> {
    fn clone(&self) -> Self {
        Self {
            petitioner: self.petitioner.clone(),
            transaction: self.transaction.clone(),
            book: self.book.clone(),
            bounds: self.bounds,
            group_changes: self.group_changes.clone(),
        }
    }
}

impl<X: Deed, P: Petitioner> Officer<X, P> {
    fn count(&self, group: Option<&Bytes>, change: i64) {
        if let Some(group) = group {
            let mut changes = self.group_changes.borrow_mut();
            *changes.entry(group.clone()).or_default() += change;
        }
    }

    fn configured(
        &self,
        tenant: TenantEntry,
        settings: Vec<Setting>,
    ) -> Result<TenantEntry, Fault> {
        settings
            .into_iter()
            .try_fold(tenant, |tenant, setting| match &setting.name[..] {
                GROUP_SETTING => Ok(TenantEntry {
                    group: setting.value,
                    ..tenant
                }),
                _ => {
                    let unknown =
                        Event::new(Severity::Alarm, c"UnknownTenantConfigurationParameter");
                    self.petitioner
                        .report(unknown.detail(c"Parameter", &setting.name));
                    Err(Fault::genuine(ErrorCode::INVALID_TENANT_CONFIGURATION))
                }
            })
    }

    async fn create(self, name: Bytes, settings: Vec<Setting>, id: i64) -> Result<Creation, Fault> {
        let tenant = TenantEntry {
            id,
            name,
            latch: Latch::Unlocked,
            holder: None,
            group: None,
            revision: 0,
        };
        let tenant = self.configured(tenant, settings)?;
        self.count(tenant.group.as_ref(), 1);
        let kind = ClusterKind::Standalone;
        create(self.transaction, tenant, kind, self.bounds.tenants).await
    }

    async fn create_all(self, tenants: Changes) -> Result<(), Fault> {
        let count = self.book.count();
        let first = next_id(self.petitioner.clone(), self.transaction.clone()).await?;
        let mut last = None;
        let mut created = LastFirst::default();
        for (name, settings) in tenants {
            let id = match last {
                None => first,
                Some(last) => id_after(&self.petitioner, last, 1)?,
            };
            last = Some(id);
            created.push(Eventual::launch(self.clone().create(name, settings, id)));
        }
        self.book.write_last_id(last.unwrap_or(first))?;
        Eventual::all(created.to_vec()).await?;
        let outcomes = created.iter().filter_map(Eventual::outcome);
        let added = outcomes.filter(|outcome| matches!(outcome, Ok(Creation::Created(_))));
        let total = count.await? + added.count() as i64;
        (total <= self.bounds.tenants.tenants)
            .then_some(())
            .ok_or(Fault::genuine(ErrorCode::CLUSTER_NO_CAPACITY))
    }

    async fn change(self, name: Bytes, settings: Vec<Setting>) -> Result<(), Fault> {
        let original = self.book.certain(Handle::Name(name)).await?;
        let updated = self.configured(original.clone(), settings)?;
        if original.group != updated.group {
            self.count(original.group.as_ref(), -1);
            self.count(updated.group.as_ref(), 1);
        }
        configure(self.transaction, original, updated).await
    }

    async fn remove(self, name: Bytes) -> Result<(), Fault> {
        match self.book.perhaps(Handle::Name(name)).await? {
            Some(tenant) => {
                let transaction = self.transaction.clone();
                let kind = ClusterKind::Standalone;
                remove(transaction, tenant.id, kind, self.bounds.tenants).await?;
                self.count(tenant.group.as_ref(), -1);
                Ok(())
            }
            None => Ok(()),
        }
    }

    async fn remove_all(self, names: KeyRange) -> Result<(), Fault> {
        let span = Span {
            begin: names.begin().clone(),
            end: names.end().clone(),
            rows: self.bounds.most_removed,
        };
        let tenants = self.book.names(&span).await?;
        (tenants.len() != self.bounds.most_removed)
            .then_some(())
            .ok_or_else(|| {
                self.petitioner.report(
                    Event::new(Severity::Warning, c"DeleteTenantRangeTooLange")
                        .detail(c"BeginTenant", names.begin())
                        .detail(c"EndTenant", names.end()),
                );
                let message = "too many tenants to range delete";
                refused(&self.petitioner, "delete tenants", message)
            })?;
        let removed = tenants
            .into_iter()
            .map(|tenant| self.clone().remove(tenant.name));
        every(removed).await.map(drop)
    }

    async fn disband(self, group: Bytes, leaving: i64) -> Result<(), Fault> {
        let leaving = leaving as usize;
        let members = self.book.members(&group, leaving + 1).await?;
        match members.len().cmp(&leaving) {
            std::cmp::Ordering::Less => Err(Fault::violated(
                "a tenant group holds the tenants that leave",
            )),
            std::cmp::Ordering::Equal => self.book.erase_group(&group),
            std::cmp::Ordering::Greater => Ok(()),
        }
    }

    async fn grant(self, drafts: Vec<Draft>) -> Result<(), Fault> {
        let mut deeds = LastFirst::default();
        let kind = confirm_kind(self.transaction.clone(), ClusterKind::Standalone);
        deeds.push(Eventual::launch(kind));
        self.begin(
            Petition::read(&self.petitioner, &self.transaction, drafts)?,
            &mut deeds,
        )?;
        Eventual::all(deeds.to_vec()).await?;
        let changes = self.group_changes.borrow().clone();
        let shrunk = changes.into_iter().filter(|(_, change)| *change < 0);
        let disbanded = shrunk.map(|(group, change)| self.clone().disband(group, -change));
        every(disbanded.collect::<Vec<_>>()).await.map(drop)
    }

    fn begin(
        &self,
        mut petition: Petition,
        deeds: &mut LastFirst<Eventual<()>>,
    ) -> Result<(), Fault> {
        let clash = || refused(&self.petitioner, "rename tenant", CLASH);
        let mut newcomers = Changes::new();
        for Assignment { names, change } in std::mem::take(&mut petition.assignments) {
            let is_renamed = petition.renamed.iter().any(|name| names.contains(name));
            (!is_renamed).then_some(()).ok_or_else(clash)?;
            let name = names.begin().clone();
            match (change, is_single(&names)) {
                (Change::Set(_), _) => {
                    let settings = petition.settings.remove(&name).unwrap_or_default();
                    newcomers.insert(name, settings);
                }
                (Change::Clear, true) => {
                    deeds.push(Eventual::launch(self.clone().remove(name)));
                    petition.take_settings(&names);
                }
                (Change::Clear, false) => {
                    deeds.push(Eventual::launch(self.clone().remove_all(names.clone())));
                    petition.take_settings(&names);
                }
            }
        }
        if !newcomers.is_empty() {
            deeds.push(Eventual::launch(self.clone().create_all(newcomers)));
        }
        for (name, settings) in petition.settings {
            let is_renamed = petition.renamed.contains(&name);
            (!is_renamed).then_some(()).ok_or_else(clash)?;
            deeds.push(Eventual::launch(self.clone().change(name, settings)));
        }
        for renaming in petition.renames {
            let transaction = self.transaction.clone();
            let subject = Subject::Standalone(None);
            let renamed = rename(transaction, renaming, subject, self.bounds.tenants);
            deeds.push(Eventual::launch(renamed));
        }
        Ok(())
    }
}

pub async fn commit<X: Deed>(
    petitioner: impl Petitioner,
    transaction: X,
    drafts: Vec<Draft>,
    bounds: Bounds,
) -> Result<(), Fault> {
    let officer = Officer {
        book: Book::of(&transaction),
        petitioner,
        transaction,
        bounds,
        group_changes: Rc::default(),
    };
    officer.grant(drafts).await
}
