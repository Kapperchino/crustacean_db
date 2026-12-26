use std::{cell::Cell, collections::BTreeMap};

use bytes::Bytes;
use crustacean_backup::{
    database::{Privilege, Transaction, persevere_unless},
    uid::Uid,
};
use crustacean_core::{error::ErrorCode, key::KeyRange, tuple};
use crustacean_encryption::json::{Json, Spelling};
use crustacean_runtime::fault::Fault;
use futures::try_join;

use crate::{
    commands::attempts::{attempt_and_describe, complaint},
    desk::{ClusterKind, Desk, Place, Registration, TenantOrder, Verdict},
    number,
    text::{before_nul, printable},
};

const REGISTRATION: &[u8] = b"\xff/metacluster/clusterRegistration";
const TENANTS: &[u8] = b"\xff\xff/management/tenant/map/";
const SETTINGS: &[u8] = b"\xff\xff/management/tenant/configure/";
const RENAMES: &[u8] = b"\xff\xff/management/tenant/rename/";
const LAST_NAME: &[u8] = b"\xff\xff";
const GROUP: &[u8] = b"tenant_group";
const CLUSTER: &[u8] = b"assigned_cluster";
const IGNORING: &[u8] = b"ignore_capacity_limit";
const USUAL_COUNT: i32 = 100;
const UID_DIGITS: usize = 32;
const EDITOR: &[Privilege] = &[Privilege::SpecialWrites, Privilege::ReadSystemKeys];
const READER: &[Privilege] = &[Privilege::ReadSystemKeys];

const CREATE_USAGE: &str =
    "Usage: tenant create <NAME> [tenant_group=<TENANT_GROUP>] [assigned_cluster=<CLUSTER_NAME>]

Creates a new tenant in the cluster with the specified name.
An optional group can be specified that will require this tenant
to be placed on the same cluster as other tenants in the same group.
An optional cluster name can be specified that this tenant will be placed in.
";
const DELETE_USAGE: &str = "Usage: tenant delete <NAME>

Deletes a tenant from the cluster by name.
Deletion will be allowed only if the specified tenant contains no data.
";
const DELETE_ID_USAGE: &str = "Usage: tenant deleteId <ID>

Deletes a tenant from the cluster by ID.
Deletion will be allowed only if the specified tenant contains no data.
";
const LIST_USAGE: &str =
    "Usage: tenant list [BEGIN] [END] [limit=<LIMIT>|offset=<OFFSET>|state=<STATE1>,<STATE2>,...] ...

Lists the tenants in a cluster.
Only tenants in the range BEGIN - END will be printed.
An optional LIMIT can be specified to limit the number of results (default 100).
Optionally skip over the first OFFSET results (default 0).
Optional comma-separated tenant state(s) can be provided to filter the list.
";
const GET_USAGE: &str = "Usage: tenant get <NAME> [JSON]

Prints metadata associated with the given tenant.
If JSON is specified, then the output will be in JSON format.
";
const GET_ID_USAGE: &str = "Usage: tenant getId <ID> [JSON]

Prints metadata associated with the given tenant ID.
If JSON is specified, then the output will be in JSON format.
";
const CONFIGURE_USAGE: &str =
    "Usage: tenant configure <TENANT_NAME> <[unset] tenant_group[=<GROUP_NAME>]> [ignore_capacity_limit]

Updates the configuration for a tenant.
Use `tenant_group=<GROUP_NAME>' to change the tenant group that a
tenant is assigned to or `unset tenant_group' to remove a tenant from
its tenant group.
If `ignore_capacity_limit' is specified, a new tenant group can be
created or the tenant can be ungrouped on a cluster with no tenant group
capacity remaining
";
const RENAME_USAGE: &str = "Usage: tenant rename <OLD_NAME> <NEW_NAME>

Renames a tenant in the cluster. The old name must exist and the new
name must not exist in the cluster.
";
const LOCK_USAGE: &str = "Usage: tenant lock <NAME> [w|rw] [UID]

Locks a tenant for read-write or read-only with a given UID.
By default a read-write lock is created.
If no UID is passed, fdbcli will generate one.
UID has to be a 16-byte number represented in hex.
";
const UNLOCK_USAGE: &str = "Usage: tenant unlock <NAME> <UID>\n\n";

pub type Settings = BTreeMap<Bytes, Option<Bytes>>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Room {
    Respected,
    Ignored,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Access {
    Open,
    Reading,
    Closed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Stage {
    Registering,
    Ready,
    Removing,
    Updating,
    Renaming,
    Error,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Subject<'a> {
    Name(&'a [u8]),
    Id(i64),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Listing {
    pub begin: Bytes,
    pub end: Bytes,
    pub count: i32,
    pub skipped: i32,
    pub stages: Vec<Stage>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Format {
    Lines,
    Json,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Unsetting {
    Allowed,
    Unknown,
}

pub struct Split<'a> {
    pub name: &'a [u8],
    pub value: Option<&'a [u8]>,
}

impl<'a> Split<'a> {
    pub fn of(word: &'a [u8]) -> Self {
        let place = word.iter().position(|letter| *letter == b'=');
        Self {
            name: &word[..place.unwrap_or(word.len())],
            value: place.map(|place| &word[place + 1..]),
        }
    }
}

impl Format {
    pub fn chosen(words: &[Bytes]) -> Option<Self> {
        match words {
            [] => Some(Self::Lines),
            [word] if word == "JSON" => Some(Self::Json),
            _ => None,
        }
    }
}

impl Stage {
    fn named(word: &[u8]) -> Option<Self> {
        match &word.to_ascii_lowercase()[..] {
            b"registering" => Some(Self::Registering),
            b"ready" => Some(Self::Ready),
            b"removing" => Some(Self::Removing),
            b"updating configuration" => Some(Self::Updating),
            b"renaming" => Some(Self::Renaming),
            b"error" => Some(Self::Error),
            _ => None,
        }
    }
}

pub fn plain(text: &[u8]) -> String {
    String::from_utf8_lossy(before_nul(text)).into_owned()
}

pub fn explain(desk: &impl Desk, usage: &str) -> Verdict {
    desk.tell(usage);
    Verdict::Failed
}

pub fn refuse(desk: &impl Desk, complaint: &str) -> Verdict {
    desk.warn(&format!("ERROR: {complaint}\n"));
    Verdict::Failed
}

pub fn joined(root: &[u8], name: &[u8]) -> Bytes {
    [root, name].concat().into()
}

fn setting_key(tenant: &[u8], setting: &[u8]) -> Bytes {
    let place = [tuple::bytes(tenant), tuple::bytes(setting)].concat();
    joined(SETTINGS, &place)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Expecting {
    Setting,
    Name,
}

struct Reading {
    settings: Settings,
    expecting: Expecting,
}

impl Reading {
    fn keep(mut self, name: &[u8], value: Option<&[u8]>) -> Result<Self, String> {
        let shown = plain(name);
        let is_known = [GROUP, CLUSTER].contains(&name);
        match (self.settings.contains_key(name), is_known) {
            (true, _) => Err(format!(
                "configuration parameter `{shown}' specified more than once."
            )),
            (false, false) => Err(format!("unrecognized configuration parameter `{shown}'.")),
            (false, true) => {
                let value = value.map(Bytes::copy_from_slice);
                self.settings.insert(Bytes::copy_from_slice(name), value);
                self.expecting = Expecting::Setting;
                Ok(self)
            }
        }
    }

    fn next(mut self, word: &[u8], unsetting: Unsetting) -> Result<Self, String> {
        match (self.expecting, unsetting, word) {
            (Expecting::Name, _, name) => self.keep(name, None),
            (Expecting::Setting, Unsetting::Allowed, b"unset") => {
                self.expecting = Expecting::Name;
                Ok(self)
            }
            _ => {
                let split = Split::of(word);
                let value = split.value.ok_or_else(|| {
                    let name = plain(split.name);
                    format!(
                        "invalid configuration string `{name}'. String must specify a value using `='."
                    )
                })?;
                self.keep(split.name, Some(value))
            }
        }
    }
}

fn read_settings(words: &[Bytes], end: usize, unsetting: Unsetting) -> Result<Settings, String> {
    let start = Reading {
        settings: Settings::new(),
        expecting: Expecting::Setting,
    };
    let mut chosen = words[..end].iter();
    let reading = chosen.try_fold(start, |reading, word| reading.next(word, unsetting))?;
    match (reading.expecting, words.get(end)) {
        (Expecting::Setting, _) => Ok(reading.settings),
        (Expecting::Name, Some(name)) => reading.keep(name, None).map(|read| read.settings),
        (Expecting::Name, None) => {
            Err("`unset' specified without a configuration parameter.".into())
        }
    }
}

pub fn bounded(word: &[u8], least: i32) -> Option<i32> {
    let number = number::whole(word)? as i32;
    (number >= least).then_some(number)
}

impl Listing {
    fn between(begin: Option<&Bytes>, end: Option<&Bytes>) -> Result<Self, String> {
        let begin = begin.cloned().unwrap_or_default();
        let is_ordered = end.is_none_or(|end| *end > begin);
        is_ordered
            .then(|| Self {
                begin,
                end: end.cloned().unwrap_or(Bytes::from_static(LAST_NAME)),
                count: USUAL_COUNT,
                skipped: 0,
                stages: Vec::new(),
            })
            .ok_or_else(|| "end must be larger than begin".into())
    }

    fn narrowed(mut self, word: &Bytes) -> Result<Self, String> {
        let split = Split::of(word);
        let name = plain(split.name);
        let value = split.value.ok_or_else(|| {
            format!("invalid option string `{name}'. String must specify a value using `='.")
        })?;
        match split.name {
            b"limit" => {
                self.count =
                    bounded(value, 1).ok_or_else(|| format!("invalid limit `{}'", plain(value)))?;
            }
            b"offset" => {
                self.skipped = bounded(value, 0)
                    .ok_or_else(|| format!("invalid offset `{}'", plain(value)))?;
            }
            b"state" => {
                let stages = value.split(|letter| *letter == b',').map(Stage::named);
                let stages: Option<Vec<_>> = stages.collect();
                self.stages.extend(stages.ok_or_else(|| {
                    let states = String::from_utf8_lossy(value);
                    format!("unrecognized tenant state(s) `{states}'.")
                })?);
            }
            _ => Err(format!("unrecognized parameter `{name}'."))?,
        }
        Ok(self)
    }

    fn read(words: &[Bytes]) -> Result<Self, String> {
        let listing = Self::between(words.first(), words.get(1))?;
        let options = words.get(2..).unwrap_or_default();
        options.iter().try_fold(listing, Self::narrowed)
    }

    pub fn of_groups(words: &[Bytes]) -> Result<Self, String> {
        let mut listing = Self::between(words.first(), words.get(1))?;
        if let Some(count) = words.get(2) {
            listing.count = bounded(count, 1)
                .ok_or_else(|| format!("invalid limit `{}'", String::from_utf8_lossy(count)))?;
        }
        Ok(listing)
    }

    fn keys(&self) -> Result<KeyRange, Fault> {
        let [begin, end] = [&self.begin, &self.end].map(|name| joined(TENANTS, name));
        KeyRange::new(begin, end).map_err(Fault::genuine)
    }
}

pub async fn registration<D: Desk>(
    desk: &D,
    transaction: &D::Transaction,
) -> Result<Registration, Fault> {
    match transaction.property(REGISTRATION).await? {
        None => Ok(Registration::default()),
        Some(stored) => desk.registration(&stored).await,
    }
}

pub async fn cluster_kind<D: Desk>(
    desk: &D,
    transaction: &D::Transaction,
) -> Result<ClusterKind, Fault> {
    let known = registration(desk, transaction).await?;
    Ok(known.kind)
}

fn apply(
    desk: &impl Desk,
    transaction: &impl Transaction,
    name: &[u8],
    settings: &Settings,
) -> Result<(), Fault> {
    settings.iter().try_for_each(|(setting, value)| {
        let key = setting_key(name, setting);
        match (&setting[..] == CLUSTER, value) {
            (true, _) => {
                desk.warn("ERROR: assigned_cluster is only valid in metacluster configuration.\n");
                Err(Fault::genuine(ErrorCode::INVALID_TENANT_CONFIGURATION))
            }
            (false, Some(value)) => transaction.set(&key, value),
            (false, None) => transaction.clear(&KeyRange::single(key)),
        }
    })
}

async fn edit<D: Desk>(
    desk: &D,
    order: TenantOrder<'_>,
    ending: &str,
    alone: impl AsyncFn(&D::Transaction) -> Result<(), Fault>,
) -> Result<Verdict, Fault> {
    let describe = |complaint: &str| format!("ERROR: {complaint}\n");
    let verdict = attempt_and_describe(desk, EDITOR, describe, async |transaction| {
        match cluster_kind(desk, transaction).await? {
            ClusterKind::Management => desk.order_tenant(&order).await?,
            _ => {
                alone(transaction).await?;
                transaction.commit().await?;
            }
        }
        Ok(Verdict::Done)
    })
    .await?;
    if verdict == Verdict::Done {
        desk.tell(ending);
    }
    Ok(verdict)
}

async fn create(desk: &impl Desk, words: &[Bytes]) -> Result<Verdict, Fault> {
    match words {
        [name, options @ ..] if options.len() < 3 => {
            match read_settings(options, options.len(), Unsetting::Unknown) {
                Err(complaint) => Ok(refuse(desk, &complaint)),
                Ok(settings) => {
                    let key = joined(TENANTS, name);
                    let is_checked = Cell::new(false);
                    let order = TenantOrder::Create {
                        name,
                        settings: &settings,
                    };
                    let ending = format!("The tenant `{}' has been created\n", printable(name));
                    edit(desk, order, &ending, async |transaction| {
                        if !is_checked.get() {
                            let existing = transaction.property(&key).await?;
                            is_checked.set(existing.is_none());
                        }
                        match is_checked.get() {
                            false => Err(Fault::genuine(ErrorCode::TENANT_ALREADY_EXISTS)),
                            true => {
                                transaction.set(&key, b"")?;
                                apply(desk, transaction, name, &settings)
                            }
                        }
                    })
                    .await
                }
            }
        }
        _ => Ok(explain(desk, CREATE_USAGE)),
    }
}

async fn delete(desk: &impl Desk, words: &[Bytes]) -> Result<Verdict, Fault> {
    match words {
        [name] => {
            let key = joined(TENANTS, name);
            let is_checked = Cell::new(false);
            let ending = format!("The tenant `{}' has been deleted\n", printable(name));
            let order = TenantOrder::Delete { name };
            edit(desk, order, &ending, async |transaction| {
                if !is_checked.get() {
                    let existing = transaction.property(&key).await?;
                    is_checked.set(existing.is_some());
                }
                match is_checked.get() {
                    false => Err(Fault::genuine(ErrorCode::TENANT_NOT_FOUND)),
                    true => transaction.clear(&KeyRange::single(key.clone())),
                }
            })
            .await
        }
        _ => Ok(explain(desk, DELETE_USAGE)),
    }
}

fn tenant_id(word: &[u8]) -> Result<i64, String> {
    number::whole(word)
        .filter(|id| *id >= 0)
        .ok_or_else(|| format!("invalid ID `{}'", plain(word)))
}

async fn delete_by_id(desk: &impl Desk, words: &[Bytes]) -> Result<Verdict, Fault> {
    match words {
        [word] => {
            let describe = |complaint: &str| format!("ERROR: {complaint}\n");
            attempt_and_describe(desk, EDITOR, describe, async |transaction| {
                let kind = cluster_kind(desk, transaction).await?;
                match (kind, tenant_id(word)) {
                    (ClusterKind::Management, Ok(id)) => {
                        desk.order_tenant(&TenantOrder::DeleteId(id)).await?;
                        let id = printable(word);
                        desk.tell(&format!("The tenant with ID `{id}' has been deleted\n"));
                        Ok(Verdict::Done)
                    }
                    (ClusterKind::Management, Err(complaint)) => Ok(refuse(desk, &complaint)),
                    _ => Ok(refuse(
                        desk,
                        "delete by ID should only be run on a management cluster.",
                    )),
                }
            })
            .await
        }
        _ => Ok(explain(desk, DELETE_ID_USAGE)),
    }
}

pub fn numbered<'a>(names: impl Iterator<Item = &'a [u8]>) -> String {
    let line = |(index, name)| format!("  {}. {}\n", index + 1, printable(name));
    names.enumerate().map(line).collect()
}

async fn list(desk: &impl Desk, words: &[Bytes]) -> Result<Verdict, Fault> {
    match (words.len(), Listing::read(words)) {
        (6.., _) => Ok(explain(desk, LIST_USAGE)),
        (_, Err(complaint)) => Ok(refuse(desk, &complaint)),
        (_, Ok(listing)) => {
            let describe = |complaint: &str| format!("ERROR: {complaint}\n");
            attempt_and_describe(desk, READER, describe, async |transaction| {
                let names = match cluster_kind(desk, transaction).await? {
                    ClusterKind::Management => desk.list_tenants(&listing).await?,
                    _ => {
                        let count = listing.count as usize;
                        let rows = transaction.properties(&listing.keys()?, count).await?;
                        let name = |key: Bytes| key.slice(TENANTS.len()..);
                        let rows = rows.every().into_iter();
                        rows.map(|row| name(row.key)).collect()
                    }
                };
                match (names.is_empty(), words) {
                    (false, _) => desk.tell(&numbered(names.iter().map(|name| &name[..]))),
                    (true, []) => desk.tell("The cluster has no tenants\n"),
                    (true, _) => {
                        desk.tell("The cluster has no tenants in the specified range\n");
                    }
                }
                Ok(Verdict::Done)
            })
            .await
        }
    }
}

pub fn shown_document(name: &str, document: Json) -> Vec<u8> {
    let document = Json::object([(name, document), ("type", Json::Text(b"success".to_vec()))]);
    [&document.pretty(Spelling::Bytes)[..], b"\n"].concat()
}

pub fn refused_document(reason: &str) -> Vec<u8> {
    let document = Json::object([
        ("error", Json::Text(reason.into())),
        ("type", Json::Text(b"error".to_vec())),
    ]);
    [&document.pretty(Spelling::Bytes)[..], b"\n"].concat()
}

fn lines(document: &Json) -> Option<Vec<u8>> {
    let text = |name: &str| document.member(name).and_then(Json::as_text);
    let shown = |name: &str| document.member(name)?.member("printable")?.as_text();
    let id: i64 = document.member("id")?.as_integer()?;
    let twice = |text: &[u8]| printable(text).into_bytes();
    let known = [
        ("prefix", Some(twice(shown("prefix")?))),
        ("name", shown("name").map(<[u8]>::to_vec)),
        ("tenant state", text("tenant_state").map(twice)),
        ("lock state", Some(text("lock_state")?.to_vec())),
        ("lock id", text("lock_id").map(<[u8]>::to_vec)),
        ("tenant group", shown("tenant_group").map(<[u8]>::to_vec)),
        ("assigned cluster", shown("assigned_cluster").map(twice)),
        ("error", text("error").map(<[u8]>::to_vec)),
    ];
    let known = known.into_iter().filter_map(|(title, value)| {
        Some([&b"  "[..], title.as_bytes(), b": ", &value?, b"\n"].concat())
    });
    let first = format!("  id: {id}\n").into_bytes();
    Some([first].into_iter().chain(known).flatten().collect())
}

fn read_document(stored: &[u8]) -> Result<Json, Fault> {
    Json::read(stored, Spelling::Bytes)
        .map_err(|_| Fault::violated("a tenant is described in JSON"))
}

pub async fn answer<D: Desk>(
    desk: &D,
    format: Format,
    reason: impl Fn(&Fault) -> Option<String>,
    work: impl AsyncFn(&D::Transaction) -> Result<Vec<u8>, Fault>,
) -> Result<Verdict, Fault> {
    let transaction = desk.begin(Place::Cluster);
    let is_final = |fault: &Fault| fault.code == ErrorCode::SPECIAL_KEYS_API_FAILURE;
    match persevere_unless(&transaction, READER, is_final, work).await {
        Ok(answer) => {
            desk.say(&answer);
            Ok(Verdict::Done)
        }
        Err(Fault::CANCELLED) => Err(Fault::CANCELLED),
        Err(fault) => {
            let reason = match (is_final(&fault), reason(&fault)) {
                (true, _) => Some(complaint(&transaction).await?),
                (false, None) if format == Format::Json => Some(desk.reason(fault.clone())),
                (false, known) => known,
            };
            match (format, reason) {
                (_, None) => Err(fault),
                (Format::Json, Some(reason)) => {
                    desk.say(&refused_document(&reason));
                    Ok(Verdict::Failed)
                }
                (Format::Lines, Some(reason)) => Ok(refuse(desk, &reason)),
            }
        }
    }
}

async fn describe<D: Desk>(
    desk: &D,
    subject: Subject<'_>,
    format: Format,
) -> Result<Verdict, Fault> {
    answer(
        desk,
        format,
        |_| None,
        async |transaction| {
            let stored = match (cluster_kind(desk, transaction).await?, subject) {
                (ClusterKind::Standalone | ClusterKind::Data, Subject::Name(name)) => {
                    let stored = transaction.property(&joined(TENANTS, name)).await?;
                    stored.ok_or(Fault::genuine(ErrorCode::TENANT_NOT_FOUND))?
                }
                (kind, subject) => desk.tenant(transaction, kind, subject).await?,
            };
            let document = read_document(&stored)?;
            match format {
                Format::Json => Ok(shown_document("tenant", document)),
                Format::Lines => lines(&document)
                    .ok_or_else(|| Fault::violated("a tenant has an id and a prefix")),
            }
        },
    )
    .await
}

async fn get(desk: &impl Desk, words: &[Bytes]) -> Result<Verdict, Fault> {
    let format = Format::chosen(words.get(1..).unwrap_or_default());
    match (words.first(), format) {
        (Some(name), Some(format)) => describe(desk, Subject::Name(name), format).await,
        _ => Ok(explain(desk, GET_USAGE)),
    }
}

async fn get_by_id(desk: &impl Desk, words: &[Bytes]) -> Result<Verdict, Fault> {
    let format = Format::chosen(words.get(1..).unwrap_or_default());
    match (words.first().map(|word| tenant_id(word)), format) {
        (Some(Ok(id)), Some(format)) => describe(desk, Subject::Id(id), format).await,
        (Some(Err(complaint)), Some(_)) => Ok(refuse(desk, &complaint)),
        _ => Ok(explain(desk, GET_ID_USAGE)),
    }
}

async fn configure(desk: &impl Desk, words: &[Bytes]) -> Result<Verdict, Fault> {
    match words {
        [name, options @ ..] if !options.is_empty() => {
            let is_ignoring = options.last().is_some_and(|word| word == IGNORING);
            let end = options.len() - usize::from(is_ignoring);
            let room = match is_ignoring {
                true => Room::Ignored,
                false => Room::Respected,
            };
            match read_settings(options, end, Unsetting::Allowed) {
                Err(complaint) => Ok(refuse(desk, &complaint)),
                Ok(settings) => {
                    let order = TenantOrder::Configure {
                        name,
                        settings: &settings,
                        room,
                    };
                    let name_shown = printable(name);
                    let ending =
                        format!("The configuration for tenant `{name_shown}' has been updated\n");
                    edit(desk, order, &ending, async |transaction| {
                        apply(desk, transaction, name, &settings)
                    })
                    .await
                }
            }
        }
        _ => Ok(explain(desk, CONFIGURE_USAGE)),
    }
}

fn id_of(stored: &[u8]) -> Result<i64, Fault> {
    let document = read_document(stored)?;
    let id = document.member("id").and_then(Json::as_integer);
    id.ok_or_else(|| Fault::violated("a tenant has an id"))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Renaming {
    Due(i64),
    Finished,
}

fn next_renaming(
    first: Option<i64>,
    old: Option<i64>,
    new: Option<i64>,
) -> Result<Renaming, ErrorCode> {
    match (first, old, new) {
        (None, None, _) => Err(ErrorCode::TENANT_NOT_FOUND),
        (Some(first), _, Some(new)) if first == new => Ok(Renaming::Finished),
        (_, _, Some(_)) => Err(ErrorCode::TENANT_ALREADY_EXISTS),
        (None, Some(old), None) => Ok(Renaming::Due(old)),
        (Some(first), Some(old), None) if first == old => Ok(Renaming::Due(old)),
        _ => Err(ErrorCode::TENANT_NOT_FOUND),
    }
}

async fn rename(desk: &impl Desk, words: &[Bytes]) -> Result<Verdict, Fault> {
    match words {
        [old, new] => {
            let [old_key, new_key] = [old, new].map(|name| joined(TENANTS, name));
            let first = Cell::new(None);
            let describe = |complaint: &str| format!("ERROR: {complaint}\n");
            let told = || {
                let (old, new) = (printable(old), printable(new));
                desk.tell(&format!("The tenant `{old}' has been renamed to `{new}'\n"));
                Ok(Verdict::Done)
            };
            attempt_and_describe(
                desk,
                EDITOR,
                describe,
                async |transaction| match cluster_kind(desk, transaction).await? {
                    ClusterKind::Management => {
                        let order = TenantOrder::Rename { name: old, new };
                        desk.order_tenant(&order).await?;
                        told()
                    }
                    _ => {
                        let (stored_old, stored_new) = try_join!(
                            transaction.property(&old_key),
                            transaction.property(&new_key)
                        )?;
                        let ids = [stored_old, stored_new]
                            .map(|stored| stored.map(|stored| id_of(&stored)).transpose());
                        let [old_id, new_id] = ids;
                        let next = next_renaming(first.get(), old_id?, new_id?);
                        match next.map_err(Fault::genuine)? {
                            Renaming::Finished => Ok(Verdict::Done),
                            Renaming::Due(id) => {
                                first.set(Some(id));
                                transaction.set(&joined(RENAMES, old), new)?;
                                transaction.commit().await?;
                                told()
                            }
                        }
                    }
                },
            )
            .await
        }
        _ => Ok(explain(desk, RENAME_USAGE)),
    }
}

fn padded_id(word: &[u8]) -> Result<Uid, String> {
    let missing = UID_DIGITS.saturating_sub(word.len());
    let whole = [&vec![b'0'; missing][..], word].concat();
    Uid::parse(&whole).ok_or_else(|| {
        let word = String::from_utf8_lossy(word);
        format!("ERROR: Couldn't not parse `{word}' as a valid UID")
    })
}

async fn change_access(
    desk: &impl Desk,
    name: &[u8],
    access: Access,
    id: Uid,
) -> Result<Verdict, Fault> {
    let transaction = desk.begin(Place::Cluster);
    let is_final = |fault: &Fault| fault.code == ErrorCode::TENANT_LOCKED;
    let changed =
        persevere_unless(
            &transaction,
            READER,
            is_final,
            async |transaction| match cluster_kind(desk, transaction).await? {
                ClusterKind::Management => {
                    let order = TenantOrder::Lock { name, access, id };
                    desk.order_tenant(&order).await?;
                    Ok(Verdict::Done)
                }
                _ => {
                    transaction.claim(Privilege::SystemKeys)?;
                    match transaction.property(&joined(TENANTS, name)).await? {
                        None => {
                            let name = printable(name);
                            Ok(refuse(desk, &format!("Tenant `{name}' does not exist")))
                        }
                        Some(stored) => {
                            let tenant = id_of(&stored)?;
                            desk.lock_tenant(transaction, tenant, access, id).await?;
                            transaction.commit().await?;
                            Ok(Verdict::Done)
                        }
                    }
                }
            },
        )
        .await;
    match (changed, access) {
        (Ok(Verdict::Done), Access::Open) => {
            desk.say(&[b"Unlocked tenant `", name, b"'\n"].concat());
            Ok(Verdict::Done)
        }
        (Ok(Verdict::Done), _) => {
            let ending = format!("' with UID `{id}'\n");
            desk.say(&[b"Locked tenant `", name, ending.as_bytes()].concat());
            Ok(Verdict::Done)
        }
        (Err(fault), Access::Open) if is_final(&fault) => Ok(refuse(desk, "Wrong lock UID")),
        (Err(fault), _) if is_final(&fault) => {
            Ok(refuse(desk, "Tenant locked with a different UID"))
        }
        (changed, _) => changed,
    }
}

async fn lock(desk: &impl Desk, words: &[Bytes]) -> Result<Verdict, Fault> {
    match words {
        [name, rest @ ..] if rest.len() < 3 => {
            let access = match rest.first().map(|word| &word[..]) {
                None | Some(b"rw") => Ok(Access::Closed),
                Some(b"w") => Ok(Access::Reading),
                Some(other) => Err(format!("Invalid lock type `{}'", printable(other))),
            };
            let id = match rest.get(1) {
                None => Ok(desk.unique_id()),
                Some(word) => padded_id(word),
            };
            match (access, id) {
                (Err(complaint), _) => Ok(refuse(desk, &complaint)),
                (_, Err(complaint)) => {
                    desk.warn(&complaint);
                    Ok(Verdict::Failed)
                }
                (Ok(access), Ok(id)) => change_access(desk, name, access, id).await,
            }
        }
        _ => Ok(explain(desk, LOCK_USAGE)),
    }
}

async fn unlock(desk: &impl Desk, words: &[Bytes]) -> Result<Verdict, Fault> {
    match words {
        [name, word] => match padded_id(word) {
            Err(complaint) => {
                desk.warn(&complaint);
                Ok(Verdict::Failed)
            }
            Ok(id) => change_access(desk, name, Access::Open, id).await,
        },
        _ => Ok(explain(desk, UNLOCK_USAGE)),
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Deed {
    Create,
    Delete,
    DeleteById,
    List,
    Get,
    GetById,
    Configure,
    Rename,
    Lock,
    Unlock,
}

impl Deed {
    pub fn named(word: &[u8]) -> Option<Self> {
        match word {
            b"create" => Some(Self::Create),
            b"delete" => Some(Self::Delete),
            b"deleteId" => Some(Self::DeleteById),
            b"list" => Some(Self::List),
            b"get" => Some(Self::Get),
            b"getId" => Some(Self::GetById),
            b"configure" => Some(Self::Configure),
            b"rename" => Some(Self::Rename),
            b"lock" => Some(Self::Lock),
            b"unlock" => Some(Self::Unlock),
            _ => None,
        }
    }
}

pub async fn run(desk: &impl Desk, deed: Deed, words: &[Bytes]) -> Result<Verdict, Fault> {
    match deed {
        Deed::Create => create(desk, words).await,
        Deed::Delete => delete(desk, words).await,
        Deed::DeleteById => delete_by_id(desk, words).await,
        Deed::List => list(desk, words).await,
        Deed::Get => get(desk, words).await,
        Deed::GetById => get_by_id(desk, words).await,
        Deed::Configure => configure(desk, words).await,
        Deed::Rename => rename(desk, words).await,
        Deed::Lock => lock(desk, words).await,
        Deed::Unlock => unlock(desk, words).await,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn words(line: &'static str) -> Vec<Bytes> {
        line.split(' ').map(Bytes::from).collect()
    }

    fn settings(line: &'static str, end: usize) -> Result<Settings, String> {
        read_settings(&words(line), end, Unsetting::Allowed)
    }

    #[test]
    fn settings_are_set_or_unset() {
        let group = |value: Option<&'static str>| {
            Ok(Settings::from([(
                "tenant_group".into(),
                value.map(Bytes::from),
            )]))
        };
        assert_eq!(settings("tenant_group=a=b", 1), group(Some("a=b")));
        assert_eq!(settings("tenant_group=", 1), group(Some("")));
        assert_eq!(settings("unset tenant_group", 2), group(None));
        assert_eq!(settings("ignore_capacity_limit", 0), Ok(Settings::new()));
    }

    #[test]
    fn wrong_settings_are_explained() {
        let cases = [
            (
                "unset",
                1,
                "`unset' specified without a configuration parameter.",
            ),
            (
                "unset ignore_capacity_limit",
                1,
                "unrecognized configuration parameter `ignore_capacity_limit'.",
            ),
            (
                "tenant_group",
                1,
                "invalid configuration string `tenant_group'. String must specify a value using `='.",
            ),
            (
                "tenant_group=a tenant_group=b",
                2,
                "configuration parameter `tenant_group' specified more than once.",
            ),
        ];
        cases.into_iter().for_each(|(line, end, complaint)| {
            assert_eq!(settings(line, end), Err(complaint.into()), "{line}");
        });
    }

    #[test]
    fn a_listing_is_narrowed_by_its_options() {
        let listing = Listing::read(&words("a c limit=5 offset=2 state=Ready,error"));
        let expected = Listing {
            begin: "a".into(),
            end: "c".into(),
            count: 5,
            skipped: 2,
            stages: vec![Stage::Ready, Stage::Error],
        };
        assert_eq!(listing, Ok(expected));
        let refused = |line| Listing::read(&words(line)).expect_err(line);
        assert_eq!(refused("b a"), "end must be larger than begin");
        assert_eq!(refused("a b limit=0"), "invalid limit `0'");
        assert_eq!(refused("a b offset=-1"), "invalid offset `-1'");
        assert_eq!(refused("a b state=x"), "unrecognized tenant state(s) `x'.");
        assert_eq!(refused("a b x=1"), "unrecognized parameter `x'.");
    }

    #[test]
    fn a_rename_is_not_repeated() {
        use ErrorCode as Code;
        assert_eq!(next_renaming(None, Some(1), None), Ok(Renaming::Due(1)));
        assert_eq!(
            next_renaming(None, None, Some(2)),
            Err(Code::TENANT_NOT_FOUND)
        );
        assert_eq!(
            next_renaming(None, Some(1), Some(2)),
            Err(Code::TENANT_ALREADY_EXISTS)
        );
        assert_eq!(
            next_renaming(Some(1), None, Some(1)),
            Ok(Renaming::Finished)
        );
        assert_eq!(
            next_renaming(Some(1), Some(3), None),
            Err(Code::TENANT_NOT_FOUND)
        );
    }

    #[test]
    fn a_tenant_is_shown_line_by_line() {
        let stored = br#"{"id":7,"lock_state":"unlocked","name":{"printable":"a"},"prefix":{"printable":"\\x00"}}"#;
        let document = read_document(stored).expect("a document");
        let shown = lines(&document).expect("a tenant");
        let expected = "  id: 7\n  prefix: \\\\x00\n  name: a\n  lock state: unlocked\n";
        assert_eq!(String::from_utf8_lossy(&shown), expected);
        assert_eq!(id_of(stored), Ok(7));
    }

    #[test]
    fn a_short_lock_id_is_padded() {
        assert_eq!(padded_id(b"1f"), Ok(Uid([0, 31])));
        assert_eq!(padded_id(b"nonsense").ok(), Some(Uid::default()));
        assert!(padded_id(&[b'1'; 33]).is_err());
    }
}
