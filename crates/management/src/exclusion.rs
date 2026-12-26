use std::{
    collections::BTreeSet,
    ffi::CStr,
    fmt::{Display, Formatter, Result as Written},
    net::{Ipv4Addr, Ipv6Addr},
    pin::pin,
};

use bytes::Bytes;
use crustacean_backup::database::{Attempt, Database, Dialect, Privilege, Transaction, persevere};
use crustacean_core::{
    address::{Address, Ip, Origin},
    key::KeyRange,
};
use crustacean_runtime::{
    event::{Event, Reporter, Severity},
    fault::Fault,
    host::Host,
    priority::Priority,
};
use futures::{FutureExt, select_biased, try_join};

use crate::{
    office::Office,
    staff::{Staff, Worker, every, workers},
};

pub const SERVERS: &[u8] = b"\xff/serverList/";
const LOGS: &[u8] = b"\xff/logs";
pub const LOCALITY: &[u8] = b"locality_";
pub const STORED: &[u8] = b"\xff/conf/";
pub const COMMANDED: &[u8] = b"\xff\xff/management/";
const NOWHERE: Ip = Ip::Four(0);
const UNKNOWN: Address = Address {
    flags: 1,
    ip: NOWHERE,
    port: 0,
    origin: Origin::Literal,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Exclusion {
    pub ip: Ip,
    pub port: u16,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Unreadable {
    Encrypted,
    Malformed,
}

fn ip_of(text: &str) -> Option<Ip> {
    let four = text.parse::<Ipv4Addr>().map(|ip| Ip::Four(ip.to_bits()));
    let six = || text.parse::<Ipv6Addr>().map(|ip| Ip::Six(ip.octets()));
    four.or_else(|_| six()).ok()
}

fn endpoint_of(text: &str) -> Option<Exclusion> {
    let (host, port) = text.rsplit_once(':')?;
    let bracketed = host
        .strip_prefix('[')
        .and_then(|host| host.strip_suffix(']'));
    let ip = match bracketed {
        Some(host) => host.parse::<Ipv6Addr>().ok().map(|ip| Ip::Six(ip.octets())),
        None => host
            .parse::<Ipv4Addr>()
            .ok()
            .map(|ip| Ip::Four(ip.to_bits())),
    }?;
    let port = port.parse().ok()?;
    Some(Exclusion { ip, port })
}

impl Exclusion {
    const INVALID: Self = Self {
        ip: NOWHERE,
        port: 0,
    };

    pub fn of(address: &Address) -> Self {
        Self {
            ip: address.ip,
            port: address.port,
        }
    }

    pub fn address(self) -> Address {
        Address {
            flags: 0,
            ip: self.ip,
            port: self.port,
            origin: Origin::Literal,
        }
    }

    pub fn key(&self, verdict: Verdict) -> Bytes {
        entry(STORED, verdict.servers(), self.to_string().as_bytes())
    }

    fn read(text: &[u8]) -> Result<Self, Unreadable> {
        let text = std::str::from_utf8(text).map_err(|_| Unreadable::Malformed)?;
        let text = text.strip_suffix("(fromHostname)").unwrap_or(text);
        let whole = ip_of(text).map(|ip| Self { ip, port: 0 });
        match (whole, text.strip_suffix(":tls")) {
            (Some(machine), _) => Ok(machine),
            (None, Some(text)) => {
                Err(endpoint_of(text).map_or(Unreadable::Malformed, |_| Unreadable::Encrypted))
            }
            (None, None) => endpoint_of(text).ok_or(Unreadable::Malformed),
        }
    }

    pub fn parse(host: &impl Host, text: &[u8]) -> Self {
        Self::read(text).unwrap_or_else(|unreadable| {
            let event = Event::new(Severity::Alarm, c"AddressExclusionParseError")
                .by(Reporter::Nobody)
                .detail(c"String", text);
            host.report(match unreadable {
                Unreadable::Malformed => event,
                Unreadable::Encrypted => event.detail(
                    c"Description",
                    "Address inclusion string should not include `:tls' suffix.",
                ),
            });
            Self::INVALID
        })
    }

    pub fn of_server(text: &[u8]) -> Option<Self> {
        let text = text.strip_suffix(b"(fromHostname)").unwrap_or(text);
        Self::read(text.strip_suffix(b":tls").unwrap_or(text)).ok()
    }

    pub fn is_valid(&self) -> bool {
        let known = match self.ip {
            Ip::Four(bits) => bits != 0,
            Ip::Six(octets) => octets != [0; 16],
        };
        known || self.port != 0
    }

    pub fn excludes(&self, address: &Address) -> bool {
        self.ip == address.ip && [0, address.port].contains(&self.port)
    }
}

impl Display for Exclusion {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> Written {
        match (self.port, self.ip) {
            (0, Ip::Six(octets)) => write!(formatter, "{}", Ipv6Addr::from(octets)),
            (0, ip) => write!(formatter, "{ip}"),
            (port, ip) => write!(formatter, "{ip}:{port}"),
        }
    }
}

pub fn covers(exclusions: &BTreeSet<Exclusion>, address: &Address) -> bool {
    let server = Exclusion::of(address);
    let machine = Exclusion { port: 0, ..server };
    exclusions.contains(&server) || exclusions.contains(&machine)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Verdict {
    Excluded = 0,
    Failed = 1,
}

impl Verdict {
    pub const EVERY: [Self; 2] = [Self::Excluded, Self::Failed];

    pub fn servers(self) -> &'static str {
        match self {
            Self::Excluded => "excluded",
            Self::Failed => "failed",
        }
    }

    pub fn localities(self) -> &'static str {
        match self {
            Self::Excluded => "excluded_locality",
            Self::Failed => "failed_locality",
        }
    }
}

fn entry(root: &[u8], list: &str, name: &[u8]) -> Bytes {
    [root, list.as_bytes(), b"/", name].concat().into()
}

async fn names(
    office: &impl Office,
    transaction: &impl Transaction,
    list: &'static str,
) -> Result<Vec<Bytes>, Fault> {
    let range = KeyRange::starting_with(entry(STORED, list, b""));
    let rows = transaction.scan(&range, office.limits().rows).await?;
    let names = every(office, rows)?;
    Ok(names
        .into_iter()
        .map(|(key, _)| key.slice(range.begin().len()..))
        .collect())
}

pub async fn servers(
    office: &impl Office,
    transaction: &impl Transaction,
    verdict: Verdict,
) -> Result<BTreeSet<Exclusion>, Fault> {
    let names = names(office, transaction, verdict.servers()).await?;
    Ok(names
        .iter()
        .map(|name| Exclusion::parse(office, name))
        .filter(Exclusion::is_valid)
        .collect())
}

pub async fn localities(
    office: &impl Office,
    transaction: &impl Transaction,
    verdict: Verdict,
) -> Result<BTreeSet<Bytes>, Fault> {
    let names = names(office, transaction, verdict.localities()).await?;
    Ok(names.into_iter().collect())
}

pub async fn all_localities(
    office: &impl Office,
    transaction: &impl Transaction,
) -> Result<BTreeSet<Bytes>, Fault> {
    let [excluded, failed] = Verdict::EVERY.map(|verdict| localities(office, transaction, verdict));
    let (excluded, failed) = try_join!(excluded, failed)?;
    Ok(excluded.into_iter().chain(failed).collect())
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Place {
    pub name: Bytes,
    pub value: Bytes,
}

impl From<&[u8]> for Place {
    fn from(locality: &[u8]) -> Self {
        let place = locality.strip_prefix(LOCALITY).unwrap_or(locality);
        place
            .iter()
            .position(|byte| *byte == b':')
            .map(|at| Self {
                name: Bytes::copy_from_slice(&place[..at]),
                value: Bytes::copy_from_slice(&place[at + 1..]),
            })
            .unwrap_or_default()
    }
}

pub fn at<'a, W: Worker>(
    workers: &'a [W],
    locality: &[u8],
) -> impl Iterator<Item = Exclusion> + use<'a, W> {
    let place = Place::from(locality);
    workers
        .iter()
        .filter(move |worker| worker.attribute(&place.name).as_ref() == Some(&place.value))
        .map(|worker| Exclusion::of(&worker.address()))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Route {
    Special,
    Direct,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Subject {
    Servers(Vec<Exclusion>),
    Localities(Vec<Bytes>),
    EveryLocality,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Order {
    pub subject: Subject,
    pub verdict: Verdict,
}

fn described(names: impl IntoIterator<Item = String>) -> String {
    let names = names.into_iter().collect::<Vec<_>>();
    match names.len() {
        0 => "[no items]".to_owned(),
        _ => names.join(","),
    }
}

impl Order {
    fn list(&self) -> &'static str {
        match self.subject {
            Subject::Servers(_) => self.verdict.servers(),
            Subject::Localities(_) | Subject::EveryLocality => self.verdict.localities(),
        }
    }

    fn names(&self) -> Vec<Bytes> {
        match &self.subject {
            Subject::Servers(servers) => servers
                .iter()
                .map(|server| server.to_string().into())
                .collect(),
            Subject::Localities(localities) => localities.clone(),
            Subject::EveryLocality => Vec::new(),
        }
    }

    fn describe(&self, event: Event, verdict: &'static std::ffi::CStr) -> Event {
        let names = self.names();
        let names = names
            .iter()
            .map(|name| String::from_utf8_lossy(name).into_owned());
        let subject = match self.subject {
            Subject::Servers(_) => c"Servers",
            Subject::Localities(_) | Subject::EveryLocality => c"Localities",
        };
        event
            .by(Reporter::Nobody)
            .detail(subject, described(names))
            .detail(verdict, i64::from(self.verdict == Verdict::Failed))
    }

    fn pardoned(&self, root: &[u8]) -> Vec<KeyRange> {
        let everything = KeyRange::starting_with(entry(root, self.list(), b""));
        match &self.subject {
            Subject::EveryLocality => vec![everything],
            Subject::Localities(localities) => localities
                .iter()
                .map(|name| KeyRange::single(entry(root, self.list(), name)))
                .collect(),
            Subject::Servers(servers) => servers
                .iter()
                .flat_map(|server| {
                    let key = entry(root, self.list(), server.to_string().as_bytes());
                    let ports = KeyRange::starting_with([&key[..], b":"].concat().into());
                    match (server.is_valid(), server.port) {
                        (false, _) => vec![everything.clone()],
                        (true, 0) => vec![KeyRange::single(key), ports],
                        (true, _) => vec![KeyRange::single(key)],
                    }
                })
                .collect(),
        }
    }

    async fn known(
        &self,
        office: &impl Office,
        transaction: &impl Transaction,
    ) -> Result<BTreeSet<Bytes>, Fault> {
        match self.subject {
            Subject::Servers(_) => Ok(servers(office, transaction, self.verdict)
                .await?
                .iter()
                .map(|server| server.to_string().into())
                .collect()),
            Subject::Localities(_) | Subject::EveryLocality => {
                localities(office, transaction, self.verdict).await
            }
        }
    }
}

const DIRECT: &[Privilege] = &[
    Privilege::SystemKeys,
    Privilege::FirstInLine,
    Privilege::LockAware,
    Privilege::ProvisionalProxies,
];
const EMERGENCY: &[Privilege] = &[
    Privilege::SystemKeys,
    Privilege::FirstInLine,
    Privilege::LockAware,
    Privilege::ProvisionalProxies,
    Privilege::RiskyWrites,
];
const SPECIAL: &[Privilege] = &[Privilege::RawAccess, Privilege::SpecialWrites];

pub fn renew_list(transaction: &impl Transaction, list: &str, change: &str) -> Result<(), Fault> {
    let key = Bytes::from([STORED, list.as_bytes()].concat());
    transaction.guard_reads(&KeyRange::single(key.clone()))?;
    transaction.set(&key, change.as_bytes())
}

pub async fn exclude(
    office: &impl Office,
    transaction: &impl Transaction,
    order: &Order,
) -> Result<(), Fault> {
    DIRECT
        .iter()
        .try_for_each(|privilege| transaction.claim(*privilege))?;
    let known = order.known(office, transaction).await?;
    let names = order.names().into_iter();
    let fresh = names
        .filter(|name| !known.contains(name))
        .collect::<Vec<_>>();
    fresh
        .iter()
        .try_for_each(|name| transaction.set(&entry(STORED, order.list(), name), b""))?;
    match fresh.is_empty() {
        true => Ok(()),
        false => renew_list(transaction, order.list(), &office.unique_id().to_string()),
    }?;
    let event = match order.subject {
        Subject::Servers(_) => Event::info(c"ExcludeServersCommit"),
        Subject::Localities(_) | Subject::EveryLocality => Event::info(c"ExcludeLocalitiesCommit"),
    };
    office.report(
        order
            .describe(event, c"ExcludeFailed")
            .detail(c"ExclusionUpdated", i64::from(!fresh.is_empty())),
    );
    Ok(())
}

fn command_exclusion(
    office: &impl Office,
    transaction: &impl Transaction,
    order: &Order,
) -> Result<(), Fault> {
    let force = [COMMANDED, b"options/", order.list().as_bytes(), b"/force"].concat();
    transaction.set(&force, b"")?;
    order
        .names()
        .iter()
        .try_for_each(|name| transaction.set(&entry(COMMANDED, order.list(), name), b""))?;
    let event = match order.subject {
        Subject::Servers(_) => Event::info(c"ExcludeServersSpecialKeySpaceCommit"),
        Subject::Localities(_) | Subject::EveryLocality => {
            Event::info(c"ExcludeLocalitiesSpecialKeySpaceCommit")
        }
    };
    office.report(order.describe(event, c"ExcludeFailed"));
    Ok(())
}

fn note_failure(office: &impl Office, event: Event, fault: &Fault) {
    office.report(event.by(Reporter::Nobody).because(*fault));
}

enum Stage {
    Running,
    Settled,
}

struct Witness<'a, O: Office> {
    office: &'a O,
    kind: &'static CStr,
    stage: Stage,
}

impl<'a, O: Office> Witness<'a, O> {
    fn of(office: &'a O, kind: &'static CStr) -> Self {
        Self {
            office,
            kind,
            stage: Stage::Running,
        }
    }

    fn note(&self, fault: &Fault) {
        note_failure(self.office, Event::info(self.kind), fault);
    }

    async fn settle(mut self, work: impl Future<Output = Result<(), Fault>>) -> Result<(), Fault> {
        let outcome = work.await;
        self.stage = Stage::Settled;
        outcome.inspect_err(|fault| self.note(fault))
    }
}

impl<O: Office> Drop for Witness<'_, O> {
    fn drop(&mut self) {
        match self.stage {
            Stage::Running => self.note(&Fault::CANCELLED),
            Stage::Settled => {}
        }
    }
}

fn begin_by_route<D: Database>(database: &D, dialect: Dialect) -> D::Transaction {
    database.discard_unbound(Dialect::ReadsItsWrites);
    database.discard_unbound(Dialect::Native);
    database.begin(dialect)
}

pub async fn exclude_everywhere(
    office: impl Office,
    database: impl Database,
    route: Route,
    order: Order,
) -> Result<(), Fault> {
    let attempt = async |transaction: &_| match route {
        Route::Direct => exclude(&office, transaction, &order).await,
        Route::Special => command_exclusion(&office, transaction, &order),
    };
    let (dialect, privileges) = match route {
        Route::Direct => (Dialect::Native, &[][..]),
        Route::Special => (Dialect::ReadsItsWrites, SPECIAL),
    };
    let failure = match order.subject {
        Subject::Servers(_) => c"ExcludeServersError",
        Subject::Localities(_) | Subject::EveryLocality => c"ExcludeLocalitiesError",
    };
    let transaction = begin_by_route(&database, dialect);
    persevere(&transaction, privileges, async |transaction| {
        let work = async {
            attempt(transaction).await?;
            transaction.commit().await
        };
        Witness::of(&office, failure).settle(work).await
    })
    .await
}

fn pardon(
    office: &impl Office,
    transaction: &impl Transaction,
    route: Route,
    order: &Order,
    change: &str,
) -> Result<(), Fault> {
    let root = match route {
        Route::Special => COMMANDED,
        Route::Direct => {
            renew_list(transaction, order.list(), change)?;
            STORED
        }
    };
    order
        .pardoned(root)
        .iter()
        .try_for_each(|range| transaction.clear(range))?;
    let event = match order.subject {
        Subject::Servers(_) => order.describe(Event::info(c"IncludeServersCommit"), c"Failed"),
        Subject::Localities(_) | Subject::EveryLocality => order
            .describe(Event::info(c"IncludeLocalitiesCommit"), c"Failed")
            .detail(
                c"IncludeAll",
                i64::from(order.subject == Subject::EveryLocality),
            ),
    };
    office.report(event);
    Ok(())
}

pub async fn include(
    office: impl Office,
    database: impl Database,
    route: Route,
    order: Order,
) -> Result<(), Fault> {
    let change = office.unique_id().to_string();
    let (dialect, privileges) = match route {
        Route::Direct => (Dialect::Native, EMERGENCY),
        Route::Special => (Dialect::ReadsItsWrites, SPECIAL),
    };
    let failure = match order.subject {
        Subject::Servers(_) => c"IncludeServersError",
        Subject::Localities(_) | Subject::EveryLocality => c"IncludeLocalitiesError",
    };
    let transaction = begin_by_route(&database, dialect);
    persevere(&transaction, privileges, async |transaction| {
        let work = async {
            pardon(&office, transaction, route, &order, &change)?;
            transaction.commit().await
        };
        Witness::of(&office, failure).settle(work).await
    })
    .await
}

pub async fn all_servers<S: Staff>(
    staff: &S,
    transaction: &impl Transaction,
) -> Result<BTreeSet<Exclusion>, Fault> {
    let mut staffing = pin!(workers(staff, transaction).fuse());
    let [excluded, failed] = Verdict::EVERY.map(|verdict| servers(staff, transaction, verdict));
    let localities = all_localities(staff, transaction);
    let mut lists = pin!(async { try_join!(excluded, failed, localities) }.fuse());
    let mut present = None;
    let (excluded, failed, localities) = select_biased! {
        lists = lists => lists,
        workers = staffing => {
            present = Some(workers);
            lists.await
        }
    }?;
    let listed = excluded.into_iter().chain(failed);
    match localities.is_empty() {
        true => Ok(listed.collect()),
        false => {
            let workers = match present {
                Some(workers) => workers,
                None => staffing.await,
            }?;
            let placed = localities
                .iter()
                .flat_map(|locality| at(&workers, locality));
            Ok(listed.chain(placed).collect())
        }
    }
}

const CHECKER: &[Privilege] = &[
    Privilege::ReadSystemKeys,
    Privilege::FirstInLine,
    Privilege::LockAware,
];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Patience {
    Once,
    UntilExcluded,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Progress {
    Excluded,
    Serving(BTreeSet<Address>),
}

impl From<BTreeSet<Address>> for Progress {
    fn from(serving: BTreeSet<Address>) -> Self {
        match serving.is_empty() {
            true => Self::Excluded,
            false => Self::Serving(serving),
        }
    }
}

async fn storing(
    office: &impl Office,
    transaction: &impl Transaction,
    exclusions: &BTreeSet<Exclusion>,
) -> Result<Progress, Fault> {
    let range = KeyRange::starting_with(SERVERS.into());
    let rows = transaction.scan(&range, office.limits().rows).await?;
    let contacts = every(office, rows)?
        .iter()
        .map(|(_, listing)| office.contact(listing))
        .collect::<Result<Vec<_>, Fault>>()?;
    let serving = contacts
        .into_iter()
        .flat_map(|contact| [Some(contact.primary), contact.secondary])
        .flatten()
        .filter(|address| covers(exclusions, address))
        .collect::<BTreeSet<_>>();
    Ok(serving.into())
}

pub async fn logs(
    office: &impl Office,
    transaction: &impl Transaction,
    exclusions: &BTreeSet<Exclusion>,
) -> Result<BTreeSet<Address>, Fault> {
    let listing = transaction
        .get(LOGS)
        .await?
        .ok_or_else(|| Fault::violated("the logs are listed"))?;
    Ok(office
        .logs(&listing)?
        .into_iter()
        .filter(|address| *address == UNKNOWN || covers(exclusions, address))
        .collect())
}

async fn logging(
    office: &impl Office,
    transaction: &impl Transaction,
    exclusions: &BTreeSet<Exclusion>,
) -> Result<Progress, Fault> {
    logs(office, transaction, exclusions)
        .await
        .map(Progress::from)
}

pub async fn progress(
    office: &impl Office,
    transaction: &impl Transaction,
    exclusions: &BTreeSet<Exclusion>,
) -> Result<Progress, Fault> {
    match exclusions.is_empty() {
        true => Ok(Progress::Excluded),
        false => {
            CHECKER
                .iter()
                .try_for_each(|privilege| transaction.claim(*privilege))?;
            match storing(office, transaction, exclusions).await? {
                Progress::Excluded => logging(office, transaction, exclusions).await,
                serving => Ok(serving),
            }
        }
    }
}

async fn follow_up(
    office: &impl Office,
    transaction: &impl Transaction,
    exclusions: &BTreeSet<Exclusion>,
    patience: Patience,
) -> Result<Option<BTreeSet<Address>>, Fault> {
    let progress = progress(office, transaction, exclusions).await?;
    match (progress, patience) {
        (Progress::Excluded, _) => Ok(Some(BTreeSet::new())),
        (Progress::Serving(serving), Patience::Once) => Ok(Some(serving)),
        (Progress::Serving(_), Patience::UntilExcluded) => {
            office.pause_about(1.0, Priority::DEFAULT_DELAY).await?;
            Ok(None)
        }
    }
}

pub async fn await_exclusion(
    office: impl Office,
    database: impl Database,
    exclusions: BTreeSet<Exclusion>,
    patience: Patience,
) -> Result<BTreeSet<Address>, Fault> {
    database.discard_unbound(Dialect::ReadsItsWrites);
    let mut serving = None;
    while serving.is_none() {
        let transaction = database.begin(Dialect::ReadsItsWrites);
        let followed = follow_up(&office, &transaction, &exclusions, patience);
        serving = match Attempt::on(&transaction).settle(followed).await {
            Ok(serving) => serving,
            Err(fault) => {
                note_failure(
                    &office,
                    Event::info(c"CheckForExcludingServersError"),
                    &fault,
                );
                transaction.recover(fault).await?;
                None
            }
        };
    }
    Ok(serving.unwrap_or_default())
}
