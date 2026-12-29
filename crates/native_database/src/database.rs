use std::{
    cell::{Cell, OnceCell, RefCell},
    collections::HashMap,
    path::PathBuf,
    rc::{Rc, Weak},
};

use bytes::Bytes;
use crustacean_backup::database::{Database, Dialect};
use crustacean_core::{error::ErrorCode, smoother::Smoother, version::Version};
use crustacean_native_client::{
    admission::Addressing,
    patience::Backoff,
    rounds::{Generation as Change, Lookout, look_out},
    settings::{Setting, Settings},
    watch_book::WatchBook,
};
use crustacean_native_network::station::{Native, NativeNetwork};
use crustacean_runtime::{
    crew::Crew,
    fault::Fault,
    host::{Host, Hosted, Operation},
    promise::{Promise, Promised},
    trigger::{Trigger, Watched},
};
use crustacean_wire::{domain::Flag, interface::coordination::ClientDbInfo};
use futures::{FutureExt, future::pending};

use crate::{
    atlas::Atlas,
    circle::QueueModel,
    conduct::{Conduct, Consequence},
    feeds::FeedBook,
    knobs::{BALANCING, NEWEST_API, PROXY_BACKOFF},
    leader::{self, Leadership},
    proxies::{Generation, Proxies, is_same_generation},
    record::Record,
    registrar::{Directory, follow},
    restraint::Restraint,
    settings::Bulletin,
    tenant::NativeTenant,
    transaction::NativeTransaction,
    versions::{Answer, Batcher, Terms},
    watching::Sentinel,
};

const TENANTS_DISABLED: u32 = 0;
const TENANTS_REQUIRED: u32 = 2;
const MANAGEMENT: i32 = 1;
const READ_TAG_RATE: &[u8] = b"config/transaction_tag_sample_rate";
const USUAL_READ_TAG_RATE: f64 = 0.01;
const MIDDLE_SHARD: f64 = 1e7;
const SMOOTHING: f64 = 5.0;

fn middle_shard() -> Smoother {
    let mut smoother = Smoother::new(SMOOTHING);
    smoother.reset(MIDDLE_SHARD);
    smoother
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Sharing {
    #[default]
    Alone,
    WithOtherClients,
}

#[derive(Clone, Debug)]
pub struct Preferences {
    pub datacenter: Option<Bytes>,
    pub api_version: i32,
    pub sharing: Sharing,
}

impl Default for Preferences {
    fn default() -> Self {
        Self {
            datacenter: None,
            api_version: NEWEST_API,
            sharing: Sharing::default(),
        }
    }
}

struct Core {
    network: NativeNetwork,
    record: Rc<Record>,
    directory: Directory,
    leadership: OnceCell<Leadership>,
    bulletin: OnceCell<Rc<Bulletin>>,
    proxies: RefCell<Rc<Proxies>>,
    changed: Trigger,
    model: QueueModel,
    atlas: Atlas,
    feeds: FeedBook,
    backoff: Cell<Backoff>,
    batchers: RefCell<HashMap<Terms, Batcher>>,
    watches: WatchBook<Sentinel>,
    watching: Cell<usize>,
    oldest: Cell<Version>,
    restraint: Restraint,
    middle_shard: RefCell<Smoother>,
    api_version: i32,
    sharing: Sharing,
    conduct: Conduct,
    crew: Crew,
}

#[derive(Clone)]
pub struct NativeDatabase(Rc<Core>);

#[derive(Clone)]
pub struct Acquaintance(Weak<Core>);

impl Acquaintance {
    pub fn meet(&self) -> Option<NativeDatabase> {
        self.0.upgrade().map(NativeDatabase)
    }
}

pub struct WatchSeat(NativeDatabase);

impl Drop for WatchSeat {
    fn drop(&mut self) {
        let watching = &self.0.0.watching;
        watching.set(watching.get() - 1);
    }
}

struct Lookouts {
    network: NativeNetwork,
    core: Weak<Core>,
    directory: Directory,
    known: RefCell<Option<ClientDbInfo>>,
}

#[derive(Clone)]
struct Watchman(Rc<Lookouts>);

impl Hosted for Watchman {
    type Host = Native;

    fn host(&self) -> &Native {
        self.0.network.station()
    }
}

impl Lookout for Watchman {
    fn changed(&self) -> Operation<()> {
        self.0.directory.next_change().boxed_local()
    }

    fn failed(&self) -> Operation<()> {
        pending().boxed_local()
    }

    fn generation(&self) -> Change {
        let current = self.0.directory.get();
        let known = self.0.known.borrow();
        match is_same_generation(current.as_ref(), known.as_ref()) {
            true => Change::Same,
            false => Change::Recovered,
        }
    }

    fn doubt(&self) -> f64 {
        0.0
    }

    fn probe(&self) {}

    fn adopt(&self) {
        let info = self.0.directory.get();
        if let Some(core) = self.0.core.upgrade() {
            let proxies = Proxies::of(&self.0.network, info.as_ref());
            let earlier = core.proxies.replace(Rc::new(proxies));
            drop(earlier);
            core.changed.fire();
        }
        self.0.known.replace(info);
    }
}

impl NativeDatabase {
    pub fn open(network: &NativeNetwork, path: PathBuf) -> Result<Self, Fault> {
        let record = Rc::new(Record::open(path)?);
        Ok(Self::with(network, record, Preferences::default()))
    }

    pub fn with(network: &NativeNetwork, record: Rc<Record>, preferences: Preferences) -> Self {
        let host = network.station().clone();
        let directory: Directory = Rc::new(Watched::new(None));
        let database = Self(Rc::new(Core {
            network: network.clone(),
            record: record.clone(),
            directory: directory.clone(),
            leadership: OnceCell::new(),
            bulletin: OnceCell::new(),
            proxies: RefCell::new(Rc::new(Proxies::of(network, None))),
            changed: Trigger::default(),
            model: QueueModel::new(host, BALANCING),
            atlas: Atlas::new(network, preferences.datacenter),
            feeds: FeedBook::default(),
            backoff: Cell::default(),
            batchers: RefCell::default(),
            watches: WatchBook::default(),
            watching: Cell::default(),
            oldest: Cell::new(Version(i64::MAX)),
            restraint: Restraint::default(),
            middle_shard: RefCell::new(middle_shard()),
            api_version: preferences.api_version,
            sharing: preferences.sharing,
            conduct: Conduct::new(preferences.api_version),
            crew: Crew::default(),
        }));
        let watchman = Watchman(Rc::new(Lookouts {
            network: network.clone(),
            core: Rc::downgrade(&database.0),
            directory: directory.clone(),
            known: RefCell::default(),
        }));
        database.0.crew.add(look_out(watchman));
        let following = follow(network.clone(), record, directory);
        database.0.crew.add(following);
        database
    }

    pub fn close(&self) {
        self.0.crew.dismiss();
        let batchers = self.0.batchers.take();
        drop(batchers);
        self.0.model.close();
    }

    pub fn api_version(&self) -> i32 {
        self.0.api_version
    }

    pub fn sharing(&self) -> Sharing {
        self.0.sharing
    }

    pub fn conduct(&self) -> &Conduct {
        &self.0.conduct
    }

    pub fn option(&self, code: i32, value: Option<&[u8]>) -> Result<(), Fault> {
        match self.0.conduct.choose(code, value)? {
            Consequence::Nothing => self.0.atlas.limit(self.0.conduct.most_locations()),
            Consequence::Relocated(datacenter) => self.0.atlas.relocate(datacenter),
        }
        Ok(())
    }

    pub fn host(&self) -> &Native {
        self.0.network.station()
    }

    pub fn network(&self) -> &NativeNetwork {
        &self.0.network
    }

    pub fn record(&self) -> &Record {
        &self.0.record
    }

    pub fn leadership(&self) -> Leadership {
        let begin = || {
            let leadership: Leadership = Rc::new(Watched::new(None));
            let (network, cluster) = (self.0.network.clone(), self.0.record.cluster());
            let following = leader::follow(network, cluster, leadership.clone());
            self.0.crew.add(following);
            leadership
        };
        self.0.leadership.get_or_init(begin).clone()
    }

    pub fn acquaintance(&self) -> Acquaintance {
        Acquaintance(Rc::downgrade(&self.0))
    }

    fn bulletin(&self) -> &Rc<Bulletin> {
        self.0.bulletin.get_or_init(|| {
            let bulletin = Rc::new(Bulletin {
                settings: Rc::default(),
                opened: Promise::default(),
            });
            let directory = self.0.directory.clone();
            self.0.crew.add(bulletin.follow(self, directory));
            bulletin
        })
    }

    pub fn settings(&self) -> Rc<Settings> {
        self.bulletin().settings.clone()
    }

    pub fn settings_known(&self) -> Promised<()> {
        self.bulletin().opened.promised()
    }

    pub fn directory(&self) -> Option<ClientDbInfo> {
        self.0.directory.get()
    }

    pub async fn connected(&self) -> Result<(), Fault> {
        while self.0.directory.with(Option::is_none) {
            self.0.directory.next_change().await?;
        }
        Ok(())
    }

    pub fn model(&self) -> QueueModel {
        self.0.model.clone()
    }

    pub fn atlas(&self) -> &Atlas {
        &self.0.atlas
    }

    pub fn feeds(&self) -> &FeedBook {
        &self.0.feeds
    }

    pub fn watches(&self) -> &WatchBook<Sentinel> {
        &self.0.watches
    }

    pub fn take_watch_seat(&self) -> Result<WatchSeat, Fault> {
        let watching = self.0.watching.get();
        (watching < self.0.conduct.most_watches())
            .then(|| {
                self.0.watching.set(watching + 1);
                WatchSeat(self.clone())
            })
            .ok_or(Fault::genuine(ErrorCode::TOO_MANY_WATCHES))
    }

    pub fn proxies(&self, wanted: Generation) -> Option<Rc<Proxies>> {
        let proxies = self.0.proxies.borrow().clone();
        let is_seated = !proxies.commit.circle().is_empty() && !proxies.grv.circle().is_empty();
        (is_seated && proxies.serve(wanted)).then_some(proxies)
    }

    pub fn proxies_changed(&self) -> Promised<()> {
        self.0.backoff.take();
        self.0.changed.next()
    }

    pub fn backoff(&self) -> Backoff {
        self.0.backoff.get()
    }

    pub fn relax(&self) {
        let mut backoff = self.0.backoff.get();
        backoff.relax(&PROXY_BACKOFF);
        self.0.backoff.set(backoff);
    }

    pub fn slow_down(&self) {
        let mut backoff = self.0.backoff.get();
        backoff.lengthen(&PROXY_BACKOFF);
        self.0.backoff.set(backoff);
    }

    pub fn restraint(&self) -> &Restraint {
        &self.0.restraint
    }

    pub fn middle_shard(&self) -> f64 {
        self.0.middle_shard.borrow().estimate(self.host().now())
    }

    pub fn note_middle_shard(&self, bytes: i64) {
        let mut middle_shard = self.0.middle_shard.borrow_mut();
        middle_shard.set_total(bytes as f64, self.host().now());
    }

    pub fn samples_reads(&self) -> bool {
        let rate = match self.settings().find(READ_TAG_RATE) {
            Some(Setting::Double(rate)) => rate,
            _ => USUAL_READ_TAG_RATE,
        };
        rate > 0.0 && self.host().uniform() <= rate
    }

    pub fn ask_version(&self, terms: Terms, tags: Vec<Bytes>) -> Promised<Answer> {
        let mut batchers = self.0.batchers.borrow_mut();
        batchers
            .entry(terms)
            .or_insert_with(|| Batcher::open(self.clone(), terms))
            .ask(tags)
    }

    pub fn admit(
        &self,
        tenant: Option<&NativeTenant>,
        addressing: Addressing,
    ) -> Result<(), Fault> {
        let refusal = self.0.directory.with(|info| {
            let info = info.as_ref();
            let kind = info.map(|info| info.cluster_type);
            let mode = info.map(|info| info.tenant_mode.mode);
            let is_provisional = || {
                let mut proxies = info.iter().flat_map(|info| &info.grv_proxies);
                proxies.all(|proxy| proxy.provisional == Flag::On)
            };
            match (addressing, kind, mode, tenant) {
                (Addressing::Raw, ..) => None,
                (_, Some(MANAGEMENT), ..) => Some(ErrorCode::MANAGEMENT_CLUSTER_INVALID_ACCESS),
                (_, _, Some(TENANTS_REQUIRED), None) => Some(ErrorCode::TENANT_NAME_REQUIRED),
                (_, _, Some(TENANTS_DISABLED), Some(_)) if !is_provisional() => {
                    Some(ErrorCode::TENANTS_DISABLED)
                }
                _ => None,
            }
        });
        refusal.map_or(Ok(()), |code| Err(Fault::genuine(code)))
    }

    pub fn note_version(&self, version: Version) {
        let oldest = &self.0.oldest;
        oldest.set(oldest.get().min(version));
    }

    pub fn validate(&self, version: Version) -> Result<(), Fault> {
        match version {
            Version(0) => Err(Fault::genuine(ErrorCode::CLIENT_INVALID_OPERATION)),
            version if version < self.0.oldest.get() => {
                Err(Fault::genuine(ErrorCode::TRANSACTION_TOO_OLD))
            }
            _ => Ok(()),
        }
    }
}

impl Database for NativeDatabase {
    type Transaction = NativeTransaction;

    fn begin(&self, dialect: Dialect) -> NativeTransaction {
        NativeTransaction::begin(self, dialect)
    }

    fn discard_unbound(&self, _: Dialect) {}
}
