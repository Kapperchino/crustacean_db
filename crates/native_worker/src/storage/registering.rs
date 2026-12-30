use std::{cell::RefCell, rc::Rc};

use bytes::Bytes;
use crustacean_backup::database::{Database, Dialect, Privilege, Transaction};
use crustacean_core::{
    error::ErrorCode,
    key::KeyRange,
    tag::{Locality, Tag},
    version::Version,
};
use crustacean_native_client::admission::Operation as Code;
use crustacean_native_database::{
    database::NativeDatabase,
    listing::{listing, server_attribute},
    transaction::NativeTransaction,
};
use crustacean_native_network::service::Remote;
use crustacean_runtime::{
    event::{Event, Severity},
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
    promise::Promised,
};
use crustacean_storage_server::{
    registration::{History, Kind, Registrar, Transactor},
    tag_pops::Tenure,
};
use crustacean_wire::{
    domain::Flag,
    interface::{
        proxy::CommitProxyInterface,
        settings::EncryptionKind,
        storage::StorageServerInterface,
        storage_state::{StorageServerRejoinInfoReply, StorageServerRejoinInfoRequest},
    },
    uid::Uid,
};
use futures::{FutureExt, future::ready};

use crate::{household::Household, voice::Voice};

use super::{rows::identity, server::Server};

const REJOIN: u32 = 3;
const RETRY: f64 = 0.1;
const FIRST_IN_BATCH: i32 = 710;
const DATACENTER: &[u8] = b"dcid";
const TAGGED_VALUES: u64 = 0x0FDB_00B0_6201_0001;
const STAMP: [u8; 10] = [0xff; 10];

pub struct Registering {
    pub server: Rc<Server<Voice>>,
    pub household: Rc<Household>,
    pub interface: RefCell<StorageServerInterface>,
    pub admission: Option<Promised<()>>,
    pub database: NativeDatabase,
    transaction: RefCell<Option<NativeTransaction>>,
    info: Rc<RefCell<Option<StorageServerRejoinInfoReply>>>,
    changed: RefCell<Promised<()>>,
}

fn key(prefix: &[u8], id: Uid) -> Bytes {
    [prefix, &identity(id)].concat().into()
}

fn encoded(tag: Tag) -> [u8; 3] {
    tag.encoded()
}

pub fn tag_value(tag: Tag) -> Vec<u8> {
    [&TAGGED_VALUES.to_le_bytes()[..], &encoded(tag)].concat()
}

pub fn locality_value(locality: Locality) -> Vec<u8> {
    [&TAGGED_VALUES.to_le_bytes()[..], &[locality.0 as u8]].concat()
}

pub fn locality_name(interface: &StorageServerInterface) -> Bytes {
    match server_attribute(interface, DATACENTER) {
        None => Bytes::from_static(&[0]),
        Some(name) => [&[1][..], &(name.len() as u32).to_le_bytes(), &name]
            .concat()
            .into(),
    }
}

pub fn locality_key(interface: &StorageServerInterface) -> Bytes {
    let prefix = b"\xff/tagLocalityList/".as_slice();
    [prefix, &locality_name(interface)].concat().into()
}

fn history_range(id: Uid) -> KeyRange {
    KeyRange::starting_with(key(b"\xff/serverTagHistory/", id))
}

impl Registering {
    pub fn new(
        server: &Rc<Server<Voice>>,
        household: &Rc<Household>,
        interface: &StorageServerInterface,
        admission: Option<Promised<()>>,
        database: &NativeDatabase,
    ) -> Self {
        Self {
            server: server.clone(),
            household: household.clone(),
            interface: RefCell::new(interface.clone()),
            admission,
            database: database.clone(),
            transaction: RefCell::default(),
            info: Rc::default(),
            changed: RefCell::new(Promised::never()),
        }
    }

    fn id(&self) -> Uid {
        self.server.id
    }

    fn datacenter(&self) -> Option<Bytes> {
        server_attribute(&self.interface.borrow(), DATACENTER)
    }

    fn transaction(&self) -> Result<NativeTransaction, Fault> {
        let transaction = self.transaction.borrow().clone();
        transaction.ok_or_else(|| Fault::violated("a registration has a transaction"))
    }

    fn info(&self) -> Result<StorageServerRejoinInfoReply, Fault> {
        let info = self.info.borrow().clone();
        info.ok_or_else(|| Fault::violated("a proxy told the tag"))
    }

    fn proxies(&self) -> Vec<CommitProxyInterface> {
        let news = self.household.news.get();
        news.map_or_else(Vec::new, |news| news.0.client.commit_proxies.clone())
    }
}

impl Transactor for Registering {
    fn recover(&self, fault: Fault) -> Operation<()> {
        match self.transaction() {
            Ok(transaction) => transaction.recover(fault),
            Err(fault) => ready(Err(fault)).boxed_local(),
        }
    }
}

impl Registrar for Registering {
    type Host = Voice;

    fn host(&self) -> &Voice {
        &self.server.state.host
    }

    fn admission(&self) -> Option<Operation<()>> {
        let admission = self.admission.clone()?;
        Some(admission.boxed_local())
    }

    fn accept_requests(&self) {
        self.interface.borrow_mut().accepting_requests = Flag::On;
    }

    fn refuse_requests(&self) {
        self.interface.borrow_mut().accepting_requests = Flag::Off;
    }

    fn kind(&self) -> Result<Kind, Fault> {
        Ok(Kind::Regular)
    }

    fn learn_encryption(&self) -> Operation<()> {
        ready(Ok(())).boxed_local()
    }

    fn open(&self) {
        let transaction = self.database.begin(Dialect::Native);
        self.transaction.replace(Some(transaction));
    }

    fn follow_proxies(&self) {
        self.changed.replace(self.household.news.next_change());
    }

    fn proxies_changed(&self) -> Operation<()> {
        self.changed.borrow().clone().boxed_local()
    }

    fn ask(&self) -> Operation<()> {
        let network = self.household.network.clone();
        let (id, datacenter) = (self.id(), self.datacenter());
        let (host, proxies) = (self.host().clone(), self.proxies());
        self.info.take();
        let info = self.info.clone();
        async move {
            while info.borrow().is_none() || proxies.is_empty() {
                if proxies.is_empty() {
                    futures::future::pending::<()>().await;
                }
                let chosen = host.between(0..proxies.len() as i64) as usize;
                let place = network.station().place(&proxies[chosen].commit);
                let place = place.adjusted(REJOIN);
                let remote: Remote<StorageServerRejoinInfoRequest> = Remote::at(&network, place);
                let asked = remote.ask(|reply| StorageServerRejoinInfoRequest {
                    id,
                    datacenter: datacenter.clone(),
                    reply,
                });
                match asked.await {
                    Ok(told) => drop(info.replace(Some(told))),
                    Err(fault) if is_lost(fault) => {
                        host.pause(RETRY, Priority::DEFAULT_DELAY).await?;
                    }
                    Err(fault) => Err(fault)?,
                }
            }
            Ok(())
        }
        .boxed_local()
    }

    fn check_encryption(&self) -> Result<(), Fault> {
        match self.info()?.encryption.kind {
            EncryptionKind::Disabled => Ok(()),
            _ => {
                self.host().report(
                    Event::new(Severity::Alarm, c"SSEncryptModeMismatch")
                        .detail(c"StorageEncryptionMode", "disabled")
                        .detail(c"ClusterEncryptionMode", "enabled"),
                );
                Err(Fault::genuine(ErrorCode::ENCRYPT_MODE_MISMATCH))
            }
        }
    }

    fn propose(&self) -> Result<(), Fault> {
        let info = self.info()?;
        let transaction = self.transaction()?;
        let id = self.id();
        let locality = locality_key(&self.interface.borrow());
        let listed = key(b"\xff/serverList/", id);
        let tagged = key(b"\xff/serverTag/", id);
        let history = history_range(id);
        transaction.reset()?;
        transaction.claim(Privilege::FirstInLine)?;
        transaction.claim(Privilege::LockAware)?;
        transaction.attempt().set_version(info.version)?;
        [&listed, &tagged, &locality]
            .into_iter()
            .try_for_each(|key| transaction.guard_reads(&KeyRange::single(key.clone())))?;
        transaction.guard_reads(&history)?;
        transaction.set(&listed, &listing(&self.interface.borrow()))?;
        if let (Flag::On, Some(tag)) = (info.new_locality, info.new_tag) {
            let all = KeyRange::starting_with(Bytes::from_static(b"\xff/tagLocalityList/"));
            transaction.guard_reads(&all)?;
            transaction.set(&locality, &locality_value(tag.locality))?;
        }
        if let Some(tag) = info.new_tag {
            let conflict = [&b"\xff/serverTagConflict/"[..], &encoded(tag)].concat();
            let conflict = KeyRange::single(conflict.into());
            transaction.guard_reads(&conflict)?;
            transaction.guard_writes(&conflict)?;
            transaction.option(FIRST_IN_BATCH, None)?;
            transaction.set(&tagged, &tag_value(tag))?;
            let offset = (history.begin().len() as u32).to_le_bytes();
            let stamped = [&history.begin()[..], &STAMP, &offset].concat();
            let former = tag_value(info.tag);
            transaction.change(Code::SetVersionstampedKey, &stamped, &former)?;
        }
        let version = self.server.state.versions.current.get();
        if info
            .history
            .last()
            .is_some_and(|oldest| oldest.version < version)
        {
            let end = [&history.begin()[..], &version.0.to_be_bytes()].concat();
            transaction.clear(&history.until(&end.into()))?;
        }
        Ok(())
    }

    fn commit(&self) -> Operation<()> {
        match self.transaction() {
            Ok(transaction) => transaction.commit(),
            Err(fault) => ready(Err(fault)).boxed_local(),
        }
    }

    fn adopt(&self) -> History {
        let (info, transaction) = (self.info.take(), self.transaction.borrow().clone());
        let tagged = info.into_iter().flat_map(|info| {
            let committed = transaction
                .as_ref()
                .map_or(Version::NONE, Transaction::committed_version);
            let moved = info.new_tag.map(|_| Tenure {
                until: committed,
                tag: info.tag,
            });
            let earlier = info.history.iter().map(|since| Tenure {
                until: since.version,
                tag: since.tag,
            });
            let held: Vec<_> = moved.into_iter().chain(earlier).collect();
            Some((info.new_tag.unwrap_or(info.tag), held))
        });
        tagged.for_each(|(tag, held)| self.server.reading.adopt_tag(tag, held));
        let reading = &self.server.reading;
        let tag = reading.tag.get().map(|tag| tag.to_string());
        self.host()
            .report(Event::info(c"SSTag").detail(c"MyTag", tag.unwrap_or_default()));
        let held = reading.held.borrow();
        held.iter().for_each(|tenure| {
            self.host().report(
                Event::info(c"SSHistory")
                    .detail(c"Ver", tenure.until.0)
                    .detail(c"Tag", tenure.tag.to_string()),
            );
        });
        match held.is_empty() {
            true => History::Empty,
            false => History::Moved,
        }
    }

    fn report_restart(&self) {
        self.host().report(Event::info(c"SSHistoryReboot"));
    }

    fn read_pair_tag(&self) -> Operation<()> {
        ready(Err(Fault::violated("no server is tested"))).boxed_local()
    }

    fn propose_testing(&self) -> Result<(), Fault> {
        Err(Fault::violated("no server is tested"))
    }

    fn adopt_pair_tag(&self) {}
}

fn is_lost(fault: Fault) -> bool {
    matches!(
        fault.code,
        ErrorCode::BROKEN_PROMISE | ErrorCode::REQUEST_MAYBE_DELIVERED
    )
}
