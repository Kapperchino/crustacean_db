use std::{path::PathBuf, process, rc::Rc};

use bytes::Bytes;
use crustacean_backup::database::{Database, Dialect, Privilege, Transaction};
use crustacean_consistency::{
    patrol::{Patrol, Permit, Watchpost},
    replicas::Replication,
};
use crustacean_core::address::{Address, Contact, Origin};
use crustacean_knobs::book::Knobs;
use crustacean_native_database::{database::NativeDatabase, transaction::NativeTransaction};
use crustacean_native_network::{
    cluster::Cluster,
    station::{Native, NativeNetwork},
};
use crustacean_reactor::reactor::Reactor;
use crustacean_runtime::{fault::Fault, host::Operation, trigger::Watched};
use crustacean_tls::settings::Settings as Security;
use crustacean_transport::station::Role;
use crustacean_wire::uid::Uid;
use futures::{
    FutureExt,
    future::{Either, select},
};

use crate::{scan_world::NativeCluster, voice::Voice};

const SUSPENSION: &[u8] = b"\xff\x02/ConsistencyCheck/Suspend";
const REPLICAS: &[u8] = b"\xff/conf/storage_replicas";
const REGIONS: &[u8] = b"\xff/conf/usable_regions";

pub fn own_place(cluster: &Cluster) -> Option<Address> {
    Some(Address {
        flags: 0,
        ip: cluster.source_ip()?.into(),
        port: process::id() as u16,
        origin: Origin::Literal,
    })
}

struct Outlook {
    database: NativeDatabase,
    permit: Rc<Watched<Permit>>,
}

fn permitted(suspension: Option<Bytes>) -> Permit {
    match suspension.as_deref() {
        Some([0]) | None => Permit::Granted,
        Some(_) => Permit::Suspended,
    }
}

fn number(text: Option<Bytes>, usual: i64) -> i64 {
    let text = text.map(|text| String::from_utf8_lossy(&text).into_owned());
    text.and_then(|text| text.parse().ok()).unwrap_or(usual)
}

async fn look(transaction: &NativeTransaction, permit: &Watched<Permit>) -> Result<(), Fault> {
    let privileges = [
        Privilege::SystemKeys,
        Privilege::FirstInLine,
        Privilege::LockAware,
    ];
    privileges
        .into_iter()
        .try_for_each(|privilege| transaction.claim(privilege))?;
    permit.set(permitted(transaction.get(SUSPENSION).await?));
    let change = transaction.watch(SUSPENSION);
    transaction.commit().await?;
    change.await
}

async fn follow(database: NativeDatabase, permit: Rc<Watched<Permit>>) -> Result<(), Fault> {
    let transaction = database.begin(Dialect::ReadsItsWrites);
    loop {
        match look(&transaction, &permit).await {
            Ok(()) => transaction.reset()?,
            Err(fault) => transaction.recover(fault).await?,
        }
    }
}

async fn read_replication(database: NativeDatabase) -> Result<Replication, Fault> {
    let transaction = database.begin(Dialect::ReadsItsWrites);
    let read = async || {
        transaction.claim(Privilege::ReadSystemKeys)?;
        transaction.claim(Privilege::ReadLockAware)?;
        Ok(Replication {
            team_size: number(transaction.get(REPLICAS).await?, -1),
            regions: number(transaction.get(REGIONS).await?, 1),
        })
    };
    let mut found = read().await;
    while let Err(fault) = found {
        transaction.recover(fault).await?;
        found = read().await;
    }
    found
}

impl Watchpost for Outlook {
    fn permit(&self) -> &Watched<Permit> {
        &self.permit
    }

    fn replication(&self) -> Operation<Replication> {
        read_replication(self.database.clone()).boxed_local()
    }
}

pub struct Watch {
    pub cluster_file: PathBuf,
    pub place: Address,
    pub security: Security,
    pub knobs: Rc<Knobs>,
}

impl Watch {
    fn network(&self, reactor: &Reactor) -> NativeNetwork {
        let own = Contact {
            primary: self.place,
            secondary: None,
        };
        let security = self.security.clone();
        Native::open(reactor.clone(), Role::Client, own, &self.knobs, security)
    }

    pub async fn keep(self, reactor: Reactor) -> Result<(), Fault> {
        let network = self.network(&reactor);
        let database = NativeDatabase::open_for_system(&network, self.cluster_file)?;
        let permit = Rc::new(Watched::new(Permit::Suspended));
        let voice = Voice {
            host: network.station().clone(),
            id: Uid {
                first: 0,
                second: 0,
            },
        };
        let cluster = NativeCluster {
            voice: voice.clone(),
            database: database.clone(),
        };
        let post = Outlook {
            database: database.clone(),
            permit: permit.clone(),
        };
        let following = Box::pin(follow(database, permit));
        let walking = Box::pin(Patrol::new(voice, cluster, post).walk());
        match select(walking, following).await {
            Either::Left((ended, _)) => ended.map(|never| match never {}),
            Either::Right((ended, _)) => ended,
        }
    }
}
