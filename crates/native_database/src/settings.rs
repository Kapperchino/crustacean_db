use std::rc::Rc;

use bytes::Bytes;
use crustacean_core::{error::ErrorCode, key::KeyRange, protocol::Row, version::Version};
use crustacean_native_client::{
    race::first,
    settings::{Cabinet, Change, Patience, Record, Setting, Settings, Snapshot, Stored},
};
use crustacean_native_network::station::{Native, NativeNetwork};
use crustacean_runtime::{
    event::{Event, Severity},
    fault::Fault,
    host::{Host, Hosted, Operation},
    priority::Priority,
    promise::Promise,
};
use crustacean_wire::interface::{
    coordination::VersionHistory,
    proxy::{GlobalConfigRequest, MutationRecord},
};
use futures::{FutureExt, future::pending};

use crate::{
    database::{Acquaintance, NativeDatabase},
    errands::{Counter, ask_proxy},
    proxies::grv,
    registrar::Directory,
    tuning::Refreshment,
};

const GROWTH: f64 = 2.0;
const SET: u8 = 0;
const CLEAR: u8 = 1;

pub struct Bulletin {
    pub settings: Rc<Settings>,
    pub opened: Promise<()>,
}

#[derive(Clone)]
pub struct Archive {
    network: NativeNetwork,
    database: Acquaintance,
    directory: Directory,
    bulletin: Rc<Bulletin>,
    refreshment: Refreshment,
}

impl Bulletin {
    pub fn follow(
        self: &Rc<Self>,
        database: &NativeDatabase,
        directory: Directory,
    ) -> Operation<()> {
        let archive = Archive {
            network: database.network().clone(),
            database: database.acquaintance(),
            directory,
            bulletin: self.clone(),
            refreshment: database.tuning().refreshment,
        };
        self.settings.clone().follow(archive).boxed_local()
    }
}

impl Hosted for Archive {
    type Host = Native;

    fn host(&self) -> &Native {
        self.network.station()
    }
}

fn change(record: &MutationRecord) -> Change {
    match record.kind {
        SET => Change::Set {
            name: record.first.clone(),
            value: record.second.clone(),
        },
        CLEAR => KeyRange::new(record.first.clone(), record.second.clone())
            .map_or(Change::Unknown(CLEAR), Change::Clear),
        kind => Change::Unknown(kind),
    }
}

fn record(history: &VersionHistory) -> Record {
    Record {
        version: history.version.0,
        changes: history.mutations.iter().map(change).collect(),
    }
}

impl Cabinet for Archive {
    fn patience(&self) -> Patience {
        Patience {
            first: self.refreshment.first_rest,
            growth: GROWTH,
            longest: self.refreshment.longest_rest,
        }
    }

    fn connected(&self) -> Operation<()> {
        let directory = self.directory.clone();
        async move {
            while directory.get().is_none() {
                directory.next_change().await?;
            }
            Ok(())
        }
        .boxed_local()
    }

    fn snapshot(&self, known: i64) -> Operation<Snapshot> {
        let host = self.host().clone();
        let patience = self.refreshment.patience;
        let database = self.database.meet();
        async move {
            let database = match database {
                Some(database) => database,
                None => pending().await,
            };
            let request = move |reply| GlobalConfigRequest {
                last_known: Version(known),
                reply,
            };
            let asked = ask_proxy(&database, Counter::Versions, grv::GLOBAL_CONFIG, request);
            let expired = async {
                host.pause(patience, Priority::DEFAULT_DELAY)
                    .await
                    .and(Err(Fault::genuine(ErrorCode::TIMED_OUT)))
            };
            let reply = first(asked, expired).await?;
            let stored = |row: &Row| Stored {
                key: row.key.clone(),
                value: row.value.clone(),
            };
            Ok(Snapshot {
                version: reply.version.0,
                rows: reply.entries.rows.iter().map(stored).collect(),
            })
        }
        .boxed_local()
    }

    fn history(&self) -> Vec<Record> {
        let information = self.directory.get();
        let history = information.iter().flat_map(|known| &known.history);
        history.map(record).collect()
    }

    fn renewed(&self) -> Operation<()> {
        self.directory.next_change().boxed_local()
    }

    fn tell(&self, _: &Bytes, _: Option<&Setting>) -> Result<(), Fault> {
        Ok(())
    }

    fn doubt(&self, fault: Fault) {
        let event = Event::new(Severity::Warning, c"GlobalConfigTupleParseError");
        self.report(event.detail(c"What", i64::from(fault.code.0)));
    }

    fn complain(&self, fault: Fault) {
        self.report(
            Event::info(c"GlobalConfigUpdaterError")
                .unnamed()
                .because(fault),
        );
    }

    fn open(&self) {
        self.bulletin.opened.settle(Ok(()));
    }

    fn announce(&self) {}
}
