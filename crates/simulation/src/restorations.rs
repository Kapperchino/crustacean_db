use std::{
    cell::{Cell, RefCell},
    collections::BTreeMap,
    ptr::NonNull,
    rc::Rc,
};

use bytes::Bytes;
use crustacean_backup::{
    actor::Actor,
    applying::{
        applier::Applier,
        decoding::Prefixes,
        station::{Commit, Knobs, Reign, Standing, Station},
        versions::Versions,
    },
    change::{Change, Decoded},
    file::depot::Configuration,
    replica::grouping::Origin,
};
use crustacean_commit_proxy::world::{Restore, Restores};
use crustacean_core::{interval::Interval, version::Version};
use crustacean_exported::exported;
use crustacean_runtime::{crew::Crew, fault::Fault, host::Operation, permits::Permits};
use futures::{FutureExt, TryFutureExt};

use crate::{
    database::{FlowDatabase, RawDatabase},
    file_backup::{configuration_of, read_limit},
    flow::{Outcome, RawOperation, fetched, finished},
    host::FlowHost,
    memory::{Items, Span},
    mutation::RawMutation,
};

#[repr(C)]
pub struct RawProxy {
    opaque: [u8; 0],
}

#[derive(Clone, Copy)]
#[repr(i32)]
enum Sealing {
    Untracked,
    Open,
    Sealed,
}

#[repr(C)]
struct RawRestored {
    change: RawMutation,
    sealed: RawMutation,
    sealing: Sealing,
}

#[repr(C)]
struct RawCommit {
    changes: Items<RawRestored>,
    conflicts: Items<Span>,
    snapshot: i64,
}

unsafe extern "C-unwind" {
    fn crustacean_restorations_knobs() -> Knobs;
    fn crustacean_restorations_database(proxy: *mut RawProxy) -> *mut RawDatabase;
    fn crustacean_restorations_provisional(proxy: *mut RawProxy) -> i32;
    fn crustacean_restorations_committed(proxy: *mut RawProxy) -> i64;
    fn crustacean_restorations_tenant(proxy: *mut RawProxy, id: i64) -> i32;
    fn crustacean_restorations_domain(sealed: &RawMutation) -> Outcome;
    fn crustacean_restorations_unseal(
        proxy: *mut RawProxy,
        sealed: &RawMutation,
    ) -> *mut RawOperation;
    fn crustacean_restorations_draft() -> NonNull<RawDraft>;
    fn crustacean_restorations_discard(draft: NonNull<RawDraft>);
    fn crustacean_restorations_commit(
        proxy: *mut RawProxy,
        draft: NonNull<RawDraft>,
        commit: RawCommit,
    ) -> *mut RawOperation;
}

const HOST: FlowHost = FlowHost { id: [0; 2] };

#[repr(C)]
struct RawDraft {
    _private: [u8; 0],
}

struct FlowDraft(NonNull<RawDraft>);

impl Drop for FlowDraft {
    fn drop(&mut self) {
        unsafe { crustacean_restorations_discard(self.0) };
    }
}

#[derive(Clone)]
struct FlowStation {
    proxy: *mut RawProxy,
    knobs: Knobs,
}

impl Origin for FlowStation {
    type Host = FlowHost;
    type Database = FlowDatabase;

    fn host(&self) -> &FlowHost {
        &HOST
    }

    fn read_limit(&self) -> i32 {
        read_limit()
    }
}

impl Station for FlowStation {
    type Draft = FlowDraft;

    fn knobs(&self) -> &Knobs {
        &self.knobs
    }

    fn reign(&self) -> Reign {
        match unsafe { crustacean_restorations_provisional(self.proxy) } {
            0 => Reign::Settled,
            _ => Reign::Provisional,
        }
    }

    fn database(&self) -> FlowDatabase {
        let database = unsafe { crustacean_restorations_database(self.proxy) };
        let database = NonNull::new(database).expect("a commit proxy has a database");
        unsafe { FlowDatabase::retained(database) }
    }

    fn committed(&self) -> Version {
        Version(unsafe { crustacean_restorations_committed(self.proxy) })
    }

    fn tenant(&self, id: i64) -> Standing {
        match unsafe { crustacean_restorations_tenant(self.proxy, id) } {
            0 => Standing::Unknown,
            _ => Standing::Known,
        }
    }

    fn configuration(&self) -> Operation<Configuration> {
        configuration_of(&self.database())
    }

    fn domain(&self, sealed: &Change) -> Result<i64, Fault> {
        unsafe { crustacean_restorations_domain(&RawMutation::from(sealed)) }
            .result()
            .map(|domain| domain as i64)
    }

    fn unseal(&self, sealed: &Change) -> Operation<Change> {
        fetched(unsafe { crustacean_restorations_unseal(self.proxy, &RawMutation::from(sealed)) })
            .and_then(async |opened| {
                Decoded::try_from(&Bytes::from(opened)).map(|decoded| decoded.checked(&HOST))
            })
            .boxed_local()
    }

    fn draft(&self) -> FlowDraft {
        FlowDraft(unsafe { crustacean_restorations_draft() })
    }

    fn commit(&self, draft: FlowDraft, commit: &Commit) -> Operation<()> {
        let sealed = commit
            .sealed
            .iter()
            .map(Some)
            .chain(std::iter::repeat(None));
        let changes: Vec<RawRestored> = commit
            .changes
            .iter()
            .zip(sealed)
            .map(|(change, sealed)| RawRestored {
                change: change.into(),
                sealed: sealed.and_then(Option::as_ref).unwrap_or(change).into(),
                sealing: match sealed {
                    None => Sealing::Untracked,
                    Some(None) => Sealing::Open,
                    Some(Some(_)) => Sealing::Sealed,
                },
            })
            .collect();
        let conflicts: Vec<Span> = commit.conflicts.iter().map(Span::from).collect();
        let commit = RawCommit {
            changes: Items::from(changes.as_slice()),
            conflicts: Items::from(conflicts.as_slice()),
            snapshot: commit.snapshot.0,
        };
        finished(unsafe { crustacean_restorations_commit(self.proxy, draft.0, commit) })
    }
}

#[derive(Default)]
struct Restoration {
    worker: Option<Actor<()>>,
    goal: Rc<Cell<Version>>,
    versions: Rc<RefCell<Versions>>,
}

impl Restoration {
    fn is_running(&self) -> bool {
        let worker = self.worker.as_ref();
        worker.is_some_and(|worker| worker.outcome().is_none())
    }

    fn start(&mut self, station: FlowStation, restore: Restore) {
        let copied = Bytes::copy_from_slice;
        let permits = Permits::new(HOST, station.knobs.lock_bytes);
        let applier = Applier {
            station,
            name: copied(restore.name),
            prefixes: Prefixes {
                added: copied(restore.added_prefix),
                removed: copied(restore.removed_prefix),
            },
            goal: self.goal.clone(),
            versions: self.versions.clone(),
            permits,
            crew: Crew::default(),
        };
        self.worker = Some(Actor::launch(applier.run(restore.begin)));
    }
}

pub struct FlowRestorations {
    proxy: *mut RawProxy,
    restorations: RefCell<BTreeMap<Bytes, Restoration>>,
}

impl FlowRestorations {
    fn versions_of(&self, name: &[u8]) -> Rc<RefCell<Versions>> {
        let mut restorations = self.restorations.borrow_mut();
        let restoration = restorations.entry(Bytes::copy_from_slice(name));
        restoration.or_default().versions.clone()
    }
}

impl Restores for FlowRestorations {
    fn advance(&self, restore: Restore) {
        let mut restorations = self.restorations.borrow_mut();
        let restoration = restorations
            .entry(Bytes::copy_from_slice(restore.name))
            .or_default();
        restoration.goal.set(restore.end);
        if !restoration.is_running() {
            let station = FlowStation {
                proxy: self.proxy,
                knobs: unsafe { crustacean_restorations_knobs() },
            };
            restoration.start(station, restore);
        }
    }

    fn set_version(&self, name: &[u8], key: &[u8], version: Version) {
        let versions = self.versions_of(name);
        let key = Bytes::copy_from_slice(key);
        versions.borrow_mut().set_from(key, version);
    }

    fn clear_versions(&self, name: &[u8], keys: Interval) {
        let versions = self.versions_of(name);
        versions.borrow_mut().erase(keys.begin(), keys.end());
    }

    fn forget(&self, first: &[u8], end: Option<&[u8]>) {
        let is_forgotten =
            |name: &Bytes| name.as_ref() >= first && end.is_none_or(|end| name.as_ref() < end);
        let forgotten: Vec<Restoration> = self
            .restorations
            .borrow_mut()
            .extract_if(.., |name, _| is_forgotten(name))
            .map(|(_, restoration)| restoration)
            .collect();
        drop(forgotten);
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_restorations_create(
    proxy: *mut RawProxy,
) -> *mut FlowRestorations {
    Box::into_raw(Box::new(FlowRestorations {
        proxy,
        restorations: RefCell::default(),
    }))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_restorations_destroy(
    restorations: *mut FlowRestorations,
) {
    drop(unsafe { Box::from_raw(restorations) });
}
