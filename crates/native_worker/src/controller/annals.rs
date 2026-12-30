use std::rc::Rc;

use bytes::Bytes;
use crustacean_backup::database::Row;
use crustacean_cluster_controller::{
    founding::Mandate,
    muster::Domicile,
    recollection::{Annals, Bounds, Regions, Vantage},
};
use crustacean_core::{
    key::KeyRange,
    tag::{Locality, Tag},
    version::Version,
};
use crustacean_runtime::{
    event::Event,
    eventual::Eventual,
    fault::Fault,
    host::{Host, Operation},
};
use crustacean_storage::table::{Limits, Order};
use futures::{FutureExt, future::ready};

use super::{
    dominion::{self, Blueprint, Dominion, Metadata},
    lineage::Lineage,
    recital::read_state,
};
use crate::{
    log_adapter::StateLog,
    state_world::{StateWorld, Store, open_master_store},
    voice::Voice,
};

const CONFIGURATION: &[u8] = b"\xff/conf/";
const VERSIONS_PER_SECOND: f64 = 1e6;
const IN_FLIGHT: i64 = 100_000_000;
const EVERYTHING: Limits = Limits {
    rows: usize::MAX,
    bytes: i64::MAX,
};

pub struct NativeAnnals {
    pub dominion: Rc<Dominion>,
    pub old: Rc<Lineage>,
    pub popped: Eventual<Version>,
}

async fn rows(store: Rc<Store>, range: KeyRange) -> Result<Vec<Row>, Fault> {
    store.recovered().await?;
    let found = store.scan(&range, EVERYTHING, Order::Ascending).rows;
    let rows = found.into_iter().map(|row| Row {
        key: row.key,
        value: row.value,
    });
    Ok(rows.collect())
}

impl NativeAnnals {
    fn store(&self) -> Result<Rc<Store>, Fault> {
        Ok(self.dominion.metadata()?.world.store)
    }
}

impl Annals for NativeAnnals {
    type Host = Voice;

    fn host(&self) -> &Voice {
        &self.dominion.voice
    }

    fn regions(&self) -> Regions {
        let config = self.old.config.borrow();
        let primary = config.log_sets.first().map(|set| set.locality);
        Regions {
            primary: primary.unwrap_or(Locality::INVALID),
            secondary: Locality::INVALID,
        }
    }

    fn committed(&self) -> Version {
        self.old.known_committed
    }

    fn observe(&self, vantage: Vantage) {
        let seen = Event::info(c"UpdatedLocalityForDcId")
            .unnamed()
            .detail(c"Locality0", i64::from(vantage.regions.primary.0))
            .detail(c"Locality1", i64::from(vantage.regions.secondary.0))
            .detail(c"Version", vantage.committed.0);
        self.dominion.report(seen);
    }

    fn relocation(&self) -> Operation<()> {
        self.old.disturbance()
    }

    fn open(&self) -> Result<(), Fault> {
        let popped = self.popped.outcome().cloned();
        let popped = popped.unwrap_or(Ok(Version(1)))?;
        let log = Rc::new(StateLog::recovering(read_state(&self.old, popped)?));
        let voice = &self.dominion.voice;
        let store = open_master_store(voice, &log, None);
        let metadata = Metadata {
            log,
            world: StateWorld::new(store, voice.clone()),
        };
        let former = self.dominion.metadata.replace(Some(metadata));
        former.iter().for_each(|former| former.world.store.close());
        Ok(())
    }

    fn read(&self, key: &'static [u8]) -> Operation<Option<Bytes>> {
        let store = self.store();
        async move {
            let store = store?;
            store.recovered().await?;
            Ok(store.get(key))
        }
        .boxed_local()
    }

    fn scan(&self, range: &KeyRange) -> Operation<Vec<Row>> {
        match self.store() {
            Ok(store) => rows(store, range.clone()).boxed_local(),
            Err(fault) => ready(Err(fault)).boxed_local(),
        }
    }

    fn elapsed(&self) -> f64 {
        self.dominion.voice.timer() * VERSIONS_PER_SECOND
    }

    fn end(&self) -> Version {
        Version(self.old.end().0 - 1)
    }

    fn gap(&self) -> i64 {
        IN_FLIGHT
    }

    fn settle(&self, bounds: Bounds) {
        self.dominion.bounds.set(dominion::Bounds {
            epoch: bounds.epoch,
            end: bounds.end,
            first: bounds.next,
        });
        self.dominion.report(
            Event::info(c"MasterRecovering")
                .detail(c"LastEpochEnd", bounds.end.0)
                .detail(c"RecoveryTransactionVersion", bounds.next.0),
        );
    }

    fn configure(&self) -> Operation<()> {
        let (store, dominion) = (self.store(), self.dominion.clone());
        async move {
            let range = KeyRange::starting_with(Bytes::from_static(CONFIGURATION));
            let rows = rows(store?, range).await?.into_iter();
            let rows: Vec<(Bytes, Bytes)> = rows.map(|row| (row.key, row.value)).collect();
            let plan = dominion.plan.borrow().renewed(&dominion.voice, &rows)?;
            dominion.original_plan.replace(plan.clone());
            dominion.plan.replace(plan);
            dominion.blueprint.set(Blueprint::Read);
            let recovered = Event::info(c"MasterRecoveredConfig");
            dominion.report(
                recovered
                    .detail(c"Conf", dominion.described_plan())
                    .tracked("MasterRecoveredConfig".to_owned()),
            );
            Ok(())
        }
        .boxed_local()
    }

    fn populate(&self, domiciles: &[Domicile]) {
        let localities = domiciles.iter().cloned();
        let localities = localities.map(|domicile| (domicile.data_center, domicile.locality));
        self.dominion.localities.replace(localities.collect());
    }

    fn mandate(&self) -> Result<Mandate, Fault> {
        Ok(Mandate::Ordinary)
    }

    fn list(&self, tags: &[Tag]) {
        self.dominion.tags.replace(tags.to_vec());
    }

    fn enter_metacluster(&self) -> Operation<()> {
        ready(Ok(())).boxed_local()
    }

    fn conclude(&self) {
        let metadata = self.dominion.metadata();
        metadata
            .into_iter()
            .for_each(|metadata| metadata.log.set_next_version(self.old.end()));
        self.dominion.report(Event::info(c"RTSSComplete"));
    }
}
