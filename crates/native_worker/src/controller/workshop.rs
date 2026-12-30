use std::{cell::RefCell, collections::BTreeMap, rc::Rc};

use crustacean_cluster_controller::{
    muster::{DataCenter, Muster},
    rebuild::{Amendment, Forbearance, Rebuild, Workshop},
    recollection::Recollection,
};
use crustacean_core::{tag::Locality, version::Version};
use crustacean_runtime::{
    event::{Event, Severity},
    eventual::Eventual,
    fault::Fault,
    host::Operation,
};
use futures::FutureExt;

use super::{
    annals::NativeAnnals,
    dominion::{Blueprint, Change, Dominion, Status},
    lineage::Lineage,
    regency::NativeThrone,
    translation::amended,
    yard::NativeYard,
};
use crate::{state_world::described, voice::Voice};

const FORBEARANCE: Forbearance = Forbearance {
    seconds: 1.0,
    growth: 1.5,
    ceiling: 60.0,
};
const SEEDING_DELAY: f64 = 10.0;

pub struct NativeWorkshop {
    dominion: Rc<Dominion>,
    old: Rc<Lineage>,
    popped: Eventual<Version>,
    localities: RefCell<BTreeMap<DataCenter, Locality>>,
    declared: Rc<RefCell<Change>>,
}

impl Workshop for NativeWorkshop {
    type Host = Voice;
    type Yard = NativeYard;
    type Throne = NativeThrone;
    type Annals = NativeAnnals;

    fn host(&self) -> &Voice {
        &self.dominion.voice
    }

    fn begin(&self) -> Result<(), Fault> {
        let status = self
            .dominion
            .announce(Status::ReadingTransactionSystemState);
        self.dominion.report(status);
        self.dominion.blueprint.set(Blueprint::Unread);
        Ok(())
    }

    fn popped(&self) -> Operation<()> {
        let popped = self.popped.clone();
        async move { popped.await.map(drop) }.boxed_local()
    }

    fn recollection(&self) -> Recollection<NativeAnnals> {
        Recollection {
            annals: Rc::new(NativeAnnals {
                dominion: self.dominion.clone(),
                old: self.old.clone(),
                popped: self.popped.clone(),
            }),
        }
    }

    fn adopt(&self) -> Result<(), Fault> {
        let changes = self.dominion.changed();
        let plan = amended(&self.dominion.voice, &self.dominion.plan.borrow(), &changes)?;
        self.dominion.plan.replace(plan);
        self.localities
            .replace(self.dominion.localities.borrow().clone());
        Ok(())
    }

    fn muster(&self) -> Muster<NativeYard> {
        let known = self.localities.borrow().clone();
        self.dominion.localities.replace(known);
        Muster {
            yard: NativeYard::new(&self.dominion, &self.old),
            seeding_delay: SEEDING_DELAY,
        }
    }

    fn throne(&self, seconds: f64) -> NativeThrone {
        NativeThrone::new(&self.dominion, seconds, self.declared.clone())
    }

    fn amend(&self) -> Result<Amendment, Fault> {
        let dominion = &self.dominion;
        let declared = self.declared.take();
        dominion.report(Event::info(c"EmergencyTransaction"));
        declared.mutations.iter().for_each(|mutation| {
            let told = Event::info(c"EmergencyTransactionMutation");
            dominion.report(told.detail(c"Mutation", described(mutation)));
        });
        let former = dominion.plan.borrow().clone();
        let original = dominion.original_plan.borrow().clone();
        let next = amended(&dominion.voice, &original, &declared.mutations)?;
        let regions = |plan: &crustacean_native_database::blueprint::Plan| {
            plan.configuration().numbers.usable_regions
        };
        let changes_regions = original.is_valid() && regions(&next) != regions(&original);
        let next = match changes_regions {
            true => {
                let refused = Event::new(Severity::Alarm, c"CannotChangeUsableRegions");
                dominion.report(refused);
                dominion.changes.take();
                original
            }
            false => {
                dominion.changes.replace(vec![declared]);
                next
            }
        };
        let amendment = match next.rows() == former.rows() {
            true => Amendment::Immaterial,
            false => Amendment::Material,
        };
        dominion.plan.replace(next);
        Ok(amendment)
    }

    fn conclude(&self) -> Result<(), Fault> {
        Ok(())
    }
}

pub async fn rebuild(
    dominion: Rc<Dominion>,
    old: Rc<Lineage>,
    popped: Eventual<Version>,
) -> Result<(), Fault> {
    let workshop = NativeWorkshop {
        dominion,
        old,
        popped,
        localities: RefCell::default(),
        declared: Rc::default(),
    };
    let rebuild = Rebuild {
        workshop,
        forbearance: FORBEARANCE,
    };
    rebuild.run().await
}
