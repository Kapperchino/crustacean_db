use std::rc::Rc;

use crustacean_runtime::host::Operation;
use crustacean_shard_teams::{
    fitness::Calling,
    roster::ServerId,
    stores::{Depot, Outdated},
    tracker::Answer,
    wiggle::Migration,
};
use futures::FutureExt;

use super::{collection::Collection, resident::engine_name, thinning::calm};
use crate::voice::Voice;

pub struct Warehouse(pub Rc<Collection>);

impl Depot for Warehouse {
    type Host = Voice;

    fn host(&self) -> &Voice {
        &self.0.voice
    }

    fn first_delay(&self) -> f64 {
        self.0.settings.delays.wrong_stores
    }

    fn servers(&self) -> usize {
        self.0.residents.borrow().len()
    }

    fn calm(&self) -> Operation<()> {
        calm(self.0.clone()).boxed_local()
    }

    fn migration(&self) -> Migration {
        self.0.charter.migration
    }

    fn configured(&self) -> String {
        engine_name(self.0.charter.engine).to_owned()
    }

    fn outdated(&self) -> Vec<Outdated> {
        let residents = self.0.residents.borrow();
        let outdated = residents.values().filter(|resident| {
            let is_wanted = self.0.charter.wants_store(resident.store_kind.get());
            let is_condemned = resident.store_due.get() == Answer::Yes;
            resident.calling() == Calling::Storage && !is_wanted && !is_condemned
        });
        outdated
            .map(|resident| Outdated {
                server: resident.id,
                store: engine_name(resident.store_kind.get()).to_owned(),
            })
            .collect()
    }

    fn condemn(&self, server: ServerId) {
        let resident = self.0.residents.borrow().get(&server).cloned();
        resident
            .iter()
            .for_each(|resident| resident.store_due.set(Answer::Yes));
    }
}
