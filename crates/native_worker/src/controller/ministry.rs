use std::{cell::RefCell, rc::Rc};

use bytes::Bytes;
use crustacean_backup::{database::Row, uid::Uid as DrawnId};
use crustacean_cluster_controller::{
    amendment::{Amendment, Constitution},
    disturbance::{Lookout, Recovery},
    incumbents::Stage,
    log_recovery::Finality,
    publication::{Edition, Gazette},
    records::{Connection, Records},
    refusal::Refusal,
    reign::Tenure,
    relocation::{Chancery, Petitioner},
};
use crustacean_native_database::{blueprint::Plan, database::NativeDatabase};
use crustacean_native_network::service::Asked;
use crustacean_runtime::{event::Event, fault::Fault, host::Operation};
use crustacean_transport::station::Station;
use crustacean_wire::{
    greeting::ProtocolVersion, interface::master::ChangeCoordinatorsRequest, uid::Uid,
};
use futures::{
    FutureExt,
    future::{ready, select, select_all},
};

use super::{dominion::Dominion, lineage::Lineage};
use crate::voice::Voice;

const MOST_ROWS: usize = 1_000_000;

struct Desk {
    dominion: Rc<Dominion>,
    logs: Rc<Lineage>,
    database: NativeDatabase,
    proposal: RefCell<Option<Plan>>,
    petition: RefCell<Option<Asked<ChangeCoordinatorsRequest>>>,
}

#[derive(Clone)]
pub struct Ministry(Rc<Desk>);

pub struct Watchtower {
    pub dominion: Rc<Dominion>,
    pub predecessor: Rc<Lineage>,
}

impl Ministry {
    pub fn open(dominion: &Rc<Dominion>, logs: &Rc<Lineage>) -> Result<Self, Fault> {
        let household = &dominion.court.household;
        let database =
            NativeDatabase::open_for_server(&household.network, household.cluster_file.clone())?;
        Ok(Self(Rc::new(Desk {
            dominion: dominion.clone(),
            logs: logs.clone(),
            database,
            proposal: RefCell::default(),
            petition: RefCell::default(),
        })))
    }
}

impl Drop for Desk {
    fn drop(&mut self) {
        self.database.close();
    }
}

impl Records for Ministry {
    type Host = Voice;
    type Database = NativeDatabase;

    fn host(&self) -> &Voice {
        &self.0.dominion.voice
    }

    fn database(&self, _connection: Connection) -> NativeDatabase {
        self.0.database.clone()
    }

    fn unique_id(&self) -> DrawnId {
        let Uid { first, second } = self.0.dominion.voice.host.random_id();
        DrawnId([first, second])
    }

    fn protocol(&self) -> u64 {
        ProtocolVersion::PLAIN.0
    }

    fn row_limit(&self) -> usize {
        MOST_ROWS
    }
}

impl Constitution for Ministry {
    fn propose(&self, rows: &[Row]) -> Result<Amendment, Fault> {
        let Desk {
            dominion, proposal, ..
        } = &*self.0;
        let rows = rows.iter().map(|row| (row.key.clone(), row.value.clone()));
        let plan = dominion.plan.borrow();
        let next = plan.renewed(&dominion.voice, &rows.collect::<Vec<_>>())?;
        let is_same = next.rows() == plan.rows();
        proposal.replace(Some(next));
        let watched = Event::info(c"ConfigurationMonitor");
        let stage = dominion.stage.get();
        dominion.report(watched.detail(c"MasterRecoveryState", format!("{stage:?}")));
        Ok(match is_same {
            true => Amendment::Unneeded,
            false => Amendment::Needed,
        })
    }

    fn stage(&self) -> Stage {
        self.0.dominion.stage.get()
    }

    fn resign(&self) {
        self.0.dominion.court.tenure.set(Tenure::Resigning);
    }

    fn amend(&self) {
        let proposal = self.0.proposal.take().into_iter();
        proposal.for_each(|proposal| drop(self.0.dominion.plan.replace(proposal)));
        self.0.dominion.registering.fire();
    }
}

impl Gazette for Ministry {
    fn edition(&self, published: &Bytes) -> Result<Edition, Fault> {
        match self.0.logs.shares_logs_with(published)? {
            true => Ok(Edition::Known),
            false => Ok(Edition::Foreign),
        }
    }

    fn logs(&self) -> Bytes {
        self.0.logs.logs_value()
    }
}

impl Chancery for Ministry {
    type Host = Voice;

    fn host(&self) -> &Voice {
        &self.0.dominion.voice
    }

    fn petition(&self) -> Operation<()> {
        let desk = self.0.clone();
        async move {
            let inboxes = desk.dominion.court.inboxes.clone();
            let asked = inboxes.moved_coordinators.next().await?;
            desk.petition.replace(Some(asked));
            Ok(())
        }
        .boxed_local()
    }

    fn admit(&self) -> Petitioner {
        let dominion = &self.0.dominion;
        dominion.report(Event::info(c"ChangeCoordinators"));
        let petition = self.0.petition.borrow();
        let subject = petition.as_ref().map(|asked| asked.request.master);
        match subject == Some(dominion.master.get_commit_version().endpoint.token) {
            true => Petitioner::Subject,
            false => Petitioner::Stranger,
        }
    }

    fn tenure(&self) -> Tenure {
        self.0.dominion.court.tenure.get()
    }

    fn resign(&self) {
        Constitution::resign(self);
    }

    fn unfinished_write(&self) -> Option<Operation<()>> {
        let writing = self.0.dominion.ledger.unfinished_write()?;
        Some(writing.into_future().boxed_local())
    }

    fn recovery(&self) -> Recovery {
        match self.0.dominion.ledger.complete.is_settled() {
            true => Recovery::Complete,
            false => Recovery::Underway,
        }
    }

    fn write_final_generation(&self) -> Operation<()> {
        let ledger = self.0.dominion.ledger.clone();
        let current = ledger.current.borrow().clone();
        ledger.write(current, Finality::Final).boxed_local()
    }

    fn relocate(&self) -> Operation<()> {
        let petition = self.0.petition.borrow();
        let destination = petition.as_ref().map(|asked| &asked.request.connection);
        match destination {
            Some(destination) => self.0.dominion.ledger.relocate(destination.clone()),
            None => ready(Err(Refusal::Contradiction.into())).boxed_local(),
        }
    }

    fn refuse(&self, fault: Fault) {
        let petition = self.0.petition.take().into_iter();
        petition.for_each(|asked| asked.caller.answer(Err(fault.code)));
    }
}

impl Lookout for Watchtower {
    fn disturbance(&self) -> Operation<()> {
        let complete = self.dominion.ledger.complete.promised();
        let stalled = self.dominion.stalled.next_change();
        let news = select_all([
            self.predecessor.disturbance(),
            select(complete, stalled)
                .map(|news| news.factor_first().0)
                .boxed_local(),
        ]);
        async move { news.await.0 }.boxed_local()
    }

    fn recovery(&self) -> Recovery {
        match self.dominion.ledger.complete.is_settled() {
            true => Recovery::Complete,
            false => Recovery::Underway,
        }
    }

    fn register(&self) {
        self.dominion.registering.fire();
    }
}
