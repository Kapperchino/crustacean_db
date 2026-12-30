use std::{cell::RefCell, rc::Rc};

use bytes::Bytes;
use crustacean_backup::database::Row;
use crustacean_inspection::blueprint::{Blueprint, Demand, Posture};
use crustacean_management::database_configuration::Usual;
use crustacean_native_database::blueprint::Plan;
use crustacean_runtime::fault::Fault;
use crustacean_status::settings::Redundancy;

use crate::voice::Voice;

#[derive(Clone)]
pub struct Design {
    voice: Voice,
    empty: Plan,
    plan: Rc<RefCell<Option<Plan>>>,
    posture: Rc<RefCell<Option<Posture>>>,
}

impl Design {
    pub fn unread(voice: Voice, usual: &Usual) -> Result<Self, Fault> {
        Ok(Self {
            empty: Plan::stored(&voice, usual, &[])?,
            voice,
            plan: Rc::default(),
            posture: Rc::default(),
        })
    }

    pub fn plan(&self) -> Option<Plan> {
        self.plan.borrow().clone()
    }

    pub fn posture(&self) -> Option<Posture> {
        self.posture.borrow().clone()
    }

    fn settle(&self, plan: Plan) -> Demand {
        let configuration = plan.configuration();
        let demand = Demand {
            redundancy: Redundancy {
                team: configuration.numbers.storage_replicas,
                usable_regions: configuration.numbers.usable_regions,
            },
            datacenters: configuration
                .regions
                .iter()
                .map(|region| region.datacenter.clone())
                .collect(),
        };
        self.plan.replace(Some(plan));
        demand
    }
}

impl Blueprint for Design {
    fn adopt(&self, rows: &[Row]) -> Demand {
        let rows = rows.iter().map(|row| (row.key.clone(), row.value.clone()));
        let rows: Vec<(Bytes, Bytes)> = rows.collect();
        let plan = self.empty.renewed(&self.voice, &rows);
        self.settle(plan.unwrap_or_else(|_| self.empty.clone()))
    }

    fn adopt_nothing(&self) -> Demand {
        self.settle(self.empty.clone())
    }

    fn conclude(&self, posture: Posture) {
        self.posture.replace(Some(posture));
    }
}
