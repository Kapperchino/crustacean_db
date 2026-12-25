use std::collections::BTreeSet;

use crate::{
    configuration::{Configuration, Expectations},
    locality::Label,
    logs::{LogOrder, LogRecruiter},
    roles::RoleRecruiter,
    satellites::SatelliteRecruiter,
    usage::Usage,
    worker::{Reach, Workforce},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Patience {
    Waiting,
    Exhausted,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Lag {
    Unknown,
    Acceptable,
    Excessive,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Controller<'a> {
    pub process: Label<'a>,
    pub data_center: Label<'a>,
}

#[derive(Clone, Debug)]
pub struct Cluster<'a> {
    pub workforce: Workforce<'a>,
    pub controller: Controller<'a>,
    pub master: Label<'a>,
    pub lag: Lag,
    pub version_difference: i64,
    pub patience: Patience,
    pub remote_patience: Patience,
}

pub trait Preferences {
    fn prefer(&self, data_centers: &[Label]);
}

pub struct Scene<'a, H> {
    pub host: H,
    pub cluster: Cluster<'a>,
    pub configuration: Configuration<'a>,
    pub expectations: Expectations,
    pub preferences: Box<dyn Preferences + 'a>,
}

impl<'a, H> Scene<'a, H> {
    pub fn logs(&self) -> LogRecruiter<'_, 'a, H> {
        LogRecruiter { scene: self }
    }

    pub fn roles(&self) -> RoleRecruiter<'_, 'a, H> {
        RoleRecruiter { scene: self }
    }

    pub fn satellites(&self) -> SatelliteRecruiter<'_, 'a, H> {
        SatelliteRecruiter { scene: self }
    }

    pub fn known_usage(&self) -> Usage<'a> {
        [self.cluster.master, self.cluster.controller.process]
            .into_iter()
            .collect()
    }

    pub fn steady_logs(&self, data_centers: BTreeSet<Label<'a>>) -> LogOrder<'_, 'a> {
        LogOrder {
            replication: &self.configuration.logs,
            demand: Reach::Steady,
            data_centers,
            passed_over: Vec::new(),
        }
    }
}
