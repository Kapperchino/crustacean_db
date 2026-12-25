use std::collections::BTreeSet;

use crustacean_runtime::host::Host;

use crate::{
    configuration::{Region, Replication, SatelliteMode},
    logs::LogOrder,
    refusal::Refusal,
    scene::{Patience, Scene},
    usage::Usage,
    worker::{Reach, Worker, WorkerId},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum SatelliteChoice {
    Configured,
    Fallback,
}

#[derive(Clone, Debug)]
pub struct Satellites<'s, 'a> {
    pub logs: Vec<&'s Worker<'a>>,
    pub choice: SatelliteChoice,
}

pub struct SatelliteRecruiter<'c, 'a, H> {
    pub scene: &'c Scene<'a, H>,
}

impl<'c, 'a, H: Host> SatelliteRecruiter<'c, 'a, H> {
    pub fn recruit(
        &self,
        region: &Region<'a>,
        mode: &SatelliteMode,
        remote: Option<&Region<'a>>,
        usage: &mut Usage<'a>,
        demand: Reach,
    ) -> Result<Satellites<'c, 'a>, Refusal> {
        let configured =
            self.recruit_satellite_logs(region, mode, region.satellite_logs, remote, usage, demand);
        match (configured, &region.fallback, self.scene.cluster.patience) {
            (Err(Refusal::NoMoreServers), Some(_), Patience::Waiting) => {
                Err(Refusal::OperationFailed)
            }
            (Err(Refusal::NoMoreServers), Some(fallback), Patience::Exhausted) => {
                let wanted = region.satellite_logs * fallback.data_centers / mode.data_centers;
                let logs =
                    self.recruit_satellite_logs(region, fallback, wanted, remote, usage, demand)?;
                Ok(Satellites {
                    logs,
                    choice: SatelliteChoice::Fallback,
                })
            }
            (configured, _, _) => configured.map(|logs| Satellites {
                logs,
                choice: SatelliteChoice::Configured,
            }),
        }
    }

    fn recruit_satellite_logs(
        &self,
        region: &Region<'a>,
        mode: &SatelliteMode,
        wanted: usize,
        remote: Option<&Region<'a>>,
        usage: &mut Usage<'a>,
        demand: Reach,
    ) -> Result<Vec<&'c Worker<'a>>, Refusal> {
        let satellites = region.satellites.as_slice();
        let choices = (satellites.len() + 1)
            .saturating_sub(mode.data_centers)
            .max(1);
        (0..choices)
            .map(|first| {
                let last = satellites.len().min(first + mode.data_centers);
                let window = &satellites[first..last];
                let shared = remote.filter(|remote| {
                    let mut used = window.iter().map(|satellite| satellite.data_center);
                    used.any(|data_center| data_center == remote.data_center)
                });
                let logs: Option<usize> = window.iter().map(|satellite| satellite.logs).sum();
                let replication = Replication {
                    required: mode.replicas,
                    wanted: logs.filter(|logs| *logs > 0).unwrap_or(wanted),
                    policy: mode.policy.clone(),
                };
                let order = LogOrder {
                    replication: &replication,
                    demand,
                    data_centers: window
                        .iter()
                        .map(|satellite| satellite.data_center)
                        .collect(),
                    passed_over: self.reserved_for(shared)?,
                };
                self.scene.logs().recruit(&order, usage)
            })
            .find(|recruited| !matches!(recruited, Err(Refusal::NoMoreServers)))
            .unwrap_or(Err(Refusal::NoMoreServers))
    }

    fn reserved_for(&self, remote: Option<&Region<'a>>) -> Result<Vec<WorkerId>, Refusal> {
        match remote {
            None => Ok(Vec::new()),
            Some(remote) => {
                let order = LogOrder {
                    replication: &self.scene.configuration.remote_logs.minimal(),
                    demand: Reach::Restarting,
                    data_centers: BTreeSet::from([remote.data_center]),
                    passed_over: Vec::new(),
                };
                let logs = self.scene.logs().recruit(&order, &mut Usage::default())?;
                Ok(logs.iter().map(|log| log.id).collect())
            }
        }
    }
}
