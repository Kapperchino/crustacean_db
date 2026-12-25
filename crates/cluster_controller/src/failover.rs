use std::collections::BTreeSet;

use crustacean_runtime::host::Host;

use crate::{
    class::{Fitness, Role},
    configuration::Region,
    incumbents::{RemoteHealth, Stage},
    locality::Label,
    refusal::Refusal,
    roles::{Sharing, Vacancy},
    scene::{Lag, Scene},
    usage::Usage,
    worker::Reach,
};

pub struct Failover<'c, 'a, H> {
    pub scene: &'c Scene<'a, H>,
}

impl<'a, H: Host> Failover<'_, 'a, H> {
    pub fn relieve_stall(&self, stage: Stage, preferred: &[Label]) -> Result<(), Refusal> {
        let home = self.scene.cluster.controller.data_center;
        match (stage, self.scene.configuration.regions.as_slice()) {
            (
                Stage::Recruiting | Stage::AcceptingCommits | Stage::AllLogsRecruited,
                [first, second, ..],
            ) => {
                let [first, second] = match first.data_center == home && second.priority >= 0 {
                    true => [second, first],
                    false => [first, second],
                };
                match second.priority < 0 || second.data_center == home {
                    true => self.rehearse(first, second, preferred),
                    false => Err(Refusal::contradiction(
                        "the controller is in the first or the second region",
                    )),
                }
            }
            _ => Ok(()),
        }
    }

    fn rehearse(
        &self,
        first: &Region<'a>,
        second: &Region<'a>,
        preferred: &[Label],
    ) -> Result<(), Refusal> {
        let order = [first.data_center, second.data_center];
        let rehearsed = match *preferred == order {
            true => Err(Refusal::NoMoreServers),
            false => self.staff_region(first, second),
        };
        match rehearsed {
            Ok(()) => {
                self.scene.preferences.prefer(&order);
                Ok(())
            }
            Err(Refusal::NoMoreServers) => Ok(()),
            Err(refusal) => Err(refusal),
        }
    }

    fn staff_region(&self, region: &Region<'a>, remote: &Region<'a>) -> Result<(), Refusal> {
        let mut usage = Usage::default();
        let recruit = |role: Role, usage: &mut Usage<'a>| {
            let vacancy = Vacancy {
                role,
                data_center: region.data_center,
                demand: Reach::Steady,
            };
            self.scene
                .roles()
                .recruit_lead(vacancy, Fitness::Excluded, usage, &Sharing::default())
        };
        recruit(Role::ClusterController, &mut usage)?;
        recruit(Role::Master, &mut usage)?;
        let order = self.scene.steady_logs(BTreeSet::from([region.data_center]));
        self.scene.logs().recruit(&order, &mut usage)?;
        if let Some(mode) = self.scene.configuration.satellite_mode(Some(region)) {
            self.scene.satellites().recruit(
                region,
                mode,
                Some(remote),
                &mut usage,
                Reach::Steady,
            )?;
        }
        recruit(Role::Resolver, &mut usage)?;
        recruit(Role::CommitProxy, &mut usage)?;
        recruit(Role::GrvProxy, &mut usage)?;
        Ok(())
    }

    pub fn consider(
        &self,
        remote_health: RemoteHealth,
        preferred: &[Label],
    ) -> Result<(), Refusal> {
        let home = self.scene.cluster.controller.data_center;
        match (
            self.scene.configuration.regions.as_slice(),
            self.scene.cluster.lag,
        ) {
            ([first, second, ..], Lag::Acceptable)
                if first.priority > second.priority
                    && first.data_center != home
                    && remote_health == RemoteHealth::Healthy =>
            {
                self.rehearse(first, second, preferred)
            }
            _ => Ok(()),
        }
    }
}
