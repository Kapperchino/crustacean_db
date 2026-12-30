use std::{future::pending, rc::Rc};

use crustacean_runtime::{
    event::Event,
    fault::Fault,
    host::{Host, Operation},
};
use crustacean_shard_teams::{
    roster::Pick,
    shelf::Key,
    thinning::{Closing, Ground, Kind, Pressure, Stock, Surplus, Thinning, Watch, Wiggles},
};
use futures::{FutureExt, future::select_all};

use super::{
    collection::{Collection, listed},
    squad::Squad,
};
use crate::voice::Voice;

struct Lot(Rc<Collection>);

impl Lot {
    fn restart_clearing(&self) {
        self.0.want_teams();
        let is_idle = self.0.discarding.borrow().is_settled();
        if is_idle {
            self.0.clear_misfits();
        }
    }

    fn report_bare_servers(&self, squad: &Squad) {
        let roster = self.0.roster.borrow();
        let bare = squad.servers.iter();
        let bare = bare.filter(|id| roster.teams_of(**id).is_empty());
        bare.for_each(|id| {
            self.0.voice.report(
                Event::error(c"MachineTeamRemoverTooAggressive")
                    .detail(c"Server", id.short())
                    .detail(c"ServerTeam", self.0.portrait(squad)),
            );
        });
    }

    fn discard_machine_team(&self, surplus: Surplus) {
        let key = self.0.roster.borrow().machine_team_keys()[surplus.pick.position];
        let lodger = || {
            let first = self.0.roster.borrow().first_lodger(key)?;
            self.0.squads.borrow().get(&u64::from(first)).cloned()
        };
        while let Some(squad) = lodger() {
            self.report_bare_servers(&squad);
            self.0.discard_team(&squad);
        }
        self.restart_clearing();
        let current = self.0.roster.borrow().machine_team_keys().len();
        self.0.voice.report(
            Event::info(c"MachineTeamRemover")
                .detail(c"NumProcessTeamsOnTheMachineTeam", surplus.pick.count)
                .detail(c"CurrentMachineTeams", current)
                .detail(c"DesiredMachineTeams", surplus.desired),
        );
        self.0
            .roster
            .borrow_mut()
            .remove_machine_team(Key::from(u64::from(key)));
    }

    fn discard_server_team(&self, surplus: Surplus) {
        let squad = self.0.squad_at(surplus.pick.position);
        self.0.discard_team(&squad);
        self.restart_clearing();
        self.0.voice.report(
            Event::info(c"ServerTeamRemover")
                .detail(c"ServerTeamToRemove", listed(&squad.servers))
                .detail(c"ServerTeamID", squad.label())
                .detail(c"NumProcessTeamsOnTheServerTeam", surplus.pick.count)
                .detail(c"CurrentServerTeams", surplus.teams)
                .detail(c"DesiredServerTeams", surplus.desired)
                .detail(c"Primary", self.0.primary()),
        );
    }
}

impl Ground for Lot {
    fn pressure(&self) -> Pressure {
        Pressure {
            none_healthy: self.0.none_healthy.get(),
            unhealthy: self.0.busy_repairing.get(),
            wiggling: self.0.busy_wiggling.get(),
        }
    }

    fn pressure_change(&self) -> Operation<()> {
        let changes = [
            &self.0.none_healthy,
            &self.0.busy_repairing,
            &self.0.busy_wiggling,
        ]
        .map(|state| state.next_change());
        async move { select_all(changes).await.0 }.boxed_local()
    }

    fn watch(&self) -> Watch {
        Watch::Absent
    }

    fn watch_change(&self) -> Operation<()> {
        pending().boxed_local()
    }

    fn ready(&self) -> Operation<()> {
        self.0.settling.clone().into_future().boxed_local()
    }

    fn subset_added(&self) -> Operation<()> {
        self.0.rescued.promised().boxed_local()
    }

    fn discarded_gone(&self) -> Operation<()> {
        self.0
            .discarding
            .borrow()
            .clone()
            .into_future()
            .boxed_local()
    }

    fn clear_discarded(&self) {
        let misfits = self.0.misfits.take();
        misfits.iter().for_each(|squad| squad.dismiss());
    }

    fn space_pivot(&self) -> f64 {
        self.0.settings.space.least_ratio
    }

    fn stock(&self, kind: Kind) -> Stock {
        let servers = self.0.residents.borrow().len();
        let machines = self.0.machines();
        let roster = self.0.roster.borrow();
        match kind {
            Kind::Machines => Stock {
                members: machines,
                healthy: roster.census().healthy_machines,
                teams: roster.machine_team_keys().len(),
            },
            Kind::Servers => Stock {
                members: servers,
                healthy: servers,
                teams: roster.team_keys().len(),
            },
        }
    }

    fn spare(&self, kind: Kind) -> Option<Pick> {
        let (roster, goals) = (self.0.roster.borrow(), self.0.charter.goals());
        match kind {
            Kind::Machines => roster.most_shared_machine_team(&goals),
            Kind::Servers => roster.most_shared_team(&goals),
        }
    }

    fn discard(&self, kind: Kind, surplus: Surplus) {
        match kind {
            Kind::Machines => self.discard_machine_team(surplus),
            Kind::Servers => self.discard_server_team(surplus),
        }
    }

    fn finished(&self, kind: Kind, closing: Closing) {
        let (teams, machine_teams) = {
            let roster = self.0.roster.borrow();
            (roster.team_keys().len(), roster.machine_team_keys().len())
        };
        self.0.voice.report(match kind {
            Kind::Machines => Event::info(c"MachineTeamRemoverDone")
                .detail(c"HealthyMachines", closing.healthy)
                .detail(c"CurrentMachineTeams", machine_teams)
                .detail(c"DesiredMachineTeams", closing.desired)
                .detail(c"NumMachineTeamsRemoved", closing.removed),
            Kind::Servers => Event::info(c"ServerTeamRemoverDone")
                .detail(c"CurrentServerTeams", teams)
                .detail(c"DesiredServerTeams", closing.desired)
                .detail(c"NumServerTeamRemoved", closing.removed)
                .detail(c"Primary", self.0.primary()),
        });
        self.0.report_teams();
    }
}

fn thinning(collection: Rc<Collection>) -> Thinning<Voice, Lot> {
    Thinning {
        host: collection.voice.clone(),
        primary: collection.primary(),
        pace: collection.settings.pace,
        ground: Lot(collection),
    }
}

pub async fn clear_misfits(collection: Rc<Collection>) -> Result<(), Fault> {
    thinning(collection).clear_discarded().await
}

pub async fn thin(collection: Rc<Collection>, kind: Kind) -> Result<(), Fault> {
    thinning(collection).thin(kind).await
}

pub async fn calm(collection: Rc<Collection>) -> Result<(), Fault> {
    thinning(collection).calm(0.0, Wiggles::Tolerated).await
}
