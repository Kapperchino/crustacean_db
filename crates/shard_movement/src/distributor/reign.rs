use std::{pin::pin, rc::Rc, task::Poll};

use crustacean_runtime::{
    assertion::asserting,
    event::{Event, Severity},
    fault::Fault,
    host::{Host, Setting},
};
use futures::poll;

use crate::{
    distributor::{
        bootstrap::settle,
        realm::{Realm, Scale},
        resumption::{Narration, resume_moves, resume_shards},
    },
    enquiries::{Activity, current_activity},
    forfeit::{Forfeit, forfeit},
    identity::Id,
    lease::Lease,
    membership::{Dismissal, dismiss},
    reasons::{CONFIGURATION_CHANGED, MOVE_KEYS_CONFLICT},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Footing {
    Standing,
    Fallen,
}

enum Ending {
    Peaceful,
    Stillborn(Fault),
}

#[derive(Clone, Debug)]
struct Casualty {
    server: Id,
    heirs: Rc<[Id]>,
}

struct Era<R: Realm> {
    realm: R,
    footing: Footing,
    lease: Lease,
}

impl<R: Realm> Drop for Era<R> {
    fn drop(&mut self) {
        match self.footing {
            Footing::Fallen => {}
            Footing::Standing => {
                self.raze();
                if self.realm.setting() == Setting::Real {
                    let cancelled = Event::new(Severity::Warning, c"DataDistributorCancelled");
                    self.realm.report(cancelled.unnamed());
                }
                self.realm.clear_shards();
            }
        }
    }
}

impl<R: Realm> Era<R> {
    fn begin(realm: &R) -> Self {
        realm.renew();
        Self {
            realm: realm.clone(),
            footing: Footing::Standing,
            lease: Lease::default(),
        }
    }

    async fn resume(&mut self) -> Result<(), Fault> {
        let realm = &self.realm;
        let settlement = settle(realm).await?;
        self.lease = settlement.lease;
        let scale @ Scale { team_size, .. } = settlement.blueprint.scale;
        assert!(team_size > 0, "a team has servers");
        if realm.rules().tenants.is_on() {
            realm.load_tenants().await?;
        }
        realm.found();
        let narration = match realm.setting() {
            Setting::Simulated => Narration::Spoken,
            Setting::Real => Narration::Silent,
        };
        let survey = Rc::new(settlement.survey);
        resume_shards(realm.clone(), survey.clone(), scale, narration).await?;
        resume_moves(realm, &survey).await
    }

    async fn run(&mut self) -> Result<Ending, Fault> {
        self.resume().await?;
        let mut government = self.realm.govern();
        match poll!(&mut government) {
            Poll::Pending => government.await.map(|()| Ending::Peaceful),
            Poll::Ready(Ok(())) => Ok(Ending::Peaceful),
            Poll::Ready(Err(fault)) => Ok(Ending::Stillborn(fault)),
        }
    }

    fn raze(&mut self) -> Option<Casualty> {
        self.footing = Footing::Fallen;
        let realm = &self.realm;
        realm.withdraw_tracker();
        let casualty = realm.failed_server().map(|server| Casualty {
            server,
            heirs: realm.heirs(server).into(),
        });
        realm.dissolve_teams();
        casualty
    }

    async fn recover(mut self, fault: Fault) -> Result<(), Fault> {
        let realm = self.realm.clone();
        let event = |kind| Event::info(kind).unnamed().because(fault);
        realm.report(event(c"DataDistributorDestroyTeamCollections"));
        let casualty = self.raze();
        realm.clear_shards_slowly().await?;
        realm.report(event(c"DataDistributorTeamCollectionsDestroyed"));
        match casualty {
            Some(casualty) => self.bury(casualty, fault).await,
            None => self.survive(fault).await,
        }
    }

    async fn bury(&self, casualty: Casualty, fault: Fault) -> Result<(), Fault> {
        let Casualty { server, heirs } = casualty;
        let (realm, lease) = (&self.realm, self.lease);
        realm.report(
            Event::info(c"RemoveFailedServer")
                .about(server)
                .because(fault),
        );
        let estate = Forfeit {
            server,
            heirs,
            lease,
        };
        forfeit(realm.mover(), estate).await?;
        let dismissal = Dismissal {
            server,
            pair: None,
            lease,
        };
        dismiss(realm.mover(), dismissal).await
    }

    async fn survive(&self, fault: Fault) -> Result<(), Fault> {
        match fault.code {
            MOVE_KEYS_CONFLICT | CONFIGURATION_CHANGED => Ok(()),
            _ => Err(fault),
        }?;
        let activity = current_activity(self.realm.mover()).await?;
        self.realm.report(
            Event::info(c"DataDistributionMoveKeysConflict")
                .unnamed()
                .because(fault)
                .detail(c"DataDistributionEnabled", activity as i64),
        );
        match activity {
            Activity::Enabled => Err(fault),
            Activity::Disabled => Ok(()),
        }
    }
}

pub async fn reign<R: Realm>(realm: R) -> Result<(), Fault> {
    realm.watch_configuration().await?;
    let mut outcome = Err(());
    while outcome.is_err() {
        let mut era = Era::begin(&realm);
        match asserting(era.run()).await {
            Ok(Ending::Peaceful) => outcome = Ok(()),
            Ok(Ending::Stillborn(fault)) => {
                let mut recovery = pin!(era.recover(fault));
                let at_once = poll!(&mut recovery);
                realm.release_government();
                match at_once {
                    Poll::Ready(recovered) => recovered?,
                    Poll::Pending => recovery.await?,
                }
            }
            Err(fault) => era.recover(fault).await?,
        }
    }
    Ok(())
}
