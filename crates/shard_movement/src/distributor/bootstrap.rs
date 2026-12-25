use crustacean_runtime::{
    event::{Event, Length},
    fault::Fault,
    host::Host,
    priority::Priority,
};

use crate::{
    database::{Database, Dialect, Transaction},
    distributor::realm::{Blueprint, Layout, Realm, Survey},
    enquiries::{Replication, update_replicas, wait_until_enabled},
    identity::describe,
    inventory::{Home, distribution_mode, start_reading},
    lease::{Intent, Lease},
    mover::Mover,
};

const ENABLED_MODE: i32 = 1;
const SECURITY_MODE: i32 = 2;

const EMPTY_QUEUE: [(&std::ffi::CStr, i64); 19] = [
    (c"InFlight", 0),
    (c"InQueue", 0),
    (c"AverageShardSize", -1),
    (c"UnhealthyRelocations", 0),
    (c"HighestPriority", 0),
    (c"BytesWritten", 0),
    (c"BytesWrittenAverageRate", 0),
    (c"PriorityRecoverMove", 0),
    (c"PriorityRebalanceUnderutilizedTeam", 0),
    (c"PriorityRebalannceOverutilizedTeam", 0),
    (c"PriorityTeamHealthy", 0),
    (c"PriorityTeamContainsUndesiredServer", 0),
    (c"PriorityTeamRedundant", 0),
    (c"PriorityMergeShard", 0),
    (c"PriorityTeamUnhealthy", 0),
    (c"PriorityTeam2Left", 0),
    (c"PriorityTeam1Left", 0),
    (c"PriorityTeam0Left", 0),
    (c"PrioritySplitShard", 0),
];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Security {
    Released,
    Enforced,
}

#[derive(Clone, Debug)]
pub struct Settlement {
    pub lease: Lease,
    pub blueprint: Blueprint,
    pub survey: Survey,
}

async fn security<M: Mover>(
    mover: &M,
    transaction: &<M::Database as Database>::Transaction,
    lease: Lease,
) -> Result<Security, Fault> {
    match distribution_mode(transaction).await? {
        Some(SECURITY_MODE) => {
            lease.hold(mover, transaction, Intent::Observe).await?;
            transaction.reset();
            Ok(Security::Enforced)
        }
        _ => Ok(Security::Released),
    }
}

async fn await_release<R: Realm>(realm: &R, lease: Lease) -> Result<(), Fault> {
    let mover = realm.mover();
    let transaction = mover.database().begin(Dialect::Native);
    let mut found = Security::Enforced;
    while found == Security::Enforced {
        let pause = mover.rules().enabled_pause;
        mover.pause(pause, Priority::DATA_DISTRIBUTION).await?;
        start_reading(&transaction);
        match security(&mover, &transaction, lease).await {
            Ok(security) => found = security,
            Err(fault) => transaction.recover(fault).await?,
        }
    }
    Ok(())
}

fn check_layout<R: Realm>(realm: &R, layout: Layout) -> Result<(), Fault> {
    match (layout, realm.rules().encoded_locations.is_on()) {
        (Layout::Physical, false) => {
            realm.report(
                Event::error(c"PhysicalShardNotEnabledForShardedRocks")
                    .detail(c"EnableServerKnob", "SHARD_ENCODE_LOCATION_METADATA"),
            );
            Err(Fault::violated("sharded storage has located shards"))
        }
        _ => Ok(()),
    }
}

fn last_home(event: Event, home: &Home, end: &Home) -> Event {
    let destinations = home.destinations.as_ref();
    event
        .detail(c"B", &home.begin)
        .detail(c"E", &end.begin)
        .detail(c"Src", describe(&home.sources.primary))
        .detail(
            c"Dest",
            describe(destinations.map_or(&[], |split| &split.primary)),
        )
}

fn report_survey<R: Realm>(realm: &R, survey: &Survey) {
    let event = Event::info(c"DDInitGotInitialDD");
    let event = match survey.homes {
        0 | 1 => event
            .detail(c"B", "")
            .detail(c"E", "")
            .detail(c"Src", "[no items]")
            .detail(c"Dest", "[no items]"),
        homes => last_home(event, &realm.home(homes - 2), &realm.home(homes - 1)),
    };
    realm.report(event.tracked("InitialDD".to_owned()));
}

async fn settle_once<R: Realm>(realm: &R) -> Result<Settlement, Fault> {
    realm.report(Event::info(c"DDInitTakingMoveKeysLock"));
    let lease = Lease::take(realm.mover()).await?;
    realm.hold(lease);
    realm.report(Event::info(c"DDInitTookMoveKeysLock"));
    realm.resume_audits();
    await_release(realm, lease).await?;
    realm.report(Event::info(c"DataDistributorExitSecurityMode").unnamed());
    let blueprint = realm.blueprint().await?;
    realm.report(
        Event::info(c"DDInitGotConfiguration")
            .limited_to(Length::LongDetails)
            .detail(c"Conf", blueprint.description.clone()),
    );
    check_layout(realm, blueprint.layout)?;
    let wanted = Replication {
        primary: blueprint.primary(),
        remote: blueprint.remote(),
        regions: blueprint.scale.regions,
        team_size: blueprint.scale.team_size,
    };
    update_replicas(realm.mover(), wanted).await?;
    realm.report(Event::info(c"DDInitUpdatedReplicaKeys"));
    let survey = realm.survey(&blueprint.surveyed_remote()).await?;
    report_survey(realm, &survey);
    Ok(Settlement {
        lease,
        blueprint,
        survey,
    })
}

fn report_idle<R: Realm>(realm: &R, blueprint: &Blueprint) {
    realm.report(Event::info(c"DataDistributionDisabled"));
    let moving = EMPTY_QUEUE
        .into_iter()
        .fold(Event::info(c"MovingData"), |event, (name, value)| {
            event.detail(name, value)
        });
    realm.report(moving.tracked("MovingData".to_owned()));
    let in_flight = |primary: i64, highest: i64| {
        Event::info(c"TotalDataInFlight")
            .detail(c"Primary", primary)
            .detail(c"TotalBytes", 0i64)
            .detail(c"UnhealthyServers", 0i64)
            .detail(c"HighestPriority", highest)
    };
    let remote = match blueprint.scale.is_remote() {
        true => 0,
        false => -1,
    };
    realm.report(in_flight(1, 0).tracked("TotalDataInFlight".to_owned()));
    realm.report(in_flight(0, remote).tracked("TotalDataInFlightRemote".to_owned()));
}

pub async fn settle<R: Realm>(realm: &R) -> Result<Settlement, Fault> {
    let is_open = |settlement: &Settlement| {
        settlement.survey.mode == ENABLED_MODE && realm.mover().is_enabled()
    };
    let mut settlement = settle_once(realm).await?;
    while !is_open(&settlement) {
        report_idle(realm, &settlement.blueprint);
        wait_until_enabled(realm.mover()).await?;
        realm.report(Event::info(c"DataDistributionEnabled").unnamed());
        settlement = settle_once(realm).await?;
    }
    Ok(settlement)
}
