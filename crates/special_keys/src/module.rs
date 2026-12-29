use crustacean_backup::database::Row;
use crustacean_core::key::KeyRange;
use crustacean_management::exclusion::Verdict as Sentence;
use crustacean_runtime::fault::Fault;

use crate::{
    classes, coordinators, distribution,
    exclusions::{self, Kind},
    health, lineage, locks, maintenance, metrics, options, progress,
    refusal::Verdict,
    session::Session,
    settings, versions, workers,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Module {
    ExcludedServers = 0,
    FailedServers = 1,
    ExcludedLocalities = 2,
    FailedLocalities = 3,
    ExclusionInProgress = 4,
    ProcessClass = 5,
    ProcessClassSource = 6,
    Lock = 7,
    ConsistencyCheck = 8,
    Coordinators = 9,
    AutomaticCoordinators = 10,
    LeastCommitVersion = 11,
    VersionEpoch = 12,
    Maintenance = 13,
    DataDistribution = 14,
    Options = 15,
    ShardMetrics = 16,
    GlobalConfiguration = 17,
    Profiling = 18,
    Workers = 19,
    Lineage = 20,
    Health = 21,
}

pub async fn read(
    module: Module,
    session: impl Session,
    range: KeyRange,
) -> Result<Vec<Row>, Fault> {
    let (session, range) = (&session, &range);
    match module {
        Module::ExcludedServers
        | Module::FailedServers
        | Module::ExcludedLocalities
        | Module::FailedLocalities => exclusions::read(session, range).await,
        Module::ExclusionInProgress => progress::read(session, range).await,
        Module::ProcessClass => classes::read_types(session, range).await,
        Module::ProcessClassSource => classes::read_sources(session, range).await,
        Module::Lock => locks::read_lock(session, range).await,
        Module::ConsistencyCheck => locks::read_check(session, range).await,
        Module::Coordinators => coordinators::read(session, range).await,
        Module::AutomaticCoordinators => coordinators::suggest(session).await,
        Module::LeastCommitVersion => versions::read_least(session, range).await,
        Module::VersionEpoch => versions::read_epoch(session, range).await,
        Module::Maintenance => maintenance::read(session, range).await,
        Module::DataDistribution => distribution::read(session, range).await,
        Module::Options => Ok(options::read(session, range)),
        Module::ShardMetrics => metrics::read(session, range).await,
        Module::GlobalConfiguration => settings::read(session, range),
        Module::Profiling => settings::read_profiling(session, range),
        Module::Workers => workers::read(session, range).await,
        Module::Lineage => lineage::read(session, range).await,
        Module::Health => health::read(session, range).await,
    }
}

pub async fn commit(module: Module, session: impl Session) -> Verdict {
    let session = &session;
    match module {
        Module::ExcludedServers => {
            exclusions::commit(session, Kind::Servers, Sentence::Excluded).await
        }
        Module::FailedServers => exclusions::commit(session, Kind::Servers, Sentence::Failed).await,
        Module::ExcludedLocalities => {
            exclusions::commit(session, Kind::Localities, Sentence::Excluded).await
        }
        Module::FailedLocalities => {
            exclusions::commit(session, Kind::Localities, Sentence::Failed).await
        }
        Module::ProcessClass => classes::commit(session).await,
        Module::Lock => locks::commit_lock(session).await,
        Module::ConsistencyCheck => locks::commit_check(session),
        Module::Coordinators => coordinators::commit(session).await,
        Module::LeastCommitVersion => versions::commit_least(session).await,
        Module::VersionEpoch => versions::commit_epoch(session),
        Module::Maintenance => maintenance::commit(session).await,
        Module::DataDistribution => distribution::commit(session),
        Module::Options => Ok(None),
        Module::GlobalConfiguration => settings::commit(session).await,
        Module::Profiling => settings::commit_profiling(session),
        Module::ExclusionInProgress
        | Module::ProcessClassSource
        | Module::AutomaticCoordinators
        | Module::ShardMetrics
        | Module::Workers
        | Module::Lineage
        | Module::Health => Err(Fault::violated("a module without writes commits nothing")),
    }
}
