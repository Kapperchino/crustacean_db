use crustacean_core::{error::ErrorCode, version::Version};
use crustacean_runtime::{event::Severity, fault::Fault, host::Host};

use crate::{
    database::{Attempt, Database, Dialect, Transaction},
    file::{
        depot::{Account, Archive, Consistency, Depot, Depth, Shop, Wanted},
        restoring::{
            locking::{claim_access, unless},
            preloading::{RangeStart, preload_range_versions},
            records::RestoreState,
            submission::{Contents, RestoreSubmission, submit_restore},
            watching::{Reporting, wait_for_restore},
        },
        submission::Place,
    },
    keys::INVALID,
    trace::unsigned,
};

pub const FAILED: Fault = Fault::genuine(ErrorCode(2301));
pub const IMPOSSIBLE: Fault = Fault::genuine(ErrorCode(2361));
const DUPLICATE_TAG: Fault = Fault::genuine(ErrorCode(2364));

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Patience {
    UntilDone,
    UntilSubmitted,
}

pub struct RestoreRequest<D> {
    pub submission: RestoreSubmission,
    pub begins: Vec<Version>,
    pub patience: Patience,
    pub reporting: Reporting,
    pub calendar: Option<D>,
}

impl<D> RestoreRequest<D> {
    fn newest(&self, described: &impl Account<D>) -> Version {
        let last_log = || match self.submission.contents {
            Contents::Everything => None,
            Contents::LogsOnly => described.logs_end().map(|Version(end)| Version(end - 1)),
        };
        match self.submission.version {
            INVALID => described
                .last_restorable()
                .or_else(last_log)
                .unwrap_or(INVALID),
            version => version,
        }
    }

    fn consistency(&self) -> Consistency {
        match self.submission.contents {
            Contents::Everything => Consistency::Complete,
            Contents::LogsOnly => Consistency::LogsOnly,
        }
    }

    fn starts(&self) -> Vec<RangeStart> {
        let ranges = self.submission.ranges.iter().cloned();
        ranges
            .zip(&self.begins)
            .map(|(range, begin)| RangeStart {
                range,
                begin: *begin,
            })
            .collect()
    }
}

pub async fn restore<D: Depot>(
    shop: &Shop<D>,
    database: &D::Database,
    request: RestoreRequest<D::Database>,
) -> Result<Version, Fault> {
    let ranges = &request.submission.ranges;
    ranges.first().ok_or(FAILED)?;
    let place = Place {
        key_file: None,
        ..request.submission.place.clone()
    };
    let archive = shop.depot.open(&place)?;
    let described = archive.describe(Depth::Deep).await?;
    if let Some(calendar) = &request.calendar {
        described.date(calendar).await?;
    }
    print!("Backup Description\n{}", described.text());
    let version = request.newest(&described);
    let begin = request.begins.iter().min().copied().unwrap_or(INVALID);
    let wanted = Wanted {
        version,
        begin,
        ranges,
        consistency: request.consistency(),
    };
    if archive.restorable(wanted).await?.is_none() {
        let url = String::from_utf8_lossy(&archive.place().url).into_owned();
        eprintln!(
            "ERROR: Restore version {} is not possible from {url}",
            version.0
        );
        shop.host().report(
            unsigned(Severity::Warning, c"FileBackupAgentRestoreNotPossible")
                .detail(c"BackupContainer", url)
                .detail(c"BeginVersion", begin.0)
                .detail(c"TargetVersion", version.0),
        );
        Err(IMPOSSIBLE)?;
    }
    if request.reporting == Reporting::Spoken {
        println!("Restoring backup to version: {}", version.0);
    }
    if request.submission.contents == Contents::LogsOnly {
        let starts = request.starts();
        preload_range_versions(shop, database, request.submission.job, &starts).await?;
    }
    let submission = RestoreSubmission {
        version,
        begin,
        ..request.submission.clone()
    };
    let transaction = database.begin(Dialect::ReadsItsWrites);
    let attempt = async || {
        claim_access(&transaction)?;
        submit_restore(shop, &transaction, &submission).await?;
        transaction.commit().await
    };
    let mut submitted = Attempt::on(&transaction).settle(attempt()).await;
    while let Err(fault) = submitted {
        let retried = unless(fault, DUPLICATE_TAG)?;
        transaction.recover(retried).await?;
        submitted = Attempt::on(&transaction).settle(attempt()).await;
    }
    if request.patience == Patience::UntilDone {
        let state = wait_for_restore(shop, database, &submission.tag, request.reporting).await?;
        Some(state)
            .filter(|state| *state == RestoreState::Completed)
            .ok_or(FAILED)?;
    }
    Ok(version)
}
