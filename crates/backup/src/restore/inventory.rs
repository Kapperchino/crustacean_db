use crustacean_core::{error::ErrorCode, version::Version};
use crustacean_runtime::{
    event::Severity,
    fault::Fault,
    host::{Host, Setting},
};

use super::{
    controller::{FileUse, Inventory},
    plan::BackupFile,
};
use crate::{
    container::{
        describing::{NONE, describe},
        restoring::find_restorable,
        shelf::Shelf,
        telling::{Calendar, Tale, find_times},
    },
    database::Database,
    file::depot::{Consistency, Depth, Wanted},
    keys::INVALID,
    trace::unsigned,
};

const MISSING_DATA: Fault = Fault::genuine(ErrorCode(2363));

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(C)]
pub struct FileUses {
    pub range_files: FileUse,
    pub log_files: FileUse,
}

pub struct Errand {
    pub target: Version,
    pub uses: FileUses,
}

pub async fn take_inventory<S: Shelf, D: Database>(
    shelf: &S,
    database: &D,
    calendar: &impl Calendar,
    errand: Errand,
) -> Result<Inventory, Fault> {
    let host = shelf.host();
    let described = describe(shelf, Depth::Surface, NONE).await?;
    let times = find_times(host, database, &described, calendar.versions_per_second()).await?;
    let text = Tale {
        description: &described,
        detail: "",
        times: &times,
        calendar,
    }
    .text();
    let target = match (errand.target, described.restorable) {
        (INVALID, Some(restorable)) => restorable.most,
        (target, _) => target,
    };
    host.report(
        unsigned(
            Severity::Info,
            c"FastRestoreControllerPhaseCollectBackupFilesStart",
        )
        .detail(c"TargetVersion", target.0)
        .detail(c"BackupDesc", text.clone())
        .detail(c"UseRangeFile", i64::from(errand.uses.range_files as i32))
        .detail(c"UseLogFile", i64::from(errand.uses.log_files as i32)),
    );
    if let Setting::Simulated = host.setting() {
        println!("Restore to version: {}\nBackupDesc: \n{text}\n", target.0);
    }
    let wanted = Wanted {
        version: target,
        begin: NONE,
        ranges: &[],
        consistency: Consistency::Complete,
    };
    let found = find_restorable(shelf, &wanted).await?.ok_or_else(|| {
        host.report(
            unsigned(
                Severity::Warning,
                c"FastRestoreControllerPhaseCollectBackupFiles",
            )
            .detail(c"NotRestorable", target.0),
        );
        MISSING_DATA
    })?;
    let ranges = found.ranges.into_iter().map(BackupFile::from);
    let logs = found.logs.into_iter().map(BackupFile::from);
    Ok(Inventory {
        target,
        description: text.into(),
        files: ranges.chain(logs).collect(),
    })
}
