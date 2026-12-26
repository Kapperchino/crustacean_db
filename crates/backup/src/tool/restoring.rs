use crustacean_core::version::Version;
use crustacean_runtime::{
    event::{Event, Severity},
    fault::Fault,
    host::Host,
};

use crate::{
    file::{
        depot::{Account, Archive, Consistency, Depot, Depth, Shop, Wanted},
        restoring::{
            parallel::{ParallelRestore, finish_parallel_restore, submit_parallel_restore},
            request::{FAILED, IMPOSSIBLE, Patience, RestoreRequest, restore},
            submission::{After, Contents},
            watching::Reporting,
        },
    },
    tool::{console::Console, operating::Rehearsal, refusing::Command},
    trace::{Bounds, Stretch, unsigned},
};

const UNSET: Version = Version(-1);
const NO_BEGIN: Version = Version(-1);

pub struct RestoreDesk<'a, D: Depot, C: Console> {
    pub shop: &'a Shop<D>,
    pub database: &'a D::Database,
    pub console: &'a C,
}

fn note() -> Event {
    unsigned(Severity::Info, c"FastRestoreTool")
}

impl<D: Depot, C: Console> RestoreDesk<'_, D, C> {
    fn told(&self, outcome: Result<String, Fault>) -> Result<(), Fault> {
        outcome
            .map(|line| self.console.say(&line))
            .map_err(|fault| Command::Other.refuse(self.console, "", fault))
    }

    fn unrestorable(&self) -> Fault {
        self.console
            .complain("The specified backup is not restorable to any version.\n");
        FAILED
    }

    fn insufficient(&self, version: Version, advice: &str) -> Fault {
        self.console.complain(&format!(
            "Insufficient data to restore to version {}{advice}\n",
            version.0
        ));
        IMPOSSIBLE
    }

    pub async fn restore(
        &self,
        request: RestoreRequest<D::Database>,
        rehearsal: Rehearsal,
    ) -> Result<(), Fault> {
        self.told(self.restored(request, rehearsal).await)
    }

    async fn restored(
        &self,
        mut request: RestoreRequest<D::Database>,
        rehearsal: Rehearsal,
    ) -> Result<String, Fault> {
        let archive = self.shop.depot.open(&request.submission.place)?;
        if request.submission.version == UNSET {
            request.submission.version = self.newest(&archive, &request).await?;
        }
        let version = request.submission.version;
        match rehearsal {
            Rehearsal::Real => {
                let ending = (request.patience, request.reporting);
                let Version(restored) = restore(self.shop, self.database, request).await?;
                Ok(match ending {
                    (Patience::UntilDone, Reporting::Spoken) => {
                        format!("Restored to version {restored}\n")
                    }
                    _ => String::new(),
                })
            }
            Rehearsal::Dry => {
                let wanted = Wanted {
                    version,
                    begin: NO_BEGIN,
                    ranges: &request.submission.ranges,
                    consistency: Consistency::Complete,
                };
                archive.restorable(wanted).await?.ok_or_else(|| {
                    self.insufficient(version, ".  Describe backup for more information.")
                })?;
                Ok(format!(
                    "Backup can be used to restore to version {}\n",
                    version.0
                ))
            }
        }
    }

    async fn newest(
        &self,
        archive: &D::Archive,
        request: &RestoreRequest<D::Database>,
    ) -> Result<Version, Fault> {
        let tell = |line: &str| match request.reporting {
            Reporting::Silent => {}
            Reporting::Spoken => self.console.say(line),
        };
        tell(
            "No restore target version given, will use maximum restorable version from backup \
             description.\n",
        );
        let described = archive.describe(Depth::Surface).await?;
        let last_log = match request.submission.contents {
            Contents::Everything => None,
            Contents::LogsOnly => described.logs_end().map(|Version(end)| Version(end - 1)),
        };
        let version = last_log
            .or_else(|| described.last_restorable())
            .ok_or_else(|| self.unrestorable())?;
        tell(&format!("Ussing target restore version {}\n", version.0));
        Ok(version)
    }

    pub async fn restore_in_parallel(
        &self,
        request: ParallelRestore,
        patience: Patience,
        reporting: Reporting,
        rehearsal: Rehearsal,
    ) -> Result<(), Fault> {
        let restored = async {
            self.announce(&request);
            let version = match rehearsal {
                Rehearsal::Real => self.submit(request, patience).await?,
                Rehearsal::Dry => self.rehearse(&request, reporting).await?,
            };
            let mark = match rehearsal {
                Rehearsal::Real => "",
                Rehearsal::Dry => " (DRY RUN)",
            };
            Ok(match (patience, reporting) {
                (Patience::UntilDone, Reporting::Spoken) => {
                    format!("Restored to version {}{mark}\n", version.0)
                }
                _ => String::new(),
            })
        };
        self.told(restored.await)
    }

    fn announce(&self, request: &ParallelRestore) {
        let ranges = &request.ranges;
        if ranges.len() > 1 {
            self.console
                .say("[WARNING] Currently only a single restore range is tested!\n");
        }
        let first = ranges.first().map(|range| Bounds(range).to_string());
        self.console.say(&format!(
            "[INFO] runFastRestoreTool: restore_ranges:{} first range:{}\n",
            ranges.len(),
            first.unwrap_or_default()
        ));
        let names = (0..).map(|index| std::ffi::CString::new(format!("Range{index}")));
        let event = names
            .zip(ranges)
            .filter_map(|(name, range)| name.ok().map(|name| (name, range)))
            .fold(
                note().detail(c"RestoreRanges", ranges.len()),
                |event, (name, range)| event.detail(name, Stretch(range).to_string()),
            );
        self.report(event);
    }

    fn report(&self, event: Event) {
        self.shop.host().report(event);
    }

    async fn submit(&self, request: ParallelRestore, patience: Patience) -> Result<Version, Fault> {
        let version = match request.version {
            UNSET => {
                self.report(note().detail(c"TargetRestoreVersion", "Largest restorable version"));
                let archive = self.shop.depot.open(&request.place)?;
                let described = archive.describe(Depth::Surface).await?;
                let version = described
                    .last_restorable()
                    .ok_or_else(|| self.unrestorable())?;
                self.report(note().detail(c"TargetRestoreVersion", version.0));
                version
            }
            version => version,
        };
        let request = ParallelRestore { version, ..request };
        let job = request.job;
        self.report(
            note()
                .detail(c"SubmitRestoreRequests", request.ranges.len())
                .detail(c"RestoreUID", job),
        );
        submit_parallel_restore(self.shop, self.database, &request).await?;
        match patience {
            Patience::UntilDone => {
                let waiting = |step| note().detail(c"BackupAndParallelRestore", step);
                self.report(waiting("WaitForRestoreToFinish"));
                finish_parallel_restore(self.shop, self.database, job, After::Unlock).await?;
                self.report(waiting("RestoreFinished"));
            }
            Patience::UntilSubmitted => {
                self.report(note().detail(c"RestoreUID", job).detail(
                    c"OperationGuide",
                    "Manually unlock DB when restore finishes",
                ));
                self.console.say(&format!(
                    "WARNING: DB will be in locked state after restore. Need UID:{job} to unlock \
                     DB\n"
                ));
            }
        }
        Ok(version)
    }

    async fn rehearse(
        &self,
        request: &ParallelRestore,
        reporting: Reporting,
    ) -> Result<Version, Fault> {
        let archive = self.shop.depot.open(&request.place)?;
        let described = archive.describe(Depth::Surface).await?;
        let version = match request.version {
            Version(..=0) => {
                described.date(self.database).await?;
                described.last_restorable().ok_or_else(|| {
                    self.console.complain("Backup is not restorable\n");
                    IMPOSSIBLE
                })?
            }
            version => version,
        };
        let wanted = Wanted {
            version,
            begin: NO_BEGIN,
            ranges: &[],
            consistency: Consistency::Complete,
        };
        archive
            .restorable(wanted)
            .await?
            .ok_or_else(|| self.insufficient(version, ""))?;
        if reporting == Reporting::Spoken {
            self.console.say(&format!(
                "[DRY RUN] Restoring backup to version: {}\n{}\n",
                version.0,
                described.text()
            ));
        }
        Ok(version)
    }
}
