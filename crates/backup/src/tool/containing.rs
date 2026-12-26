use std::cell::{Cell, RefCell};

use crustacean_core::version::Version;
use crustacean_runtime::{fault::Fault, host::Host, priority::Priority};
use futures::future::{Either, LocalBoxFuture, select};

use crate::{
    container::{
        describing::describe,
        expiring::{Expiry, REFUSED, Witness},
        listing::Inventory,
        shelf::Shelf,
        telling::{Calendar, Tale, Times, find_times},
    },
    database::Database,
    file::depot::Depth,
    tool::{console::Console, refusing::Command},
};

const TELLING_SECONDS: f64 = 5.0;
const SECONDS_PER_DAY: i64 = 24 * 3600;
const NO_LOGS: Fault = Fault::genuine(crustacean_core::error::ErrorCode(2315));
const NONE: Version = Version(-1);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Form {
    Text,
    Document,
}

pub struct Counter<'a, S: Shelf, C: Console> {
    pub shelf: &'a S,
    pub console: &'a C,
}

#[derive(Default)]
struct Progress {
    step: Cell<&'static str>,
    total: Cell<i64>,
    done: Cell<i64>,
}

impl Progress {
    fn text(&self) -> String {
        let (step, total, done) = (self.step.get(), self.total.get(), self.done.get());
        match total {
            1.. => {
                let share = done as f64 / total as f64 * 100.0;
                format!("{step}...{done}/{total} ({share:.2}%)")
            }
            _ => format!("{step}..."),
        }
    }
}

impl Witness for &Progress {
    fn enter(&self, step: &'static str, files: Option<i64>) {
        self.step.set(step);
        self.done.set(0);
        files.into_iter().for_each(|files| self.total.set(files));
    }

    fn advance(&self) {
        self.done.set(self.done.get() + 1);
    }
}

#[derive(Default)]
struct Line(RefCell<String>);

impl Line {
    fn replaced(&self, text: String) -> String {
        let earlier = self.0.replace(text.clone());
        let blank = " ".repeat(earlier.len().saturating_sub(text.len()));
        format!("\r{text}{blank}")
    }

    fn is(&self, text: &str) -> bool {
        *self.0.borrow() == text
    }
}

async fn while_telling<T>(
    host: &impl Host,
    mut work: LocalBoxFuture<'_, Result<T, Fault>>,
    tell: impl Fn(),
) -> Result<T, Fault> {
    let mut finished = None;
    while finished.is_none() {
        let pause = host.pause(TELLING_SECONDS, Priority::DEFAULT_DELAY);
        finished = match select(&mut work, pause).await {
            Either::Left((done, _)) => Some(done),
            Either::Right((rested, _)) => {
                rested?;
                tell();
                None
            }
        };
    }
    finished.unwrap_or_else(|| Err(Fault::violated("finished work has an outcome")))
}

impl<S: Shelf, C: Console> Counter<'_, S, C> {
    fn told(&self, outcome: Result<String, Fault>) -> Result<(), Fault> {
        outcome
            .map(|text| self.console.say(&text))
            .map_err(|fault| Command::Other.refuse(self.console, "", fault))
    }

    pub async fn dump(&self, begin: Version, end: Version) -> Result<(), Fault> {
        let (begin, end) = match begin.0 < 0 || end.0 < 0 {
            false => (begin, end),
            true => {
                let description = describe(self.shelf, Depth::Surface, NONE).await?;
                let logs = description.logs.ok_or_else(|| {
                    self.console.complain(
                        "ERROR: Backup must have log data in order to use relative begin/end \
                         versions.\n",
                    );
                    NO_LOGS
                })?;
                let resolved = |version: Version| match version.0 < 0 {
                    true => Version(version.0 + logs.end.0),
                    false => version,
                };
                (resolved(begin), resolved(end))
            }
        };
        self.console.say(&format!(
            "Scanning version range {} to {}\n",
            begin.0, end.0
        ));
        let files = Inventory::take(self.shelf, begin, end).await?;
        let ranges = files.ranges.iter();
        let ranges = ranges.map(|file| format!("range {} {}\n", file.bytes, file.name));
        let logs = files.logs.iter();
        let logs = logs.map(|file| format!("log {} {}\n", file.bytes, file.name));
        let snapshots = files.snapshots.iter();
        let snapshots =
            snapshots.map(|file| format!("snapshotManifest {} {}\n", file.bytes, file.name));
        let told: String = ranges.chain(logs).chain(snapshots).collect();
        self.console.say(&told);
        Ok(())
    }

    pub async fn expire(&self, expiry: Expiry, versions_per_second: i64) -> Result<(), Fault> {
        let (progress, line) = (Progress::default(), Line::default());
        let expiring = Box::pin(expiry.run(self.shelf, Some(&progress)));
        let expired = while_telling(self.shelf.host(), expiring, || {
            let text = progress.text();
            if !line.is(&text) {
                self.console.say(&line.replaced(text));
            }
        });
        let Version(end) = expiry.end;
        match expired.await {
            Err(fault) if fault.code == REFUSED.code => {
                self.console.complain(
                    "ERROR: Requested expiration would be unsafe.  Backup would not meet minimum \
                     restorability.  Use --force to delete data anyway.\n",
                );
                Err(fault)
            }
            expired => self.told(expired.map(|()| {
                let last = line.replaced(progress.text());
                let deleted = match end {
                    ..0 => format!(
                        "All data before {} versions ({} days) prior to latest backup log has \
                         been deleted.\n",
                        -end,
                        -end / (SECONDS_PER_DAY * versions_per_second)
                    ),
                    _ => format!("All data before version {end} has been deleted.\n"),
                };
                format!("{last}\n{deleted}")
            })),
        }
    }

    pub async fn describe<D: Database>(
        &self,
        depth: Depth,
        database: Option<&D>,
        calendar: &impl Calendar,
        form: Form,
    ) -> Result<(), Fault> {
        let described = async {
            let host = self.shelf.host();
            let description = describe(self.shelf, depth, NONE).await?;
            let speed = calendar.versions_per_second();
            let times = match database {
                None => Times::default(),
                Some(database) => find_times(host, database, &description, speed).await?,
            };
            let tale = Tale {
                description: &description,
                detail: "",
                times: &times,
                calendar,
            };
            Ok(match form {
                Form::Text => tale.text() + "\n",
                Form::Document => {
                    String::from_utf8_lossy(&tale.document().to_text()).into_owned() + "\n"
                }
            })
        };
        self.told(described.await)
    }
}
