use bytes::Bytes;
use crustacean_core::error::ErrorCode;
use crustacean_runtime::coded;

use crate::{
    json::Object,
    reading::{Fields, Lapse, Unreadable},
    scan::integer,
};

struct Stage {
    name: &'static str,
    description: &'static str,
}

const LOCKING_OLD_LOGS: usize = 2;
const RECRUITING: usize = 7;
const FULLY_RECOVERED: i32 = 14;

const STAGES: [Stage; 15] = [
    Stage {
        name: "reading_coordinated_state",
        description: "Requesting information from coordination servers. Verify that a majority of coordination server processes are active.",
    },
    Stage {
        name: "locking_coordinated_state",
        description: "Locking coordination state. Verify that a majority of coordination server processes are active.",
    },
    Stage {
        name: "locking_old_transaction_servers",
        description: "Locking old transaction servers. Verify that at least one transaction server from the previous generation is running.",
    },
    Stage {
        name: "reading_transaction_system_state",
        description: "Recovering transaction server state. Verify that the transaction server processes are active.",
    },
    Stage {
        name: "configuration_missing",
        description: "There appears to be a database, but its configuration does not appear to be initialized.",
    },
    Stage {
        name: "configuration_never_created",
        description: "The coordinator(s) have no record of this database. Either the coordinator addresses are incorrect, the coordination state on those machines is missing, or no database has been created.",
    },
    Stage {
        name: "configuration_invalid",
        description: "The database configuration is invalid. Set a new, valid configuration to recover the database.",
    },
    Stage {
        name: "recruiting_transaction_servers",
        description: "Recruiting new transaction servers.",
    },
    Stage {
        name: "initializing_transaction_servers",
        description: "Initializing new transaction servers and recovering transaction logs.",
    },
    Stage {
        name: "recovery_transaction",
        description: "Performing recovery transaction.",
    },
    Stage {
        name: "writing_coordinated_state",
        description: "Writing coordinated state. Verify that a majority of coordination server processes are active.",
    },
    Stage {
        name: "accepting_commits",
        description: "Accepting commits.",
    },
    Stage {
        name: "all_logs_recruited",
        description: "Accepting commits. All logs recruited.",
    },
    Stage {
        name: "storage_recovered",
        description: "Accepting commits. All storage servers are reading from the new logs.",
    },
    Stage {
        name: "fully_recovered",
        description: "Recovery complete.",
    },
];

#[derive(Clone, Debug, PartialEq)]
pub struct Recovery {
    pub state: Fields,
    pub available: Fields,
    pub generations: Fields,
    pub read_version: Option<i64>,
    pub versions_per_second: i64,
}

coded!(Recovery {
    state,
    available,
    generations,
    read_version,
    versions_per_second
});

#[derive(Default)]
pub struct Progress {
    pub document: Object,
    pub stage: Option<i32>,
}

fn whole(text: &Bytes) -> i32 {
    integer(text).map_or(0, |scanned| scanned.value as i32)
}

pub(crate) fn until_nul(text: &[u8]) -> &[u8] {
    text.split(|byte| *byte == 0).next().unwrap_or_default()
}

impl Recovery {
    pub fn describe(&self) -> Lapse<Progress> {
        let mut progress = Progress::default();
        let lapse = self.write(&mut progress).err();
        Lapse {
            partial: progress,
            lapse,
        }
    }

    fn write(&self, progress: &mut Progress) -> Result<(), Unreadable> {
        let code: i32 = self.state.number("StatusCode")?;
        let place = usize::try_from(code).unwrap_or(STAGES.len());
        let stage = STAGES
            .get(place)
            .ok_or_else(|| Unreadable::silent(ErrorCode::ATTRIBUTE_NOT_FOUND))?;
        progress.document = Object::message(stage.name, stage.description);
        progress.stage = Some(code);
        self.write_age(&mut progress.document)?;
        self.write_needs(place, &mut progress.document)?;
        if !self.generations.is_empty() {
            let active: i32 = self.generations.number("ActiveGenerations")?;
            progress.document.put("active_generations", active);
        }
        Ok(())
    }

    fn write_age(&self, document: &mut Object) -> Result<(), Unreadable> {
        const AGE: &str = "seconds_since_last_recovered";
        match self.available.is_empty() {
            true => document.put(AGE, -1),
            false => {
                let since: i64 = self.available.number("AvailableAtVersion")?;
                if let Some(version) = self.read_version {
                    let versions = version.wrapping_sub(since).max(0);
                    document.put(AGE, versions as f64 / self.versions_per_second as f64);
                }
            }
        }
        Ok(())
    }

    fn write_needs(&self, stage: usize, document: &mut Object) -> Result<(), Unreadable> {
        match stage {
            RECRUITING => {
                let logs = whole(self.state.text("RequiredTLogs")?);
                let commit_proxies = whole(self.state.text("RequiredCommitProxies")?);
                let grv_proxies = whole(self.state.text("RequiredGrvProxies")?);
                let resolvers = whole(self.state.text("RequiredResolvers")?);
                document.put("required_logs", logs);
                document.put("required_commit_proxies", commit_proxies);
                document.put("required_grv_proxies", grv_proxies);
                document.put("required_resolvers", resolvers);
            }
            LOCKING_OLD_LOGS => {
                document.put("missing_logs", until_nul(self.state.text("MissingIDs")?));
            }
            _ => {}
        }
        Ok(())
    }
}

pub fn bounce_impact(stage: i32) -> Object {
    match stage {
        FULLY_RECOVERED => Object::default().with("can_clean_bounce", true),
        _ => Object::default()
            .with("can_clean_bounce", false)
            .with("reason", "cluster hasn't fully recovered yet"),
    }
}
