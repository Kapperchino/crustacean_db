use bytes::Bytes;
use crustacean_backup::database::Transaction;
use crustacean_encryption::json::{Json, Spelling};
use crustacean_management::{
    automatic::Plan,
    change::{Caution, Outcome, change_to, tune},
    replication::Surveyor,
    survey::{Advice, advise},
};
use crustacean_runtime::fault::Fault;

use crate::{
    alarm::Alarm,
    desk::{Desk, Place, Verdict},
};

const STATUS: &[u8] = b"\xff\xff/status/json";
const QUESTION: &str = "Would you like to make these changes? [y/n]> ";
const RULE: &str = " ------------------------------------------------------------------- \n";
const HEAD: &str = "| parameter                   | old              | new              |\n";
const EXPERIMENTAL: &str = "WARN: Sharded RocksDB storage engine type is still in experimental \
                            stage, not yet production tested.\n";
const UNCHECKED: &str = "Type `configure FORCE <TOKEN...>' to configure without this check\n";

fn row(name: &str, old: impl ToString, new: impl ToString) -> String {
    let (old, new) = (old.to_string(), new.to_string());
    format!("| {name:<27} | {old:>16} | {new:>16} |")
}

fn planned(name: &str, plan: Plan) -> String {
    let wish = match plan.automatic == plan.desired {
        true => String::new(),
        false => format!(" (manually set; would be {})", plan.desired),
    };
    row(name, plan.old, plan.automatic) + &wish + "\n"
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Merit {
    Ideal,
    Pinned,
    Improvable,
}

impl Merit {
    fn of(advice: &Advice) -> Self {
        let suggestion = &advice.suggestion;
        let plans = [
            suggestion.logs,
            suggestion.commit_proxies,
            suggestion.grv_proxies,
            suggestion.resolvers,
        ];
        let is_kept = advice.replication == suggestion.replication
            && suggestion.before == suggestion.after
            && plans.iter().all(|plan| plan.old == plan.automatic);
        match (is_kept, plans.iter().all(|plan| plan.old == plan.desired)) {
            (false, _) => Self::Improvable,
            (true, true) => Self::Ideal,
            (true, false) => Self::Pinned,
        }
    }

    fn introduction(self) -> &'static str {
        match self {
            Self::Ideal => "\nConfigure recommends keeping your current configuration:\n\n",
            Self::Pinned => {
                "\nConfigure cannot modify the configuration because some parameters have been set \
                 manually:\n\n"
            }
            Self::Improvable => "\nConfigure recommends the following changes:\n\n",
        }
    }
}

fn presented(advice: &Advice) -> String {
    let suggestion = &advice.suggestion;
    let (before, after) = (suggestion.before, suggestion.after);
    let text = |name: &Bytes| String::from_utf8_lossy(name).into_owned();
    let replication = row(
        "replication",
        text(&advice.replication),
        text(&suggestion.replication),
    );
    let processes = row(
        "transaction-class processes",
        before.processes,
        after.processes,
    );
    let machines = row(
        "transaction-class machines",
        before.machines,
        after.machines,
    );
    [
        format!(
            "\nYour cluster has:\n\n  processes {}\n  machines  {}\n",
            suggestion.cluster.processes, suggestion.cluster.machines
        ),
        Merit::of(advice).introduction().to_owned(),
        [RULE, HEAD, RULE].concat(),
        replication + "\n",
        planned("logs", suggestion.logs),
        planned("commit_proxies", suggestion.commit_proxies),
        planned("grv_proxies", suggestion.grv_proxies),
        planned("resolvers", suggestion.resolvers),
        processes + "\n",
        machines + "\n",
        RULE.to_owned() + "\n",
    ]
    .concat()
}

fn report<D: Desk>(desk: &D, outcome: Outcome) -> Verdict {
    let refuse = |complaint: &str| {
        desk.warn(complaint);
        Verdict::Failed
    };
    let hinder = |complaint: &str| refuse(&(complaint.to_owned() + UNCHECKED));
    let succeed = |news: &str, warning: &str| {
        desk.tell(news);
        desk.warn(warning);
        Verdict::Done
    };
    match outcome {
        Outcome::NothingAsked | Outcome::Conflicting | Outcome::Unknown | Outcome::Incomplete => {
            Verdict::Misused
        }
        Outcome::Invalid => refuse("ERROR: These changes would make the configuration invalid\n"),
        Outcome::MigrationDisabled => refuse(
            "ERROR: Storage engine type cannot be changed because \
             storage_migration_type=disabled.\n\
             Type `configure perpetual_storage_wiggle=1 storage_migration_type=gradual' to enable \
             gradual migration with the perpetual wiggle, or `configure \
             storage_migration_type=aggressive' for aggressive migration.\n",
        ),
        Outcome::AlreadyCreated => {
            refuse("ERROR: Database already exists! To change configuration, don't say `new'\n")
        }
        Outcome::Created => succeed("Database created\n", ""),
        Outcome::CreatedExperimental => succeed("Database created\n", EXPERIMENTAL),
        Outcome::Unavailable => hinder("ERROR: The database is unavailable\n"),
        Outcome::StorageElsewhere => {
            hinder("ERROR: All storage servers must be in one of the known regions\n")
        }
        Outcome::RegionNotReplicated => hinder(
            "ERROR: When usable_regions > 1, all regions with priority >= 0 must be fully \
             replicated before changing the configuration\n",
        ),
        Outcome::SeveralActiveRegions => {
            hinder("ERROR: When changing usable_regions, only one region can have priority >= 0\n")
        }
        Outcome::RegionsChanged => hinder(
            "ERROR: The region configuration cannot be changed while simultaneously changing \
             usable_regions\n",
        ),
        Outcome::TooFewWorkers => {
            hinder("ERROR: Not enough processes exist to support the specified configuration\n")
        }
        Outcome::RegionsMismatched => hinder(
            "ERROR: `three_datacenter' replication is incompatible with region configuration\n",
        ),
        Outcome::DatacenterMissing => {
            hinder("ERROR: `No storage servers in one of the specified regions\n")
        }
        Outcome::Changed => succeed("Configuration changed\n", ""),
        Outcome::LockedNotNew => {
            refuse("ERROR: `only new databases can be configured as locked`\n")
        }
        Outcome::ChangedWithoutWiggle => succeed(
            "Configuration changed, with warnings\n",
            "WARN: To make progress toward the desired storage type with \
             storage_migration_type=gradual, the Perpetual Wiggle must be enabled.\n\
             Type `configure perpetual_storage_wiggle=1' to enable the perpetual wiggle, or \
             `configure storage_migration_type=gradual' to set the gradual migration type.\n",
        ),
        Outcome::ChangedToExperimental => succeed("Configuration changed\n", EXPERIMENTAL),
        Outcome::Registered => {
            refuse("ERROR: A cluster cannot change its tenant mode while part of a metacluster.\n")
        }
        Outcome::EncryptionAlreadySet => refuse(
            "ERROR: A cluster cannot change its encryption_at_rest state after database \
             creation.\n",
        ),
    }
}

async fn propose<D: Desk>(desk: &D, advice: &Advice) -> Result<Verdict, Fault> {
    desk.tell(&presented(advice));
    let answer = match Merit::of(advice) {
        Merit::Ideal | Merit::Pinned => None,
        Merit::Improvable => desk.read_line(QUESTION).await?,
    };
    match answer.as_deref() {
        Some(b"y" | b"Y") => {
            let transaction = desk.begin(Place::Cluster);
            let outcome = tune(desk.host(), &transaction, &advice.tuning).await?;
            Ok(report(desk, outcome))
        }
        _ => Ok(Verdict::Done),
    }
}

async fn improve<D: Desk>(desk: &D, alarm: &mut Alarm<D>) -> Result<Verdict, Fault> {
    let status = desk.begin(Place::Cluster).property(STATUS).await?;
    let advice = status.map(|status| {
        let status = Json::read(&status, Spelling::Bytes).unwrap_or(Json::Null);
        advise(desk.host(), &status, &desk.host().usual())
    });
    match advice {
        None => {
            desk.warn("ERROR: Failed to get status json from the cluster\n");
            Ok(Verdict::Failed)
        }
        Some(advice) => {
            alarm.silence();
            match advice {
                None => {
                    desk.tell("Unable to provide advice for the current configuration.\n");
                    Ok(Verdict::Failed)
                }
                Some(advice) => propose(desk, &advice).await,
            }
        }
    }
}

pub async fn run<D: Desk>(
    desk: &D,
    alarm: &mut Alarm<D>,
    words: &[Bytes],
) -> Result<Verdict, Fault> {
    let (caution, modes) = match &words[1..] {
        [force, modes @ ..] if force == "FORCE" => (Caution::Forced, modes),
        modes => (Caution::Checked, modes),
    };
    match modes {
        [first, ..] if first == "auto" => improve(desk, alarm).await,
        modes => {
            let transaction = desk.begin(Place::Cluster);
            let modes = modes.iter().map(Bytes::as_ref);
            let outcome = change_to(desk.host(), &transaction, modes, caution).await?;
            Ok(report(desk, outcome))
        }
    }
}
