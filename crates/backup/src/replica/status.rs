use bytes::Bytes;
use crustacean_core::{protocol::Direction, version::Version};
use crustacean_runtime::fault::Fault;

use crate::{
    database::{Attempt, Database, Dialect, Isolation, Privilege, Row, Selection, Transaction},
    file::{
        depot::{ACCESS, Shop},
        status::BackupState,
    },
    replica::{
        agency::{job_of, state_of},
        mirror::Mirror,
        records::{
            APPLIED_BEGIN, FOLDER, LOGS_BEGIN, RANGES, ReplicaRecords, STATE_TAG, STOPPED_AT,
            version_in,
        },
    },
    task_bucket::workshop::TransactionOf,
    trace::Printable,
};

const MOST_RETRIES: usize = 5;

struct Standing {
    state: BackupState,
    tag: Option<Bytes>,
    stopped_at: Option<Version>,
    logs_begin: Option<Version>,
}

impl Standing {
    fn text(&self) -> String {
        let tag = String::from_utf8_lossy(self.tag.as_deref().unwrap_or_default());
        let logs = self
            .logs_begin
            .map_or("unset".into(), |version| version.0.to_string());
        let logs = format!(". Last log version is {logs}");
        let state = self.state.text();
        match self.state {
            BackupState::Submitted => format!(
                "The DR on tag `{tag}' is NOT a complete copy of the primary database (just started).\n"
            ),
            BackupState::Running => {
                format!("The DR on tag `{tag}' is NOT a complete copy of the primary database.\n")
            }
            BackupState::Differential => {
                format!("The DR on tag `{tag}' is a complete copy of the primary database{logs}.\n")
            }
            BackupState::Completed => format!(
                "The previous DR on tag `{tag}' completed at version {}.\n",
                self.stopped_at.map_or(-1, |version| version.0)
            ),
            BackupState::PartiallyAborted => format!(
                "The previous DR on tag `{tag}' {state}{logs}.\nAbort the DR with --cleanup before starting a new DR.\n"
            ),
            BackupState::Errored | BackupState::NeverRan | BackupState::Aborted => {
                format!("The previous DR on tag `{tag}' {state}{logs}.\n")
            }
        }
    }
}

pub async fn describe_replica<M: Mirror>(
    shop: &Shop<M>,
    database: &M::Database,
    errors: usize,
    tag: &Bytes,
) -> Result<String, Fault> {
    let transaction = database.begin(Dialect::ReadsItsWrites);
    database.discard_unbound(Dialect::Native);
    let mut held = None;
    let mut text = String::new();
    let mut retries = 0;
    let mut described = Attempt::on(&transaction)
        .settle(describe(
            shop,
            &transaction,
            errors,
            tag,
            &mut held,
            &mut text,
        ))
        .await;
    while let Err(fault) = described {
        retries += 1;
        described = match retries > MOST_RETRIES {
            true => {
                let name = shop.depot.name(fault);
                text += &format!("\nWARNING: Could not fetch full DR status: {name}\n");
                Ok(())
            }
            false => {
                transaction.recover(fault).await?;
                Attempt::on(&transaction)
                    .settle(describe(
                        shop,
                        &transaction,
                        errors,
                        tag,
                        &mut held,
                        &mut text,
                    ))
                    .await
            }
        };
    }
    Ok(text)
}

async fn describe<M: Mirror>(
    shop: &Shop<M>,
    transaction: &TransactionOf<M>,
    errors: usize,
    tag: &Bytes,
    held: &mut Option<TransactionOf<M>>,
    text: &mut String,
) -> Result<(), Fault> {
    ACCESS
        .iter()
        .try_for_each(|privilege| transaction.claim(*privilege))?;
    transaction.read_version().await?;
    let source = held.insert(shop.depot.source().begin_untraced(Dialect::Native));
    source.claim(Privilege::LockAware)?;
    let source_version = source.read_version();
    text.clear();
    let job = job_of(transaction, tag, Isolation::Serializable).await?;
    let records = ReplicaRecords::of(job);
    let paused = transaction.get(&shop.bucket.pause_key());
    let reported = match errors {
        0 => None,
        _ => Some(transaction.select(&Selection {
            rows: Some(errors as i32),
            direction: Direction::Reverse,
            ..Selection::from(&records.errors().range())
        })),
    };
    let folder = transaction.get(&records.state(FOLDER));
    let applied = transaction.get(&records.under(APPLIED_BEGIN));
    let shown_tag = transaction.get(&records.state(STATE_TAG));
    let stopped_at = transaction.get(&records.state(STOPPED_AT));
    let ranges = transaction.get(&records.setting(RANGES));
    let logs_begin = transaction.get(&records.state(LOGS_BEGIN));
    let state = state_of(transaction, job, Isolation::Serializable).await?;
    match state {
        BackupState::NeverRan => text.push_str("No previous backups found.\n"),
        _ => {
            let tag = shown_tag.await?;
            let stopped_at = stopped_at.await?;
            let logs_begin = logs_begin.await?;
            ranges.await?;
            let standing = Standing {
                state,
                tag,
                stopped_at: stopped_at.as_deref().map(version_in).transpose()?,
                logs_begin: logs_begin.as_deref().map(version_in).transpose()?,
            };
            text.push_str(&standing.text());
        }
    }
    if let Some(reported) = reported {
        text.push_str(&complaints(&Vec::from(reported.await?), errors));
    }
    if folder.await?.is_some()
        && let Some(applied) = applied.await?
    {
        let behind = source_version.await?.0 - version_in(&applied)?.0;
        let seconds = behind as f64 / shop.depot.knobs().versions_per_second as f64;
        text.push_str(&format!("\nThe DR is {seconds:.6} seconds behind.\n"));
    }
    if paused.await?.is_some() {
        text.push_str("\nAll DR agents have been paused.\n");
    }
    Ok(())
}

fn complaints(rows: &[Row], most: usize) -> String {
    let heading = match rows.len() {
        0 => String::new(),
        found if found < most => "WARNING: Some DR agents have reported issues:\n".into(),
        _ => format!("WARNING: Some DR agents have reported issues (printing {most}):\n"),
    };
    rows.iter().fold(heading, |text, row| {
        format!("{text}   {}\n", Printable(&row.value))
    })
}
