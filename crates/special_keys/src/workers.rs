use bytes::Bytes;
use crustacean_backup::database::Row;
use crustacean_core::key::KeyRange;
use crustacean_runtime::fault::Fault;

use crate::session::Session;

const WORKERS: &[u8] = b"\xff\xff/worker_interfaces/";
const VERIFYING: &[u8] = b"\xff\xff/management/options/worker_interfaces/verify";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reply {
    Received,
    Missing,
}

pub async fn read(session: &impl Session, range: &KeyRange) -> Result<Vec<Row>, Fault> {
    let workers = session.workers().await?;
    let workers = workers.into_iter().map(|worker| Row {
        key: [WORKERS, &worker.key].concat().into(),
        ..worker
    });
    let mut workers: Vec<Row> = workers.filter(|row| range.contains(&row.key)).collect();
    if session.draft(VERIFYING).is_some() {
        let listings: Vec<Bytes> = workers.iter().map(|worker| worker.value.clone()).collect();
        let mut replies = session.knock(&listings).await?.into_iter();
        workers.retain(|_| replies.next() == Some(Reply::Received));
    }
    workers.sort_by(|left, right| left.key.cmp(&right.key));
    Ok(workers)
}
