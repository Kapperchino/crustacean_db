use bytes::Bytes;
use crustacean_runtime::fault::Fault;

use crate::desk::{Desk, Verdict};

pub async fn snapshot<D: Desk>(desk: &D, words: &[Bytes]) -> Result<Verdict, Fault> {
    match words {
        [_] => Ok(Verdict::Misused),
        words => {
            let id = desk.unique_id().to_string();
            match desk.snapshot(&id, &words[1..].join(&b' ')).await {
                Ok(()) => {
                    desk.tell(&format!("Snapshot command succeeded with UID {id}\n"));
                    Ok(Verdict::Done)
                }
                Err(Fault::CANCELLED) => Err(Fault::CANCELLED),
                Err(fault) => {
                    desk.warn(&format!(
                        "Snapshot command failed {} ({}). Please cleanup any instance level \
                         snapshots created with UID {id}.\n",
                        fault.code.0,
                        desk.reason(fault)
                    ));
                    Ok(Verdict::Failed)
                }
            }
        }
    }
}

pub async fn force_recovery<D: Desk>(desk: &D, words: &[Bytes]) -> Result<Verdict, Fault> {
    match words {
        [_, datacenter] => {
            desk.recover_into(datacenter).await?;
            Ok(Verdict::Done)
        }
        _ => Ok(Verdict::Misused),
    }
}
