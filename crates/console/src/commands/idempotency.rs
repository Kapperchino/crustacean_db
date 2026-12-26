use bytes::Bytes;
use crustacean_management::idempotency::{Stamp, Status, clean, status};
use crustacean_runtime::{fault::Fault, host::Host};

use crate::{
    desk::{Desk, Place, Verdict},
    number,
};

fn described(status: &Status, now: i64) -> String {
    let Stamp { version, time } = status.oldest;
    let known =
        |name: &str, number: i64, shown: i64| (number != 0).then(|| format!(",\"{name}\":{shown}"));
    let expired = status.expired;
    let parts = [
        known("expired_version", expired.version.0, expired.version.0),
        known("expired_age", expired.time, now - expired.time),
        known("oldest_id_version", version.0, version.0),
        known("oldest_id_age", time, now - time),
    ];
    let parts: String = parts.into_iter().flatten().collect();
    format!("{{\"size_bytes\":{}{parts}}}\n", status.bytes)
}

pub async fn run<D: Desk>(desk: &D, words: &[Bytes]) -> Result<Verdict, Fault> {
    match &words[1..] {
        [action] if action == "status" => {
            let transaction = desk.begin(Place::Cluster);
            let status = status(desk.host(), &transaction).await?;
            desk.tell(&described(&status, desk.host().now() as i64));
            Ok(Verdict::Done)
        }
        [action, age] if action == "clear" => match number::leading_real(age) {
            None => Ok(Verdict::Misused),
            Some(age) => {
                clean(desk.host(), &desk.begin(Place::Cluster), age).await?;
                desk.tell("Successfully cleared idempotency IDs.\n");
                Ok(Verdict::Done)
            }
        },
        _ => Ok(Verdict::Misused),
    }
}

#[cfg(test)]
mod tests {
    use crustacean_core::version::Version;

    use super::*;

    #[test]
    fn only_known_facts_are_shown() {
        let empty = Status::default();
        assert_eq!(described(&empty, 100), "{\"size_bytes\":0}\n");
        let status = Status {
            bytes: 7,
            expired: Stamp::default(),
            oldest: Stamp {
                version: Version(5),
                time: 60,
            },
        };
        let shown = "{\"size_bytes\":7,\"oldest_id_version\":5,\"oldest_id_age\":40}\n";
        assert_eq!(described(&status, 100), shown);
    }
}
