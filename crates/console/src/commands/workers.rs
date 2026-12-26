use std::collections::BTreeSet;

use bytes::Bytes;
use crustacean_backup::database::{Privilege, Transaction};
use crustacean_core::key::KeyRange;
use crustacean_runtime::{fault::Fault, host::Host, priority::Priority};

use crate::{
    commands::attempts::{MOST_ROWS, module},
    desk::{Desk, Examination, Reboot, Verdict},
    number,
    text::printable,
};

pub const WORKERS: &[u8] = b"\xff\xff/worker_interfaces/";
pub const WORKERS_END: &[u8] = b"\xff\xff/worker_interfaces0";
const VERIFIED: &[u8] = b"\xff\xff/management/options/worker_interfaces/verify";
const ENCRYPTED: &[u8] = b":tls";
const DELIVERY: f64 = 3.0;

pub type Roster = BTreeSet<Bytes>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Deed {
    Kill,
    Suspend,
    Examine,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Audience<'a> {
    Everyone,
    Some(&'a [Bytes]),
}

pub fn unencrypted(address: &[u8]) -> &[u8] {
    address.strip_suffix(ENCRYPTED).unwrap_or(address)
}

impl Deed {
    fn done(self) -> &'static str {
        match self {
            Self::Kill => "killed",
            Self::Suspend => "suspended",
            Self::Examine => "checked",
        }
    }

    fn attempted(self) -> &'static str {
        match self {
            Self::Kill => "kill",
            Self::Suspend => "suspend",
            Self::Examine => "kill and check",
        }
    }

    fn reboot(self, seconds: i32) -> Reboot {
        let examination = match self {
            Self::Kill | Self::Suspend => Examination::Skipped,
            Self::Examine => Examination::Thorough,
        };
        Reboot {
            examination,
            seconds,
        }
    }

    fn unready(self) -> &'static str {
        match self {
            Self::Kill | Self::Suspend => {
                "ERROR: no processes to kill. You must run the `kill\u{2019} command before running \
                 `kill all\u{2019}.\n"
            }
            Self::Examine => {
                "ERROR: no processes to check. You must run the `expensive_data_check\u{2019} \
                 command before running `expensive_data_check all\u{2019}.\n"
            }
        }
    }

    fn unready_verdict(self) -> Verdict {
        match self {
            Self::Kill | Self::Suspend => Verdict::Failed,
            Self::Examine => Verdict::Done,
        }
    }

    fn unsent(self, audience: Audience<'_>, addresses: &str) -> String {
        let (whom, advice) = match (self, audience) {
            (Self::Kill, Audience::Everyone) => (
                "to all processes".to_owned(),
                "run the `kill\u{2019} command again",
            ),
            (Self::Examine, Audience::Everyone) => (
                "to check all processes".to_owned(),
                "run the `expensive_data_check\u{2019} command again",
            ),
            (Self::Kill, Audience::Some(_)) => (
                format!("to kill processes `{addresses}'"),
                "run the `kill\u{2019} command again",
            ),
            (Self::Examine, Audience::Some(_)) => (
                format!("to check processes `{addresses}'"),
                "run the `expensive_data_check\u{2019} command again",
            ),
            (Self::Suspend, _) => (
                format!("to suspend processes `{addresses}'"),
                "run the `suspend\u{2019} command",
            ),
        };
        format!(
            "ERROR: failed to send requests {whom}, please {advice} to fetch latest addresses.\n"
        )
    }
}

async fn fetch<D: Desk>(desk: &D, transaction: &D::Transaction) -> Result<Roster, Fault> {
    transaction.claim(Privilege::SpecialWrites)?;
    transaction.set(VERIFIED, b"")?;
    let workers = module(WORKERS, WORKERS_END)?;
    let rows = transaction.properties(&workers, MOST_ROWS).await?;
    let rows = rows.complete()?;
    transaction.clear(&KeyRange::single(VERIFIED.into()))?;
    let read = rows.iter().try_fold(Roster::new(), |mut roster, row| {
        match desk.second_address(&row.value) {
            Ok(second) => {
                roster.insert(row.key.slice_ref(unencrypted(&row.key[WORKERS.len()..])));
                roster.extend(second.map(|second| second.slice_ref(unencrypted(&second))));
                Ok(roster)
            }
            Err(fault) => Err((roster, fault)),
        }
    });
    Ok(read.unwrap_or_else(|(roster, fault)| {
        desk.warn(&format!(
            "Error: {}; CLI version is too old, please update to use a newer version\n",
            desk.reason(fault)
        ));
        roster
    }))
}

fn list<D: Desk>(desk: &D, deed: Deed, roster: &Roster) -> Verdict {
    let done = deed.done();
    let title = match roster.len() {
        0 => format!("\nNo addresses can be {done}.\n"),
        1 => format!("\nThe following address can be {done}:\n"),
        count => format!("\nThe following {count} addresses can be {done}:\n"),
    };
    let rows: String = roster
        .iter()
        .map(|address| printable(address) + "\n")
        .collect();
    desk.tell(&format!("{title}{rows}\n"));
    Verdict::Done
}

async fn send<D: Desk>(
    desk: &D,
    deed: Deed,
    roster: &Roster,
    audience: Audience<'_>,
    seconds: i32,
) -> Result<Verdict, Fault> {
    let addresses: Vec<Bytes> = match audience {
        Audience::Everyone => roster.iter().cloned().collect(),
        Audience::Some(addresses) => addresses.to_vec(),
    };
    let joined = addresses.join(&b","[..]);
    match desk.reboot(&joined, deed.reboot(seconds)).await? {
        0 => {
            desk.warn(&deed.unsent(audience, &String::from_utf8_lossy(&joined)));
            Ok(Verdict::Failed)
        }
        _ => {
            match (deed, audience) {
                (Deed::Kill, Audience::Some(_)) => {
                    let delivered = desk.host().pause(DELIVERY, Priority::DEFAULT_DELAY);
                    delivered.await?;
                }
                (Deed::Kill | Deed::Suspend | Deed::Examine, _) => {}
            }
            let (attempted, count) = (deed.attempted(), addresses.len());
            desk.tell(&format!("Attempted to {attempted} {count} processes\n"));
            Ok(Verdict::Done)
        }
    }
}

fn recognize<D: Desk>(desk: &D, roster: &Roster, addresses: &[Bytes]) -> Verdict {
    let stranger = addresses
        .iter()
        .find(|address| !roster.contains(address.as_ref()));
    stranger.map_or(Verdict::Done, |stranger| {
        let stranger = printable(stranger);
        desk.warn(&format!("ERROR: process `{stranger}' not recognized.\n"));
        Verdict::Failed
    })
}

async fn send_to<D: Desk>(
    desk: &D,
    deed: Deed,
    roster: &Roster,
    addresses: &[Bytes],
    seconds: i32,
) -> Result<Verdict, Fault> {
    let audience = Audience::Some(addresses);
    match recognize(desk, roster, addresses) {
        Verdict::Done => send(desk, deed, roster, audience, seconds).await,
        refused => Ok(refused),
    }
}

async fn suspend<D: Desk>(
    desk: &D,
    roster: &Roster,
    seconds: &[u8],
    addresses: &[Bytes],
) -> Result<Verdict, Fault> {
    match (recognize(desk, roster, addresses), number::real(seconds)) {
        (Verdict::Done, Some(seconds)) => {
            let audience = Audience::Some(addresses);
            send(desk, Deed::Suspend, roster, audience, seconds as i32).await
        }
        (Verdict::Done, None) => Ok(Verdict::Misused),
        (refused, _) => Ok(refused),
    }
}

pub async fn run<D: Desk>(
    desk: &D,
    transaction: &D::Transaction,
    roster: &mut Roster,
    deed: Deed,
    words: &[Bytes],
) -> Result<Verdict, Fault> {
    match (deed, &words[1..]) {
        (_, []) => {
            roster.clear();
            *roster = fetch(desk, transaction).await?;
            Ok(list(desk, deed, roster))
        }
        (Deed::Suspend, [_]) => Ok(Verdict::Misused),
        (Deed::Suspend, [seconds, addresses @ ..]) => {
            suspend(desk, roster, seconds, addresses).await
        }
        (_, [action, ..]) if action == "list" => Ok(list(desk, deed, roster)),
        (_, [action, ..]) if action == "all" => match roster.is_empty() {
            true => {
                desk.warn(deed.unready());
                Ok(deed.unready_verdict())
            }
            false => send(desk, deed, roster, Audience::Everyone, 0).await,
        },
        (_, addresses) => send_to(desk, deed, roster, addresses, 0).await,
    }
}
