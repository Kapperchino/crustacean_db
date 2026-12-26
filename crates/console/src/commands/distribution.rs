use bytes::Bytes;
use crustacean_backup::database::{Privilege, Transaction};
use crustacean_core::key::KeyRange;
use crustacean_management::maintenance::{EVERY_FAILURE, REBALANCE_IGNORED};
use crustacean_runtime::{
    event::{Event, Reporter},
    fault::Fault,
    host::Host,
};

use crate::{
    commands::{
        attempts::{OPERATOR, WRITER, attempt},
        maintenance::{self, Scope},
    },
    desk::{Desk, Verdict},
};

const MODE: &[u8] = b"\xff\xff/management/data_distribution/mode";
const IGNORED: &[u8] = b"\xff\xff/management/data_distribution/rebalance_ignored";
const TEAM_REPORT: &[u8] = b"\xff/triggerDDTeamInfoPrint";
const USAGE: &str = "Usage: datadistribution <on|off|disable \
                     <ssfailure|rebalance|rebalance_disk|rebalance_read>|enable \
                     <ssfailure|rebalance|rebalance_disk|rebalance_read>>\n";
const DISK: u8 = 1;
const READ: u8 = 2;
const ALL: u8 = DISK | READ;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Turn {
    On,
    Off,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Part {
    ServerFailures,
    Rebalance { mask: u8, name: &'static str },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Order {
    turn: Turn,
    part: Option<Part>,
}

impl Turn {
    fn state(self) -> &'static str {
        match self {
            Self::On => "enabled",
            Self::Off => "disabled",
        }
    }
}

impl Part {
    fn read(word: &[u8]) -> Option<Self> {
        let rebalance = |mask, name| Some(Self::Rebalance { mask, name });
        match word {
            b"ssfailure" => Some(Self::ServerFailures),
            b"rebalance" => rebalance(ALL, "rebalance"),
            b"rebalance_disk" => rebalance(DISK, "rebalance_disk"),
            b"rebalance_read" => rebalance(READ, "rebalance_read"),
            _ => None,
        }
    }

    fn name(self) -> &'static str {
        match self {
            Self::ServerFailures => "storage server failures",
            Self::Rebalance { name, .. } => name,
        }
    }
}

impl Order {
    fn read(words: &[Bytes]) -> Option<Self> {
        let whole = |turn| Some(Self { turn, part: None });
        let partial = |turn, part| {
            let part = Some(Part::read(part)?);
            Some(Self { turn, part })
        };
        match words {
            [_, turn] | [_, turn, _] if turn == "on" => whole(Turn::On),
            [_, turn] | [_, turn, _] if turn == "off" => whole(Turn::Off),
            [_, turn, part] if turn == "enable" => partial(Turn::On, part),
            [_, turn, part] if turn == "disable" => partial(Turn::Off, part),
            _ => None,
        }
    }

    fn outcome(self) -> String {
        match (self.part, self.turn) {
            (None, Turn::On) => "Data distribution is turned on.\n".into(),
            (None, Turn::Off) => "Data distribution is turned off.\n".into(),
            (Some(part), turn) => {
                let (state, name) = (turn.state(), part.name());
                format!("Data distribution is {state} for {name}.\n")
            }
        }
    }
}

async fn redirect(transaction: &impl Transaction, turn: Turn) -> Result<(), Fault> {
    match turn {
        Turn::Off => transaction.set(MODE, b"0")?,
        Turn::On => {
            transaction.set(MODE, b"1")?;
            maintenance::resume(transaction).await?;
            transaction.clear(&KeyRange::single(IGNORED.into()))?;
        }
    }
    transaction.commit().await
}

async fn switch<D: Desk>(desk: &D, turn: Turn) -> Result<(), Fault> {
    attempt(desk, OPERATOR, async |transaction| {
        redirect(transaction, turn).await.inspect_err(|fault| {
            desk.host().report(
                Event::info(c"SetDDModeRetrying")
                    .by(Reporter::Nobody)
                    .because(*fault),
            )
        })
    })
    .await
}

async fn mask<D: Desk>(desk: &D, turn: Turn, mask: u8) -> Result<(), Fault> {
    let privileges = [Privilege::SpecialWrites, Privilege::ReadSystemKeys];
    attempt(desk, &privileges, async |transaction| {
        let ignored = match transaction.get(REBALANCE_IGNORED).await? {
            None => 0,
            Some(stored) => stored.first().copied().unwrap_or(ALL),
        };
        let ignored = match turn {
            Turn::Off => ignored | mask,
            Turn::On => ignored & !mask,
        };
        match ignored {
            0 => transaction.clear(&KeyRange::single(IGNORED.into()))?,
            ignored => transaction.set(IGNORED, &[ignored])?,
        }
        transaction.commit().await
    })
    .await
}

async fn follow<D: Desk>(desk: &D, order: Order) -> Result<(), Fault> {
    match (order.part, order.turn) {
        (None, turn) => switch(desk, turn).await,
        (Some(Part::Rebalance { mask: bits, .. }), turn) => mask(desk, turn, bits).await,
        (Some(Part::ServerFailures), Turn::Off) => {
            maintenance::begin(desk, EVERY_FAILURE, 0.0).await.map(drop)
        }
        (Some(Part::ServerFailures), Turn::On) => {
            let scope = Scope::ZonesAndEveryFailure;
            maintenance::end(desk, scope).await.map(drop)
        }
    }
}

pub async fn run<D: Desk>(desk: &D, words: &[Bytes]) -> Result<Verdict, Fault> {
    match Order::read(words) {
        Some(order) => {
            follow(desk, order).await?;
            desk.tell(&order.outcome());
            Ok(Verdict::Done)
        }
        None => {
            desk.tell(USAGE);
            Ok(Verdict::Failed)
        }
    }
}

pub async fn report_teams<D: Desk>(desk: &D) -> Result<Verdict, Fault> {
    attempt(desk, WRITER, async |transaction| {
        transaction.set(TEAM_REPORT, desk.unique_id().to_string().as_bytes())?;
        transaction.commit().await
    })
    .await?;
    desk.tell("Triggered team info logging in data distribution.\n");
    Ok(Verdict::Done)
}
