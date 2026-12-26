use bytes::Bytes;
use crustacean_backup::database::Database;
use crustacean_core::error::ErrorCode;
use crustacean_runtime::{
    coded,
    eventual::Eventual,
    fault::Fault,
    host::{Odds, Operation, Site},
};
use futures::future::try_join;

use crate::{
    notebook::Notebook,
    patience::{EXPIRED, within},
    settings::{Urgency, Wiggles, wiggles},
};

const PATIENCE: f64 = 2.0;
const LOST_ROUNDS: Site = Site {
    component: "Status.actor.cpp",
    number: 3,
};

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Motion {
    pub state: i32,
    pub since: f64,
}

coded!(Motion { state, since });

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Motions {
    pub primary: Motion,
    pub remote: Motion,
}

coded!(Motions { primary, remote });

pub struct Rounds {
    pub wiggles: Wiggles,
    pub motions: Motions,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Span {
    OneRegion,
    Regions,
}

pub struct Scope {
    pub keys: [Bytes; 2],
    pub urgency: Urgency,
    pub span: Span,
}

pub async fn rounds(
    notebook: impl Notebook,
    database: impl Database,
    scope: Scope,
    ask: Option<impl Fn() -> Operation<Motions>>,
) -> Result<Option<Rounds>, Fault> {
    let Scope {
        keys,
        urgency,
        span,
    } = scope;
    let reading = Eventual::launch(wiggles(database, keys, urgency));
    let host = notebook.clone();
    let figures =
        Eventual::launch(async move { within(&host, PATIENCE, reading.into_future()).await });
    match ask {
        None => Ok(None),
        Some(ask) => {
            let motions = within(&notebook, PATIENCE, ask()).await;
            let outcome = match notebook.misbehaves(LOST_ROUNDS, Odds::Chance(0.01)) {
                true => Err(EXPIRED),
                false => try_join(figures.clone().into_future(), async { motions }).await,
            };
            conclude(&notebook, span, outcome)
        }
    }
}

fn conclude(
    notebook: &impl Notebook,
    span: Span,
    outcome: Result<(Wiggles, Motions), Fault>,
) -> Result<Option<Rounds>, Fault> {
    match outcome {
        Ok((Wiggles { primary, remote }, motions)) => {
            let remote = remote.filter(|_| span == Span::Regions);
            Ok(Some(Rounds {
                wiggles: Wiggles { primary, remote },
                motions,
            }))
        }
        Err(fault) if fault.code == ErrorCode::OPERATION_CANCELLED => Err(fault),
        Err(_) => {
            notebook.note(
                "fetch_storage_wiggler_stats_timeout",
                "Fetching storage wiggler stats timed out.",
            );
            Ok(None)
        }
    }
}
