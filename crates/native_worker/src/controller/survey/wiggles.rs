use std::collections::BTreeSet;

use bytes::Bytes;
use crustacean_backup::database::{Database, Dialect, Privilege, Rows, Transaction, persevere};
use crustacean_core::key::KeyRange;
use crustacean_inspection::{
    notebook::Notebook,
    patience::within,
    rounds::{self, Motion, Motions, Scope, Span},
    settings::Urgency,
};
use crustacean_management::database_configuration::Numbers;
use crustacean_native_database::database::NativeDatabase;
use crustacean_native_network::insistence::insist;
use crustacean_runtime::{fault::Fault, host::Operation};
use crustacean_status::json::{Array, Object};
use crustacean_wire::{
    interface::{
        configuration::Document,
        distributor::{StorageWigglerStateRequest, WigglerState},
        management::{WiggleMetrics, WiggleTurn},
    },
    uid::Uid,
};
use futures::{FutureExt, future::join};

use super::{document::Inquiry, moments::describe_wiggles};

const PRIMARY: &[u8] = b"\xff/storageWiggleStats/primary";
const REMOTE: &[u8] = b"\xff/storageWiggleStats/remote";
const PRIMARY_TURNS: &[u8] = b"\xff/storageWiggleID/primary/";
const REMOTE_TURNS: &[u8] = b"\xff/storageWiggleID/remote/";
const PATIENCE: f64 = 2.0;

fn state_name(state: i32) -> &'static str {
    match state {
        1 => "running",
        2 => "paused",
        _ => "unknown",
    }
}

fn motion(state: WigglerState) -> Motion {
    Motion {
        state: state as i32,
        since: 0.0,
    }
}

async fn turns(
    database: NativeDatabase,
    prefix: &'static [u8],
    most_rows: usize,
) -> Result<Vec<Uid>, Fault> {
    let reader = [
        Privilege::ReadSystemKeys,
        Privilege::ReadLockAware,
        Privilege::FirstInLine,
    ];
    let transaction = database.begin(Dialect::ReadsItsWrites);
    let range = KeyRange::starting_with(Bytes::from_static(prefix));
    let rows = persevere(&transaction, &reader, async |transaction| {
        transaction.scan(&range, most_rows).await.map(Rows::every)
    });
    let turns = rows.await?.into_iter();
    Ok(turns
        .filter_map(|row| WiggleTurn::read(&row.value).ok())
        .map(|turn| turn.server)
        .collect())
}

fn described(stored: Option<Bytes>, motion: Motion) -> Option<Object> {
    let metrics = WiggleMetrics::read(&stored?).ok()?;
    let state = state_name(motion.state);
    Some(describe_wiggles(&metrics, state, motion.since))
}

fn note_late(inquiry: &Inquiry, region: &str) {
    inquiry.clerk.note(
        "fetch_storage_wiggler_stats_timeout",
        &format!("Fetching wiggling servers in {region} region timed out"),
    );
}

async fn wiggling(inquiry: &Inquiry) -> BTreeSet<Uid> {
    let list = |prefix| {
        let turns = turns(inquiry.database.clone(), prefix, inquiry.most_rows());
        within(&inquiry.clerk, PATIENCE, turns)
    };
    let (primary, remote) = join(list(PRIMARY_TURNS), list(REMOTE_TURNS)).await;
    let regions = [(primary, "primary"), (remote, "remote")];
    let servers = regions.into_iter().flat_map(|(servers, region)| {
        servers.unwrap_or_else(|_| {
            note_late(inquiry, region);
            Vec::new()
        })
    });
    servers.collect()
}

async fn described_rounds(inquiry: &Inquiry, numbers: &Numbers) -> Result<Object, Fault> {
    let distributor = inquiry.staff.news.distributor.as_ref();
    let places = distributor.map(|role| {
        let host = inquiry.database.host();
        host.place(&role.get_wiggler_state)
    });
    let network = inquiry.database.network().clone();
    let ask = places.map(|place| {
        move || -> Operation<Motions> {
            let network = network.clone();
            async move {
                let told = insist(network, place, |reply| StorageWigglerStateRequest { reply });
                told.await.map(|told| Motions {
                    primary: motion(told.primary),
                    remote: motion(told.remote),
                })
            }
            .boxed_local()
        }
    });
    let scope = Scope {
        keys: [PRIMARY, REMOTE].map(Bytes::from_static),
        urgency: Urgency::First,
        span: match numbers.usable_regions {
            ..=1 => Span::OneRegion,
            _ => Span::Regions,
        },
    };
    let found = rounds::rounds(inquiry.clerk.clone(), inquiry.database.clone(), scope, ask);
    let document = found.await?.map(|found| {
        let primary = described(found.wiggles.primary, found.motions.primary);
        let remote = described(found.wiggles.remote, found.motions.remote);
        Object::default()
            .with_some("primary", primary)
            .with_some("remote", remote)
    });
    Ok(document.unwrap_or_default())
}

pub async fn rounds(inquiry: &Inquiry, numbers: &Numbers) -> Result<Option<Object>, Fault> {
    match numbers.wiggle_speed {
        ..=0 => Ok(None),
        _ => {
            let (document, servers) =
                join(described_rounds(inquiry, numbers), wiggling(inquiry)).await;
            let document = document?;
            let ids: Array = servers.iter().map(|id| id.abbreviated()).collect();
            let stock = inquiry.stock.iter().map(|stocked| &stocked.server);
            let addresses: Array = stock
                .filter(|server| servers.contains(&server.id))
                .map(|server| inquiry.staff.address(&server.get_value).to_string())
                .collect();
            Ok((!document.is_empty()).then(|| {
                document
                    .with("wiggle_server_ids", ids)
                    .with("wiggle_server_addresses", addresses)
            }))
        }
    }
}
