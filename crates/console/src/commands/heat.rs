use std::collections::BTreeMap;

use bytes::Bytes;
use crustacean_backup::database::{Privilege, Transaction};
use crustacean_core::key::KeyRange;
use crustacean_encryption::json::{Json, Spelling};
use crustacean_runtime::{
    event::{Event, Severity},
    fault::Fault,
    host::Host,
};

use crate::{
    commands::attempts::{MOST_ROWS, attempt, module},
    desk::{Desk, HotRange, Measure, Verdict},
    text::printable,
};

const SERVERS: &[u8] = b"\xff/serverList/";
const SERVERS_END: &[u8] = b"\xff/serverList0";
const READER: &[Privilege] = &[
    Privilege::ReadSystemKeys,
    Privilege::FirstInLine,
    Privilege::LockAware,
];
const UNREADY: &str = "ERROR: no storage processes to query. You must run the `hotrange\u{2019} \
                       command first.\n";

pub type Stores = BTreeMap<Bytes, Bytes>;

fn measure<D: Desk>(desk: &D, word: &[u8]) -> Measure {
    match word {
        b"bytes" => Measure::Bytes,
        b"readBytes" => Measure::ReadBytes,
        b"readOps" => Measure::ReadOperations,
        _ => {
            desk.say(
                &[
                    b"Error: ",
                    word,
                    b" is not a valid split type. Will use bytes as the default split type\n",
                ]
                .concat(),
            );
            Measure::Bytes
        }
    }
}

fn described(range: &HotRange) -> Json {
    Json::object([
        ("begin", Json::Text(range.begin.to_vec())),
        ("bytes", Json::Integer(range.bytes.into())),
        ("end", Json::Text(range.end.to_vec())),
        ("readBytesPerSec", Json::Real(range.read_bytes)),
        ("readOpsPerSec", Json::Real(range.read_operations)),
    ])
}

async fn fetch<D: Desk>(desk: &D) -> Result<Stores, Fault> {
    let servers = module(SERVERS, SERVERS_END)?;
    let read = async |transaction: &D::Transaction| {
        let rows = transaction.scan(&servers, MOST_ROWS).await?.complete()?;
        rows.into_iter()
            .map(|row| Ok((desk.store_address(&row.value)?, row.value)))
            .collect::<Result<Stores, Fault>>()
    };
    attempt(desk, READER, async |transaction| {
        read(transaction).await.inspect_err(|fault| {
            let event = Event::new(Severity::Warning, c"GetStorageServerInterfacesError").unnamed();
            desk.host().report(event.because(*fault));
        })
    })
    .await
}

async fn list<D: Desk>(desk: &D, stores: &mut Stores) -> Result<Verdict, Fault> {
    stores.clear();
    *stores = fetch(desk).await?;
    let addresses = stores.keys().flat_map(|address| [&address[..], b"\n"]);
    let addresses = addresses.collect::<Vec<_>>().concat();
    desk.tell(&format!(
        "\nThe following {} storage servers can be queried:\n",
        stores.len()
    ));
    desk.say(&[&addresses[..], b"\n"].concat());
    Ok(Verdict::Done)
}

async fn query<D: Desk>(
    desk: &D,
    listing: &[u8],
    [split, begin, end, count]: [&Bytes; 4],
) -> Result<Verdict, Fault> {
    let number = std::str::from_utf8(count).ok();
    match number.and_then(|number| number.parse::<i32>().ok()) {
        None => {
            let ending = b"', cannot be parsed to an Integer\n";
            desk.say(&[b"Error: splitCount value: '", &count[..], ending].concat());
            Ok(Verdict::Failed)
        }
        Some(count) => {
            let measure = measure(desk, split);
            let range = KeyRange::new(begin.clone(), end.clone()).map_err(Fault::genuine)?;
            let found = desk.hot_ranges(listing, measure, &range, count).await?;
            let found = Json::Array(found.iter().map(described).collect());
            desk.say(&[b"\n", &found.pretty(Spelling::Bytes)[..], b"\n"].concat());
            Ok(Verdict::Done)
        }
    }
}

pub async fn run<D: Desk>(
    desk: &D,
    stores: &mut Stores,
    words: &[Bytes],
) -> Result<Verdict, Fault> {
    match &words[1..] {
        [] => list(desk, stores).await,
        [_, _, _, _, _] if stores.is_empty() => {
            desk.warn(UNREADY);
            Ok(Verdict::Failed)
        }
        [address, split, begin, end, count] => match stores.get(address) {
            Some(listing) => query(desk, listing, [split, begin, end, count]).await,
            None => {
                let address = printable(address);
                desk.warn(&format!(
                    "ERROR: storage process `{address}' not recognized.\n"
                ));
                Ok(Verdict::Failed)
            }
        },
        _ => Ok(Verdict::Misused),
    }
}
