use crustacean_runtime::event::{Reporter, Value};
use crustacean_wire::uid::Uid;
use crustacean_worker::database_info::{Edition, Receipt, Roll};

const fn id(first: u64) -> Uid {
    Uid { first, second: 1 }
}

const OURS: Uid = id(1);
const OTHER: Uid = id(2);

fn edition(generation: i64, controller: Uid) -> Edition {
    Edition {
        generation,
        controller,
    }
}

#[test]
fn every_edition_is_received_like_upstream() {
    use Receipt::*;
    let rows = [
        (edition(1, OURS), edition(2, OURS), Some(OURS), Outdated),
        (edition(1, OURS), edition(2, OURS), None, Outdated),
        (
            edition(1, OTHER),
            edition(2, OURS),
            Some(OURS),
            FromAnotherController,
        ),
        (
            edition(3, OTHER),
            edition(2, OURS),
            Some(OURS),
            FromAnotherController,
        ),
        (
            edition(3, OURS),
            edition(2, OURS),
            None,
            FromAnotherController,
        ),
        (edition(3, OURS), edition(2, OURS), Some(OURS), New),
        (edition(2, OURS), edition(2, OURS), Some(OURS), Known),
        (edition(1, OURS), edition(2, OTHER), Some(OURS), New),
        (edition(2, OURS), edition(2, OTHER), Some(OURS), New),
    ];
    rows.into_iter()
        .for_each(|(news, held, controller, expected)| {
            assert_eq!(
                news.received(held, controller),
                expected,
                "{news:?} {held:?} {controller:?}"
            );
        });
}

#[test]
fn a_change_lists_every_role() {
    let roll = Roll {
        change: id(10),
        generation: 7,
        master: id(11),
        ratekeeper: id(12),
        data_distributor: id(13),
        blob_manager: id(14),
        blob_migrator: id(15),
        encrypt_key_proxy: Uid::default(),
    };
    let event = roll.announced();
    assert_eq!(event.reporter, Reporter::Nobody);
    let details: Vec<String> = event
        .details
        .iter()
        .map(|detail| {
            let value = match &detail.value {
                Value::Number(number) => number.to_string(),
                Value::Real(real) => real.to_string(),
                Value::Text(text) => String::from_utf8(text.to_vec()).unwrap(),
            };
            format!("{}={value}", detail.name.to_str().unwrap())
        })
        .collect();
    assert_eq!(
        details,
        [
            "ChangeID=000000000000000a",
            "InfoGeneration=7",
            "MasterID=000000000000000b",
            "RatekeeperID=000000000000000c",
            "DataDistributorID=000000000000000d",
            "BlobManagerID=000000000000000e",
            "BlobMigratorID=000000000000000f",
            "EncryptKeyProxyID=0000000000000000",
        ]
    );
}
