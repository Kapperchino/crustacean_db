#[allow(dead_code)]
mod index;
mod load;
#[allow(dead_code)]
mod raw;
mod team;
#[allow(dead_code)]
mod town;
use std::{thread, time::Duration};

use bytes::Bytes;
use crustacean_backup::database::{Database, Dialect, Privilege, Transaction, transact};
use crustacean_core::{key::KeyRange, selector::KeySelector, version::Version};
use crustacean_native_database::{
    database::NativeDatabase,
    message::{NO_COMMITS, NO_SPAN, NOBODY},
};
use crustacean_wire::interface::{
    storage::{GetKeyRequest, GetKeyValuesRequest, GetValueRequest, StorageServerInterface},
    storage_state::{BusyTag, StorageQueuingMetricsRequest},
};
use index::{PARTS, RECORDS, Survey, entry, part_key};
use load::visit;
use team::paired;
use town::{Program, Town, eventually};

const BANDS: &str = concat!(
    r#"{"get_read_version":{"bands":[]},"commit":{"bands":[]},"#,
    r#""read":{"bands":[1000.0],"max_read_bytes":100000,"max_key_selector_offset":1000}}"#,
);
const WIDE: &str = "Band1000.000000";
const LEFT_OUT: &str = "Filtered";
const TURNS: usize = 1_000;
const FAR: i32 = 1_500;
const ASIDE: usize = 100;
const TAG_TURNS: usize = 40;

async fn latest(database: &NativeDatabase) -> Version {
    let transaction = database.begin(Dialect::Native);
    transaction.read_version().await.unwrap()
}

struct Reader<'a> {
    database: &'a NativeDatabase,
    server: &'a StorageServerInterface,
}

impl Reader<'_> {
    async fn value(&self, place: usize, tags: Option<&'static [u8]>, version: Version) {
        let record = place as i64 * 7 % RECORDS;
        let key = part_key(record, place as i64 % PARTS);
        let asked = raw::ask(self.database, &self.server.get_value, |reply| {
            GetValueRequest {
                key: key.clone(),
                version,
                tags: tags.map(Bytes::from_static),
                reply,
                span: NO_SPAN,
                tenant: NOBODY,
                options: None,
                commit_versions: NO_COMMITS,
            }
        });
        assert_eq!(asked.await.unwrap().error, None);
    }

    async fn key(&self, offset: i32, version: Version) {
        let selector = KeySelector {
            offset,
            ..KeySelector::first_at_or_after(entry(0))
        };
        let door = self.server.get_key();
        let asked = raw::ask(self.database, &door, |reply| GetKeyRequest {
            selector: selector.clone(),
            version,
            tags: None,
            reply,
            span: NO_SPAN,
            tenant: NOBODY,
            options: None,
            commit_versions: NO_COMMITS,
        });
        assert_eq!(asked.await.unwrap().error, None);
    }

    async fn range(&self, records: i64, version: Version) {
        let door = self.server.get_key_values();
        let asked = raw::ask(self.database, &door, |reply| GetKeyValuesRequest {
            begin: KeySelector::first_at_or_after(entry(0)),
            end: KeySelector::first_at_or_after(entry(records)),
            version,
            limit: 10_000,
            byte_limit: 10_000_000,
            tags: None,
            reply,
            span: NO_SPAN,
            tenant: NOBODY,
            options: None,
            commit_versions: NO_COMMITS,
        });
        assert_eq!(asked.await.unwrap().rows.0.len(), records as usize);
    }

    async fn mapped(&self, records: i64, version: Version) {
        let range = KeyRange::new(entry(0), entry(records)).unwrap();
        let survey = Survey::of(&range, index::to_parts(), version);
        let door = self.server.get_mapped_key_values();
        let asked = raw::ask(self.database, &door, |reply| survey.asked(reply));
        assert_eq!(asked.await.unwrap().rows.len(), records as usize);
    }

    async fn everything(&self) {
        for place in 0..TURNS {
            let version = latest(self.database).await;
            self.value(place, None, version).await;
            if place % (TURNS / ASIDE) == 0 {
                self.key(1, version).await;
                self.key(FAR, version).await;
                self.range(10, version).await;
                self.range(600, version).await;
                self.mapped(10, version).await;
                self.mapped(200, version).await;
            }
        }
    }

    async fn busiest(&self) -> Vec<BusyTag> {
        let door = self.server.get_queuing_metrics();
        let asked = raw::ask(self.database, &door, |reply| StorageQueuingMetricsRequest {
            reply,
        });
        asked.await.unwrap().busiest_tags
    }
}

fn total(town: &Town, member: usize, name: &str) -> i64 {
    let events = town.events_of(member, "ReadLatencyBands");
    let totals = events.iter().filter_map(|event| {
        let total = event.get(name)?.split(' ').next_back()?;
        total.parse::<i64>().ok()
    });
    totals.max().unwrap_or(-1)
}

#[test]
#[ignore = "needs CRUSTACEAN_REFERENCE_SERVER and CRUSTACEAN_REFERENCE_CONSOLE"]
fn a_native_server_counts_tags_and_bands_as_the_original() {
    let (town, storage) = paired([Program::Original, Program::Native]);
    index::stow(&town);
    visit(&town.folder, async |database| {
        let configured = transact(&database, async |transaction| {
            transaction.claim(Privilege::SystemKeys)?;
            transaction.set(b"\xff\x02/latencyBandConfig", BANDS.as_bytes())
        });
        configured.await.unwrap();
    });
    eventually(60, "bands on both servers", || {
        let totals = storage.map(|member| total(&town, member, WIDE));
        totals.iter().all(|total| *total >= 0).then_some(())
    });
    let busiest = visit(&town.folder, async |database| {
        let servers = raw::servers(&database).await;
        assert_eq!(servers.len(), 2);
        for server in servers.values() {
            let reader = Reader {
                database: &database,
                server,
            };
            reader.everything().await;
        }
        let mut busiest = [Vec::new(), Vec::new()];
        for _ in 0..TAG_TURNS {
            for (server, seen) in servers.values().zip(&mut busiest) {
                let reader = Reader {
                    database: &database,
                    server,
                };
                let version = latest(&database).await;
                for place in 0..10 {
                    reader.value(place, Some(b"\x05batch"), version).await;
                }
                reader.value(1, Some(b"\x03web\x04rare"), version).await;
                seen.extend(reader.busiest().await);
            }
            thread::sleep(Duration::from_millis(400));
        }
        busiest
    });
    let expected = (4 * ASIDE - ASIDE) as i64;
    let counted = eventually(60, "every read counted", || {
        let left_out = storage.map(|member| total(&town, member, LEFT_OUT));
        let within = storage.map(|member| total(&town, member, WIDE));
        let is_complete = left_out.iter().all(|total| *total >= expected)
            && within
                .iter()
                .all(|total| *total >= (TURNS + 3 * ASIDE) as i64);
        is_complete.then_some([left_out, within])
    });
    println!("{LEFT_OUT} and {WIDE} of the original and the native server: {counted:?}");
    assert_eq!(counted[0], [expected; 2]);
    busiest.iter().for_each(|seen| {
        let last = seen.last().unwrap();
        println!("{last:?}");
        assert!(seen.iter().all(|busy| busy.tag == "batch"), "{seen:?}");
        assert!((last.fractional_busyness - 10.0 / 11.0).abs() < 0.02);
    });
}
