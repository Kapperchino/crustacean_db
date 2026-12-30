use std::{cell::RefCell, collections::BTreeMap, rc::Rc};

use bytes::Bytes;
use crustacean_backup::database::{
    Database, Dialect, Isolation, Privilege, Rows, Selection, Transaction, persevere, transact,
};
use crustacean_core::{
    address::Address, error::ErrorCode, key::KeyRange, protocol::Direction, selector::KeySelector,
    tuple, version::Version,
};
use crustacean_native_client::{admission::Operation as Code, chart::Side};
use crustacean_native_database::{
    atlas::{Keepers, channel},
    database::NativeDatabase,
    locating::{Bearing, keepers_of_key},
    message::LATEST,
    proxies::Generation,
    tenant::{Domain, NativeTenant},
    trail::Trail,
    transaction::NativeTransaction,
};
use crustacean_native_network::socket::wire::network_address;
use crustacean_read_your_writes::{
    ledger::Isolation as Serial,
    page::{Limits, Query},
};
use crustacean_runtime::{fault::Fault, host::Host, priority::Priority, shared::Shared};
use crustacean_transport::station::Availability;
use crustacean_wire::{
    address::{AddressList, Endpoint, RequestStream},
    domain::Flag,
    interface::{
        common::LocalityData,
        storage::{Mapped, StorageServerInterface},
    },
    uid::Uid,
};

mod town;

use town::Town;

fn range(begin: &'static str, end: &'static str) -> KeyRange {
    KeyRange::new(begin.into(), end.into()).unwrap()
}

fn key(number: usize) -> Vec<u8> {
    format!("row/{number:05}").into_bytes()
}

fn names(rows: Rows) -> Vec<String> {
    let name =
        |row: crustacean_backup::database::Row| String::from_utf8_lossy(&row.key).into_owned();
    rows.every().into_iter().map(name).collect()
}

fn code<T>(outcome: Result<T, Fault>) -> Option<ErrorCode> {
    outcome.err().map(|fault| fault.code)
}

async fn fill(database: &NativeDatabase, rows: usize) -> Result<(), Fault> {
    transact(database, async |transaction| {
        (0..rows).try_for_each(|row| transaction.set(&key(row), format!("value {row}").as_bytes()))
    })
    .await
}

async fn value(database: &NativeDatabase, key: &[u8]) -> Result<Option<Bytes>, Fault> {
    transact(database, async |transaction| transaction.get(key).await).await
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn values_are_written_and_read() {
    let town = Town::found();
    town.visit(async |database| {
        transact(&database, async |transaction| {
            transaction.set(b"hello", b"world")?;
            assert_eq!(transaction.get(b"hello").await?, Some("world".into()));
            transaction.set(b"gone", b"soon")
        })
        .await?;
        assert_eq!(value(&database, b"hello").await?, Some("world".into()));
        transact(&database, async |transaction| {
            transaction.clear(&KeyRange::single("gone".into()))
        })
        .await?;
        assert_eq!(value(&database, b"gone").await?, None);
        Ok(())
    });
    let seen = town.console("get hello; get gone");
    assert!(seen.contains("`hello' is `world'"), "{seen}");
    assert!(seen.contains("`gone': not found"), "{seen}");
    town.console("writemode on; set from_console yes");
    town.visit(async |database| {
        assert_eq!(value(&database, b"from_console").await?, Some("yes".into()));
        Ok(())
    });
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn ranges_are_scanned_in_pages_and_backwards() {
    let town = Town::found();
    town.visit(async |database| {
        fill(&database, 3_000).await?;
        let rows = range("row/", "row0");
        let all = transact(&database, async |transaction| {
            transaction.scan(&rows, 1_000_000).await
        });
        let all = names(all.await?);
        let expected: Vec<String> = (0..3_000).map(|row| format!("row/{row:05}")).collect();
        assert_eq!(all, expected);
        let backwards = transact(&database, async |transaction| {
            transaction
                .select(&Selection {
                    direction: Direction::Reverse,
                    rows: Some(1_500),
                    ..Selection::from(&rows)
                })
                .await
        });
        let backwards = names(backwards.await?);
        assert!(backwards.iter().eq(expected.iter().rev().take(1_500)));
        let small = transact(&database, async |transaction| {
            transaction
                .select(&Selection {
                    bytes: Some(1_000),
                    ..Selection::from(&rows)
                })
                .await
        });
        let Rows::Limited(small) = small.await? else {
            panic!("a byte limit cuts the scan");
        };
        assert!((10..200).contains(&small.len()), "{}", small.len());
        let found = transact(&database, async |transaction| {
            let past = KeySelector {
                offset: 11,
                ..KeySelector::first_at_or_after("row/00100".into())
            };
            let before = KeySelector::last_at_or_before("row/00100x".into());
            let beyond = KeySelector::first_at_or_after("zzz".into());
            let first = KeySelector {
                offset: -5_000,
                ..KeySelector::first_at_or_after("row/00100".into())
            };
            let mut found = Vec::new();
            for selector in [past, before, beyond, first] {
                found.push(
                    transaction
                        .resolve(&selector, Isolation::Serializable)
                        .await?,
                );
            }
            Ok(found)
        });
        let expected: [&[u8]; 4] = [b"row/00110", b"row/00100", b"\xff", b""];
        assert_eq!(found.await?, expected);
        Ok(())
    });
    let seen = town.console("getrange row/00998 row/01002 10");
    (998..1_002).for_each(|row| {
        let line = format!("`row/{row:05}' is `value {row}'");
        assert!(seen.contains(&line), "{seen}");
    });
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn own_writes_are_merged_into_scans() {
    let town = Town::found();
    town.visit(async |database| {
        fill(&database, 100).await?;
        let seen = transact(&database, async |transaction| {
            transaction.clear(&range("row/00010", "row/00090"))?;
            transaction.set(b"row/00050", b"again")?;
            transaction.add(b"row/count", 5)?;
            transaction.add(b"row/count", 6)?;
            let all = transaction.scan(&range("row/", "row0"), 1_000).await?;
            let count = transaction.get(b"row/count").await?;
            assert_eq!(count, Some(11i64.to_le_bytes().to_vec().into()));
            Ok(names(all))
        });
        let kept = (0..10).chain([50]).chain(90..100);
        let expected: Vec<String> = kept
            .map(|row| format!("row/{row:05}"))
            .chain(["row/count".to_owned()])
            .collect();
        assert_eq!(seen.await?, expected);
        let stored = transact(&database, async |transaction| {
            transaction.scan(&range("row/", "row0"), 1_000).await
        });
        assert_eq!(names(stored.await?), expected);
        let plain = database.begin(Dialect::Native);
        plain.set(b"row/00000", b"unseen")?;
        assert_eq!(plain.get(b"row/00000").await?, Some("value 0".into()));
        Ok(())
    });
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn atomic_operations_reach_the_server() {
    let town = Town::found();
    town.visit(async |database| {
        let adding = (0..20).map(|_| {
            let database = database.clone();
            Shared::launch(async move {
                transact(&database, async |transaction| transaction.add(b"sum", 3)).await
            })
        });
        let adding: Vec<_> = adding.collect();
        for added in &adding {
            added.promised().await?;
        }
        assert_eq!(
            value(&database, b"sum").await?,
            Some(60i64.to_le_bytes().to_vec().into())
        );
        let change = async |code: Code, key: &'static [u8], operand: &'static [u8]| {
            transact(&database, async |transaction| {
                transaction.change(code, key, operand)
            })
            .await
        };
        transact(&database, async |transaction| {
            transaction.set(b"bits", &[0b1100])
        })
        .await?;
        change(Code::And, b"bits", &[0b0110]).await?;
        change(Code::Or, b"bits", &[0b0001]).await?;
        change(Code::Xor, b"bits", &[0b1111]).await?;
        assert_eq!(value(&database, b"bits").await?, Some(vec![0b1010].into()));
        change(Code::ByteMax, b"text", b"b").await?;
        change(Code::ByteMax, b"text", b"a").await?;
        change(Code::AppendIfFits, b"text", b"c").await?;
        assert_eq!(value(&database, b"text").await?, Some("bc".into()));
        change(Code::CompareAndClear, b"text", b"bc").await?;
        assert_eq!(value(&database, b"text").await?, None);
        change(Code::Max, b"number", &[7, 0]).await?;
        change(Code::Min, b"number", &[5, 0]).await?;
        assert_eq!(value(&database, b"number").await?, Some(vec![5, 0].into()));
        Ok(())
    });
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn versionstamps_are_filled_in() {
    let town = Town::found();
    town.visit(async |database| {
        let transaction = database.begin(Dialect::ReadsItsWrites);
        transaction.stamp(b"stamped", &[&[0; 10][..], &0u32.to_le_bytes()].concat())?;
        let stamped = [b"log/", &[0xff; 10][..], &4u32.to_le_bytes()].concat();
        transaction.change(Code::SetVersionstampedKey, &stamped, b"entry")?;
        let early = transaction.get(b"stamped").await;
        assert_eq!(code(early), Some(ErrorCode::ACCESSED_UNREADABLE));
        transaction.reset()?;
        transaction.stamp(b"stamped", &[&[0; 10][..], &0u32.to_le_bytes()].concat())?;
        transaction.change(Code::SetVersionstampedKey, &stamped, b"entry")?;
        let stamp = transaction.versionstamp();
        transaction.commit().await?;
        let stamp = stamp.await?;
        let version = transaction.committed_version().0.to_be_bytes();
        assert_eq!(&stamp[..8], version);
        assert_eq!(value(&database, b"stamped").await?, Some(stamp.clone()));
        let logged = [b"log/", &stamp[..]].concat();
        assert_eq!(value(&database, &logged).await?, Some("entry".into()));
        Ok(())
    });
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn versionstamps_of_old_programs_have_short_positions() {
    let town = Town::found();
    town.visitor_of(510).visit(async |database| {
        let transaction = database.begin(Dialect::ReadsItsWrites);
        transaction.stamp(b"stamped", &[&[0; 10][..], b"tail"].concat())?;
        let stamped = [b"log/", &[0xff; 10][..], &4u16.to_le_bytes()].concat();
        transaction.change(Code::SetVersionstampedKey, &stamped, b"entry")?;
        let stamp = transaction.versionstamp();
        transaction.commit().await?;
        let stamp = stamp.await?;
        let expected = [&stamp[..], b"tail"].concat();
        assert_eq!(value(&database, b"stamped").await?, Some(expected.into()));
        let logged = [b"log/", &stamp[..]].concat();
        assert_eq!(value(&database, &logged).await?, Some("entry".into()));
        Ok(())
    });
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn a_second_commit_is_refused_and_changes_nothing() {
    let town = Town::found();
    town.visit(async |database| {
        let transaction = database.begin(Dialect::ReadsItsWrites);
        transaction.change(Code::Add, b"counter", &1u64.to_le_bytes())?;
        transaction.commit().await?;
        let again = transaction.commit().await;
        assert_eq!(code(again), Some(ErrorCode::USED_DURING_COMMIT));
        let counted = Bytes::copy_from_slice(&1u64.to_le_bytes());
        assert_eq!(value(&database, b"counter").await?, Some(counted));
        Ok(())
    });
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn conflicting_transactions_are_refused_and_retried() {
    let town = Town::found();
    town.visit(async |database| {
        fill(&database, 10).await?;
        let contest = async |dialect: Dialect, isolation: Isolation| {
            let (first, second) = (database.begin(dialect), database.begin(dialect));
            let read = async |transaction: &NativeTransaction| match isolation {
                Isolation::Serializable => transaction.get(b"row/00001").await,
                Isolation::Snapshot => transaction.glance(b"row/00001").await,
            };
            read(&first).await?;
            read(&second).await?;
            first.set(b"row/00001", b"first")?;
            second.set(b"row/00002", b"second")?;
            first.commit().await?;
            Ok::<_, Fault>(code(second.commit().await))
        };
        let refused = Some(ErrorCode::NOT_COMMITTED);
        let (serial, glancing) = (Isolation::Serializable, Isolation::Snapshot);
        for dialect in [Dialect::Native, Dialect::ReadsItsWrites] {
            assert_eq!(contest(dialect, serial).await?, refused);
            assert_eq!(contest(dialect, glancing).await?, None);
        }
        let scanning = database.begin(Dialect::ReadsItsWrites);
        scanning.scan(&range("row/", "row0"), 5).await?;
        scanning.set(b"seen", b"five")?;
        transact(&database, async |transaction| {
            transaction.set(b"row/00007", b"past")
        })
        .await?;
        assert_eq!(code(scanning.commit().await), None);
        let scanning = database.begin(Dialect::ReadsItsWrites);
        scanning.scan(&range("row/", "row0"), 5).await?;
        scanning.set(b"seen", b"five")?;
        transact(&database, async |transaction| {
            transaction.set(b"row/00003", b"within")
        })
        .await?;
        assert_eq!(code(scanning.commit().await), refused);
        let attempts = Rc::new(RefCell::new(0));
        let counting = (0..10).map(|_| {
            let (database, attempts) = (database.clone(), attempts.clone());
            Shared::launch(async move {
                transact(&database, async |transaction| {
                    *attempts.borrow_mut() += 1;
                    let count = transaction.get(b"count").await?;
                    let count = count.map_or(0, |count| count[0]);
                    transaction.set(b"count", &[count + 1])
                })
                .await
            })
        });
        let counting: Vec<_> = counting.collect();
        for counted in &counting {
            counted.promised().await?;
        }
        assert_eq!(value(&database, b"count").await?, Some(vec![10].into()));
        assert!(*attempts.borrow() > 10);
        Ok(())
    });
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn watches_fire_when_the_value_changes() {
    let town = Town::found();
    town.visit(async |database| {
        fill(&database, 3).await?;
        let watching = database.begin(Dialect::ReadsItsWrites);
        let changed = watching.watch(b"row/00001");
        let untouched = watching.watch(b"row/00002");
        watching.commit().await?;
        let host = database.host().clone();
        let settled = Rc::new(RefCell::new(BTreeMap::new()));
        let note = |name: &'static str, watch: crustacean_runtime::host::Operation<()>| {
            let settled = settled.clone();
            Shared::launch(async move {
                let outcome = watch.await;
                settled.borrow_mut().insert(name, code(outcome));
                Ok(())
            })
        };
        let changed = note("changed", changed);
        let _untouched = note("untouched", untouched);
        host.pause(1.0, Priority::DEFAULT_DELAY).await?;
        assert!(settled.borrow().is_empty());
        transact(&database, async |transaction| {
            transaction.set(b"row/00001", b"value 1")?;
            transaction.set(b"row/00002", b"value 2")
        })
        .await?;
        host.pause(1.0, Priority::DEFAULT_DELAY).await?;
        assert!(settled.borrow().is_empty());
        transact(&database, async |transaction| {
            transaction.set(b"row/00001", b"new")
        })
        .await?;
        changed.promised().await?;
        assert_eq!(*settled.borrow(), BTreeMap::from([("changed", None)]));
        let own = database.begin(Dialect::ReadsItsWrites);
        let overwritten = own.watch(b"row/00000");
        host.pause(0.1, Priority::DEFAULT_DELAY).await?;
        own.set(b"row/00000", b"mine")?;
        assert_eq!(code(overwritten.await), None);
        let abandoned = own.watch(b"row/00000");
        host.pause(0.1, Priority::DEFAULT_DELAY).await?;
        drop(own);
        assert_eq!(
            code(abandoned.await),
            Some(ErrorCode::TRANSACTION_CANCELLED)
        );
        Ok(())
    });
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn a_client_survives_a_restart_of_the_server() {
    let town = Rc::new(RefCell::new(Town::found()));
    let visited = town.borrow().visitor();
    visited.visit(async move |database| {
        let host = database.host().clone();
        fill(&database, 50).await?;
        let watching = database.begin(Dialect::ReadsItsWrites);
        let changed = watching.watch(b"row/00001");
        watching.commit().await?;
        let changed = Shared::launch(changed);
        town.borrow_mut().stop(0);
        let blocked = database.clone();
        let written = Shared::launch(async move {
            transact(&blocked, async |transaction| {
                transaction.set(b"during", b"outage")
            })
            .await
        });
        host.pause(3.0, Priority::DEFAULT_DELAY).await?;
        assert!(written.promised().outcome().is_none());
        town.borrow_mut().resume(0);
        written.promised().await?;
        assert_eq!(value(&database, b"during").await?, Some("outage".into()));
        assert_eq!(
            value(&database, b"row/00049").await?,
            Some("value 49".into())
        );
        assert!(changed.promised().outcome().is_none());
        transact(&database, async |transaction| {
            transaction.set(b"row/00001", b"new")
        })
        .await?;
        changed.promised().await?;
        let versions = [(); 2].map(|()| database.begin(Dialect::Native).read_version());
        for version in versions {
            assert!(version.await? > Version(0));
        }
        persevere(
            &database.begin(Dialect::ReadsItsWrites),
            &[],
            async |transaction| transaction.get(b"during").await,
        )
        .await?;
        Ok(())
    });
}

fn restarted_elsewhere(id: Uid) -> StorageServerInterface {
    let closed: Address = "127.0.0.1:1".parse().unwrap();
    StorageServerInterface {
        id,
        locality: LocalityData {
            entries: Vec::new(),
        },
        get_value: RequestStream {
            endpoint: Endpoint {
                addresses: AddressList {
                    primary: network_address(closed),
                    secondary: None,
                },
                token: Uid {
                    first: 7,
                    second: 8,
                },
            },
        },
        testing_pair: None,
        accepting_requests: Flag::On,
    }
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn a_location_is_asked_for_again_when_its_endpoint_is_gone_and_its_address_is_down() {
    Town::found().visit(async |database| {
        fill(&database, 1).await?;
        let key = Bytes::from(key(0));
        let bearing = Bearing {
            channel: channel::VALUE,
            version: LATEST,
            generation: Generation::Regular,
            domain: Domain::Cluster,
            trail: Trail::default(),
        };
        let located = || keepers_of_key(&database, &key, Side::Containing, bearing.clone());
        let place = |keepers: &Keepers| keepers.0.members()[0].interface.place();
        let served = located().await?;
        let old = restarted_elsewhere(Uid::default());
        let stale = database.atlas().learn(&served.begin, &served.end, &[old]);
        let endpoint = place(&stale).endpoint();
        let failures = database.network().failures();
        failures.learn(endpoint.address, Availability::Failed);
        assert_eq!(place(&located().await?.place), place(&stale));
        failures.note_missing(endpoint);
        assert_eq!(place(&located().await?.place), place(&served.place));
        Ok(())
    });
}

async fn within<T>(
    tenant: &NativeTenant,
    work: impl AsyncFn(&NativeTransaction) -> Result<T, Fault>,
) -> Result<T, Fault> {
    let dialect = Dialect::ReadsItsWrites;
    let transaction = NativeTransaction::begin_in(tenant.database(), dialect, Some(tenant.clone()));
    persevere(&transaction, &[], async |transaction| {
        let answer = work(transaction).await?;
        transaction.commit().await?;
        Ok(answer)
    })
    .await
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn a_tenant_keeps_its_keys_apart() {
    let town = Town::found();
    town.console("configure tenant_mode=optional_experimental");
    town.console("tenant create orchard");
    town.visit(async |database| {
        fill(&database, 20).await?;
        let orchard = NativeTenant::open(&database, "orchard".into());
        let empty = within(&orchard, async |transaction| {
            transaction.scan(&range("", "\u{7f}"), 100).await
        });
        assert!(names(empty.await?).is_empty());
        within(&orchard, async |transaction| {
            ["apple", "pear", "plum"]
                .iter()
                .try_for_each(|fruit| transaction.set(fruit.as_bytes(), b"ripe"))
        })
        .await?;
        let watching = Shared::launch({
            let orchard = orchard.clone();
            async move {
                let watch = within(&orchard, async |transaction| Ok(transaction.watch(b"pear")));
                watch.await?.await
            }
        });
        database.host().pause(0.5, Priority::DEFAULT_DELAY).await?;
        within(&orchard, async |transaction| {
            transaction.clear(&KeyRange::single("pear".into()))
        })
        .await?;
        watching.promised().await?;
        let left = within(&orchard, async |transaction| {
            transaction.scan(&range("", "\u{7f}"), 100).await
        });
        assert_eq!(names(left.await?), ["apple", "plum"]);
        let place = Domain::from(orchard.id().await?).key(&"plum".into());
        assert_eq!(value(&database, &place).await?, Some("ripe".into()));
        assert_eq!(value(&database, b"plum").await?, None);
        let nowhere = NativeTenant::open(&database, "nowhere".into());
        let missing = within(&nowhere, async |transaction| transaction.get(b"a").await);
        assert_eq!(code(missing.await), Some(ErrorCode::TENANT_NOT_FOUND));
        Ok(())
    });
    let seen = town.console("usetenant orchard; getrangekeys \"\" z");
    assert!(
        seen.contains("`apple'") && seen.contains("`plum'"),
        "{seen}"
    );
    assert!(!seen.contains("`pear'"), "{seen}");
}

fn entry(name: &str, number: usize) -> Vec<u8> {
    let number = format!("{number:03}");
    [
        tuple::bytes(name.as_bytes()),
        tuple::bytes(number.as_bytes()),
    ]
    .concat()
}

fn record(number: usize) -> Vec<u8> {
    [&entry("record", number)[..], &tuple::bytes(b"part")].concat()
}

fn indexed(first: usize, last: usize) -> Query {
    Query {
        begin: KeySelector::first_at_or_after(entry("index", first).into()),
        end: KeySelector::first_at_or_after(entry("index", last).into()),
        limits: Limits {
            rows: None,
            least_rows: 1,
            bytes: None,
        },
    }
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn an_index_leads_to_its_records() {
    Town::found().visit(async |database| {
        transact(&database, async |transaction| {
            (0..30).try_for_each(|number| {
                transaction.set(&entry("index", number), b"")?;
                transaction.set(&record(number), format!("record {number}").as_bytes())
            })
        })
        .await?;
        let mapper: Bytes = [b"record".as_slice(), b"{K[1]}", b"{...}"]
            .map(tuple::bytes)
            .concat()
            .into();
        let mapped = |transaction: &NativeTransaction, isolation| {
            let (query, direction) = (indexed(5, 9), Direction::Forward);
            let attempt = transaction.attempt();
            attempt.scan_mapped(query, mapper.clone(), direction, isolation)
        };
        let transaction = database.begin(Dialect::ReadsItsWrites);
        let page = mapped(&transaction, Serial::Serializable).await?;
        let found = page.sheaves.iter().map(|row| match &row.mapped {
            Mapped::Range(range) => range.result.rows[0].value.clone(),
            Mapped::Value(_) => panic!("a range was asked for"),
        });
        let expected = (5..9).map(|number| Bytes::from(format!("record {number}")));
        assert!(found.eq(expected));
        let unsupported = mapped(&transaction, Serial::Snapshot).await;
        assert_eq!(code(unsupported), Some(ErrorCode::UNSUPPORTED_OPERATION));
        transact(&database, async |other| other.set(&record(7), b"changed")).await?;
        transaction.set(b"unrelated", b"")?;
        let committed = transaction.commit().await;
        assert_eq!(code(committed), Some(ErrorCode::NOT_COMMITTED));
        let writer = database.begin(Dialect::ReadsItsWrites);
        writer.set(&entry("index", 6), b"mine")?;
        let refused = mapped(&writer, Serial::Serializable).await;
        let own = ErrorCode::MAPPED_RANGE_READS_OWN_WRITES;
        assert_eq!(code(refused), Some(own));
        Ok(())
    });
}

struct Dice(u64);

impl Dice {
    fn roll(&mut self, sides: u64) -> usize {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        ((self.0 >> 33) % sides) as usize
    }
}

type Model = BTreeMap<Vec<u8>, Vec<u8>>;

fn stored(rows: Rows) -> Vec<(Vec<u8>, Vec<u8>)> {
    let pair = |row: crustacean_backup::database::Row| (row.key.to_vec(), row.value.to_vec());
    rows.every().into_iter().map(pair).collect()
}

async fn play(
    transaction: &NativeTransaction,
    model: &mut Model,
    dice: &mut Dice,
) -> Result<(), Fault> {
    let (first, second) = (dice.roll(200), dice.roll(200));
    let (low, high) = (key(first.min(second)), key(first.max(second)));
    let span = KeyRange::new(low.clone().into(), high.clone().into()).map_err(Fault::genuine)?;
    match dice.roll(6) {
        0 => {
            let high = high.min(key(first.min(second) + 9));
            let span = KeyRange::new(low.clone().into(), high.clone().into());
            transaction.clear(&span.map_err(Fault::genuine)?)?;
            model.retain(|key, _| *key < low || *key >= high);
        }
        1 | 2 => {
            let value = vec![b'v'; dice.roll(400)];
            transaction.set(&low, &value)?;
            model.insert(low, value);
        }
        3 => {
            let stored = model.entry(low.clone()).or_default();
            stored.resize(8, 0);
            let sum = i64::from_le_bytes(stored[..].try_into().unwrap()).wrapping_add(7);
            transaction.add(&low, 7)?;
            *stored = sum.to_le_bytes().to_vec();
        }
        4 => {
            let expected = model.get(&low).cloned();
            assert_eq!(
                transaction.get(&low).await?.map(|value| value.to_vec()),
                expected
            );
        }
        _ => {
            let rows = 1 + dice.roll(40);
            let within = model
                .range(low..high)
                .map(|(key, value)| (key.clone(), value.clone()));
            let (direction, expected): (_, Vec<_>) = match dice.roll(2) {
                0 => (Direction::Forward, within.take(rows).collect()),
                _ => (Direction::Reverse, within.rev().take(rows).collect()),
            };
            let selection = Selection {
                rows: Some(rows as i32),
                direction,
                ..Selection::from(&span)
            };
            assert_eq!(stored(transaction.select(&selection).await?), expected);
        }
    }
    Ok(())
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn random_transactions_agree_with_a_model() {
    let town = Town::found();
    let kept = Rc::new(RefCell::new(Model::new()));
    let model = kept.clone();
    town.visit(async move |database| {
        let mut dice = Dice(20_241_229);
        for round in 0..300 {
            let mut draft = model.borrow().clone();
            let transaction = database.begin(Dialect::ReadsItsWrites);
            for _ in 0..12 {
                play(&transaction, &mut draft, &mut dice).await?;
            }
            match round % 5 {
                0 => transaction.reset()?,
                _ => {
                    transaction.commit().await?;
                    model.replace(draft);
                }
            }
        }
        let everything = transact(&database, async |transaction| {
            transaction.scan(&range("", "\u{7f}"), 100_000).await
        });
        let expected: Vec<_> = model.borrow().clone().into_iter().collect();
        assert_eq!(stored(everything.await?), expected);
        Ok(())
    });
    let seen = town.console("getrangekeys row/ row0 1000");
    let listed: Vec<Vec<u8>> = seen
        .lines()
        .filter_map(|line| line.strip_prefix('`')?.strip_suffix('\''))
        .map(|key| key.as_bytes().to_vec())
        .collect();
    assert_eq!(listed, kept.borrow().keys().cloned().collect::<Vec<_>>());
    assert!(listed.len() > 20);
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn limits_and_locks_are_respected() {
    let town = Town::found();
    town.visit(async |database| {
        let slow = database.begin(Dialect::ReadsItsWrites);
        slow.option(500, Some(&200i64.to_le_bytes()))?;
        slow.get(b"a").await?;
        database.host().pause(0.5, Priority::DEFAULT_DELAY).await?;
        assert_eq!(
            code(slow.get(b"a").await),
            Some(ErrorCode::TRANSACTION_TIMED_OUT)
        );
        let stubborn = database.begin(Dialect::ReadsItsWrites);
        stubborn.option(501, Some(&2i64.to_le_bytes()))?;
        let conflict = Fault::genuine(ErrorCode::NOT_COMMITTED);
        assert_eq!(code(stubborn.recover(conflict).await), None);
        assert_eq!(code(stubborn.recover(conflict).await), None);
        assert_eq!(
            code(stubborn.recover(conflict).await),
            Some(ErrorCode::NOT_COMMITTED)
        );
        let bounded = database.begin(Dialect::ReadsItsWrites);
        bounded.option(503, Some(&100i64.to_le_bytes()))?;
        bounded.set(b"large", &[0; 200])?;
        assert_eq!(
            code(bounded.commit().await),
            Some(ErrorCode::TRANSACTION_TOO_LARGE)
        );
        let curious = database.begin(Dialect::ReadsItsWrites);
        let hidden = code(curious.get(b"\xff/coordinators").await);
        assert_eq!(hidden, Some(ErrorCode::KEY_OUTSIDE_LEGAL_RANGE));
        curious.claim(Privilege::ReadSystemKeys)?;
        let coordinators = curious.get(b"\xff/coordinators").await?;
        assert!(coordinators.is_some_and(|text| text.starts_with(b"town:hall@")));
        let writing = curious.set(b"\xff/x", b"y");
        assert_eq!(code(writing), Some(ErrorCode::KEY_OUTSIDE_LEGAL_RANGE));
        transact(&database, async |transaction| {
            transaction.claim(Privilege::SystemKeys)?;
            transaction.set(b"\xff/dbLocked", &[&[0; 10][..], &[7; 16]].concat())
        })
        .await?;
        let shut = database.begin(Dialect::ReadsItsWrites);
        assert_eq!(code(shut.get(b"a").await), Some(ErrorCode::DATABASE_LOCKED));
        let informed = database.begin(Dialect::ReadsItsWrites);
        informed.claim(Privilege::ReadLockAware)?;
        assert_eq!(informed.get(b"a").await?, None);
        informed.set(b"a", b"b")?;
        assert_eq!(
            code(informed.commit().await),
            Some(ErrorCode::TRANSACTION_READ_ONLY)
        );
        let owner = database.begin(Dialect::ReadsItsWrites);
        owner.claim(Privilege::LockAware)?;
        owner.set(b"a", b"b")?;
        owner.commit().await
    });
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn a_client_follows_a_cluster_of_five_through_losses_and_new_coordinators() {
    let town = Rc::new(RefCell::new(Town::of(5, "double")));
    let file = town.borrow().copy_of_file();
    let visitor = town.borrow().visitor_with(file.clone());
    visitor.visit(async move |database| {
        let host = database.host().clone();
        fill(&database, 500).await?;
        let written = Rc::new(RefCell::new(0u64));
        let (writer, counter) = (database.clone(), written.clone());
        let writing: Shared<()> = Shared::launch(async move {
            loop {
                transact(&writer, async |transaction| transaction.add(b"steps", 1)).await?;
                *counter.borrow_mut() += 1;
                writer.host().pause(0.01, Priority::DEFAULT_DELAY).await?;
            }
        });
        let advance = async || {
            let before = *written.borrow();
            while *written.borrow() < before + 20 {
                writing.promised().outcome().transpose()?;
                host.pause(0.05, Priority::DEFAULT_DELAY).await?;
            }
            Ok::<_, Fault>(())
        };
        advance().await?;
        let ports = town.borrow().ports().to_vec();
        let elected: Vec<String> = ports[1..4]
            .iter()
            .map(|port| format!("127.0.0.1:{port}"))
            .collect();
        let changed = town
            .borrow()
            .console(&format!("coordinators {}", elected.join(" ")));
        assert!(changed.contains("Coordination state changed"), "{changed}");
        advance().await?;
        while elected
            .iter()
            .any(|place| !std::fs::read_to_string(&file).unwrap().contains(place))
        {
            host.pause(0.1, Priority::DEFAULT_DELAY).await?;
        }
        town.borrow_mut().stop(0);
        advance().await?;
        town.borrow_mut().resume(0);
        host.pause(5.0, Priority::DEFAULT_DELAY).await?;
        town.borrow_mut().stop(2);
        advance().await?;
        drop(writing);
        let steps = value(&database, b"steps").await?;
        let steps = steps.map(|steps| u64::from_le_bytes(steps[..].try_into().unwrap()));
        assert!(steps >= Some(*written.borrow()), "{steps:?} {written:?}");
        let rows = transact(&database, async |transaction| {
            transaction.scan(&range("row/", "row0"), 1_000).await
        });
        assert_eq!(rows.await?.every().len(), 500);
        Ok(())
    });
}
