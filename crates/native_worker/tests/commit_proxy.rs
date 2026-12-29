mod bench;
mod town;

use std::{
    collections::BTreeSet,
    fs,
    os::unix::fs::symlink,
    process::{Child, Command, Stdio},
};

use bench::with_database;
use bytes::Bytes;
use crustacean_backup::database::{Dialect, Privilege, Transaction, transact};
use crustacean_core::{error::ErrorCode, key::KeyRange};
use crustacean_native_client::admission::Operation as Code;
use crustacean_native_database::{
    database::NativeDatabase, tenant::NativeTenant, transaction::NativeTransaction,
};
use crustacean_runtime::host::Host;
use futures::future::join_all;
use serde_json::Value;
use town::{Event, Program, Town, eventually, eventually_seen};

const PROGRAMS: [Program; 2] = [Program::Original, Program::Native];
const AUTOMATIC_IDENTITY: i32 = 505;

type Pair = (Bytes, Bytes);

fn trades(town: &Town, member: usize) -> Option<()> {
    let status = town.status();
    let is_recovered = status.pointer("/cluster/recovery_state/name")? == "fully_recovered";
    (is_recovered && town.roles(&status, member).contains("commit_proxy")).then_some(())
}

fn trader(program: Program, knobs: &[&str]) -> (Town, usize) {
    let mut town = Town::found_with(&["unset"], knobs);
    let member = town.join_with(program, "commit_proxy", knobs);
    eventually(60, "the recruitment", || trades(&town, member));
    (town, member)
}

fn everything() -> KeyRange {
    KeyRange::until_key(Bytes::from_static(b"\xff"))
}

async fn pairs(database: &NativeDatabase, range: &KeyRange) -> Vec<Pair> {
    let read = transact(database, async |transaction| {
        transaction.claim(Privilege::ReadSystemKeys)?;
        let rows = transaction.scan(range, 100_000).await?.complete()?;
        Ok(rows.into_iter().map(|row| (row.key, row.value)).collect())
    });
    read.await.unwrap()
}

fn text(bytes: &[u8]) -> String {
    bytes.escape_ascii().to_string()
}

fn steps(town: &Town, commands: &[&str]) -> Vec<String> {
    let answers = commands.iter().map(|command| {
        let answer = town.console(command);
        format!("{command}: {answer}")
    });
    answers.collect()
}

fn without(answer: &str, volatile: &[&str]) -> String {
    let lines = answer.lines();
    let kept = lines.filter(|line| !volatile.iter().any(|word| line.contains(word)));
    kept.collect::<Vec<_>>().join("\n")
}

const CHANGES: [&str; 14] = [
    "writemode on; set apple red; set pear green",
    "configure proxies=4 grv_proxies=1",
    "configure perpetual_storage_wiggle=1 storage_migration_type=gradual",
    "configure perpetual_storage_wiggle=0",
    "configure tenant_mode=optional_experimental",
    "tenant create orchard",
    "tenant create meadow tenant_group=grass",
    "tenant configure meadow unset tenant_group",
    "usetenant orchard; writemode on; set apple yellow; get apple",
    "tenant delete orchard",
    "usetenant orchard; writemode on; clearrange \"\" \\xff",
    "tenant delete orchard",
    "exclude 127.0.0.9:4500",
    "quota set web total_throughput 40000",
];

const VIEWS: [&str; 6] = [
    "getrange \"\" \\xff",
    "tenant list",
    "tenant get meadow",
    "exclude",
    "quota get web total_throughput",
    "option on READ_SYSTEM_KEYS; getrange \\xff/conf/ \\xff/conf0 100",
];

const VOLATILE: [&str; 6] = [
    "Committed (",
    "/conf/excluded' is",
    "version",
    "id: ",
    "prefix",
    "processes",
];

fn settled(answers: Vec<String>) -> Vec<String> {
    let answers = answers.iter();
    answers.map(|answer| without(answer, &VOLATILE)).collect()
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn metadata_written_by_the_proxy_is_understood_by_its_successor() {
    let told = PROGRAMS.map(|program| {
        let (mut town, member) = trader(program, &[]);
        let changed = settled(steps(&town, &CHANGES));
        let seen = settled(steps(&town, &VIEWS));
        eventually(60, "the proxy after the changes", || trades(&town, member));
        town.stop(member);
        eventually(60, "the successor", || {
            let roles = town.roles(&town.status(), 0);
            roles.contains("commit_proxy").then_some(())
        });
        let kept = settled(steps(&town, &VIEWS));
        assert_eq!(seen, kept, "the successor knows what the proxy wrote");
        println!("{program:?}:\n{}\n{}", changed.join("\n"), seen.join("\n"));
        [changed, seen]
    });
    let [original, native] = told;
    assert_eq!(original, native);
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn stamps_are_the_versions_of_their_commits() {
    PROGRAMS.iter().for_each(|program| {
        let (town, _) = trader(*program, &[]);
        with_database(&town, async |database| {
            let mut last = Vec::new();
            for round in 0..200_u32 {
                let transaction = NativeTransaction::begin(&database, Dialect::Native);
                let value = [&[0; 10][..], &0_u32.to_le_bytes()].concat();
                let key = format!("stamped/{round:04}");
                transaction.stamp(key.as_bytes(), &value).unwrap();
                let promised = transaction.versionstamp();
                transaction.commit().await.unwrap();
                let version = transaction.committed_version();
                let stored = transact(&database, async |reader| reader.get(key.as_bytes()).await);
                let stored = stored.await.unwrap().unwrap();
                assert_eq!(stored[..8], version.0.to_be_bytes());
                assert_eq!(stored, promised.await.unwrap()[..]);
                assert!(stored.to_vec() > last, "stamps grow");
                last = stored.to_vec();
                let keyed = NativeTransaction::begin(&database, Dialect::Native);
                let place = 6_u32.to_le_bytes();
                let template = [&b"keyed/"[..], &[0; 10], &place].concat();
                let code = Code::SetVersionstampedKey;
                keyed.change(code, &template, key.as_bytes()).unwrap();
                keyed.commit().await.unwrap();
                let version = keyed.committed_version().0.to_be_bytes();
                let range = KeyRange::starting_with([b"keyed/", &version[..]].concat().into());
                let found = pairs(&database, &range).await;
                assert_eq!(found.len(), 1);
                assert_eq!(found[0].1, key.as_bytes());
            }
        });
    });
}

const LOCK: &[u8] = b"\xff/dbLocked";

async fn attempted(
    database: &NativeDatabase,
    privileges: &[Privilege],
    change: impl Fn(&NativeTransaction),
) -> Result<(), ErrorCode> {
    let transaction = NativeTransaction::begin(database, Dialect::Native);
    privileges
        .iter()
        .for_each(|privilege| transaction.claim(*privilege).unwrap());
    change(&transaction);
    transaction.commit().await.map_err(|fault| fault.code)
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn a_locked_database_takes_only_aware_commits() {
    let told = PROGRAMS.map(|program| {
        let (town, _) = trader(program, &[]);
        with_database(&town, async |database| {
            let aware = [Privilege::LockAware, Privilege::SystemKeys];
            let set = |transaction: &NativeTransaction| transaction.set(b"door", b"open").unwrap();
            let lock = |transaction: &NativeTransaction| {
                let owner = [&[0; 10][..], b"the owner of it"].concat();
                transaction.set(LOCK, &owner).unwrap();
            };
            let unlock = |transaction: &NativeTransaction| {
                let lock = KeyRange::single(Bytes::from_static(LOCK));
                transaction.clear(&lock).unwrap();
            };
            [
                attempted(&database, &[], set).await,
                attempted(&database, &aware, lock).await,
                attempted(&database, &[], set).await,
                attempted(&database, &aware, set).await,
                attempted(&database, &aware, unlock).await,
                attempted(&database, &[], set).await,
            ]
        })
    });
    let locked = Err(ErrorCode::DATABASE_LOCKED);
    assert_eq!(told[0], [Ok(()), Ok(()), locked, Ok(()), Ok(()), Ok(())]);
    assert_eq!(told[0], told[1]);
}

struct Agency(Child);

impl Drop for Agency {
    fn drop(&mut self) {
        self.0.kill().unwrap_or_default();
        self.0.wait().map(drop).unwrap_or_default();
    }
}

fn tool(town: &Town, name: &str) -> Command {
    let program = town.folder.join(name);
    if !program.exists() {
        symlink(
            std::env::var("CRUSTACEAN_REFERENCE_BACKUP").unwrap(),
            &program,
        )
        .unwrap();
    }
    let mut command = Command::new(program);
    command.current_dir(&town.folder).stdin(Stdio::null());
    command
}

fn ordered(town: &Town, name: &str, words: &[&str]) -> String {
    let output = tool(town, name).args(words).output().unwrap();
    let said = String::from_utf8([output.stdout, output.stderr].concat()).unwrap();
    assert!(output.status.success(), "{name} {words:?}: {said}");
    said
}

fn agency(town: &Town) -> Agency {
    let agent = tool(town, "backup_agent")
        .args(["-C", "fdb.cluster"])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn();
    Agency(agent.unwrap())
}

async fn fill(database: &NativeDatabase, seed: u64) {
    let mut chance = fastrand::Rng::with_seed(seed);
    for _ in 0..120 {
        let picks: Vec<u64> = (0..24).map(|_| chance.u64(..3_000)).collect();
        let clear = chance.u64(..3_000);
        let written = transact(database, async |transaction| {
            let key = |pick: &u64| format!("crop/{pick:05}").into_bytes();
            picks.iter().try_for_each(|pick| {
                let value = format!("{seed}-{pick}-{}", "x".repeat((*pick % 90) as usize));
                transaction.set(&key(pick), value.as_bytes())
            })?;
            transaction.add(b"count/all", picks.len() as i64)?;
            let [begin, end] = [clear, clear + 7].map(|pick| Bytes::from(key(&pick)));
            transaction.clear(&KeyRange::new(begin, end).unwrap())
        });
        written.await.unwrap();
    }
}

#[test]
#[ignore = "needs an original fdbserver, fdbcli and backup programs"]
fn a_backup_taken_through_the_proxy_is_restored_through_it() {
    PROGRAMS.iter().for_each(|program| {
        let (town, member) = trader(*program, &[]);
        let _agency = agency(&town);
        with_database(&town, async |database| fill(&database, 1).await);
        let archive = fs::canonicalize(&town.folder).unwrap().join("backups");
        fs::create_dir_all(&archive).unwrap();
        let place = format!("file://{}", archive.display());
        let begun = [
            "start",
            "-C",
            "fdb.cluster",
            "-d",
            &place,
            "-z",
            "-s",
            "3600",
            "--initial-snapshot-interval",
            "0",
        ];
        ordered(&town, "fdbbackup", &begun);
        eventually(60, "the first snapshot", || {
            let state = ordered(&town, "fdbbackup", &["status", "-C", "fdb.cluster"]);
            state.contains("is restorable").then_some(())
        });
        let (expected, version) = with_database(&town, async |database| {
            fill(&database, 2).await;
            let reader = NativeTransaction::begin(&database, Dialect::Native);
            let version = reader.read_version().await.unwrap();
            (pairs(&database, &everything()).await, version)
        });
        eventually(60, "the log of the last commits", || {
            let state = ordered(&town, "fdbbackup", &["status", "-C", "fdb.cluster"]);
            let logged = state
                .lines()
                .find(|line| line.contains("Last complete log version"));
            let logged = logged?.split(" - ").nth(1)?.split(',').next()?.trim();
            (logged.parse::<i64>().ok()? > version.0).then_some(())
        });
        ordered(
            &town,
            "fdbbackup",
            &["discontinue", "-C", "fdb.cluster", "-w"],
        );
        with_database(&town, async |database| {
            let cleared = transact(&database, async |transaction| {
                transaction.clear(&everything())?;
                transaction.set(b"crop/00001", b"weeds")?;
                transaction.clear(&everything())
            });
            cleared.await.unwrap();
        });
        let kept = fs::read_dir(&archive).unwrap().flatten();
        let mut kept = kept.map(|entry| entry.path().display().to_string());
        let source = format!("file://{}", kept.next().unwrap());
        let restored = ordered(
            &town,
            "fdbrestore",
            &[
                "start",
                "-r",
                &source,
                "--dest-cluster-file",
                "fdb.cluster",
                "-w",
            ],
        );
        println!("{program:?}: {restored}");
        let found = with_database(&town, async |database| {
            pairs(&database, &everything()).await
        });
        assert!(expected.len() > 1_500, "{} pairs", expected.len());
        let different = expected
            .iter()
            .zip(&found)
            .find(|(left, right)| left != right);
        let different = different.map(|(left, right)| [text(&left.0), text(&right.0)]);
        assert_eq!((different, found.len()), (None, expected.len()));
        assert!(town.events_of(member, "ApplyMutationsError").is_empty());
        trades(&town, member).unwrap();
    });
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn identities_are_kept_and_forgotten() {
    let knobs = [
        "--knob_idempotency_ids_cleaner_polling_interval",
        "3",
        "--knob_idempotency_ids_min_age_seconds",
        "6",
    ];
    PROGRAMS.iter().for_each(|program| {
        let (town, _) = trader(*program, &knobs);
        let range = || {
            let [begin, end] = [&b"\xff\x02/idmp/"[..], b"\xff\x02/idmp0"];
            KeyRange::new(Bytes::from_static(begin), Bytes::from_static(end)).unwrap()
        };
        let kept = with_database(&town, async move |database| {
            let mut transactions = Vec::new();
            for round in 0..20 {
                let transaction = NativeTransaction::begin(&database, Dialect::Native);
                transaction.option(AUTOMATIC_IDENTITY, None).unwrap();
                let key = format!("once/{round}");
                transaction.set(key.as_bytes(), b"done").unwrap();
                transaction.commit().await.unwrap();
                transactions.push(transaction);
            }
            pairs(&database, &range()).await.len()
        });
        println!("{program:?}: {kept} records of identities");
        assert!(kept > 0);
        eventually(60, "the cleaner", || {
            let left = with_database(&town, async move |database| {
                pairs(&database, &range()).await.len()
            });
            (left == 0).then_some(())
        });
    });
}

const ROLE_GROUPS: [&str; 4] = ["CommitProxy", "GrvProxy", "Resolver", "ToTlog_"];
const TRAIL: [&str; 4] = [
    "CommitAttachID",
    "CommitDebug",
    "TransactionAttachID",
    "TransactionDebug",
];

fn trail(town: &Town, member: usize) -> BTreeSet<String> {
    let events = town.events(member).into_iter();
    let traced = events.filter(|event| TRAIL.contains(&event["Type"].as_str()));
    traced
        .map(|event| {
            let place = event
                .get("Location")
                .or(event.get("To").map(|_| &event["Type"]));
            format!("{} {}", event["Type"], place.unwrap())
        })
        .collect()
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn a_debugged_transaction_leaves_its_trail_in_every_role() {
    let classes = ["commit_proxy", "grv_proxy", "resolution", "master"];
    let trails = PROGRAMS.map(|program| {
        let mut town = Town::found(&["unset", "data_distributor"]);
        let members = classes.map(|class| town.join(program, class));
        eventually(60, "every recruitment", || {
            let status = town.status();
            let is_recovered = status.pointer("/cluster/recovery_state/name")? == "fully_recovered";
            let roles = ["commit_proxy", "grv_proxy", "resolver", "master"];
            let mut pairs = members.iter().zip(roles);
            let is_complete =
                pairs.all(|(member, role)| town.roles(&status, *member).contains(role));
            (is_recovered && is_complete).then_some(())
        });
        let debugged = "option on SERVER_REQUEST_TRACING; writemode on; set hello world; get hello";
        let answer = town.console(debugged);
        assert!(answer.contains("`hello' is `world'"), "{answer}");
        eventually(20, "the trail", || {
            let trails = members.map(|member| trail(&town, member));
            let is_left = trails.iter().all(|trail| !trail.is_empty());
            is_left.then_some(trails)
        })
    });
    println!("{:#?}", trails[0]);
    assert_eq!(trails[0], trails[1]);
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn histograms_are_reported_alike() {
    let classes = ["commit_proxy", "grv_proxy", "resolution"];
    let often = ["--knob_histogram_report_interval", "10"];
    let kinds = PROGRAMS.map(|program| {
        let mut town = Town::found(&["unset"]);
        let members = classes.map(|class| town.join_with(program, class, &often));
        eventually(60, "every recruitment", || trades(&town, members[0]));
        with_database(&town, async |database| fill(&database, 3).await);
        std::thread::sleep(std::time::Duration::from_secs(22));
        members.map(|member| {
            let events = town.events_of(member, "Histogram");
            let own = events.iter().filter(|event| {
                let group = event["Group"].as_str();
                ROLE_GROUPS.iter().any(|known| group.starts_with(known))
            });
            let kinds = own.map(|event| {
                let group = event["Group"].split('_').next().unwrap();
                let operation = event["Op"].split(['_', ':']).next().unwrap();
                let mut fields = event.keys().filter(|name| !name.starts_with("LessThan"));
                let fields = fields.by_ref().cloned().collect::<Vec<_>>().join(",");
                format!("{group} {operation} {} {fields}", event["Unit"])
            });
            kinds.collect::<BTreeSet<_>>()
        })
    });
    println!("{:#?}", kinds[0]);
    assert_eq!(kinds[0], kinds[1]);
}

const COUNTERS: u64 = 8;
const CLERKS: u64 = 12;

fn counter(number: u64) -> Vec<u8> {
    format!("counter/{number}").into_bytes()
}

async fn count_up(database: &NativeDatabase, seconds: f64, seed: u64) -> u64 {
    let end = database.host().now() + seconds;
    let clerks = (0..CLERKS).map(async |clerk| {
        let mut chance = fastrand::Rng::with_seed(seed + clerk);
        let mut counted = 0;
        while database.host().now() < end {
            let key = counter(chance.u64(..COUNTERS));
            let raised = transact(database, async |transaction| {
                transaction.option(AUTOMATIC_IDENTITY, None)?;
                let known = transaction.get(&key).await?;
                let known = known.map_or(0, |known| {
                    u64::from_le_bytes(known.as_ref().try_into().unwrap())
                });
                transaction.set(&key, &(known + 1).to_le_bytes())
            });
            raised.await.unwrap();
            counted += 1;
        }
        counted
    });
    join_all(clerks).await.into_iter().sum()
}

async fn counted(database: &NativeDatabase) -> u64 {
    let range = KeyRange::starting_with(Bytes::from_static(b"counter/"));
    let pairs = pairs(database, &range).await;
    let values = pairs.iter();
    values
        .map(|(_, value)| u64::from_le_bytes(value.as_ref().try_into().unwrap()))
        .sum()
}

fn commits(town: &Town, member: usize) -> i64 {
    let metrics = town.events_of(member, "ProxyMetrics");
    let last = metrics.last().map(|event| event["TxnCommitIn"].clone());
    let total = last.and_then(|counter| counter.rsplit(' ').next()?.parse().ok());
    total.unwrap_or(0)
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn two_proxies_agree_while_the_metadata_changes() {
    PROGRAMS.iter().for_each(|program| {
        let mut town = Town::found(&["unset"]);
        let members =
            [Program::Original, *program].map(|program| town.join(program, "commit_proxy"));
        town.console("configure commit_proxies=2");
        let trade = |town: &Town| {
            let mut members = members.iter();
            members.try_for_each(|member| trades(town, *member))
        };
        eventually(60, "both proxies", || trade(&town));
        std::thread::scope(|scope| {
            let changing = scope.spawn(|| {
                for round in 0..6 {
                    town.console(
                        "configure perpetual_storage_wiggle=1 storage_migration_type=gradual",
                    );
                    town.console(&format!("exclude 127.0.0.9:{}", 4500 + round));
                    town.console("configure perpetual_storage_wiggle=0");
                }
            });
            let raised = with_database(&town, async |database| {
                let raised = count_up(&database, 20.0, 40).await;
                assert_eq!(
                    counted(&database).await,
                    raised,
                    "every increment counts once"
                );
                raised
            });
            changing.join().unwrap();
            println!("Original and {program:?}: {raised} increments");
            assert!(raised > 500);
        });
        let listed = town.console("exclude");
        assert!((0..6).all(|round| listed.contains(&format!("127.0.0.9:{}", 4500 + round))));
        eventually(20, "commits through both", || {
            let commits = members.map(|member| commits(&town, member));
            println!("{commits:?}");
            commits.iter().all(|commits| *commits > 200).then_some(())
        });
        trade(&town).unwrap();
        town.stop(members[0]);
        eventually(60, "the end of the original proxy", || {
            let stored = town.console("writemode on; set alone yes; get alone");
            stored.contains("`alone' is `yes'").then_some(())
        });
    });
}

fn is_twofold(town: &Town) -> Option<()> {
    let status = town.status();
    let replicas = status.pointer("/cluster/data/state/min_replicas_remaining");
    let is_healthy = status.pointer("/cluster/data/state/healthy")? == true;
    (is_healthy && replicas? == 2).then_some(())
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn a_second_copy_comes_and_goes_through_the_proxy() {
    PROGRAMS.iter().for_each(|program| {
        let mut town = Town::found(&["unset"]);
        let elsewhere = ["--locality-zoneid", "second"];
        let second = town.join_with(Program::Original, "storage", &elsewhere);
        let member = town.join(*program, "commit_proxy");
        town.join(Program::Original, "consistency_scan");
        eventually(60, "the recruitment", || trades(&town, member));
        with_database(&town, async |database| fill(&database, 5).await);
        town.console("configure double");
        let writes = |town: &Town, seed| {
            with_database(town, async move |database| fill(&database, seed).await)
        };
        writes(&town, 6);
        eventually(150, "the second copy", || is_twofold(&town));
        town.stop(second);
        town.resume(second);
        writes(&town, 7);
        eventually(150, "the return of the second copy", || {
            is_twofold(&town).filter(|()| !town.roles(&town.status(), second).is_empty())
        });
        town.console("consistencyscan on maxRate 50000000 targetInterval 5");
        let rounds = |town: &Town| {
            let status = town.status();
            let rounds = status.pointer("/cluster/consistency_scan_info/finished_rounds");
            rounds.and_then(Value::as_i64).unwrap_or(0)
        };
        eventually(120, "two rounds of comparison", || {
            (rounds(&town) >= 2).then_some(())
        });
        let scanner = second + 2;
        assert!(town.events_of(scanner, "TestFailure").is_empty());
        let before = with_database(&town, async |database| {
            pairs(&database, &everything()).await
        });
        town.console("configure single");
        let place = town::place(town.members[second].port);
        let excluded = town.console(&format!("exclude {place}"));
        assert!(excluded.contains("safe to remove"), "{excluded}");
        town.stop(second);
        let after = with_database(&town, async |database| {
            pairs(&database, &everything()).await
        });
        assert_eq!(before.len(), after.len());
        assert!(before == after, "nothing is lost with the second copy");
        writes(&town, 8);
        println!("{program:?}: {} pairs in two copies", before.len());
    });
}

fn shape(value: &Value, prefix: &str) -> BTreeSet<String> {
    match value {
        Value::Object(fields) => {
            let fields = fields.iter();
            let shapes = fields.map(|(name, value)| shape(value, &format!("{prefix}/{name}")));
            shapes.flatten().collect()
        }
        _ => BTreeSet::from([prefix.to_owned()]),
    }
}

fn number(value: &Value, place: &str) -> f64 {
    value.pointer(place).and_then(Value::as_f64).unwrap_or(0.0)
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn status_shows_the_work_of_the_proxy() {
    let shapes = PROGRAMS.map(|program| {
        let (town, member) = trader(program, &[]);
        let bands = "{\"commit\":{\"bands\":[0.001,0.01,0.1,1.0]}}";
        with_database(&town, async |database| {
            let configured = transact(&database, async |transaction| {
                transaction.claim(Privilege::SystemKeys)?;
                transaction.set(b"\xff\x02/latencyBandConfig", bands.as_bytes())
            });
            configured.await.unwrap();
        });
        let role = eventually(150, "the latencies in the status", || {
            with_database(&town, async |database| count_up(&database, 4.0, 60).await);
            let status = town.status();
            let workload = status.pointer("/cluster/workload")?.clone();
            let listed = town.listed(&status, member)?;
            let mut roles = listed["roles"].as_array()?.iter();
            let role = roles.find(|role| role["role"] == "commit_proxy")?;
            let measured = number(role, "/commit_latency_statistics/count") > 0.0;
            let banded = number(role, "/commit_latency_bands/0.100000") > 0.0;
            let committed = number(&workload, "/transactions/committed/hz") > 1.0;
            let written = number(&workload, "/bytes/written/hz") > 1.0;
            println!("{program:?}: {role} {}", workload["transactions"]);
            (measured && banded && committed && written).then(|| [role.clone(), workload])
        });
        role.map(|part| shape(&part, ""))
    });
    assert_eq!(shapes[0], shapes[1]);
}

fn arrange(town: &Town, first: i32, second: i32) {
    let region = |id: &str, priority: i32| {
        format!(r#"{{\"datacenters\":[{{\"id\":\"{id}\",\"priority\":{priority}}}]}}"#)
    };
    let regions = [region("dc1", first), region("dc2", second)].join(",");
    adjust(town, &format!("configure regions=[{regions}]"));
}

fn adjust(town: &Town, change: &str) {
    eventually_seen(
        120,
        "the changed configuration",
        || town.console(change),
        |answer| match answer.contains("Configuration changed") {
            true => Ok(()),
            false => Err(answer),
        },
    );
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn a_second_region_is_fed_by_the_proxy() {
    PROGRAMS.iter().for_each(|program| {
        let near = ["--datacenter-id", "dc1", "--locality-zoneid", "near"];
        let far = ["--datacenter-id", "dc2", "--locality-zoneid", "far"];
        let own = ["--datacenter-id", "dc1", "--locality-zoneid", "own"];
        let mut town = Town::found_with(&["unset"], &near);
        let member = town.join_with(*program, "commit_proxy", &own);
        let beyond = town.join_with(Program::Original, "unset", &far);
        eventually(60, "the recruitment", || trades(&town, member));
        with_database(&town, async |database| fill(&database, 11).await);
        arrange(&town, 1, -1);
        adjust(&town, "configure usable_regions=2");
        with_database(&town, async |database| fill(&database, 12).await);
        eventually(180, "the second region", || {
            let status = town.status();
            let is_healthy = status.pointer("/cluster/data/state/healthy")? == true;
            let lag = status
                .pointer("/cluster/datacenter_lag/seconds")?
                .as_f64()?;
            let routes = town.roles(&status, beyond).contains("router");
            (is_healthy && lag < 10.0 && routes && trades(&town, member).is_some()).then_some(())
        });
        with_database(&town, async |database| fill(&database, 13).await);
        let before = with_database(&town, async |database| {
            pairs(&database, &everything()).await
        });
        arrange(&town, 1, 0);
        arrange(&town, 0, 1);
        eventually(120, "the other region", || {
            let roles = town.roles(&town.status(), beyond);
            roles.contains("commit_proxy").then_some(())
        });
        arrange(&town, -1, 1);
        adjust(&town, "configure usable_regions=1");
        town.stop(member);
        let after = with_database(&town, async |database| {
            pairs(&database, &everything()).await
        });
        assert!(before.len() > 1_500);
        assert!(before == after, "the other region knows everything");
        println!("{program:?}: {} pairs in the other region", after.len());
    });
}

const RAW: [Privilege; 1] = [Privilege::RawAccess];
const PREFIX: usize = 8;

async fn raw_keys(database: &NativeDatabase) -> Vec<Bytes> {
    let read = transact(database, async |transaction| {
        transaction.claim(Privilege::RawAccess)?;
        let rows = transaction.scan(&everything(), 1_000).await?.complete()?;
        Ok(rows.into_iter().map(|row| row.key).collect())
    });
    read.await.unwrap()
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn required_tenants_are_enforced_alike() {
    let told = PROGRAMS.map(|program| {
        let mode = "single memory tenant_mode=required_experimental";
        let mut town = Town::configured(&["unset"], &[], mode);
        let member = town.join(program, "commit_proxy");
        eventually(60, "the recruitment", || trades(&town, member));
        ["orchard", "meadow"].iter().for_each(|tenant| {
            town.console(&format!("tenant create {tenant}"));
            let filled = town.console(&format!(
                "usetenant {tenant}; writemode on; set k1 v; set k9 v; get k9"
            ));
            assert!(filled.contains("`k9' is `v'"), "{filled}");
        });
        with_database(&town, async |database| {
            let known = raw_keys(&database).await;
            assert_eq!(known.len(), 4);
            let [first, last] = [&known[0], &known[3]].map(|key| key.slice(..PREFIX));
            let within = |prefix: &Bytes, key: &str| [prefix, key.as_bytes()].concat();
            let set = |key: Vec<u8>| {
                move |transaction: &NativeTransaction| transaction.set(&key, b"v").unwrap()
            };
            let clear = |begin: Vec<u8>, end: Vec<u8>| {
                let range = KeyRange::new(begin.into(), end.into()).unwrap();
                move |transaction: &NativeTransaction| transaction.clear(&range).unwrap()
            };
            let stranger = Bytes::copy_from_slice(&(1_i64 << 40).to_be_bytes());
            let outcomes = [
                attempted(&database, &RAW, set(within(&first, "k2"))).await,
                attempted(&database, &RAW, set(within(&stranger, "k"))).await,
                attempted(&database, &RAW, set(b"raw".to_vec())).await,
                attempted(&database, &[], set(b"raw".to_vec())).await,
                attempted(
                    &database,
                    &RAW,
                    clear(within(&first, "k5"), within(&last, "k5")),
                )
                .await,
            ];
            let left = raw_keys(&database).await;
            let left: Vec<String> = left
                .iter()
                .map(|key| {
                    let owner = match key.starts_with(&first) {
                        true => "first",
                        false => "last",
                    };
                    format!("{owner} {}", text(&key[PREFIX..]))
                })
                .collect();
            (outcomes, left)
        })
    });
    println!("{:?}", told[0]);
    assert_eq!(told[0].1, ["first k1", "first k2", "last k9"]);
    assert_eq!(told[0], told[1]);
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn a_tenant_over_its_quota_takes_no_more() {
    let knobs = [
        "--knob_tenant_cache_storage_usage_refresh_interval",
        "3",
        "--knob_tenant_cache_storage_quota_refresh_interval",
        "3",
    ];
    PROGRAMS.iter().for_each(|program| {
        let (town, member) = trader(*program, &knobs);
        adjust(&town, "configure tenant_mode=optional_experimental");
        eventually(60, "the proxy after the change", || trades(&town, member));
        town.console("tenant create barn tenant_group=farm");
        let write = |round: usize| {
            with_database(&town, async move |database| {
                let tenant = NativeTenant::open(&database, Bytes::from_static(b"barn"));
                let transaction =
                    NativeTransaction::begin_in(&database, Dialect::Native, Some(tenant));
                (0..40).for_each(|row| {
                    let key = format!("sack/{round:04}/{row:02}");
                    transaction.set(key.as_bytes(), &[b'g'; 9_000]).unwrap();
                });
                transaction.commit().await.map_err(|fault| fault.code)
            })
        };
        assert_eq!(write(0), Ok(()));
        town.console("quota set farm storage 100000");
        let mut round = 1;
        eventually(150, "the refusal", || {
            round += 1;
            (write(round) == Err(ErrorCode::STORAGE_QUOTA_EXCEEDED)).then_some(())
        });
        town.keeps("others", "write");
        town.console("quota set farm storage 1000000000");
        eventually(60, "the permission", || write(0).ok());
        println!("{program:?}: refused after {round} rounds");
    });
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn a_snapshot_with_an_unknown_program_is_refused() {
    let answers = PROGRAMS.map(|program| {
        let (town, _) = trader(program, &[]);
        let answer = town.console("snapshot /bin/echo hello");
        let refusal = answer.split(" Please cleanup").next();
        refusal.unwrap_or_default().to_owned()
    });
    println!("{}", answers[0]);
    assert!(answers[0].contains("failed 2505"), "{}", answers[0]);
    assert_eq!(answers[0], answers[1]);
}

fn replicating(town: &Town, words: &[&str], source: &Town) -> String {
    let source = source.folder.join("fdb.cluster").display().to_string();
    let roles = ["-s", source.as_str(), "-d", "fdb.cluster"];
    ordered(town, "fdbdr", &[&words[..1], &roles, &words[1..]].concat())
}

fn replicator(town: &Town, source: &Town) -> Agency {
    let source = source.folder.join("fdb.cluster").display().to_string();
    let agent = tool(town, "dr_agent")
        .args(["-s", source.as_str(), "-d", "fdb.cluster"])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn();
    Agency(agent.unwrap())
}

fn await_the_replica(town: &Town, source: &Town, wanted: &[Pair]) {
    let wanted = wanted.to_vec();
    eventually(120, "the replica", || {
        let state = replicating(town, &["status"], source);
        state.contains("is a complete copy").then_some(())
    });
    eventually(120, "the last changes in the replica", || {
        let wanted = wanted.clone();
        let is_equal = with_database(town, async move |database| {
            let read = transact(&database, async |transaction| {
                transaction.claim(Privilege::ReadLockAware)?;
                let rows = transaction.scan(&everything(), 100_000).await?.complete()?;
                let rows = rows.into_iter().map(|row| (row.key, row.value));
                Ok(rows.collect::<Vec<Pair>>())
            });
            read.await.unwrap() == wanted
        });
        is_equal.then_some(())
    });
}

#[test]
#[ignore = "needs an original fdbserver, fdbcli and backup programs"]
fn a_replica_follows_and_takes_over_through_the_proxies() {
    PROGRAMS.iter().for_each(|program| {
        let ((first, _), (second, member)) = (trader(*program, &[]), trader(*program, &[]));
        let _agencies = [replicator(&second, &first), replicator(&first, &second)];
        let written = |town: &Town, seed| {
            with_database(town, async move |database| {
                fill(&database, seed).await;
                pairs(&database, &everything()).await
            })
        };
        written(&first, 21);
        replicating(&second, &["start"], &first);
        let wanted = written(&first, 22);
        await_the_replica(&second, &first, &wanted);
        replicating(&second, &["switch", "-f"], &first);
        let wanted = written(&second, 23);
        await_the_replica(&first, &second, &wanted);
        let refused = with_database(&first, async |database| {
            attempted(&database, &[], |transaction| {
                transaction.set(b"first", b"write").unwrap();
            })
            .await
        });
        assert_eq!(refused, Err(ErrorCode::DATABASE_LOCKED));
        assert!(town_errors(&second, member).is_empty());
        println!("{program:?}: {} pairs replicated both ways", wanted.len());
    });
}

fn town_errors(town: &Town, member: usize) -> Vec<Event> {
    town.events_of(member, "ApplyMutationsError")
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn an_encrypted_cluster_goes_on_without_a_native_proxy() {
    let keys = ["--knob_kms_connector_type", "FDBPerfKmsConnector"];
    let mode = "single ssd-redwood-1 encryption_at_rest_mode=cluster_aware";
    PROGRAMS.iter().for_each(|program| {
        let mut town = Town::configured(&["unset"], &keys, mode);
        town.keeps("before", "proxy");
        let member = town.join_with(*program, "commit_proxy", &keys);
        match program {
            Program::Original => eventually(60, "the recruitment", || trades(&town, member)),
            Program::Native => {
                let listed = eventually(60, "the issue in the status", || {
                    let listed = town.listed(&town.status(), member)?;
                    let issues = listed["messages"].to_string();
                    issues
                        .contains("commit_proxy_cannot_encrypt")
                        .then_some(listed)
                });
                println!("{}", listed["messages"]);
                let refusals = eventually(20, "the refusal in the events", || {
                    let refusals = town.events_of(member, "RecruitmentRefused");
                    (!refusals.is_empty()).then_some(refusals)
                });
                let reason = &refusals[0]["Reason"];
                assert_eq!(reason, "this program cannot encrypt data at rest");
                assert!(refusals.len() < 4, "{} refusals", refusals.len());
            }
        }
        town.keeps("after", "proxy");
    });
}
