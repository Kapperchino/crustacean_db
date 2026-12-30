use crustacean_backup::database::{Database, Dialect};
use crustacean_core::error::ErrorCode;

mod check;
mod load;
mod team;
#[allow(dead_code)]
mod town;

use std::{collections::BTreeSet, fs, thread, time::Duration};

use bytes::Bytes;
use check::{Damage, Verdict, await_disk, checked, damage, weighed};
use crustacean_backup::database::{Privilege, Row, Transaction, transact};
use crustacean_commit_proxy::{server::Roster, shards::Holders};
use crustacean_core::key::KeyRange;
use crustacean_native_database::holdings::shards;
use crustacean_wire::interface::storage::StorageServerInterface;
use fastrand::Rng;
use load::{Findings, LIGHT, Load, progress, verified, visit};
use team::{ZONE, alone, healthy, paired};
use town::{Program, Town, eventually, place};

fn underway(town: &Town) -> usize {
    visit(&town.folder, async |database| {
        let locations = KeyRange::starting_with(Bytes::from_static(b"\xff/keyServers/"));
        let rows = transact(&database, async |transaction| {
            transaction.claim(Privilege::ReadSystemKeys)?;
            Ok(transaction.scan(&locations, 10_000).await?.every())
        });
        let nobody = Roster::default();
        let rows = rows.await.unwrap();
        let located = rows.iter().filter(|row| !row.value.is_empty());
        let arriving = located.map(|row| match Holders::decode(&row.value, || &nobody) {
            Ok(holders) => holders.destinations.len(),
            Err(tags) => tags.destinations.len(),
        });
        arriving.filter(|servers| *servers > 0).count()
    })
}

fn moving(town: &Town) -> usize {
    eventually(90, "a shard on the move", || {
        Some(underway(town)).filter(|moves| *moves > 0)
    })
}

type Ports = BTreeSet<u16>;

fn holders(town: &Town) -> Vec<Ports> {
    visit(&town.folder, async |database| {
        let everything = KeyRange::until_key(Bytes::from_static(b"\xff\xff"));
        let shards = shards(database.clone(), everything).await.unwrap();
        let station = database.network().station();
        let port = |server: &StorageServerInterface| {
            let place = station.place(&server.get_value);
            place.contact.primary.port
        };
        let holders = shards
            .iter()
            .map(|shard| shard.servers.iter().map(port).collect());
        holders.collect()
    })
}

fn held_by(town: &Town, members: &[usize]) -> usize {
    let wanted = members.iter().map(|member| town.members[*member].port);
    let wanted: Ports = wanted.collect();
    eventually(400, "every shard on its servers", || held(town, &wanted))
}

fn held(town: &Town, wanted: &Ports) -> Option<usize> {
    let holders = holders(town);
    let is_held = !holders.is_empty() && holders.iter().all(|ports| ports == wanted);
    is_held.then_some(holders.len())
}

fn settled(town: &Town, members: &[usize]) {
    held_by(town, members);
    healthy(town);
    held_by(town, members);
}

fn described(town: &Town) -> Vec<Row> {
    visit(&town.folder, async |database| {
        let metadata = KeyRange::starting_with(Bytes::from_static(b"\xff/serverMetadata/"));
        let rows = transact(&database, async |transaction| {
            transaction.claim(Privilege::ReadSystemKeys)?;
            Ok(transaction.scan(&metadata, 100).await?.every())
        });
        rows.await.unwrap()
    })
}

fn plain_length(key: &[u8]) -> usize {
    let pairs = key.windows(2);
    key.len() - pairs.filter(|pair| *pair == b"\0\xff").count()
}

struct Heritage {
    town: Town,
    old: usize,
    helper: usize,
    new: usize,
    load: Load,
}

impl Heritage {
    fn founded(first: Program, second: Program) -> Self {
        let (mut town, [old, helper]) = paired([first, first]);
        let load = Load::begin(&town.folder, LIGHT);
        progress(&mut town, &[old, helper], &load, 0, 1_000);
        verified(&mut town, &[old, helper], &load);
        let new = town.join_with(second, "storage", &[ZONE, "middle"]);
        alone(&town, &[old, helper, new]);
        let described = described(&town);
        assert_eq!(described.len(), 3, "{described:?}");
        described.windows(2).for_each(|pair| {
            let [one, other] = pair else {
                unreachable!("windows of two");
            };
            let lengths = [one, other].map(|row| plain_length(&row.key));
            assert_eq!(lengths[0], lengths[1], "{described:?}");
            assert_eq!(one.value[..8], other.value[..8], "{described:?}");
            assert_eq!(one.value.len(), other.value.len(), "{described:?}");
        });
        Self {
            town,
            old,
            helper,
            new,
            load,
        }
    }

    fn compared(&mut self, holders: [usize; 2]) -> Findings {
        holders.iter().for_each(|server| {
            let failed = self.town.events_of(*server, "StorageServerFailed");
            assert!(failed.is_empty(), "{failed:?}");
        });
        let rows = verified(&mut self.town, &holders, &self.load);
        self.load.hold();
        let stored = weighed(&self.town);
        let Verdict { bytes, complaints } = checked(&self.town);
        self.load.release();
        assert!(complaints.is_empty(), "{complaints:?}");
        assert!(bytes >= 2 * stored, "only {bytes} bytes of twice {stored}");
        held_by(&self.town, &holders);
        rows
    }

    fn exclude(&self, member: usize, manner: &str) -> String {
        let excluded = place(self.town.members[member].port);
        self.town.console(&format!("exclude {manner} {excluded}"))
    }

    fn proven_until<T>(
        &mut self,
        seconds: u64,
        what: &str,
        mut attempt: impl FnMut(&Self) -> Option<T>,
    ) -> T {
        let everyone = [self.old, self.helper, self.new];
        eventually(seconds, what, || {
            verified(&mut self.town, &everyone, &self.load);
            attempt(self)
        })
    }

    fn stores(&self, member: usize) -> usize {
        let port = self.town.members[member].port;
        let files = fs::read_dir(self.town.folder.join(format!("data-{port}")));
        let names = files.unwrap().flatten().map(|file| file.file_name());
        let stores = names.filter(|name| name.to_string_lossy().ends_with(".redwood-v1"));
        stores.count()
    }

    fn emptied(&self, member: usize) {
        eventually(60, "the files of the removed server gone", || {
            (self.stores(member) == 0).then_some(())
        });
    }

    fn taken_by(&mut self, holders: [usize; 2]) -> usize {
        let ports = holders.map(|holder| self.town.members[holder].port);
        let wanted = Ports::from(ports);
        self.proven_until(300, "every shard taken by its new servers", |heritage| {
            held(&heritage.town, &wanted)
        })
    }

    fn retire(&mut self, member: usize, holders: [usize; 2]) {
        self.exclude(member, "FORCE no_wait");
        self.taken_by(holders);
        eventually(60, "the exclusion of the server", || {
            let answer = self.exclude(member, "FORCE");
            answer.contains("Successfully excluded").then_some(())
        });
        self.emptied(member);
        settled(&self.town, &holders);
        alone(&self.town, &sorted(holders));
    }

    fn welcome_back(&self) {
        self.town.console("include all");
        alone(&self.town, &[self.old, self.helper, self.new]);
    }

    fn read_from(&mut self, member: usize) -> Findings {
        let others = [self.old, self.helper, self.new];
        let others: Vec<usize> = others
            .into_iter()
            .filter(|other| *other != member)
            .collect();
        self.load.hold();
        await_disk(&self.town, member);
        self.town.strike(&others);
        let read = self.load.verification().join().unwrap();
        others.iter().for_each(|other| self.town.resume(*other));
        self.load.release();
        read.unwrap()
    }

    fn noticed(&mut self, holder: usize) {
        self.load.finish();
        self.noticed_later(holder);
    }

    fn noticed_later(&mut self, holder: usize) {
        let others = [self.old, self.helper, self.new];
        let others: Vec<usize> = others
            .into_iter()
            .filter(|other| *other != holder)
            .collect();
        await_disk(&self.town, holder);
        self.town.strike(&others);
        self.town.strike(&[holder]);
        let lost = damage(&self.town, holder, Damage::LostRow);
        self.town.resume(holder);
        let complaint = self.load.verification().join().unwrap().unwrap_err();
        println!("without {lost}: {complaint}");
        assert!(complaint.contains("lost commits"), "{complaint}");
    }
}

fn sorted(mut members: [usize; 2]) -> [usize; 2] {
    members.sort_unstable();
    members
}

fn inherited(first: Program, second: Program) {
    let mut heritage = Heritage::founded(first, second);
    let (old, helper, new) = (heritage.old, heritage.helper, heritage.new);
    heritage.retire(helper, [old, new]);
    let rows = heritage.compared([old, new]);
    println!("{second:?} took a copy of {rows} rows from {first:?}, both are equal");
    let rows = heritage.read_from(new);
    println!("{second:?} serves {rows} rows while every other server is dead");
    heritage.noticed(new);
}

const LOCK: &[u8] = b"\xff/dbLocked";

fn locked(town: &Town) -> bool {
    visit(&town.folder, async |database| {
        let transaction = database.begin(Dialect::Native);
        match transaction.get(b"a row").await {
            Ok(_) => false,
            Err(fault) => fault.code == ErrorCode::DATABASE_LOCKED,
        }
    })
}

fn unlock(town: &Town) {
    visit(&town.folder, async |database| {
        let unlocked = transact(&database, async |transaction| {
            transaction.claim(Privilege::SystemKeys)?;
            transaction.claim(Privilege::LockAware)?;
            transaction.clear(&KeyRange::single(LOCK.into()))
        });
        unlocked.await.unwrap();
    });
}

fn joined_a_locked_database(second: Program) {
    let (mut town, [old, helper]) = paired([Program::Original, Program::Original]);
    let mut load = Load::begin(&town.folder, LIGHT);
    progress(&mut town, &[old, helper], &load, 0, 1_000);
    load.finish();
    let before = load.verification().join().unwrap().unwrap();
    let answer = town.console("lock");
    assert!(locked(&town), "{answer}");
    let new = town.join_with(second, "storage", &[ZONE, "middle"]);
    alone(&town, &[old, helper, new]);
    town.strike(&[helper]);
    let shards = held_by(&town, &[old, new]);
    assert!(locked(&town));
    unlock(&town);
    assert!(!locked(&town));
    town.resume(helper);
    let mut heritage = Heritage {
        town,
        old,
        helper,
        new,
        load,
    };
    let rows = heritage.read_from(new);
    println!(
        "{second:?} joined a locked database, took {shards} shards of it and serves {rows} of its \
         {before} rows alone"
    );
    assert_eq!(rows.rows, before.rows);
    heritage.noticed_later(new);
}

#[test]
#[ignore = "needs CRUSTACEAN_REFERENCE_SERVER and CRUSTACEAN_REFERENCE_CONSOLE"]
fn an_original_server_joins_a_locked_database() {
    joined_a_locked_database(Program::Original);
}

#[test]
#[ignore = "needs CRUSTACEAN_REFERENCE_SERVER and CRUSTACEAN_REFERENCE_CONSOLE"]
fn a_native_server_joins_a_locked_database() {
    joined_a_locked_database(Program::Native);
}

const BALLAST_ROWS: u64 = 500;
const BALLAST_BYTES: usize = 50_000;
const BALLAST_BATCH: usize = 20;

fn ballast(number: u64) -> Row {
    let mut chance = Rng::with_seed(number);
    let value: Vec<u8> = (0..BALLAST_BYTES).map(|_| chance.u8(..)).collect();
    Row {
        key: format!("ballast/{number:05}").into_bytes().into(),
        value: value.into(),
    }
}

fn stow(town: &Town) {
    let rows: Vec<Row> = (0..BALLAST_ROWS).map(ballast).collect();
    visit(&town.folder, async move |database| {
        for batch in rows.chunks(BALLAST_BATCH) {
            let stowed = transact(&database, async |transaction| {
                batch
                    .iter()
                    .try_for_each(|row| transaction.set(&row.key, &row.value))
            });
            stowed.await.unwrap();
        }
    });
}

fn intact(town: &Town) -> u64 {
    visit(&town.folder, async |database| {
        for number in 0..BALLAST_ROWS {
            let Row { key, value } = ballast(number);
            let found = transact(&database, async |transaction| transaction.get(&key).await);
            let found = found.await.unwrap();
            assert!(found.is_some_and(|found| found == value), "{key:?} is lost");
        }
        BALLAST_ROWS
    })
}

#[test]
#[ignore = "needs CRUSTACEAN_REFERENCE_SERVER and CRUSTACEAN_REFERENCE_CONSOLE"]
fn a_native_server_joins_and_inherits_the_data_of_an_original() {
    inherited(Program::Original, Program::Native);
}

#[test]
#[ignore = "needs CRUSTACEAN_REFERENCE_SERVER and CRUSTACEAN_REFERENCE_CONSOLE"]
fn an_original_server_inherits_the_data_of_a_native_one() {
    inherited(Program::Native, Program::Original);
}

#[test]
#[ignore = "needs CRUSTACEAN_REFERENCE_SERVER and CRUSTACEAN_REFERENCE_CONSOLE"]
fn a_native_server_removed_while_it_was_down_joins_anew() {
    let mut heritage = Heritage::founded(Program::Original, Program::Native);
    let (old, helper, new) = (heritage.old, heritage.helper, heritage.new);
    heritage.retire(helper, [old, new]);
    heritage.welcome_back();
    heritage.town.strike(&[new]);
    heritage.exclude(new, "FORCE no_wait");
    settled(&heritage.town, &[old, helper]);
    assert_eq!(heritage.stores(new), 1);
    heritage.town.resume(new);
    heritage.emptied(new);
    println!("the native server came back after its removal and left nothing behind");
    heritage.welcome_back();
    heritage.retire(helper, [old, new]);
    let rows = heritage.compared([old, new]);
    println!("the native server joined anew, {rows} rows are equal");
    heritage.load.finish();
}

#[derive(Clone, Copy, Debug)]
enum Victim {
    Destination,
    Source,
}

#[derive(Clone, Copy, Debug)]
enum Moment {
    Fetching,
    JustReadable,
}

fn struck(first: Program, second: Program, blows: &[(Victim, Moment)]) {
    let mut heritage = Heritage::founded(first, second);
    stow(&heritage.town);
    let (old, helper, new) = (heritage.old, heritage.helper, heritage.new);
    let mut chance = Rng::with_seed(blows.len() as u64);
    blows.iter().for_each(|(victim, moment)| {
        heritage.exclude(helper, "FORCE no_wait");
        let underway = match moment {
            Moment::Fetching => {
                moving(&heritage.town);
                thread::sleep(Duration::from_millis(chance.u64(..1_000)));
                moving(&heritage.town)
            }
            Moment::JustReadable => {
                let shards = heritage.taken_by([old, new]);
                println!("{shards} shards just became readable");
                underway(&heritage.town)
            }
        };
        let struck = match victim {
            Victim::Destination => vec![new],
            Victim::Source => vec![old, helper],
        };
        heritage.town.strike(&struck);
        struck
            .iter()
            .for_each(|member| heritage.town.resume(*member));
        heritage.retire(helper, [old, new]);
        let rows = heritage.compared([old, new]);
        let stowed = intact(&heritage.town);
        println!(
            "{first:?} to {second:?}, {victim:?} killed {moment:?} with {underway} moves \
             underway: {rows} rows and {stowed} of ballast equal"
        );
        heritage.welcome_back();
        heritage.retire(new, [old, helper]);
        heritage.welcome_back();
    });
    heritage.retire(helper, [old, new]);
    let rows = heritage.read_from(new);
    println!("{second:?} serves {rows} rows while every other server is dead");
    heritage.noticed(new);
}

const BLOWS: [(Victim, Moment); 5] = [
    (Victim::Destination, Moment::Fetching),
    (Victim::Destination, Moment::JustReadable),
    (Victim::Source, Moment::Fetching),
    (Victim::Destination, Moment::Fetching),
    (Victim::Source, Moment::JustReadable),
];

#[test]
#[ignore = "needs CRUSTACEAN_REFERENCE_SERVER and CRUSTACEAN_REFERENCE_CONSOLE"]
fn kills_while_shards_move_to_a_native_server_lose_nothing() {
    struck(Program::Original, Program::Native, &BLOWS);
}

#[test]
#[ignore = "needs CRUSTACEAN_REFERENCE_SERVER and CRUSTACEAN_REFERENCE_CONSOLE"]
fn kills_while_shards_leave_a_native_server_lose_nothing() {
    struck(Program::Native, Program::Original, &BLOWS);
}
