mod check;
mod load;
mod team;
#[allow(dead_code)]
mod town;

use std::{collections::BTreeMap, path::Path, rc::Rc, time::Duration};

use bytes::{BufMut, Bytes, BytesMut};
use check::await_disk;
use crustacean_backup::database::{Database, Dialect, Privilege, Transaction, transact};
use crustacean_core::{error::ErrorCode, key::KeyRange, version::Version};
use crustacean_native_database::{database::NativeDatabase, listing::server, message::NO_SPAN};
use crustacean_native_network::{
    service::{Interface, Remote},
    streaming::Streaming,
};
use crustacean_wire::{
    domain::Flag,
    interface::{
        feeds::{
            ChangeFeedPopRequest, ChangeFeedStreamRequest, OverlappingChangeFeed,
            OverlappingChangeFeedsRequest,
        },
        proxy::MutationRecord,
        storage::StorageServerInterface,
    },
    uid::Uid,
};
use load::{LIGHT, Load, progress, verified, visit};
use team::{ZONE, alone, paired};
use town::{Program, Town, eventually, place};

const FEED_PROTOCOL: u64 = 0x0FDB00B071010000;
const FEEDS: [Registered; 5] = [
    Registered {
        id: "every client",
        begin: "load/",
        end: "load0",
    },
    Registered {
        id: "some clients",
        begin: "load/03/",
        end: "load/05/",
    },
    Registered {
        id: "heads",
        begin: "head/",
        end: "head0",
    },
    Registered {
        id: "crossed",
        begin: "cross/",
        end: "cross0",
    },
    Registered {
        id: "crossed in part",
        begin: "cross/3",
        end: "cross/5",
    },
];

#[derive(Clone, Copy)]
struct Registered {
    id: &'static str,
    begin: &'static str,
    end: &'static str,
}

#[derive(Clone, Copy)]
enum Status {
    Created,
    Stopped,
    Destroyed,
}

impl Registered {
    fn range(&self) -> KeyRange {
        KeyRange::new(self.begin.into(), self.end.into()).unwrap()
    }

    fn row(&self) -> Bytes {
        [b"\xff\x02/feed/", self.id.as_bytes()].concat().into()
    }

    fn value(&self, popped: Version, status: Status) -> Bytes {
        let mut value = BytesMut::new();
        value.put_u64_le(FEED_PROTOCOL);
        [self.begin, self.end].iter().for_each(|text| {
            value.put_u32_le(text.len() as u32);
            value.put_slice(text.as_bytes());
        });
        value.put_i64_le(popped.0);
        value.put_u32_le(status as u32);
        value.freeze()
    }

    async fn write(&self, database: &NativeDatabase, popped: Version, status: Status) -> Version {
        let (row, value) = (self.row(), self.value(popped, status));
        let written = transact(database, async |transaction| {
            transaction.claim(Privilege::SystemKeys)?;
            transaction.set(&row, &value)
        });
        written.await.unwrap();
        newest(database).await
    }
}

async fn newest(database: &NativeDatabase) -> Version {
    let transaction = database.begin(Dialect::Native);
    transaction.read_version().await.unwrap()
}

#[derive(Clone, Debug, Default, PartialEq)]
struct Followed {
    mutations: BTreeMap<Version, Vec<MutationRecord>>,
    popped: Vec<Version>,
    end: Option<ErrorCode>,
}

struct Duel {
    database: NativeDatabase,
    servers: Vec<StorageServerInterface>,
}

impl Duel {
    async fn among(database: NativeDatabase, ports: &[u16]) -> Self {
        let rows = transact(&database, async |transaction| {
            transaction.claim(Privilege::ReadSystemKeys)?;
            let range = KeyRange::starting_with(Bytes::from_static(b"\xff/serverList/"));
            Ok(transaction.scan(&range, 100).await?.every())
        });
        let rows = rows.await.unwrap();
        let station = database.network().station();
        let servers = rows.iter().map(|row| server(&row.value).unwrap());
        let servers = servers.filter(|server: &StorageServerInterface| {
            let place = station.place(&server.get_value);
            ports.contains(&place.contact.primary.port)
        });
        let servers: Vec<_> = servers.collect();
        assert_eq!(servers.len(), ports.len());
        Self { database, servers }
    }

    async fn followed(
        &self,
        server: usize,
        feed: Registered,
        range: &KeyRange,
        begin: Version,
        end: Version,
    ) -> Followed {
        let network = self.database.network();
        let door = self.servers[server].change_feed_stream();
        let interface = Rc::new(Interface::at(network, network.station().place(&door)));
        let pages = Streaming::open(&interface, 0, |reply| ChangeFeedStreamRequest {
            feed: feed.id.into(),
            begin,
            end,
            range: range.clone(),
            reply,
            span: NO_SPAN,
            reply_buffer_size: -1,
            can_read_popped: Flag::On,
            id: Uid::random(),
            options: None,
            encrypted: Flag::Off,
        });
        let mut followed = Followed::default();
        while followed.end.is_none() {
            match pages.next().await {
                Err(fault) => followed.end = Some(fault.code),
                Ok(page) => {
                    followed.popped.push(page.popped_version);
                    page.mutations
                        .into_iter()
                        .filter(|versioned| !versioned.mutations.is_empty())
                        .for_each(|versioned| {
                            let earlier = followed
                                .mutations
                                .insert(versioned.version, versioned.mutations);
                            assert!(earlier.is_none(), "a version comes once");
                        });
                }
            }
        }
        followed.popped.dedup();
        followed
    }

    async fn agree(
        &self,
        feed: Registered,
        range: &KeyRange,
        begin: Version,
        end: Version,
    ) -> Followed {
        let first = self.followed(0, feed, range, begin, end).await;
        for other in 1..self.servers.len() {
            let second = self.followed(other, feed, range, begin, end).await;
            assert_eq!(first.end, second.end, "{}", feed.id);
            assert_eq!(first.popped.last(), second.popped.last(), "{}", feed.id);
            let versions = |followed: &Followed| {
                let versions = followed.mutations.keys();
                versions.copied().collect::<Vec<_>>()
            };
            assert_eq!(versions(&first), versions(&second), "{}", feed.id);
            assert!(first.mutations == second.mutations, "{}", feed.id);
        }
        first
    }

    async fn overlapping(&self, server: usize, range: &KeyRange) -> Vec<OverlappingChangeFeed> {
        let version = newest(&self.database).await;
        let network = self.database.network();
        let door = self.servers[server].overlapping_change_feeds();
        let remote: Remote<OverlappingChangeFeedsRequest> =
            Remote::at(network, network.station().place(&door));
        let listed = remote.ask(|reply| OverlappingChangeFeedsRequest {
            range: range.clone(),
            minimum_version: version,
            reply,
        });
        listed.await.unwrap().feeds
    }

    async fn pop(&self, feed: Registered, version: Version) {
        for server in &self.servers {
            let network = self.database.network();
            let place = network.station().place(&server.change_feed_pop());
            let remote: Remote<ChangeFeedPopRequest> = Remote::at(network, place);
            let popped = remote.ask(|reply| ChangeFeedPopRequest {
                feed: feed.id.into(),
                version,
                range: feed.range(),
                reply,
            });
            popped.await.unwrap();
        }
    }
}

fn whole() -> KeyRange {
    KeyRange::new("a".into(), "z".into()).unwrap()
}

fn register(folder: &Path) -> Version {
    visit(folder, async |database| {
        let mut version = Version(0);
        for feed in FEEDS {
            version = feed.write(&database, Version::NONE, Status::Created).await;
        }
        version
    })
}

#[expect(dead_code, reason = "shown when feeds differ")]
#[derive(Debug)]
struct Difference {
    version: Version,
    earlier: Option<Vec<MutationRecord>>,
    later: Option<Vec<MutationRecord>>,
}

fn first_difference(earlier: &Followed, later: &Followed) -> Option<Difference> {
    let versions = earlier.mutations.keys().chain(later.mutations.keys());
    let versions: std::collections::BTreeSet<_> = versions.copied().collect();
    let seen = |followed: &Followed, version| followed.mutations.get(version).cloned();
    let mut differing = versions
        .iter()
        .filter(|version| seen(earlier, version) != seen(later, version));
    differing.next().map(|version| Difference {
        version: *version,
        earlier: seen(earlier, version),
        later: seen(later, version),
    })
}

fn clear_across(folder: &Path) {
    visit(folder, async |database| {
        let across = KeyRange::new("cross/2".into(), "cross/6".into()).unwrap();
        let crossed = transact(&database, async |transaction| {
            ["cross/1", "cross/4"]
                .iter()
                .try_for_each(|key| transaction.set(key.as_bytes(), b"value"))?;
            transaction.clear(&across)
        });
        crossed.await.unwrap();
    });
}

fn most_repeated(followed: &Followed) -> usize {
    let versions = followed.mutations.values();
    let repeated = versions.map(|mutations| {
        let counts = mutations.iter().map(|mutation| {
            let same = mutations.iter().filter(|other| *other == mutation);
            same.count()
        });
        counts.max().unwrap_or_default()
    });
    repeated.max().unwrap_or_default()
}

fn counted(followed: &[Followed]) -> Vec<usize> {
    let counts = followed.iter().map(|followed| followed.mutations.len());
    counts.collect()
}

fn moment(folder: &Path) -> Version {
    visit(folder, async |database| {
        let marked = transact(&database, async |transaction| {
            transaction.set(b"moment", b"outside of every feed")
        });
        marked.await.unwrap();
        newest(&database).await
    })
}

fn ports(town: &Town, members: &[usize]) -> Vec<u16> {
    let ports = members.iter().map(|member| town.members[*member].port);
    ports.collect()
}

fn compared(town: &Town, members: &[usize], begin: Version, end: Version) -> Vec<Followed> {
    let ports = ports(town, members);
    visit(&town.folder, async move |database| {
        let duel = Duel::among(database, &ports).await;
        let mut followed = Vec::new();
        for feed in FEEDS {
            followed.push(duel.agree(feed, &feed.range(), begin, end).await);
        }
        let part = KeyRange::new("load/03/".into(), "load/04/0000".into()).unwrap();
        followed.push(duel.agree(FEEDS[0], &part, begin, end).await);
        let listed = duel.overlapping(0, &whole()).await;
        assert_eq!(listed.len(), FEEDS.len());
        for other in 1..ports.len() {
            assert_eq!(listed, duel.overlapping(other, &whole()).await);
        }
        let is_over = |followed: &Followed| followed.end == Some(ErrorCode::END_OF_STREAM);
        assert!(followed.iter().all(is_over));
        followed
    })
}

fn quiet(town: &mut Town, storage: &[usize], load: &Load) {
    verified(town, storage, load);
    load.hold();
}

#[test]
#[ignore = "needs CRUSTACEAN_REFERENCE_SERVER and CRUSTACEAN_REFERENCE_CONSOLE"]
fn a_native_server_keeps_change_feeds_as_the_original() {
    let (mut town, storage) = paired([Program::Original, Program::Native]);
    let begin = register(&town.folder);
    let mut load = Load::begin(&town.folder, LIGHT);
    progress(&mut town, &storage, &load, 0, 1_000);
    quiet(&mut town, &storage, &load);
    clear_across(&town.folder);
    let end = moment(&town.folder);
    let fresh = compared(&town, &storage, begin, end);
    let repeated = most_repeated(&fresh[3]);
    println!(
        "equal versions in the feeds: {:?}, a clear comes {repeated} times",
        counted(&fresh)
    );
    assert_eq!(
        repeated, 3,
        "one clear across two boundaries within the feed"
    );
    assert!(counted(&fresh).iter().all(|count| *count > 0));

    storage.iter().for_each(|member| await_disk(&town, *member));
    storage.iter().for_each(|member| {
        town.strike(&[*member]);
        town.resume(*member);
    });
    alone(&town, &storage);
    quiet(&mut town, &storage, &load);
    let stored = compared(&town, &storage, begin, end);
    assert!(
        fresh
            .iter()
            .zip(&stored)
            .all(|(fresh, stored)| fresh.mutations == stored.mutations),
        "a feed changed over a kill"
    );
    println!("equal after both were killed: {:?}", counted(&stored));

    let versions = stored[0].mutations.len();
    let middle = *stored[0].mutations.keys().nth(versions / 2).unwrap();
    let both = ports(&town, &storage);
    let asked = both.clone();
    visit(&town.folder, async move |database| {
        let duel = Duel::among(database, &asked).await;
        duel.pop(FEEDS[0], middle).await;
    });
    let popped = compared(&town, &storage, begin, end);
    let left = popped[0].mutations.keys().next().unwrap();
    assert!(
        *left >= middle,
        "{left:?} is still there, popped to {middle:?}"
    );
    println!("equal after a pop: {:?}", counted(&popped));

    let ended = visit(&town.folder, async move |database| {
        let [stopped, destroyed, ..] = FEEDS;
        stopped.write(&database, middle, Status::Stopped).await;
        destroyed
            .write(&database, Version::NONE, Status::Destroyed)
            .await;
        newest(&database).await
    });
    let commits = load.commits();
    load.release();
    progress(&mut town, &storage, &load, commits, 500);
    quiet(&mut town, &storage, &load);
    let [stopped, destroyed] = visit(&town.folder, async move |database| {
        let duel = Duel::among(database, &both).await;
        let end = newest(&duel.database).await;
        let mut seen = Vec::new();
        for feed in &FEEDS[..2] {
            seen.push(duel.agree(*feed, &feed.range(), middle, end).await);
        }
        <[Followed; 2]>::try_from(seen).unwrap()
    });
    let last = stopped.mutations.keys().last().unwrap();
    assert!(*last <= ended, "a stopped feed goes on until {last:?}");
    assert_eq!(destroyed.end, Some(ErrorCode::UNKNOWN_CHANGE_FEED));
    println!("equal after a stop and a destruction");
    load.finish();
}

#[derive(Clone, Copy, Debug)]
enum Blow {
    Nothing,
    Destination,
    Sources,
}

fn moved(first: Program, second: Program, blow: Blow) {
    let (mut town, [old, helper]) = paired([first, first]);
    let begin = register(&town.folder);
    let mut load = Load::begin(&town.folder, LIGHT);
    progress(&mut town, &[old, helper], &load, 0, 500);
    load.hold();
    let new = town.join_with(second, "storage", &[ZONE, "middle"]);
    alone(&town, &[old, helper, new]);
    let excluded = place(town.members[helper].port);
    town.console(&format!("exclude FORCE no_wait {excluded}"));
    load.release();
    std::thread::sleep(Duration::from_secs(1));
    load.hold();
    let struck = match blow {
        Blow::Nothing => vec![],
        Blow::Destination => vec![new],
        Blow::Sources => vec![old, helper],
    };
    if !struck.is_empty() {
        town.strike(&struck);
        struck.iter().for_each(|member| town.resume(*member));
    }
    eventually(240, "the data taken from the excluded server", || {
        let answer = town.console(&format!("exclude FORCE {excluded}"));
        answer.contains("Successfully excluded").then_some(())
    });
    alone(&town, &[old, new]);
    quiet(&mut town, &[old, new], &load);
    let end = moment(&town.folder);
    let both = compared(&town, &[old, new], begin, end);
    println!(
        "{second:?} took the feeds of {first:?}, killed {blow:?}: {:?}",
        counted(&both)
    );
    await_disk(&town, new);
    town.strike(&[old, helper]);
    let left = compared(&town, &[new], begin, end);
    both.iter().zip(&left).for_each(|(both, left)| {
        let lost = first_difference(both, left);
        let counts = counted(&[both.clone(), left.clone()]);
        assert!(lost.is_none(), "{counts:?} {lost:?}");
    });
    println!(
        "{second:?} serves them while every other server is dead: {:?}",
        counted(&left)
    );
    [old, helper].iter().for_each(|member| town.resume(*member));
    load.finish();
}

#[test]
#[ignore = "needs CRUSTACEAN_REFERENCE_SERVER and CRUSTACEAN_REFERENCE_CONSOLE"]
fn change_feeds_move_to_a_native_server() {
    moved(Program::Original, Program::Native, Blow::Nothing);
}

#[test]
#[ignore = "needs CRUSTACEAN_REFERENCE_SERVER and CRUSTACEAN_REFERENCE_CONSOLE"]
fn change_feeds_move_away_from_a_native_server() {
    moved(Program::Native, Program::Original, Blow::Nothing);
}

#[test]
#[ignore = "needs CRUSTACEAN_REFERENCE_SERVER and CRUSTACEAN_REFERENCE_CONSOLE"]
fn a_native_server_killed_while_it_takes_feeds_keeps_them() {
    moved(Program::Original, Program::Native, Blow::Destination);
}

#[test]
#[ignore = "needs CRUSTACEAN_REFERENCE_SERVER and CRUSTACEAN_REFERENCE_CONSOLE"]
fn native_servers_killed_while_they_give_feeds_away_keep_them() {
    moved(Program::Native, Program::Original, Blow::Sources);
}
