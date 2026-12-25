use std::{ops::Range, rc::Rc};

use crate::cluster::{Cluster, Paper, Record, Replica, for_each_seed};
use crustacean_core::{
    tag::{Locality, Tag},
    version::Version,
};
use crustacean_log_cursor::{
    buffered::{BufferedCursor, Intake, PoppedData, Sources},
    cursor::{Cursor, Shared},
    epochs::{Epoch, EpochCursor},
    message::{Message, Opening, Page, Scroll},
    network::{Eagerness, Emptiness, Settings, SmallReplies, Transport},
    position::{LogVersion, Position},
    replicas::{Arrangement, Fleet, Policy, ReplicaCursor, Team},
    server::{Manner, ServerCursor, Stretch},
};
use crustacean_runtime::{fault::Fault, priority::Priority};
use futures::FutureExt;

const HOME: Tag = Tag {
    locality: Locality(0),
    id: 7,
};
const NEIGHBOUR: Tag = Tag {
    locality: Locality(0),
    id: 8,
};
const END: Version = Version(60);

fn settings(cluster: &Cluster) -> Rc<Settings> {
    let dice = &cluster.dice;
    Rc::new(Settings {
        transport: match dice.below(2) {
            0 => Transport::Requests,
            _ => Transport::Streams,
        },
        parallel_requests: dice.within(1..5),
        tracker_expiration: 600.0,
        reset_interval: 0.5,
        longest_latency: 0.1,
        full_reply_bytes: 64,
        small_replies: match dice.below(2) {
            0 => SmallReplies::Ignored,
            _ => SmallReplies::Counted,
        },
        stats_interval: 1.0,
        slow_replies: 1.0,
        slow_ratio: 0.5,
        outstanding_messages: dice.within(1..40),
        gathering_delay: 0.05,
        prefetched_epochs: dice.within(0..4),
    })
}

fn eagerness(cluster: &Cluster) -> Eagerness {
    match cluster.dice.below(2) {
        0 => Eagerness::OnDemand,
        _ => Eagerness::Parallel,
    }
}

fn stretch(span: Range<Version>) -> Stretch {
    Stretch {
        tag: HOME,
        begin: span.start,
        end: span.end,
    }
}

struct Zones {
    zone_of: Vec<usize>,
    replication: usize,
}

impl Policy for Zones {
    fn is_satisfied_by(&self, servers: &[usize]) -> bool {
        let mut zones: Vec<usize> = servers.iter().map(|server| self.zone_of[*server]).collect();
        zones.sort_unstable();
        zones.dedup();
        zones.len() >= self.replication
    }
}

fn write_history(cluster: &Cluster) -> Vec<Record> {
    let dice = &cluster.dice;
    (1..END.0)
        .filter(|_| dice.one_in(2))
        .flat_map(|version| {
            (1..=dice.below(4) as u32).map(move |sub| LogVersion {
                version: Version(version),
                sub,
            })
        })
        .map(|version| Record {
            version,
            tags: match dice.below(4) {
                0 => vec![NEIGHBOUR],
                1 => vec![NEIGHBOUR, HOME],
                _ => vec![HOME],
            },
            body: (0..dice.below(20)).map(|_| dice.roll() as u8).collect(),
        })
        .collect()
}

struct Squad {
    replicas: Vec<Replica>,
    policy: Rc<Zones>,
}

impl Squad {
    fn recruit(cluster: &Cluster, history: &[Record]) -> Self {
        let dice = &cluster.dice;
        let replication = dice.within(1..4);
        let count = dice.within(replication..6);
        let zones = dice.within(replication..count + 1);
        let zone_of: Vec<usize> = (0..count).map(|server| server % zones).collect();
        let policy = Rc::new(Zones {
            zone_of,
            replication,
        });
        let mut records = vec![Vec::new(); count];
        history.iter().for_each(|record| {
            let mut holders = vec![0];
            while !policy.is_satisfied_by(&holders) {
                holders.push(dice.within(0..count));
            }
            holders.sort_unstable();
            holders.dedup();
            holders
                .into_iter()
                .for_each(|holder| records[holder].push(record.clone()));
        });
        let replicas = records
            .into_iter()
            .map(|records| Replica::new(cluster, records))
            .collect();
        Self { replicas, policy }
    }

    fn read_quorum(&self) -> usize {
        self.replicas.len() + 1 - self.policy.replication
    }

    fn team(&self) -> Team<Replica> {
        Team {
            servers: self.replicas.clone(),
            read_quorum: self.read_quorum(),
            replication: self.policy.replication,
            policy: Some(self.policy.clone()),
        }
    }

    fn complete(&self) {
        self.replicas.iter().for_each(|replica| replica.reach(END));
    }

    fn grow(&self, cluster: &Cluster) {
        self.replicas.iter().for_each(|replica| {
            let mut due = 0.0;
            (1..=END.0).for_each(|version| {
                due += cluster.dice.fraction() / 4.0;
                let replica = replica.clone();
                cluster.after(due, move || replica.reach(Version(version)));
            });
        });
    }

    fn lag(&self, cluster: &Cluster) {
        let laggards = cluster.dice.within(0..self.policy.replication);
        let start = cluster.dice.within(0..self.replicas.len());
        let count = self.replicas.len();
        self.replicas
            .iter()
            .enumerate()
            .for_each(|(index, replica)| {
                let distance = (index + count - start) % count;
                let reached = match distance < laggards {
                    true => Version(cluster.dice.below(END.0 as u64) as i64),
                    false => END,
                };
                replica.reach(reached);
            });
    }

    fn disturb(&self, cluster: &Cluster) {
        (0..cluster.dice.within(0..12)).for_each(|_| {
            let replica = self.replicas[cluster.dice.within(0..self.replicas.len())].clone();
            let start = cluster.dice.fraction() * 8.0;
            let (healed, length) = (replica.clone(), 0.01 + cluster.dice.fraction());
            match cluster.dice.below(3) {
                0 => cluster.after(start, move || replica.restart()),
                1 => {
                    cluster.after(start, move || replica.fail());
                    cluster.after(start + length, move || healed.recover());
                }
                _ => {
                    replica.vanish();
                    cluster.after(length, move || healed.restart());
                }
            }
        });
    }

    fn pop_some(&self, cluster: &Cluster) {
        self.replicas
            .iter()
            .filter(|_| cluster.dice.one_in(3))
            .for_each(|replica| {
                let popped = Version(cluster.dice.below(20) as i64);
                replica.pop(popped);
            });
    }
}

fn taken(message: &Message<Paper>, version: LogVersion) -> Record {
    Record {
        version,
        tags: message.tags().collect(),
        body: message.body().to_vec(),
    }
}

fn drain(cursor: &dyn Cursor<Paper>) -> Vec<Record> {
    std::iter::from_fn(|| {
        let message = cursor.message()?;
        let record = taken(&message, cursor.position().version());
        cursor.advance();
        Some(record)
    })
    .collect()
}

#[derive(Clone, Copy)]
enum Cloning {
    Supported,
    Unsupported,
}

struct Reading {
    expected: Vec<Record>,
    delivered: Vec<Record>,
}

impl Reading {
    fn of(history: &[Record], span: Range<Version>) -> Self {
        Self {
            expected: history
                .iter()
                .filter(|record| record.tags.contains(&HOME))
                .filter(|record| span.contains(&record.version.version))
                .cloned()
                .collect(),
            delivered: Vec::new(),
        }
    }

    fn verify(&self, upcoming: &[Record], position: Position, popped: Version) {
        let delivered: Vec<Record> = [self.delivered.as_slice(), upcoming].concat();
        assert!(
            delivered.is_sorted_by_key(|record| record.version),
            "messages arrive in order"
        );
        let relevant = |records: &[Record]| -> Vec<Record> {
            records
                .iter()
                .filter(|record| record.version.version >= popped)
                .cloned()
                .collect()
        };
        let mut covered = relevant(&self.expected);
        covered.retain(|record| record.version < position.version());
        assert_eq!(relevant(&delivered), covered);
        assert!(
            delivered
                .iter()
                .all(|record| self.expected.contains(record))
        );
    }

    fn preview(&self, cursor: &dyn Cursor<Paper>) {
        let copy = cursor.snapshot();
        assert!(copy.position().version() >= cursor.position().version());
        let upcoming = drain(&*copy);
        self.verify(
            &upcoming,
            copy.position(),
            copy.popped().max(cursor.popped()),
        );
    }

    async fn follow(
        mut self,
        cluster: Cluster,
        cursor: Shared<Paper>,
        cloning: Cloning,
        end: Version,
    ) -> Result<usize, Fault> {
        while cursor.position().version().version < end {
            cursor.more(Priority::TLOG_PEEK_REPLY).await?;
            match cloning {
                Cloning::Supported if cluster.dice.one_in(3) => self.preview(&*cursor),
                Cloning::Supported | Cloning::Unsupported => {}
            }
            self.delivered.extend(drain(&*cursor));
            self.verify(&[], cursor.position(), cursor.popped());
        }
        Ok(self.delivered.len())
    }
}

fn read(
    cluster: &Cluster,
    history: &[Record],
    cursor: Shared<Paper>,
    span: Range<Version>,
    cloning: Cloning,
) {
    let reading = Reading::of(history, span.clone());
    let following = reading.follow(cluster.clone(), cursor, cloning, span.end);
    cluster
        .run(following)
        .expect("cursors recover from every fault");
}

#[test]
fn one_server_delivers_its_whole_log() {
    for_each_seed(1..=2000, |seed| {
        let cluster = Cluster::seeded(seed);
        let history = write_history(&cluster);
        let replica = Replica::new(&cluster, history.clone());
        let squad = Squad {
            replicas: vec![replica.clone()],
            policy: Rc::new(Zones {
                zone_of: vec![0],
                replication: 1,
            }),
        };
        squad.grow(&cluster);
        squad.disturb(&cluster);
        squad.pop_some(&cluster);
        let manner = Manner {
            emptiness: Emptiness::Awaited,
            eagerness: eagerness(&cluster),
        };
        let begin = Version(cluster.dice.below(30) as i64);
        let span = begin..END;
        let cursor = ServerCursor::new(
            cluster.clone(),
            replica,
            settings(&cluster),
            stretch(span.clone()),
            manner,
        );
        read(&cluster, &history, cursor, span, Cloning::Supported);
    });
}

#[test]
fn a_quorum_delivers_every_message_while_servers_come_and_go() {
    for_each_seed(1..=2000, |seed| {
        let cluster = Cluster::seeded(seed);
        let history = write_history(&cluster);
        let squad = Squad::recruit(&cluster, &history);
        squad.grow(&cluster);
        squad.disturb(&cluster);
        squad.pop_some(&cluster);
        let fleet = Fleet {
            teams: vec![Team {
                policy: cluster
                    .dice
                    .one_in(2)
                    .then(|| -> Rc<dyn Policy> { squad.policy.clone() }),
                ..squad.team()
            }],
            home: 0,
            favourite: None,
            arrangement: Arrangement::Flat,
        };
        let span = Version(1)..END;
        let cursor = ReplicaCursor::open(
            cluster.clone(),
            &settings(&cluster),
            fleet,
            stretch(span.clone()),
            eagerness(&cluster),
        );
        read(&cluster, &history, cursor, span, Cloning::Supported);
    });
}

#[test]
fn others_fill_in_for_a_favourite_that_ends_early() {
    for_each_seed(1..=2000, |seed| {
        let cluster = Cluster::seeded(seed);
        let history = write_history(&cluster);
        let squad = Squad::recruit(&cluster, &history);
        squad.lag(&cluster);
        squad.pop_some(&cluster);
        let fleet = Fleet {
            teams: vec![squad.team()],
            home: 0,
            favourite: Some(0),
            arrangement: match cluster.dice.below(2) {
                0 => Arrangement::Flat,
                _ => Arrangement::Layered,
            },
        };
        let span = Version(1)..END;
        let cursor = ReplicaCursor::open(
            cluster.clone(),
            &settings(&cluster),
            fleet,
            stretch(span.clone()),
            eagerness(&cluster),
        );
        read(&cluster, &history, cursor, span, Cloning::Supported);
    });
}

#[test]
fn another_group_takes_over_when_the_home_group_is_lost() {
    for_each_seed(1..=2000, |seed| {
        let cluster = Cluster::seeded(seed);
        let history = write_history(&cluster);
        let (near, far) = (
            Squad::recruit(&cluster, &history),
            Squad::recruit(&cluster, &history),
        );
        near.complete();
        far.complete();
        let lost: Vec<Replica> = near.replicas.clone();
        let start = cluster.dice.fraction() * 2.0;
        cluster.after(start, move || lost.iter().for_each(Replica::fail));
        let fleet = Fleet {
            teams: vec![far.team(), near.team()],
            home: 1,
            favourite: Some(0),
            arrangement: Arrangement::Layered,
        };
        let span = Version(1)..END;
        let cursor = ReplicaCursor::open(
            cluster.clone(),
            &settings(&cluster),
            fleet,
            stretch(span.clone()),
            eagerness(&cluster),
        );
        read(&cluster, &history, cursor, span, Cloning::Supported);
    });
}

#[test]
fn epochs_are_read_from_the_earliest_to_the_latest() {
    for_each_seed(1..=1000, |seed| {
        let cluster = Cluster::seeded(seed);
        let history = write_history(&cluster);
        let settings = settings(&cluster);
        let bounds = [Version(1), Version(20), Version(41), END];
        let mut cursors: Vec<Shared<Paper>> = bounds
            .windows(2)
            .map(|bounds| -> Shared<Paper> {
                let squad = Squad::recruit(&cluster, &history);
                squad.complete();
                let fleet = Fleet {
                    teams: vec![squad.team()],
                    home: 0,
                    favourite: cluster.dice.one_in(2).then_some(0),
                    arrangement: Arrangement::Layered,
                };
                ReplicaCursor::open(
                    cluster.clone(),
                    &settings,
                    fleet,
                    stretch(bounds[0]..bounds[1]),
                    eagerness(&cluster),
                )
            })
            .collect();
        let latest = cursors.pop().expect("there are several epochs");
        let earlier = cursors
            .into_iter()
            .zip(&bounds[1..])
            .map(|(cursor, end)| Epoch {
                cursor,
                end: LogVersion::start_of(*end),
            })
            .rev()
            .collect();
        let cursor = EpochCursor::new(latest, earlier, settings.prefetched_epochs);
        let span = Version(1)..END;
        read(&cluster, &history, cursor, span, Cloning::Supported);
    });
}

#[test]
fn a_buffer_interleaves_logs_that_share_no_message() {
    for_each_seed(1..=1000, |seed| {
        let cluster = Cluster::seeded(seed);
        let history = write_history(&cluster);
        let count = cluster.dice.within(1..5);
        let mut parts = vec![Vec::new(); count];
        history.iter().for_each(|record| {
            parts[cluster.dice.within(0..count)].push(record.clone());
        });
        let replicas: Vec<Replica> = parts
            .into_iter()
            .map(|records| Replica::new(&cluster, records))
            .collect();
        let squad = Squad {
            replicas: replicas.clone(),
            policy: Rc::new(Zones {
                zone_of: vec![0; count],
                replication: 1,
            }),
        };
        squad.grow(&cluster);
        squad.disturb(&cluster);
        let span = Version(1)..END;
        let cursor = BufferedCursor::over_servers(
            cluster.clone(),
            settings(&cluster),
            replicas,
            stretch(span.clone()),
            eagerness(&cluster),
        );
        read(&cluster, &history, cursor, span, Cloning::Unsupported);
    });
}

#[test]
fn a_buffer_drops_copies_and_popped_data() {
    for_each_seed(1..=1000, |seed| {
        let cluster = Cluster::seeded(seed);
        let history = write_history(&cluster);
        let settings = settings(&cluster);
        let squad = Squad::recruit(&cluster, &history);
        squad.grow(&cluster);
        squad.disturb(&cluster);
        let popped = Version(cluster.dice.below(20) as i64);
        squad
            .replicas
            .iter()
            .for_each(|replica| replica.pop(popped));
        let span = Version(1)..END;
        let manner = Manner {
            emptiness: Emptiness::Awaited,
            eagerness: eagerness(&cluster),
        };
        let cursors = squad
            .replicas
            .iter()
            .map(|replica| -> Shared<Paper> {
                ServerCursor::new(
                    cluster.clone(),
                    replica.clone(),
                    settings.clone(),
                    stretch(span.clone()),
                    manner,
                )
            })
            .collect();
        let intake = Intake {
            span: span.clone(),
            sources: Sources::Overlapping,
            popped_data: PoppedData::Discarded,
        };
        let cursor = BufferedCursor::over_cursors(cluster.clone(), settings, cursors, intake);
        let relevant: Vec<Record> = history
            .into_iter()
            .filter(|record| record.version.version >= popped)
            .collect();
        read(&cluster, &relevant, cursor, span, Cloning::Unsupported);
    });
}

#[test]
fn a_buffer_reunites_the_tags_of_a_split_message() {
    let cluster = Cluster::seeded(11);
    let version = LogVersion {
        version: Version(5),
        sub: 3,
    };
    let body = b"mutation".to_vec();
    let cursors = [NEIGHBOUR, HOME]
        .map(|tag| -> Shared<Paper> {
            let replica = Replica::new(
                &cluster,
                vec![Record {
                    version,
                    tags: vec![tag],
                    body: body.clone(),
                }],
            );
            replica.reach(END);
            ServerCursor::new(
                cluster.clone(),
                replica,
                settings(&cluster),
                Stretch {
                    tag,
                    begin: Version(1),
                    end: END,
                },
                Manner {
                    emptiness: Emptiness::Awaited,
                    eagerness: Eagerness::OnDemand,
                },
            )
        })
        .to_vec();
    let intake = Intake {
        span: Version(1)..END,
        sources: Sources::Split,
        popped_data: PoppedData::Kept,
    };
    let cursor = BufferedCursor::over_cursors(cluster.clone(), settings(&cluster), cursors, intake);
    let reader = cursor.clone();
    let messages = cluster
        .run(async move {
            let mut messages = Vec::new();
            while reader.position().version().version < END {
                reader.more(Priority::TLOG_PEEK_REPLY).await?;
                messages.extend(drain(&*reader));
            }
            Ok::<_, Fault>(messages)
        })
        .expect("nothing fails");
    let united = Record {
        version,
        tags: vec![NEIGHBOUR, HOME],
        body,
    };
    assert_eq!(messages, vec![united]);
}

#[test]
fn slow_replies_reset_the_connection() {
    let resets = std::sync::atomic::AtomicUsize::new(0);
    for_each_seed(1..=40, |seed| {
        let cluster = Cluster::seeded(seed);
        let history = write_history(&cluster);
        let replica = Replica::new(&cluster, history.clone());
        let growing = replica.clone();
        (1..=END.0).for_each(|version| {
            let growing = growing.clone();
            cluster.after(version as f64 / 2.0, move || {
                growing.reach(Version(version))
            });
        });
        let span = Version(1)..END;
        let settings = Rc::new(Settings {
            small_replies: SmallReplies::Counted,
            ..*settings(&cluster)
        });
        let manner = Manner {
            emptiness: Emptiness::Awaited,
            eagerness: Eagerness::Parallel,
        };
        let cursor = ServerCursor::new(
            cluster.clone(),
            replica,
            settings,
            stretch(span.clone()),
            manner,
        );
        read(&cluster, &history, cursor, span, Cloning::Supported);
        let count = cluster.notices(c"ConnectionResetSlowPeek").len();
        resets.fetch_add(count, std::sync::atomic::Ordering::Relaxed);
    });
    assert!(resets.into_inner() > 0);
}

#[test]
fn messages_keep_their_layout() {
    let record = Record {
        version: LogVersion {
            version: Version(9),
            sub: 4,
        },
        tags: vec![HOME, NEIGHBOUR],
        body: b"payload".to_vec(),
    };
    let mut scroll = Scroll::unrolled(Paper::printed(std::slice::from_ref(&record)));
    assert_eq!(scroll.open(), Opening::Version(record.version.version));
    let entry = scroll.next_entry();
    assert_eq!(entry.sub, 4);
    let message = Message::new(scroll.page().clone(), entry.frame);
    assert_eq!(taken(&message, record.version), record);
    let composed: Message<Paper> = Message::compose(4, &record.tags, &record.body);
    assert_eq!(composed.raw(), message.raw());
    assert_eq!(composed.page().bytes(), message.raw());
    assert_eq!(scroll.open(), Opening::Nothing);
}

#[test]
fn an_open_stream_to_a_vanished_server_fails_the_read() {
    let cluster = Cluster::seeded(9);
    let record = |version: i64| Record {
        version: LogVersion {
            version: Version(version),
            sub: 1,
        },
        tags: vec![HOME],
        body: vec![1; 5],
    };
    let replica = Replica::new(&cluster, vec![record(2), record(9)]);
    replica.reach(Version(5));
    let settings = Rc::new(Settings {
        transport: Transport::Streams,
        ..*settings(&cluster)
    });
    let manner = Manner {
        emptiness: Emptiness::Awaited,
        eagerness: Eagerness::OnDemand,
    };
    let cursor = ServerCursor::new(
        cluster.clone(),
        replica.clone(),
        settings,
        stretch(Version(1)..END),
        manner,
    );
    let first = cluster.run(cursor.more(Priority::TLOG_PEEK_REPLY));
    assert_eq!(first, Ok(()));
    assert_eq!(drain(&*cursor).len(), 1);
    replica.vanish();
    let second = cluster.run(cursor.more(Priority::TLOG_PEEK_REPLY));
    assert_eq!(second, Err(Fault::INTERNAL));
}

fn threefold_settings(cluster: &Cluster) -> Rc<Settings> {
    Rc::new(Settings {
        transport: Transport::Requests,
        parallel_requests: 3,
        ..*settings(cluster)
    })
}

fn threefold_cursor(cluster: &Cluster, replica: &Replica) -> Shared<Paper> {
    let manner = Manner {
        emptiness: Emptiness::Awaited,
        eagerness: Eagerness::Parallel,
    };
    ServerCursor::new(
        cluster.clone(),
        replica.clone(),
        threefold_settings(cluster),
        stretch(Version(1)..END),
        manner,
    )
}

#[test]
fn a_dropped_cursor_releases_its_oldest_request_last() {
    let cluster = Cluster::seeded(3);
    let replica = Replica::new(&cluster, Vec::new());
    let cursor = threefold_cursor(&cluster, &replica);
    drop(cursor.more(Priority::TLOG_COMMIT));
    assert!(cluster.released().is_empty());
    drop(cursor);
    assert_eq!(cluster.released(), [1, 2, 0]);
}

#[test]
fn a_read_that_is_still_awaited_keeps_the_oldest_request() {
    let cluster = Cluster::seeded(3);
    let replica = Replica::new(&cluster, Vec::new());
    let cursor = threefold_cursor(&cluster, &replica);
    let more = cursor.more(Priority::TLOG_COMMIT);
    drop(cursor);
    assert_eq!(cluster.released(), [1, 2]);
    drop(more);
    assert_eq!(cluster.released(), [1, 2, 0]);
}

fn await_second_reply(cluster: &Cluster, replica: &Replica) -> Shared<Paper> {
    replica.reach(Version(2));
    let cursor = threefold_cursor(cluster, replica);
    let first = cluster.run(cursor.more(Priority::TLOG_COMMIT));
    assert_eq!(first, Ok(()));
    assert_eq!(cluster.released(), [0]);
    cursor
}

#[test]
fn a_change_seen_at_once_releases_the_awaited_request_last() {
    let cluster = Cluster::seeded(3);
    let replica = Replica::new(&cluster, Vec::new());
    let cursor = await_second_reply(&cluster, &replica);
    replica.announce();
    let more = cursor.more(Priority::TLOG_COMMIT);
    assert_eq!(more.now_or_never(), None);
    assert_eq!(cluster.released(), [0, 2, 3, 1]);
}

#[test]
fn a_change_seen_after_waiting_releases_requests_in_their_order() {
    let cluster = Cluster::seeded(3);
    let replica = Replica::new(&cluster, Vec::new());
    let cursor = await_second_reply(&cluster, &replica);
    let more = cursor.more(Priority::TLOG_COMMIT);
    replica.announce();
    assert_eq!(more.now_or_never(), None);
    assert_eq!(cluster.released(), [0, 1, 2, 3]);
}

fn threefold_pair(cluster: &Cluster) -> Shared<Paper> {
    let replica = || Replica::new(cluster, Vec::new());
    let fleet = Fleet {
        teams: vec![Team {
            servers: vec![replica(), replica()],
            read_quorum: 1,
            replication: 2,
            policy: None,
        }],
        home: 0,
        favourite: None,
        arrangement: Arrangement::Flat,
    };
    ReplicaCursor::open(
        cluster.clone(),
        &threefold_settings(cluster),
        fleet,
        stretch(Version(1)..END),
        Eagerness::Parallel,
    )
}

#[test]
fn a_group_releases_its_last_server_first() {
    let cluster = Cluster::seeded(3);
    let cursor = threefold_pair(&cluster);
    drop(cursor.more(Priority::TLOG_COMMIT));
    drop(cursor);
    assert_eq!(cluster.released(), [4, 5, 3, 1, 2, 0]);
}

#[test]
fn an_awaited_read_of_a_group_keeps_the_oldest_request_of_each_server() {
    let cluster = Cluster::seeded(3);
    let cursor = threefold_pair(&cluster);
    let more = cursor.more(Priority::TLOG_COMMIT);
    drop(cursor);
    assert_eq!(cluster.released(), [4, 5, 1, 2]);
    drop(more);
    assert_eq!(cluster.released(), [4, 5, 1, 2, 0, 3]);
}
