use std::{cell::RefCell, rc::Rc};

use crate::cluster::{Change, Cluster, Paper, Record, Replica, for_each_seed};
use crustacean_core::{
    error::ErrorCode,
    tag::{Locality, Tag},
    version::Version,
};
use crustacean_log_cursor::{
    buffered::{BufferedCursor, Intake, PoppedData, Sources},
    cursor::Shared,
    network::{Eagerness, Emptiness, LogServer, Settings, SmallReplies, Transport},
    position::LogVersion,
    server::{Manner, ServerCursor, Stretch},
    transactions::{Locale, LogSystem, Parcel, Patience, TransactionLog, View},
};
use crustacean_runtime::fault::Fault;

const TAG: Tag = Tag::TRANSACTION_STATE;
const END: Version = Version(50);
const PRIMARY: Locality = Locality(1);
const SECONDARY: Locality = Locality(2);
const PATIENCE: Patience = Patience {
    first: 1.0,
    later: 5.0,
};

struct Mirrors {
    cluster: Cluster,
    settings: Rc<Settings>,
    primary: Replica,
    secondary: Replica,
    elsewhere: Replica,
    views: Rc<RefCell<Vec<View>>>,
}

impl Mirrors {
    fn of(cluster: &Cluster, history: &[Record]) -> Self {
        let mirror = || Replica::new(cluster, history.to_vec());
        Self {
            cluster: cluster.clone(),
            settings: Rc::new(Settings {
                transport: Transport::Requests,
                parallel_requests: 3,
                tracker_expiration: 600.0,
                reset_interval: 300.0,
                longest_latency: 5.0,
                full_reply_bytes: 1000,
                small_replies: SmallReplies::Ignored,
                stats_interval: 10.0,
                slow_replies: 2.0,
                slow_ratio: 0.5,
                outstanding_messages: 100,
                gathering_delay: 0.05,
                prefetched_epochs: 10,
            }),
            primary: mirror(),
            secondary: mirror(),
            elsewhere: mirror(),
            views: Rc::default(),
        }
    }

    fn all(&self) -> [&Replica; 3] {
        [&self.primary, &self.secondary, &self.elsewhere]
    }
}

impl LogSystem for Mirrors {
    type Page = Paper;
    type Signal = Change;

    fn end(&self) -> Result<Version, Fault> {
        Ok(END)
    }

    fn peek(&self, view: View) -> Result<Shared<Paper>, Fault> {
        self.views.borrow_mut().push(view);
        let server = match view.locality {
            PRIMARY => &self.primary,
            SECONDARY => &self.secondary,
            _ => &self.elsewhere,
        };
        let stretch = Stretch {
            tag: TAG,
            begin: view.begin,
            end: END,
        };
        let manner = Manner {
            emptiness: Emptiness::Awaited,
            eagerness: Eagerness::OnDemand,
        };
        let cursor = ServerCursor::new(
            self.cluster.clone(),
            server.clone(),
            self.settings.clone(),
            stretch,
            manner,
        );
        let intake = Intake {
            span: view.begin..END,
            sources: Sources::Overlapping,
            popped_data: view.popped_data,
        };
        Ok(BufferedCursor::over_cursors(
            self.cluster.clone(),
            self.settings.clone(),
            vec![cursor],
            intake,
        ))
    }

    fn locale(&self) -> Option<Locale> {
        Some(Locale {
            primary: PRIMARY,
            secondary: SECONDARY,
            known_committed: Version(10),
        })
    }

    fn next_locale_change(&self) -> Option<Change> {
        Some(self.primary.next_change())
    }
}

fn write_history(cluster: &Cluster) -> Vec<Record> {
    let dice = &cluster.dice;
    (1..END.0)
        .filter(|_| dice.one_in(2))
        .flat_map(|version| {
            (1..=1 + dice.below(3) as u32).map(move |sub| LogVersion {
                version: Version(version),
                sub,
            })
        })
        .map(|version| Record {
            version,
            tags: vec![TAG],
            body: (0..dice.below(30)).map(|_| dice.roll() as u8).collect(),
        })
        .collect()
}

fn contents_from(history: &[Record], start: Version) -> Vec<u8> {
    history
        .iter()
        .filter(|record| record.version.version >= start)
        .flat_map(|record| record.body.clone())
        .collect()
}

struct Recovered {
    start: Version,
    contents: Vec<u8>,
    resets: usize,
}

async fn recover(
    cluster: Cluster,
    log: Rc<TransactionLog<Cluster, Mirrors>>,
    history: Vec<Record>,
) -> Result<Recovered, Fault> {
    let mut recovered = Recovered {
        start: log.next_read(),
        contents: Vec::new(),
        resets: 0,
    };
    let mut wanted = 1;
    let mut received = wanted;
    while received == wanted {
        wanted = cluster.dice.within(1..80);
        received = match log.clone().read_next(wanted).await {
            Ok(bytes) => {
                let expected = contents_from(&history, recovered.start);
                recovered.contents.extend(&bytes);
                let rest = &expected[recovered.contents.len()..];
                assert!(contents_from(&history, log.next_read()).ends_with(rest));
                bytes.len()
            }
            Err(fault) => {
                assert_eq!(fault.code, ErrorCode::DISK_ADAPTER_RESET);
                recovered = Recovered {
                    start: log.next_read(),
                    contents: Vec::new(),
                    resets: recovered.resets + 1,
                };
                wanted
            }
        };
    }
    Ok(recovered)
}

#[test]
fn recovery_reads_the_whole_log_from_whichever_mirror_answers() {
    for_each_seed(1..=1000, |seed| {
        let cluster = Cluster::seeded(seed);
        let history = write_history(&cluster);
        let mirrors = Mirrors::of(&cluster, &history);
        let answering = cluster.dice.within(0..3);
        let popped = Version(cluster.dice.below(20) as i64);
        mirrors
            .all()
            .iter()
            .enumerate()
            .for_each(|(index, mirror)| {
                mirror.pop(popped);
                match index == answering {
                    true => mirror.reach(END),
                    false => mirror.reach(Version(cluster.dice.below(END.0 as u64) as i64)),
                }
            });
        let start = Version(1 + cluster.dice.below(15) as i64);
        let log = TransactionLog::recovering(cluster.clone(), mirrors, start, PATIENCE, 64)
            .expect("the log system can be read");
        let retained: Vec<Record> = history
            .into_iter()
            .filter(|record| record.version.version >= popped)
            .collect();
        let recovered = cluster
            .run(recover(cluster.clone(), log, retained.clone()))
            .expect("recovery only meets resets");
        assert_eq!(
            recovered.contents,
            contents_from(&retained, recovered.start)
        );
        assert!(recovered.start >= start);
        assert!(recovered.resets <= 3);
    });
}

#[test]
fn a_fresh_log_has_nothing_to_recover() {
    let cluster = Cluster::seeded(1);
    let log: Rc<TransactionLog<Cluster, Mirrors>> =
        TransactionLog::fresh(cluster.clone(), Version(1), PATIENCE, 64);
    let bytes = cluster.run(log.clone().read_next(100));
    assert_eq!(bytes, Ok(Vec::new()));
    assert_eq!(log.next_read(), Version(1));
}

#[test]
fn pushed_data_leaves_in_full_blocks() {
    for_each_seed(1..=200, |seed| {
        let cluster = Cluster::seeded(seed);
        let size = cluster.dice.within(1..40);
        let log: Rc<TransactionLog<Cluster, Mirrors>> =
            TransactionLog::fresh(cluster.clone(), Version(1), PATIENCE, size);
        let mut pushed = Vec::new();
        (0..cluster.dice.below(20)).for_each(|_| {
            let contents: Vec<u8> = (0..cluster.dice.below(90))
                .map(|_| cluster.dice.roll() as u8)
                .collect();
            log.push(&contents);
            pushed.extend(contents);
        });
        log.pop(Version(7));
        log.pop(Version(3));
        let parcel = log.dispatch();
        let blocks: Vec<Vec<u8>> = pushed.chunks(size).map(<[u8]>::to_vec).collect();
        assert_eq!(
            parcel,
            Parcel {
                blocks,
                popped: Version(7)
            }
        );
        assert!(log.dispatch().blocks.is_empty());
    });
}

#[test]
fn popped_data_is_only_discarded_before_anything_was_read() {
    let cluster = Cluster::seeded(5);
    let history = vec![Record {
        version: LogVersion {
            version: Version(3),
            sub: 1,
        },
        tags: vec![TAG],
        body: vec![9; 10],
    }];
    let mirrors = Mirrors::of(&cluster, &history);
    let views = mirrors.views.clone();
    let mirror = mirrors.primary.clone();
    cluster.after(3.0, move || mirror.reach(Version(10)));
    let mirror = mirrors.elsewhere.clone();
    cluster.after(12.0, move || mirror.reach(END));
    let log = TransactionLog::recovering(cluster.clone(), mirrors, Version(1), PATIENCE, 64)
        .expect("the log system can be read");
    let recovered = cluster.run(recover(cluster.clone(), log, history));
    assert_eq!(
        recovered.map(|recovered| recovered.contents),
        Ok(vec![9; 10])
    );
    let is_kept = |view: &View| view.popped_data == PoppedData::Kept;
    let views = views.borrow();
    assert!(!is_kept(&views[0]));
    assert!(
        views
            .iter()
            .all(|view| is_kept(view) == (view.begin >= Version(3)))
    );
    assert!(views.iter().any(is_kept));
}

#[test]
fn a_moved_primary_is_followed_before_and_during_a_read() {
    [0.0, 0.5].into_iter().for_each(|due| {
        let cluster = Cluster::seeded(5);
        let mirrors = Mirrors::of(&cluster, &[]);
        let (views, primary) = (mirrors.views.clone(), mirrors.primary.clone());
        let patience = Patience {
            first: 100.0,
            later: 100.0,
        };
        let log = TransactionLog::recovering(cluster.clone(), mirrors, Version(1), patience, 64)
            .expect("the log system can be read");
        let moved = primary.clone();
        match due > 0.0 {
            true => cluster.after(due, move || moved.announce()),
            false => moved.announce(),
        }
        cluster.after(0.9, move || primary.reach(END));
        let recovered = cluster.run(recover(cluster.clone(), log, Vec::new()));
        assert_eq!(recovered.map(|recovered| recovered.resets), Ok(1));
        let localities: Vec<Locality> = views.borrow().iter().map(|view| view.locality).collect();
        assert_eq!(localities, [PRIMARY, PRIMARY, PRIMARY]);
    });
}
