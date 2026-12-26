use bytes::Bytes;
use crustacean_backup::{
    database::{Privilege, Rows, Selection, Transaction},
    uid::Uid,
};
use crustacean_core::{error::ErrorCode, key::KeyRange, protocol::Direction};
use crustacean_runtime::{fault::Fault, host::Host, priority::Priority};
use crustacean_shard_movement::keyspace::{SERVER_LIST, all_under};

use crate::{
    commands::{
        attempts::{MOST_ROWS, attempt},
        locations::{Limits, count, read_pieces},
    },
    desk::{AuditKind, AuditOrder, AuditPhase, AuditRecord, Desk, Verdict},
    text::printable_range,
};

const RECORDS: &[u8] = b"\xff/audits/";
const RANGES: &[u8] = b"\xff/auditRanges/";
const SERVERS: &[u8] = b"\xff/auditServers/";
const LAST_KEY: &[u8] = b"\xff\xff";
const MOST_RETRIES: usize = 30;
const PATIENCE: f64 = 0.5;
const ANY_ENGINE: i32 = 8;
const READER: &[Privilege] = &[
    Privilege::FirstInLine,
    Privilege::ReadSystemKeys,
    Privilege::LockAware,
];

#[derive(Clone, Debug, PartialEq, Eq)]
struct Stretch {
    range: KeyRange,
    phase: AuditPhase,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Reach {
    Whole,
    Cut,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Progress {
    stretches: Vec<Stretch>,
    reach: Reach,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Standing {
    Ongoing,
    Complete,
    Mistaken,
    Unknown,
}

impl Progress {
    fn standing(&self) -> Standing {
        let settled = self
            .stretches
            .iter()
            .find_map(|stretch| match stretch.phase {
                AuditPhase::UNEXAMINED => Some(Standing::Ongoing),
                AuditPhase::ERROR => Some(Standing::Mistaken),
                _ => None,
            });
        settled.unwrap_or(match self.reach {
            Reach::Whole => Standing::Complete,
            Reach::Cut => Standing::Unknown,
        })
    }

    fn lines(&self) -> Vec<String> {
        let line = |stretch: &Stretch| {
            let name = match stretch.phase {
                AuditPhase::UNEXAMINED => Some("Ongoing"),
                AuditPhase::ERROR => Some("Error  "),
                _ => None,
            };
            name.map(|name| format!("( {name} ) {}\n", printable_range(&stretch.range)))
        };
        let examined = |stretch: &&Stretch| stretch.phase != AuditPhase::UNEXAMINED;
        let ending = match self.reach {
            Reach::Whole => format!(
                "Finished range count: {}\n",
                self.stretches.iter().filter(examined).count()
            ),
            Reach::Cut => "Imcomplete check\n".into(),
        };
        let lines = self.stretches.iter().filter_map(line);
        lines.chain([ending]).collect()
    }
}

fn kind(word: &[u8]) -> Option<AuditKind> {
    match word {
        b"ha" => Some(AuditKind::Regions),
        b"replica" => Some(AuditKind::Replicas),
        b"locationmetadata" => Some(AuditKind::Locations),
        b"ssshard" => Some(AuditKind::Servers),
        _ => None,
    }
}

fn phase(word: &[u8]) -> Option<AuditPhase> {
    match &word.to_ascii_lowercase()[..] {
        b"running" => Some(AuditPhase::RUNNING),
        b"complete" => Some(AuditPhase::COMPLETE),
        b"failed" => Some(AuditPhase::FAILED),
        b"error" => Some(AuditPhase::ERROR),
        _ => None,
    }
}

fn engine(word: &[u8]) -> Result<Option<i32>, Fault> {
    match word {
        b"ssd-2" | b"ssd" => Ok(Some(2)),
        b"ssd-rocksdb-v1" => Ok(Some(5)),
        b"ssd-sharded-rocksdb" => Ok(Some(6)),
        b"ssd-1"
        | b"redwood"
        | b"ssd-redwood-1"
        | b"ssd-redwood-1-experimental"
        | b"memory"
        | b"memory-radixtree-beta"
        | b"none" => Ok(None),
        _ => Err(Fault::genuine(ErrorCode::UNKNOWN_STORAGE_ENGINE)),
    }
}

fn chosen_engine(kind: AuditKind, words: &[Bytes]) -> Result<Option<i32>, Fault> {
    match (kind, words) {
        (AuditKind::Regions | AuditKind::Replicas, [name]) => engine(name),
        _ => Ok(Some(ANY_ENGINE)),
    }
}

fn id(word: &[u8]) -> Result<Uid, Fault> {
    Uid::parse(word).ok_or_else(|| Fault::violated("an id has 32 digits"))
}

fn under(space: &[u8], kind: AuditKind) -> Bytes {
    [space, &[kind as u8], b"/"].concat().into()
}

fn place(space: &[u8], kind: AuditKind, id: Uid) -> Bytes {
    [&under(space, kind)[..], &id.0[0].to_be_bytes()]
        .concat()
        .into()
}

fn progress_under(space: &[u8], kind: AuditKind, ids: &[Uid]) -> Bytes {
    let ids = ids.iter().flat_map(|id| {
        let first = id.0[0].to_be_bytes();
        first.into_iter().chain(*b"/")
    });
    let whole = under(space, kind).into_iter().chain(ids);
    whole.collect()
}

fn wanted_range(words: &[Bytes]) -> Option<KeyRange> {
    let last = Bytes::from_static(LAST_KEY);
    let (begin, end) = match words {
        [begin] => Some((begin.clone(), last.clone())),
        [begin, end] | [begin, end, _] => Some((begin.clone(), end.clone())),
        _ => None,
    }?;
    (end <= last && begin < end)
        .then(|| KeyRange::new(begin, end).ok())
        .flatten()
}

fn order(words: &[Bytes]) -> Result<Option<AuditOrder>, Fault> {
    match words {
        [first, rest @ ..] if first == "cancel" => match rest {
            [name, id_word] => kind(name)
                .map(|kind| Ok(AuditOrder::Cancel(kind, id(id_word)?)))
                .transpose(),
            _ => Ok(None),
        },
        [name, rest @ ..] => {
            let wanted = kind(name).zip(wanted_range(rest));
            let engines = rest.get(2..).unwrap_or_default();
            let order = wanted.map(|(kind, range)| {
                let engine = chosen_engine(kind, engines)?;
                Ok(engine.map(|engine| AuditOrder::Start(kind, range, engine)))
            });
            order.transpose().map(Option::flatten)
        }
        [] => Ok(None),
    }
}

pub async fn run(desk: &impl Desk, words: &[Bytes]) -> Result<Verdict, Fault> {
    match order(&words[1..])? {
        None => Ok(Verdict::Misused),
        Some(order) => {
            let deed = match order {
                AuditOrder::Start(..) => "Started",
                AuditOrder::Cancel(..) => "Cancelled",
            };
            let id = desk.audit(&order).await?;
            match id == Uid::default() {
                true => Ok(Verdict::Failed),
                false => {
                    desk.tell(&format!("{deed} audit: {id}\n"));
                    Ok(Verdict::Done)
                }
            }
        }
    }
}

async fn find(desk: &impl Desk, kind: AuditKind, id: Uid) -> Result<AuditRecord, Fault> {
    let key = place(RECORDS, kind, id);
    let stored = attempt(desk, READER, async |transaction| {
        transaction.get(&key).await
    });
    let stored = stored.await?;
    desk.audit_record(&stored.ok_or(Fault::genuine(ErrorCode::KEY_NOT_FOUND))?)
}

struct Search {
    kind: AuditKind,
    most: i32,
    phase: Option<AuditPhase>,
}

impl Search {
    async fn page(&self, desk: &impl Desk, range: &KeyRange) -> Result<Rows, Fault> {
        let selection = Selection {
            rows: Some(self.most),
            direction: Direction::Reverse,
            ..Selection::from(range)
        };
        attempt(desk, READER, async |transaction| {
            transaction.select(&selection).await
        })
        .await
    }

    async fn records(&self, desk: &impl Desk) -> Result<Vec<AuditRecord>, Fault> {
        let mut found = Vec::new();
        let is_enough = |found: &[AuditRecord]| found.len() as i64 == i64::from(self.most);
        let mut left = Some(KeyRange::starting_with(under(RECORDS, self.kind)));
        while let Some(range) = left.take().filter(|_| !is_enough(&found)) {
            let page = self.page(desk, &range).await?;
            left = match &page {
                Rows::Limited(rows) => rows.first().map(|row| range.until(&row.key)),
                Rows::Complete(_) => None,
            };
            let mut rows = page.every().into_iter();
            while let Some(row) = rows.next().filter(|_| !is_enough(&found)) {
                let record = desk.audit_record(&row.value)?;
                let is_wanted = self.phase.is_none_or(|phase| phase == record.phase);
                found.extend(is_wanted.then_some(record));
            }
        }
        Ok(found)
    }

    async fn show(&self, desk: &impl Desk) -> Result<Verdict, Fault> {
        let records = self.records(desk).await?;
        records
            .iter()
            .for_each(|record| desk.tell(&format!("Audit result is:\n{record}\n")));
        Ok(Verdict::Done)
    }
}

async fn read_stretches(
    desk: &impl Desk,
    prefix: &[u8],
    left: &KeyRange,
) -> Result<Vec<Stretch>, Fault> {
    let pieces = attempt(desk, READER, async |transaction| {
        read_pieces(transaction, prefix, left, Limits::CUTS).await
    });
    let stretches = pieces.await?.into_iter().map(|piece| {
        let phase = match piece.value.is_empty() {
            true => AuditPhase::UNEXAMINED,
            false => desk.audit_record(&piece.value)?.phase,
        };
        Ok(Stretch {
            range: piece.range,
            phase,
        })
    });
    stretches.collect()
}

async fn progress(desk: &impl Desk, prefix: &[u8], range: &KeyRange) -> Result<Progress, Fault> {
    let mut progress = Progress {
        stretches: Vec::new(),
        reach: Reach::Whole,
    };
    let mut left = range.clone();
    let mut retries = 0;
    while !left.is_empty() && progress.reach == Reach::Whole {
        match read_stretches(desk, prefix, &left).await {
            Ok(found) => {
                let reached = found.last().map(|stretch| stretch.range.end().clone());
                let reached =
                    reached.ok_or_else(|| Fault::violated("a range has at least one part"))?;
                left = left.since(&reached);
                progress.stretches.extend(found);
            }
            Err(fault) if fault == Fault::CANCELLED => Err(fault)?,
            Err(_) if retries > MOST_RETRIES => progress.reach = Reach::Cut,
            Err(_) => {
                desk.host().pause(PATIENCE, Priority::DEFAULT_DELAY).await?;
                retries += 1;
            }
        }
    }
    Ok(progress)
}

async fn show_servers(desk: &impl Desk, record: &AuditRecord) -> Result<(), Fault> {
    let everything =
        KeyRange::new(Bytes::new(), Bytes::from_static(LAST_KEY)).map_err(Fault::genuine)?;
    let listings = attempt(
        desk,
        &[Privilege::ReadSystemKeys, Privilege::LockAware],
        async |transaction| {
            let rows = transaction.scan(&all_under(SERVER_LIST), MOST_ROWS).await?;
            rows.complete()
        },
    );
    let mut standings = Vec::new();
    let mut twins = 0;
    for listing in listings.await? {
        match desk.partner(&listing.value)? {
            Some(_) => twins += 1,
            None => {
                let server = desk.store_id(&listing.value)?;
                let prefix = progress_under(SERVERS, record.kind, &[record.id, server]);
                let standing = progress(desk, &prefix, &everything).await?.standing();
                if standing == Standing::Unknown {
                    desk.tell(&format!("SS {server} partial progress fetched\n"));
                }
                standings.push(standing);
            }
        }
    }
    let count = |wanted| standings.iter().filter(|found| **found == wanted).count();
    desk.tell(&format!(
        "CompleteServers: {}\nOngoingServers: {}\nErrorServers: {}\nIgnoredTSSes: {twins}\n",
        count(Standing::Complete),
        count(Standing::Ongoing),
        count(Standing::Mistaken),
    ));
    Ok(())
}

async fn show_progress(desk: &impl Desk, record: &AuditRecord) -> Result<Verdict, Fault> {
    match (record.phase, record.kind) {
        (AuditPhase::RUNNING, AuditKind::Servers) => show_servers(desk, record).await?,
        (AuditPhase::RUNNING, _) => {
            let prefix = progress_under(RANGES, record.kind, &[record.id]);
            let progress = progress(desk, &prefix, &record.range).await?;
            progress.lines().iter().for_each(|line| desk.tell(line));
        }
        _ => desk.tell("Already complete\n"),
    }
    Ok(Verdict::Done)
}

fn most(word: Option<&Bytes>) -> Result<i32, Fault> {
    word.map_or(Ok(MOST_ROWS as i32), |word| count(word))
}

pub async fn status(desk: &impl Desk, words: &[Bytes]) -> Result<Verdict, Fault> {
    let subject = words
        .get(1)
        .filter(|_| words.len() <= 5)
        .and_then(|word| kind(word));
    match (subject, words.get(2..).unwrap_or_default()) {
        (Some(kind), [command, word]) if command == "id" => {
            let record = find(desk, kind, id(word)?).await?;
            desk.tell(&format!("Audit result is:\n{record}"));
            Ok(Verdict::Done)
        }
        (Some(kind), [command, word]) if command == "progress" => {
            let record = find(desk, kind, id(word)?).await?;
            show_progress(desk, &record).await
        }
        (Some(kind), [command, rest @ ..]) if command == "recent" => {
            let most = most(rest.first().filter(|_| rest.len() == 1))?;
            let phase = None;
            Search { kind, most, phase }.show(desk).await
        }
        (Some(kind), [command, name, rest @ ..]) if command == "phase" => match phase(name) {
            None => Ok(Verdict::Misused),
            phase => {
                let most = most(rest.first())?;
                Search { kind, most, phase }.show(desk).await
            }
        },
        _ => Ok(Verdict::Misused),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn words(line: &'static str) -> Vec<Bytes> {
        line.split(' ').map(Bytes::from).collect()
    }

    fn stretch(begin: &'static str, end: &'static str, phase: AuditPhase) -> Stretch {
        Stretch {
            range: KeyRange::new(begin.into(), end.into()).expect("an ordered range"),
            phase,
        }
    }

    #[test]
    fn an_order_names_its_range_and_engine() {
        let rest = KeyRange::new("a".into(), Bytes::from_static(LAST_KEY)).expect("a range");
        let part = KeyRange::new("a".into(), "b".into()).expect("a range");
        let start = |kind, range, engine| Ok(Some(AuditOrder::Start(kind, range, engine)));
        assert_eq!(order(&words("ha a")), start(AuditKind::Regions, rest, 8));
        assert_eq!(
            order(&words("replica a b ssd")),
            start(AuditKind::Replicas, part.clone(), 2)
        );
        assert_eq!(
            order(&words("ssshard a b nonsense")),
            start(AuditKind::Servers, part, 8)
        );
    }

    #[test]
    fn a_wrong_order_is_refused() {
        let refused = [
            "nonsense",
            "ha",
            "ha b a",
            "ha a a",
            "ha a b memory",
            "ha a b ssd c",
            "cancel ha",
        ];
        refused
            .iter()
            .for_each(|line| assert_eq!(order(&words(line)), Ok(None), "{line}"));
        let unknown = Fault::genuine(ErrorCode::UNKNOWN_STORAGE_ENGINE);
        assert_eq!(order(&words("ha a b nonsense")), Err(unknown));
    }

    #[test]
    fn progress_lists_what_is_open_or_wrong() {
        let progress = Progress {
            stretches: vec![
                stretch("a", "b", AuditPhase::COMPLETE),
                stretch("b", "c", AuditPhase::ERROR),
                stretch("c", "d", AuditPhase::UNEXAMINED),
            ],
            reach: Reach::Whole,
        };
        assert_eq!(
            progress.lines(),
            [
                "( Error   ) b - c\n",
                "( Ongoing ) c - d\n",
                "Finished range count: 2\n"
            ]
        );
        assert_eq!(progress.standing(), Standing::Mistaken);
        let cut = Progress {
            stretches: Vec::new(),
            reach: Reach::Cut,
        };
        assert_eq!(cut.standing(), Standing::Unknown);
    }
}
