use std::cell::{Cell, RefCell};

use bytes::Bytes;
use crustacean_backup::database::{Privilege, Rows, Transaction};
use crustacean_core::{error::ErrorCode, key::KeyRange};
use crustacean_options::amount::Seconds;
use crustacean_ratekeeper::{
    ledger::{
        AUTOMATION, Cause, MANUAL_COUNT, MOST_MANUAL, Origin, SIGNAL, THROTTLES, ThrottleKey,
        ThrottleValue,
    },
    limit::Urgency,
};
use crustacean_runtime::{
    event::{Event, Reporter, Severity},
    fault::Fault,
    host::Host,
};
use futures::future::{try_join, try_join_all};

use crate::{
    commands::attempts::{attempt, attempt_until},
    desk::{Desk, Verdict},
    number,
    text::{before_nul, printable},
};

const AUTOMATIC_THROTTLES: &[u8] = b"\xff\x02/throttledTags/tag/\x01";
const STAMP: &[u8] = b"XXXXXXXXXX\0\0\0\0";
const LONGEST_TAG: usize = 255;
const USUAL_TAGS: i32 = 100;
const PAGE: usize = 1000;
const HOUR: u64 = 3600;
const READER: &[Privilege] = &[Privilege::ReadSystemKeys];
const WRITER: &[Privilege] = &[Privilege::SystemKeys];
const LIST_USAGE: &str = "Usage: throttle list [throttled|recommended|all] [LIMIT]\n\n\
                          Lists tags that are currently throttled.\n\
                          The default LIMIT is 100 tags.\n";
const LIST_HEAD: &str = concat!(
    "Throttled tags:\n\n",
    "  Rate (txn/s) | Expiration (s) | Priority  | Type   | Reason     |Tag\n",
    " --------------+----------------+-----------+--------+------------+------\n",
);
const ON_USAGE: &str = "Usage: throttle on tag <TAG> [RATE] [DURATION] [PRIORITY]\n\n\
                        Enables throttling for transactions with the specified tag.\n\
                        An optional transactions per second rate can be specified (default 0).\n\
                        An optional duration can be specified, which must include a time suffix \
                        (s, m, h, d) (default 1h).\n\
                        An optional priority can be specified. Choices are `default', \
                        `immediate', and `batch' (default `default').\n";
const OFF_USAGE: &str = "Usage: throttle off [all|auto|manual] [tag <TAG>] [PRIORITY]\n\n\
                         Disables throttling for throttles matching the specified filters. At \
                         least one filter must be used.\n\n\
                         An optional qualifier `all', `auto', or `manual' can be used to specify \
                         the type of throttle\n\
                         affected. `all' targets all throttles, `auto' targets those created by \
                         the cluster, and\n\
                         `manual' targets those created manually (default `manual').\n\n\
                         The `tag' filter can be use to turn off only a specific tag.\n\n\
                         The priority filter can be used to turn off only throttles at specific \
                         priorities. Choices are\n\
                         `default', `immediate', or `batch'. By default, all priorities are \
                         targeted.\n";
const AUTOMATION_USAGE: &str = "Usage: throttle <enable|disable> auto\n\n\
                                Enables or disable automatic tag throttling.\n";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Selection {
    Throttled,
    Recommended,
    All,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Automation {
    Enabled,
    Disabled,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Origins {
    Any,
    Only(Origin),
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Tag(Bytes);

#[derive(Clone, Debug, PartialEq)]
struct Throttle {
    tag: Tag,
    rate: f64,
    seconds: u64,
    urgency: Urgency,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct Filter {
    origins: Option<Origins>,
    urgency: Option<Urgency>,
    tag: Option<Tag>,
}

#[derive(Clone, Debug, PartialEq)]
struct Entry {
    key: ThrottleKey,
    value: ThrottleValue,
}

struct Refusal(String);

impl Tag {
    fn new(text: &Bytes) -> Result<Self, Fault> {
        match text.len() <= LONGEST_TAG {
            true => Ok(Self(text.clone())),
            false => Err(Fault::genuine(ErrorCode::TAG_TOO_LONG)),
        }
    }

    fn quoted(&self) -> Vec<u8> {
        [b"`", before_nul(&self.0), b"'"].concat()
    }
}

impl Selection {
    fn read(word: Option<&Bytes>) -> Result<Self, Refusal> {
        match word.map(|word| &word[..]) {
            None | Some(b"throttled") => Ok(Self::Throttled),
            Some(b"recommended") => Ok(Self::Recommended),
            Some(b"all") => Ok(Self::All),
            Some(word) => Err(Refusal(format!(
                "ERROR: failed to parse `{}'.\n",
                printable(word)
            ))),
        }
    }

    fn range(self, automation: Automation) -> Result<Option<KeyRange>, Fault> {
        let bounds = match (self, automation) {
            (Self::Recommended, Automation::Enabled) => None,
            (Self::Recommended, Automation::Disabled) => Some((AUTOMATIC_THROTTLES, THROTTLES.end)),
            (Self::Throttled | Self::All, Automation::Enabled) => {
                Some((THROTTLES.begin, THROTTLES.end))
            }
            (Self::Throttled | Self::All, Automation::Disabled) => {
                Some((THROTTLES.begin, AUTOMATIC_THROTTLES))
            }
        };
        bounds
            .map(|(begin, end)| between(begin.into(), end))
            .transpose()
    }

    fn name(self) -> &'static str {
        match self {
            Self::Recommended => "recommended",
            Self::Throttled | Self::All => "throttled",
        }
    }
}

impl Automation {
    fn value(self) -> &'static [u8] {
        match self {
            Self::Enabled => b"1",
            Self::Disabled => b"0",
        }
    }
}

impl Origins {
    fn includes(self, origin: Origin) -> bool {
        match self {
            Self::Any => true,
            Self::Only(only) => only == origin,
        }
    }

    fn bounds(self) -> (&'static [u8], &'static [u8]) {
        match self {
            Self::Any => (THROTTLES.begin, THROTTLES.end),
            Self::Only(Origin::Automatic) => (AUTOMATIC_THROTTLES, THROTTLES.end),
            Self::Only(Origin::Manual) => (THROTTLES.begin, AUTOMATIC_THROTTLES),
        }
    }

    fn adverb(self) -> &'static str {
        match self {
            Self::Any => "",
            Self::Only(Origin::Automatic) => "auto-",
            Self::Only(Origin::Manual) => "manually ",
        }
    }
}

impl Throttle {
    fn read(words: &[Bytes]) -> Result<Result<Self, Refusal>, Fault> {
        let settings = rate(words.get(1)).and_then(|rate| {
            Ok(match words {
                [_, _, _, urgency] => (rate, HOUR, chosen_urgency(urgency)?),
                [_, _, seconds] => (rate, duration(seconds)?, Urgency::Default),
                _ => (rate, HOUR, Urgency::Default),
            })
        });
        match settings {
            Err(refusal) => Ok(Err(refusal)),
            Ok((rate, seconds, urgency)) => Ok(Ok(Self {
                tag: Tag::new(&words[0])?,
                rate,
                seconds,
                urgency,
            })),
        }
    }
}

impl Filter {
    fn read(self, words: &[Bytes]) -> Result<Option<Self>, Fault> {
        match (words, &self) {
            ([], _) => Ok(Some(self)),
            ([word, tag, rest @ ..], Self { tag: None, .. }) if word == "tag" => {
                let tag = Some(Tag::new(tag)?);
                Self { tag, ..self }.read(rest)
            }
            ([word, rest @ ..], _) => match self.narrowed(word) {
                Some(filter) => filter.read(rest),
                None => Ok(None),
            },
        }
    }

    fn narrowed(self, word: &[u8]) -> Option<Self> {
        let origins = match word {
            b"all" => Some(Origins::Any),
            b"auto" => Some(Origins::Only(Origin::Automatic)),
            b"manual" => Some(Origins::Only(Origin::Manual)),
            _ => None,
        };
        match (origins, urgency(word), &self) {
            (Some(_), _, Self { origins: None, .. }) => Some(Self { origins, ..self }),
            (_, Some(urgency), Self { urgency: None, .. }) => Some(Self {
                urgency: Some(urgency),
                ..self
            }),
            _ => None,
        }
    }

    fn origins(&self) -> Origins {
        self.origins.unwrap_or(Origins::Only(Origin::Manual))
    }

    fn covers(&self, key: &ThrottleKey) -> bool {
        self.urgency
            .is_none_or(|urgency| key.urgency == Some(urgency))
    }

    fn at_priority(&self) -> String {
        self.urgency.map_or_else(String::new, |urgency| {
            format!(" at {} priority", lowercase(urgency))
        })
    }

    fn places(&self, tag: &Tag) -> Vec<(Origin, Bytes)> {
        let urgencies = Urgency::ALL.into_iter();
        urgencies
            .filter(|urgency| self.urgency.is_none_or(|chosen| chosen == *urgency))
            .flat_map(|urgency| [Origin::Automatic, Origin::Manual].map(|origin| (origin, urgency)))
            .filter(|(origin, _)| self.origins().includes(*origin))
            .map(|(origin, urgency)| (origin, ThrottleKey::place(origin, urgency, &tag.0)))
            .collect()
    }
}

impl Entry {
    fn line(&self, now: f64) -> Vec<u8> {
        let left = (self.value.expiration - now) as i32;
        let origin = match self.key.origin {
            Origin::Automatic => "auto",
            Origin::Manual => "manual",
        };
        let cause = match self.value.cause.known() {
            None | Some(Cause::Unset) => "unset",
            Some(Cause::Manual) => "manual",
            Some(Cause::BusyRead) => "busy read",
            Some(Cause::BusyWrite) => "busy write",
        };
        let columns = format!(
            "  {:12} | {:13}s | {:>9} | {origin:>6} | {cause:>10} |",
            self.value.rate as i32,
            left.min(self.value.duration as i32),
            self.key.urgency.map_or("", lowercase),
        );
        [columns.as_bytes(), before_nul(&self.key.text), b"\n"].concat()
    }
}

fn between(begin: Bytes, end: &'static [u8]) -> Result<KeyRange, Fault> {
    KeyRange::new(begin, Bytes::from_static(end)).map_err(Fault::genuine)
}

fn lowercase(urgency: Urgency) -> &'static str {
    match urgency {
        Urgency::Batch => "batch",
        Urgency::Default => "default",
        Urgency::Immediate => "immediate",
    }
}

fn urgency(word: &[u8]) -> Option<Urgency> {
    Urgency::ALL
        .into_iter()
        .find(|urgency| lowercase(*urgency).as_bytes() == word)
}

fn chosen_urgency(word: &Bytes) -> Result<Urgency, Refusal> {
    urgency(word).ok_or_else(|| {
        let word = String::from_utf8_lossy(before_nul(word));
        Refusal(format!(
            "ERROR: unrecognized priority `{word}'. Must be one of `default',\n  `immediate', or \
             `batch'.\n"
        ))
    })
}

fn rate(word: Option<&Bytes>) -> Result<f64, Refusal> {
    let rate = word.map_or(Some(0.0), |word| number::real(word));
    match (rate, word) {
        (Some(rate), _) if rate < 0.0 => Err(Refusal(format!(
            "ERROR: rate cannot be negative `{rate:.6}'\n"
        ))),
        (Some(rate), _) => Ok(rate),
        (None, word) => Err(Refusal(format!(
            "ERROR: failed to parse rate `{}'.\n",
            printable(word.map_or(b"", |word| &word[..]))
        ))),
    }
}

fn duration(word: &Bytes) -> Result<u64, Refusal> {
    match Seconds::parse(&String::from_utf8_lossy(before_nul(word))) {
        Some(Seconds(0)) => Err(Refusal("ERROR: throttle duration cannot be 0\n".to_owned())),
        Some(Seconds(seconds)) => Ok(seconds),
        None => Err(Refusal(format!(
            "ERROR: failed to parse duration `{}'.\n",
            printable(word)
        ))),
    }
}

fn limit(word: Option<&Bytes>) -> Result<i32, Refusal> {
    let limit = word.map_or(Some(USUAL_TAGS.into()), |word| number::whole(word));
    limit.map(|limit| limit as i32).ok_or_else(|| {
        let word = printable(word.map_or(b"", |word| &word[..]));
        Refusal(format!("ERROR: failed to parse limit `{word}'.\n"))
    })
}

fn rows_within(limit: i32) -> Result<usize, Fault> {
    match limit {
        -1 => Ok(i32::MAX as usize),
        limit => {
            usize::try_from(limit).map_err(|_| Fault::genuine(ErrorCode::RANGE_LIMITS_INVALID))
        }
    }
}

fn signal(transaction: &impl Transaction) -> Result<(), Fault> {
    transaction.stamp(SIGNAL, STAMP)
}

fn stored_number(stored: Option<Bytes>) -> Result<i64, Fault> {
    let number = stored.map(|stored| {
        let digits = stored.first_chunk().copied();
        digits.ok_or_else(|| Fault::violated("a stored number is complete"))
    });
    Ok(number.transpose()?.map_or(0, i64::from_le_bytes))
}

async fn count(transaction: &impl Transaction, change: i64) -> Result<(), Fault> {
    let known = transaction.get(MANUAL_COUNT);
    let most = transaction.get(MOST_MANUAL);
    let (known, most) = try_join(known, most).await?;
    let count = stored_number(known)?.wrapping_add(change);
    match count > stored_number(most)? {
        true => Err(Fault::genuine(ErrorCode::TOO_MANY_TAG_THROTTLES)),
        false => transaction.set(MANUAL_COUNT, &count.to_le_bytes()),
    }
}

async fn automation<D: Desk>(
    desk: &D,
    transaction: &impl Transaction,
) -> Result<Automation, Fault> {
    let stored = transaction.get(AUTOMATION).await?;
    match stored.as_deref() {
        Some(b"1") => Ok(Automation::Enabled),
        None | Some(b"0") => Ok(Automation::Disabled),
        Some(strange) => {
            desk.host().report(
                Event::new(Severity::Alarm, c"InvalidAutoTagThrottlingValue")
                    .by(Reporter::Nobody)
                    .detail(c"Value", printable(strange)),
            );
            Ok(Automation::Disabled)
        }
    }
}

async fn entries<D: Desk>(desk: &D, selection: Selection, limit: i32) -> Result<Vec<Entry>, Fault> {
    attempt(desk, READER, async |transaction| {
        let automation = automation(desk, transaction).await?;
        match selection.range(automation)? {
            None => Ok(Vec::new()),
            Some(range) => {
                let rows = transaction.scan(&range, rows_within(limit)?).await?.every();
                let entries = rows.iter().map(|row| {
                    Ok(Entry {
                        key: ThrottleKey::try_from(&row.key)?,
                        value: ThrottleValue::try_from(&row.value)
                            .map_err(|rejection| rejection.reported(desk.host()))?,
                    })
                });
                entries.collect()
            }
        }
    })
    .await
}

async fn list<D: Desk>(desk: &D, selection: Selection, limit: i32) -> Result<Verdict, Fault> {
    let entries = entries(desk, selection, limit).await?;
    let now = desk.host().now();
    let lines: Vec<Vec<u8>> = entries
        .iter()
        .filter(|entry| entry.value.expiration > now)
        .map(|entry| entry.line(now))
        .collect();
    if !lines.is_empty() {
        desk.tell(LIST_HEAD);
        desk.say(&lines.concat());
    }
    if i32::try_from(entries.len()) == Ok(limit) {
        desk.tell(&format!(
            "\nThe tag limit `{limit}' was reached. Use the [LIMIT] argument to view additional \
             tags.\nUsage: throttle list [LIMIT]\n"
        ));
    }
    if lines.is_empty() {
        desk.tell(&format!("There are no {} tags\n", selection.name()));
    }
    Ok(Verdict::Done)
}

async fn throttle<D: Desk>(desk: &D, order: &Throttle) -> Result<Verdict, Fault> {
    let key = ThrottleKey::place(Origin::Manual, order.urgency, &order.tag.0);
    let value = ThrottleValue {
        rate: order.rate,
        expiration: 0.0,
        duration: order.seconds as f64,
        cause: Cause::Manual.into(),
    };
    attempt(desk, WRITER, async |transaction| {
        if transaction.get(&key).await?.is_none() {
            count(transaction, 1).await?;
        }
        transaction.set(&key, &value.encoded())?;
        signal(transaction)?;
        transaction.commit().await
    })
    .await?;
    desk.say(&[b"Tag ", &order.tag.quoted()[..], b" has been throttled\n"].concat());
    Ok(Verdict::Done)
}

async fn release_tag<D: Desk>(desk: &D, filter: &Filter, tag: &Tag) -> Result<bool, Fault> {
    let places = filter.places(tag);
    let is_released = Cell::new(false);
    attempt(desk, WRITER, async |transaction| {
        let values = places.iter().map(|(_, key)| transaction.get(key));
        let values = try_join_all(values).await?;
        let present: Vec<_> = places
            .iter()
            .zip(values)
            .filter_map(|(place, value)| value.map(|_| place))
            .collect();
        present
            .iter()
            .try_for_each(|(_, key)| transaction.clear(&KeyRange::single(key.clone())))?;
        is_released.set(is_released.get() || !present.is_empty());
        let manual = present
            .iter()
            .filter(|(origin, _)| *origin == Origin::Manual)
            .count();
        if manual > 0 {
            count(transaction, -(manual as i64)).await?;
        }
        if is_released.get() {
            signal(transaction)?;
            transaction.commit().await?;
        }
        Ok(is_released.get())
    })
    .await
}

async fn release_all<D: Desk>(desk: &D, filter: &Filter) -> Result<bool, Fault> {
    let (begin, end) = filter.origins().bounds();
    let begin = RefCell::new(Bytes::from_static(begin));
    let is_released = Cell::new(false);
    attempt_until(desk, WRITER, async |transaction| {
        let range = between(begin.borrow().clone(), end)?;
        let page = transaction.scan(&range, PAGE).await?;
        let next = match &page {
            Rows::Complete(_) => None,
            Rows::Limited(rows) => rows.last().map(|row| [&row.key[..], b"\0"].concat()),
        };
        let rows = page.every();
        let keys = rows.iter().map(|row| ThrottleKey::try_from(&row.key));
        let keys: Vec<ThrottleKey> = keys.collect::<Result<_, Fault>>()?;
        let covered: Vec<_> = rows
            .iter()
            .zip(&keys)
            .filter(|(_, key)| filter.covers(key))
            .collect();
        covered
            .iter()
            .try_for_each(|(row, _)| transaction.clear(&KeyRange::single(row.key.clone())))?;
        is_released.set(is_released.get() || !covered.is_empty());
        let manual = covered
            .iter()
            .filter(|(_, key)| key.origin == Origin::Manual)
            .count();
        if manual > 0 {
            count(transaction, -(manual as i64)).await?;
        }
        if !covered.is_empty() {
            signal(transaction)?;
        }
        transaction.commit().await?;
        Ok(match next {
            None => Some(is_released.get()),
            Some(next) => {
                begin.replace(next.into());
                None
            }
        })
    })
    .await
}

async fn release<D: Desk>(desk: &D, filter: &Filter) -> Result<Verdict, Fault> {
    let adverb = filter.origins().adverb();
    let priority = filter.at_priority();
    match &filter.tag {
        Some(tag) => {
            let name = tag.quoted();
            let (before, after) = match release_tag(desk, filter, tag).await? {
                true => ("Unthrottled tag ", format!("{priority}\n")),
                false => ("Tag ", format!(" was not {adverb}throttled{priority}\n")),
            };
            desk.say(&[before.as_bytes(), &name, after.as_bytes()].concat());
        }
        None => desk.tell(&match release_all(desk, filter).await? {
            true => format!("Unthrottled all {adverb}throttled tags{priority}\n"),
            false => format!("There were no tags being {adverb}throttled{priority}\n"),
        }),
    }
    Ok(Verdict::Done)
}

async fn automate<D: Desk>(desk: &D, automation: Automation) -> Result<Verdict, Fault> {
    attempt(desk, WRITER, async |transaction| {
        let stored = transaction.get(AUTOMATION).await?;
        match stored.as_deref() == Some(automation.value()) {
            true => Ok(()),
            false => {
                transaction.set(AUTOMATION, automation.value())?;
                signal(transaction)?;
                transaction.commit().await
            }
        }
    })
    .await?;
    desk.tell(match automation {
        Automation::Enabled => "Automatic tag throttling has been enabled\n",
        Automation::Disabled => "Automatic tag throttling has been disabled\n",
    });
    Ok(Verdict::Done)
}

fn explain<D: Desk>(desk: &D, usage: &str, verdict: Verdict) -> Result<Verdict, Fault> {
    desk.tell(usage);
    Ok(verdict)
}

fn refuse<D: Desk>(desk: &D, Refusal(refusal): &Refusal) -> Result<Verdict, Fault> {
    desk.warn(refusal);
    Ok(Verdict::Failed)
}

async fn show<D: Desk>(desk: &D, words: &[Bytes]) -> Result<Verdict, Fault> {
    match (Selection::read(words.first()), limit(words.get(1))) {
        (Err(Refusal(refusal)), _) => explain(desk, &refusal, Verdict::Failed),
        (Ok(_), Err(refusal)) => refuse(desk, &refusal),
        (Ok(selection), Ok(limit)) => list(desk, selection, limit).await,
    }
}

pub async fn run<D: Desk>(desk: &D, words: &[Bytes]) -> Result<Verdict, Fault> {
    let action = words.get(1).map_or(&b""[..], |word| &word[..]);
    let rest = words.get(2..).unwrap_or_default();
    match (action, rest) {
        (b"list", [] | [_] | [_, _]) => show(desk, rest).await,
        (b"list", _) => explain(desk, LIST_USAGE, Verdict::Failed),
        (b"on", [tag, words @ ..]) if tag == "tag" && (1..=4).contains(&words.len()) => {
            match Throttle::read(words)? {
                Ok(order) => throttle(desk, &order).await,
                Err(refusal) => refuse(desk, &refusal),
            }
        }
        (b"on", _) => explain(desk, ON_USAGE, Verdict::Failed),
        (b"off", [_, ..]) => match Filter::default().read(rest)? {
            Some(filter) => release(desk, &filter).await,
            None => explain(desk, OFF_USAGE, Verdict::Done),
        },
        (b"off", []) => explain(desk, OFF_USAGE, Verdict::Done),
        (b"enable", [auto]) if auto == "auto" => automate(desk, Automation::Enabled).await,
        (b"disable", [auto]) if auto == "auto" => automate(desk, Automation::Disabled).await,
        (b"enable" | b"disable", _) => explain(desk, AUTOMATION_USAGE, Verdict::Failed),
        _ => Ok(Verdict::Misused),
    }
}
