use std::pin::pin;

use bytes::Bytes;
use crustacean_backup::database::Transaction;
use crustacean_core::{error::ErrorCode, key::KeyRange, version::Version};
use crustacean_runtime::{eventual::Eventual, fault::Fault, host::Host, priority::Priority};
use futures::future::{Either, select};

use crate::{
    alarm::Alarm,
    commands::attempts::{MOST_ROWS, WRITER, attempt},
    desk::{Desk, Feed, Verdict},
    number,
    text::{before_nul, printable},
};

const FEEDS: &[u8] = b"\xff\x02/feed/";
const REST: f64 = 5.0;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Change {
    Create,
    Stop,
    Destroy,
}

enum Step {
    Continuing,
    Ended,
}

async fn list(desk: &impl Desk) -> Result<Verdict, Fault> {
    let feeds = KeyRange::starting_with(Bytes::from_static(FEEDS));
    let rows = attempt(desk, WRITER, async |transaction| {
        transaction.scan(&feeds, MOST_ROWS).await?.complete()
    });
    let rows = rows.await?;
    let ending = match rows.is_empty() {
        true => ".",
        false => ":",
    };
    desk.tell(&format!("Found {} range feeds{ending}\n", rows.len()));
    rows.iter().try_for_each(|row| {
        let range = desk.feed_range(&row.value)?;
        let (begin, end) = (printable(range.begin()), printable(range.end()));
        let name = before_nul(&row.key[FEEDS.len()..]);
        let bounds = format!(": `{begin}' - `{end}'\n");
        desk.say(&[b"  ", name, bounds.as_bytes()].concat());
        Ok(())
    })?;
    Ok(Verdict::Done)
}

async fn register(
    desk: &impl Desk,
    id: &Bytes,
    [begin, end]: [&Bytes; 2],
) -> Result<Verdict, Fault> {
    KeyRange::new(begin.clone(), end.clone()).map_err(Fault::genuine)?;
    let prefix = desk.tenant_prefix()?.unwrap_or_default();
    let [begin, end] = [begin, end].map(|key| Bytes::from([&prefix[..], key].concat()));
    let range = KeyRange::new(begin, end).map_err(Fault::genuine)?;
    desk.change_feed(id, Change::Create, &range).await?;
    Ok(Verdict::Done)
}

async fn change(desk: &impl Desk, id: &Bytes, change: Change) -> Result<Verdict, Fault> {
    let nowhere = KeyRange::until_key(Bytes::new());
    desk.change_feed(id, change, &nowhere).await?;
    Ok(Verdict::Done)
}

async fn keep_asking<D: Desk>(desk: D, feed: D::Feed) -> Result<(), Fault> {
    let mut asked = Ok(());
    while asked.is_ok() {
        asked = async {
            desk.host().pause(REST, Priority::DEFAULT_DELAY).await?;
            let version = desk.newest_version().await?;
            desk.tell(&format!("Requesting version {}\n", version.0));
            feed.reaches(version).await?;
            desk.tell(&format!("Feed at version {}\n", version.0));
            Ok(())
        }
        .await;
    }
    asked
}

async fn follow<D: Desk>(
    desk: &D,
    id: &Bytes,
    [begin, end]: [Version; 2],
) -> Result<Verdict, Fault> {
    let feed = desk.follow_feed(id, begin, end);
    let asking = Eventual::launch(keep_asking(desk.clone(), feed.clone()));
    desk.tell("\n");
    let mut interrupted = pin!(desk.interrupted());
    let mut step = Step::Continuing;
    while let Step::Continuing = step {
        step = match select(feed.next(), interrupted.as_mut()).await {
            Either::Left((Ok(changes), _)) => {
                desk.say(&changes);
                Step::Continuing
            }
            Either::Left((Err(fault), _)) if fault.code == ErrorCode::END_OF_STREAM => Step::Ended,
            Either::Left((Err(fault), _)) => Err(fault)?,
            Either::Right((interrupted, _)) => {
                interrupted?;
                Step::Ended
            }
        };
    }
    drop(asking);
    Ok(Verdict::Done)
}

fn span(words: &[Bytes]) -> Option<[Version; 2]> {
    let mut numbers = words.iter().map(|word| number::whole(word).map(Version));
    let begin = numbers.next().unwrap_or(Some(Version(0)))?;
    let end = numbers.next().unwrap_or(Some(Version(i64::MAX)))?;
    Some([begin, end])
}

pub async fn run<D: Desk>(
    desk: &D,
    alarm: &mut Alarm<D>,
    words: &[Bytes],
) -> Result<Verdict, Fault> {
    let texts: Vec<&[u8]> = words[1..].iter().map(|word| &word[..]).collect();
    match (&texts[..], &words[1..]) {
        ([b"list"], _) => list(desk).await,
        ([b"register", ..], [_, id, begin, end]) => register(desk, id, [begin, end]).await,
        ([b"stop", ..], [_, id]) => change(desk, id, Change::Stop).await,
        ([b"destroy", ..], [_, id]) => change(desk, id, Change::Destroy).await,
        ([b"stream", ..], [_, id, rest @ ..]) if rest.len() < 3 => match span(rest) {
            None => Ok(Verdict::Misused),
            Some(span) => {
                alarm.silence();
                follow(desk, id, span).await
            }
        },
        ([b"pop", ..], [_, id, version]) => match number::whole(version) {
            None => Ok(Verdict::Misused),
            Some(version) => {
                desk.pop_feed(id, Version(version)).await?;
                Ok(Verdict::Done)
            }
        },
        _ => Ok(Verdict::Misused),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_span_is_open_unless_told_otherwise() {
        let words = |words: &[&'static str]| words.iter().map(|word| Bytes::from(*word)).collect();
        let span = |found: &[&'static str]| {
            let found: Vec<Bytes> = words(found);
            super::span(&found).map(|span| span.map(|version| version.0))
        };
        assert_eq!(span(&[]), Some([0, i64::MAX]));
        assert_eq!(span(&["5"]), Some([5, i64::MAX]));
        assert_eq!(span(&["5", "7"]), Some([5, 7]));
        assert_eq!(span(&["5", "7x"]), None);
    }
}
