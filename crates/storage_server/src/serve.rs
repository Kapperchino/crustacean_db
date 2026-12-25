use std::ffi::CStr;

use bytes::Bytes;
use crustacean_core::{
    error::ErrorCode,
    key::{KeyRange, prefixed, successor},
    selector::{Anchor, KeySelector},
    version::Version,
};
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Odds, Site},
    priority::Priority,
};
use crustacean_storage::table::Extent;

use crate::{
    clock::{Place, admit, still_kept},
    gather::{Gathered, Limits, Section, gather, is_sound},
    locate::{Located, Search, in_turn},
    scan::Stored,
    visit::{
        Bill, Epoch, Found, KeyRequest, RangeRequest, Reached, Request, Sampling, StreamRequest,
        Subject, Tray, ValueRequest,
    },
    window::Sighting,
};

const LAST_KEY: Bytes = Bytes::from_static(b"\xff\xff");

const SHORT_PAGE: Site = Site {
    component: "storage server stream",
    number: 1,
};

pub(crate) struct Stages {
    pub(crate) before: &'static CStr,
    pub(crate) after_version: &'static CStr,
    pub(crate) after_keys: &'static CStr,
    pub(crate) send: &'static CStr,
    pub(crate) after_read: &'static CStr,
}

const RANGE_STAGES: Stages = Stages {
    before: c"storageserver.getKeyValues.Before",
    after_version: c"storageserver.getKeyValues.AfterVersion",
    after_keys: c"storageserver.getKeyValues.AfterKeys",
    send: c"storageserver.getKeyValues.Send",
    after_read: c"storageserver.getKeyValues.AfterReadRange",
};

const STREAM_STAGES: Stages = Stages {
    before: c"storageserver.getKeyValuesStream.Before",
    after_version: c"storageserver.getKeyValuesStream.AfterVersion",
    after_keys: c"storageserver.getKeyValuesStream.AfterKeys",
    send: c"storageserver.getKeyValuesStream.Send",
    after_read: c"storageserver.getKeyValuesStream.AfterReadRange",
};

#[derive(Clone, Debug)]
pub struct Selected {
    pub begin: KeySelector,
    pub end: KeySelector,
    pub limits: Limits,
}

impl Selected {
    pub(crate) fn farthest_offset(&self) -> u32 {
        self.begin
            .offset
            .unsigned_abs()
            .max(self.end.offset.unsigned_abs())
    }
}

pub(crate) struct Bounds {
    pub(crate) version: Version,
    pub(crate) since: Epoch,
    prefix: Bytes,
    begin: Bytes,
    end: Bytes,
    pub(crate) asked: KeyRange,
}

impl Bounds {
    pub(crate) fn covered(&self) -> KeyRange {
        KeyRange::covering(
            self.begin.clone(),
            [&self.end, self.asked.begin(), self.asked.end()].map(Bytes::clone),
        )
    }

    pub(crate) fn contents(&self) -> Contents {
        match self.begin < self.end {
            true => Contents::Possible,
            false => Contents::None,
        }
    }

    pub(crate) fn section(&self, limits: Limits) -> Result<Section, Fault> {
        KeyRange::new(self.begin.clone(), self.end.clone())
            .map(|range| Section {
                version: self.version,
                range,
                limits,
                hidden_prefix: self.prefix.len(),
            })
            .map_err(|_| Fault::violated("the end of a read is not before its beginning"))
    }
}

pub(crate) enum Contents {
    Possible,
    None,
}

enum Following {
    Page(Bounds),
    End,
}

fn within_tenant(prefix: &Bytes, selector: &KeySelector) -> KeySelector {
    KeySelector {
        key: prefixed(prefix, &selector.key),
        ..selector.clone()
    }
}

fn clamped(prefix: &Bytes, shard: KeyRange) -> Result<KeyRange, Fault> {
    let inside = |key: &Bytes| key.starts_with(prefix);
    KeyRange::new(
        Some(shard.begin())
            .filter(|key| inside(key))
            .unwrap_or(prefix)
            .clone(),
        Some(shard.end().clone())
            .filter(inside)
            .unwrap_or_else(|| prefixed(prefix, &LAST_KEY)),
    )
    .map_err(|_| Fault::violated("a shard that is read overlaps the tenant"))
}

pub async fn serve_value(request: impl ValueRequest, asked: Bytes) -> Result<(), Fault> {
    drop(request.span(Place::ReadValue, None));
    request.enter(Subject::from(&asked));
    request.turn().await?;
    let _permit = request.permit().await?;
    request.left_queue();
    let mut key = asked;
    let bytes = settled(&request, answer_value(&request, &mut key).await)?;
    request.charge(key.len() as i64 + bytes);
    request.leave(Bill {
        bytes,
        farthest_offset: 0,
    });
    Ok(())
}

pub(crate) fn settled<T: Default>(
    request: &impl Request,
    outcome: Result<T, Fault>,
) -> Result<T, Fault> {
    outcome.or_else(|fault| request.refuse(fault).map(|()| T::default()))
}

async fn answer_value(request: &impl ValueRequest, key: &mut Bytes) -> Result<i64, Fault> {
    request.mark(c"getValueQ.DoRead");
    let version = admit(request, request.wanted(), None).await?;
    request.got_version();
    request.mark(c"getValueQ.AfterVersion");
    request.admit_tenant(version)?;
    *key = prefixed(&request.tenant().unwrap_or_default(), key);
    let since = request.epoch();
    request
        .serves(key)
        .then_some(())
        .ok_or(Fault::genuine(ErrorCode::WRONG_SHARD_SERVER))?;
    let found = look_up(request, key, version, since).await?;
    let length = match &found {
        Found::Nothing => None,
        Found::Recent(value) => Some(value.len()),
        Found::Stored(value) => Some(value.as_ref().len()),
    }
    .map(|length| length as i64);
    let bytes = length.unwrap_or_default();
    request.tally(length.into_iter().count(), bytes);
    if let Sampling::AtLeast(least) = request.tuning().sampling {
        let read = length.map_or(least, |length| least.max(key.len() as i64 + length));
        request.sample_read(key, read);
    }
    request.mark(c"getValueQ.AfterRead");
    request.answer(key, found);
    Ok(bytes)
}

async fn look_up<R: ValueRequest>(
    request: &R,
    key: &Bytes,
    version: Version,
    since: Epoch,
) -> Result<Found<R::Value>, Fault> {
    let recent = request.window().find(version, key);
    match recent {
        Sighting::Value(value) => Ok(Found::Recent(value)),
        Sighting::Cleared => Ok(Found::Nothing),
        Sighting::Unseen => {
            let stored = request.stored_value(key).await?;
            request.loaded(
                stored
                    .as_ref()
                    .map_or(0, |value| value.as_ref().len() as i64),
            );
            still_kept(request, version)?;
            request.key_stayed(since, key)?;
            Ok(stored.map_or(Found::Nothing, Found::Stored))
        }
    }
}

pub async fn serve_key(request: impl KeyRequest, selector: KeySelector) -> Result<(), Fault> {
    let _span = request.span(Place::ReadKey, None);
    request.enter(Subject::User);
    request.turn().await?;
    let _permit = request.permit().await?;
    request.left_queue();
    let bytes = settled(&request, answer_key(&request, &selector).await)?;
    request.charge(bytes);
    request.leave(Bill {
        bytes,
        farthest_offset: selector.offset.unsigned_abs(),
    });
    Ok(())
}

async fn answer_key(request: &impl KeyRequest, selector: &KeySelector) -> Result<i64, Fault> {
    let version = admit(request, request.wanted(), None).await?;
    request.got_version();
    request.admit_tenant(version)?;
    let prefix = request.tenant().unwrap_or_default();
    let selector = within_tenant(&prefix, selector);
    let since = request.epoch();
    let search = Search {
        visit: request,
        version,
        within: clamped(&prefix, request.served_around(&selector)?)?,
        parent: None,
    };
    let Located { key: found, offset } = search.locate(&selector).await?;
    request.range_stayed(
        since,
        &KeyRange::covering(selector.key.clone(), [found.clone()]),
    )?;
    let shown = found
        .starts_with(&prefix)
        .then(|| found.slice(prefix.len()..))
        .ok_or_else(|| Fault::violated("a tenant sees only its own keys"))?;
    let bytes = shown.len() as i64;
    request.tally(1, bytes);
    request.answer(
        &found,
        match offset {
            0 => Reached {
                key: shown,
                anchor: Anchor::AfterKey,
                offset: 0,
            },
            offset => Reached {
                key: shown,
                anchor: Anchor::BeforeKey,
                offset: offset + i32::from(offset < 0),
            },
        },
    );
    Ok(bytes)
}

pub async fn serve_range(request: impl RangeRequest, selected: Selected) -> Result<(), Fault> {
    let span = request.span(Place::ReadRange, None);
    request.enter(Subject::from(&selected.begin.key));
    request.turn().await?;
    let _permit = request.permit().await?;
    request.left_queue();
    let bytes = settled(&request, answer_range(&request, &selected, &span).await)?;
    request.charge(bytes);
    request.leave(Bill {
        bytes,
        farthest_offset: selected.farthest_offset(),
    });
    Ok(())
}

pub(crate) async fn resolve<R: Request>(
    request: &R,
    selected: &Selected,
    version: Version,
    stages: &Stages,
    span: &R::Span,
) -> Result<Bounds, Fault> {
    let prefix = request.tenant().unwrap_or_default();
    let [first, last] =
        [&selected.begin, &selected.end].map(|selector| within_tenant(&prefix, selector));
    let since = request.epoch();
    let shard = request.served_around(&first)?;
    request.mark(stages.after_version);
    (last.starts_within(&shard) || (last.is_exact() && last.key == *shard.end()))
        .then_some(())
        .ok_or(Fault::genuine(ErrorCode::WRONG_SHARD_SERVER))?;
    let search = Search {
        visit: request,
        version,
        within: clamped(&prefix, shard)?,
        parent: Some(span),
    };
    let ends = in_turn(
        search.locate_unless_exact(&first),
        search.locate_unless_exact(&last),
    )
    .await?;
    request.admit_ends([&ends[0].key, &ends[1].key])?;
    request.mark(stages.after_keys);
    ends.iter()
        .all(Located::is_in_reach)
        .then_some(())
        .ok_or(Fault::genuine(ErrorCode::WRONG_SHARD_SERVER))?;
    let [begin, end] = ends.map(|located| located.key);
    Ok(Bounds {
        version,
        since,
        asked: KeyRange::covering(first.key, [last.key]),
        prefix,
        begin,
        end,
    })
}

fn check_rows<R: Request>(
    request: &R,
    gathered: &Gathered<R::Tray>,
    section: &Section,
    bounds: &Bounds,
) -> Result<(), Fault> {
    request.range_stayed(bounds.since, &bounds.covered())?;
    (!request.host().scrutinizes() || is_sound(&gathered.tray, section))
        .then_some(())
        .ok_or_else(|| Fault::violated("rows are within the range and the limit"))
}

fn sample_ends<R: Request>(request: &R, gathered: &Gathered<R::Tray>, prefix: &Bytes) {
    let payload = gathered.payload();
    let rows = gathered.tray.rows();
    if let (Sampling::AtLeast(least), 1.., Some(first), Some(last)) = (
        request.tuning().sampling,
        payload,
        rows.first(),
        rows.last(),
    ) {
        [first, last]
            .map(|row| Bytes::from([prefix.as_ref(), row.key()].concat()))
            .iter()
            .for_each(|key| request.sample_read(key, payload.max(least) / 2));
    }
}

async fn answer_range<R: RangeRequest>(
    request: &R,
    selected: &Selected,
    span: &R::Span,
) -> Result<i64, Fault> {
    request.mark(RANGE_STAGES.before);
    let version = admit(request, request.wanted(), Some(span)).await?;
    request.got_version();
    request.admit_tenant(version)?;
    let bounds = resolve(request, selected, version, &RANGE_STAGES, span).await?;
    match bounds.contents() {
        Contents::None => {
            request.mark(RANGE_STAGES.send);
            request.range_stayed(bounds.since, &bounds.asked)?;
            request.answer_empty(version);
            Ok(0)
        }
        Contents::Possible => {
            let section = bounds.section(selected.limits)?;
            request.started_reading();
            let gathered = gather(request, &section, Some(span)).await?;
            request.finished_reading();
            request.mark(RANGE_STAGES.after_read);
            check_rows(request, &gathered, &section, &bounds)?;
            sample_ends(request, &gathered, &bounds.prefix);
            let bytes = i64::from(selected.limits.bytes) - gathered.left.bytes;
            let rows = gathered.tray.rows().len();
            request.answer(gathered.tray);
            request.tally(rows, bytes);
            Ok(bytes)
        }
    }
}

pub async fn serve_stream(request: impl StreamRequest, selected: Selected) -> Result<(), Fault> {
    let span = request.span(Place::ReadStream, None);
    request.enter(Subject::from(&selected.begin.key));
    request
        .host()
        .pause(0.0, Priority::DEFAULT_ENDPOINT)
        .await?;
    let mut held = None;
    settled(
        &request,
        answer_stream(&request, &selected, &span, &mut held).await,
    )?;
    request.charge(0);
    request.leave(Bill::default());
    Ok(())
}

async fn answer_stream<R: StreamRequest>(
    request: &R,
    selected: &Selected,
    span: &R::Span,
    held: &mut Option<R::Permit>,
) -> Result<(), Fault> {
    request.mark(STREAM_STAGES.before);
    let version = admit(request, request.wanted(), Some(span)).await?;
    request.admit_tenant(version)?;
    let bounds = resolve(request, selected, version, &STREAM_STAGES, span).await?;
    let mut following = match bounds.contents() {
        Contents::None => {
            request.mark(STREAM_STAGES.send);
            request.range_stayed(bounds.since, &bounds.asked)?;
            request.answer_empty(version)?;
            request.end()?;
            Following::End
        }
        Contents::Possible => Following::Page(bounds),
    };
    while let Following::Page(bounds) = following {
        following = send_page(request, selected.limits.rows, bounds, span, held).await?;
    }
    Ok(())
}

async fn send_page<R: StreamRequest>(
    request: &R,
    rows: i32,
    bounds: Bounds,
    span: &R::Span,
    held: &mut Option<R::Permit>,
) -> Result<Following, Fault> {
    request.ready().await?;
    *held = Some(request.permit().await?);
    still_kept(request, bounds.version)?;
    let limits = Limits {
        rows,
        bytes: page_bytes(request),
    };
    let section = bounds.section(limits)?;
    request.report_page(limits, &section.range);
    let gathered = gather(request, &section, Some(span)).await?;
    drop(held.take());
    request.mark(STREAM_STAGES.after_read);
    check_rows(request, &gathered, &section, &bounds)?;
    sample_ends(request, &gathered, &bounds.prefix);
    let extent = gathered.left.extent();
    let last = gathered
        .tray
        .rows()
        .last()
        .map(|row| Bytes::from([bounds.prefix.as_ref(), row.key()].concat()));
    let count = gathered.tray.rows().len();
    request.answer(gathered.tray)?;
    request.tally(count, 0);
    match (extent, last) {
        (Extent::Exhausted, _) => {
            request.end()?;
            Ok(Following::End)
        }
        (Extent::Limited, None) => Err(Fault::violated("an unfinished page has rows")),
        (Extent::Limited, Some(last)) => {
            request.charge(0);
            Ok(Following::Page(match limits.rows >= 0 {
                true => Bounds {
                    begin: successor(&last),
                    ..bounds
                },
                false => Bounds {
                    end: last,
                    ..bounds
                },
            }))
        }
    }
}

fn page_bytes(request: &impl StreamRequest) -> i32 {
    match request.host().misbehaves(SHORT_PAGE, Odds::Usual) && request.may_shrink_page() {
        true => 1,
        false => request.tuning().page_bytes,
    }
}
