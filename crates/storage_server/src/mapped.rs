use std::{
    future::{Future, poll_fn},
    mem::replace,
    pin::Pin,
    task::{Context, Poll},
};

use bytes::Bytes;
use crustacean_core::{
    error::ErrorCode,
    mapper::{Mapper, Shape},
};
use crustacean_runtime::{fault::Fault, host::Host};
use crustacean_storage::table::Extent;

use crate::{
    clock::{Place, admit},
    gather::{Limits, gather},
    scan::Stored,
    serve::{Contents, Selected, Stages, resolve, settled},
    visit::{Bill, Enforcement, MappedRequest, Mapping, Subject, Tray, Untupled, Whereabouts},
};

const STAGES: Stages = Stages {
    before: c"storageserver.getMappedKeyValues.Before",
    after_version: c"storageserver.getMappedKeyValues.AfterVersion",
    after_keys: c"storageserver.getMappedKeyValues.AfterKeys",
    send: c"storageserver.getMappedKeyValues.Send",
    after_read: c"storageserver.getMappedKeyValues.AfterReadRange",
};

pub async fn serve_mapped(request: impl MappedRequest, selected: Selected) -> Result<(), Fault> {
    let span = request.span(Place::ReadMapped, None);
    request.enter(Subject::from(&selected.begin.key));
    request.turn().await?;
    let mut permit = Some(request.permit().await?);
    request.left_queue();
    let bytes = settled(
        &request,
        answer(&request, &selected, &span, &mut permit).await,
    )?;
    request.charge(bytes);
    request.leave(Bill {
        bytes,
        farthest_offset: selected.farthest_offset(),
    });
    Ok(())
}

async fn answer<R: MappedRequest>(
    request: &R,
    selected: &Selected,
    span: &R::Span,
    permit: &mut Option<R::Permit>,
) -> Result<i64, Fault> {
    request.mark(STAGES.before);
    let version = admit(request, request.wanted(), Some(span)).await?;
    request.got_version();
    request.admit_tenant(request.wanted().read)?;
    let bounds = resolve(request, selected, version, &STAGES, span).await?;
    match bounds.contents() {
        Contents::None => {
            request.mark(STAGES.send);
            request.range_stayed(bounds.since, &bounds.asked)?;
            request.answer_empty(version);
            Ok(0)
        }
        Contents::Possible => {
            let mapping = request.mapping();
            let allowed = selected.limits.bytes;
            let limits = Limits {
                rows: selected.limits.rows,
                bytes: allowed.min((f64::from(allowed) * mapping.index_share) as i32),
            };
            let gathered = gather(request, &bounds.section(limits)?, Some(span)).await?;
            let extent = gathered.left.extent();
            drop(permit.take());
            let mapped = map_rows(request, gathered.tray, extent, allowed)
                .await
                .inspect_err(|fault| request.report_failure(fault))?;
            request.mark(STAGES.after_read);
            request.range_stayed(bounds.since, &bounds.covered())?;
            request.host().scrutinizes();
            request.answer();
            let bytes = i64::from(allowed) - i64::from(mapped.left);
            request.tally_mapped(mapped.rows, bytes);
            Ok(bytes)
        }
    }
}

struct Mapped {
    rows: usize,
    left: i32,
}

async fn map_rows<R: MappedRequest>(
    request: &R,
    tray: R::Tray,
    extent: Extent,
    allowed: i32,
) -> Result<Mapped, Fault> {
    request.mark(c"storageserver.mapKeyValues.Start");
    let mapping = request.mapping();
    request.receive(&tray, mapping.parallel);
    let text = request.mapper();
    let mapper = Mapper::try_from(&text).map_err(|code| untupled(request, code, [&text; 3]))?;
    request.mark(c"storageserver.mapKeyValues.BeforeLoop");
    let batches = Batches {
        request,
        mapper,
        mapping,
        rows: tray.rows(),
    };
    let mut mapped = Mapped {
        rows: 0,
        left: allowed,
    };
    let mut first = 0;
    while first < batches.rows.len() && mapped.left > 0 {
        batches.look_up(first).await?;
        request.mark(c"storageserver.mapKeyValues.AfterBatch");
        mapped = batches.take(first, mapped);
        first += mapping.parallel;
    }
    let extent = match mapped.rows < batches.rows.len() {
        true => Extent::Limited,
        false => extent,
    };
    request.conclude(mapped.rows, extent);
    request.mark(c"storageserver.mapKeyValues.AfterAll");
    Ok(mapped)
}

fn untupled(
    request: &impl MappedRequest,
    code: ErrorCode,
    [mapper, key, value]: [&Bytes; 3],
) -> Fault {
    let source = match code {
        ErrorCode::MAPPER_NOT_TUPLE => Some((Untupled::Mapper, mapper)),
        ErrorCode::KEY_NOT_TUPLE => Some((Untupled::Key, key)),
        ErrorCode::VALUE_NOT_TUPLE => Some((Untupled::Value, value)),
        _ => None,
    };
    source
        .iter()
        .for_each(|(untupled, text)| request.report_untupled(*untupled, text));
    Fault::genuine(code)
}

struct Batches<'a, R: MappedRequest> {
    request: &'a R,
    mapper: Mapper,
    mapping: Mapping,
    rows: &'a [<R::Tray as Tray>::Row],
}

impl<R: MappedRequest> Batches<'_, R> {
    fn places(&self, first: usize) -> impl Iterator<Item = usize> + use<R> {
        0..self.mapping.parallel.min(self.rows.len() - first)
    }

    async fn look_up(&self, first: usize) -> Result<(), Fault> {
        let lookups = self.places(first).map(|place| {
            let row = &self.rows[first + place];
            let [key, value] = [row.key(), row.value()].map(Bytes::copy_from_slice);
            self.request.clear(place);
            let mapped = self
                .mapper
                .mapped(&key, &value)
                .map_err(|code| untupled(self.request, code, [&key, &key, &value]))?;
            let lookup = Lookup {
                request: self.request,
                place,
                row: first + place,
                shape: self.mapper.shape(),
                stage: Stage::Elsewhere,
            };
            Ok(lookup.run(mapped))
        });
        launched(lookups).await
    }

    fn take(&self, first: usize, mapped: Mapped) -> Mapped {
        let enforcement = self.mapping.enforcement;
        self.places(first).fold(mapped, |mapped, place| {
            match enforcement == Enforcement::PerRow && mapped.left <= 0 {
                true => mapped,
                false => Mapped {
                    rows: mapped.rows + 1,
                    left: mapped
                        .left
                        .wrapping_sub(self.request.take(place, first + place)),
                },
            }
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Stage {
    Here,
    Elsewhere,
}

struct Lookup<'a, R: MappedRequest> {
    request: &'a R,
    place: usize,
    row: usize,
    shape: Shape,
    stage: Stage,
}

impl<R: MappedRequest> Lookup<'_, R> {
    async fn run(mut self, mapped: Bytes) -> Result<(), Fault> {
        let request = self.request;
        request.begin(self.place, self.shape, &mapped)?;
        match self.find_here().await {
            Whereabouts::Here => Ok(()),
            Whereabouts::Elsewhere => {
                request
                    .ask_elsewhere(self.place)
                    .ok_or(Fault::genuine(match self.shape {
                        Shape::Point => ErrorCode::QUICK_GET_VALUE_MISS,
                        Shape::Range => ErrorCode::QUICK_GET_KEY_VALUES_MISS,
                    }))?
                    .await
            }
        }?;
        request.finish(self.place, self.row);
        Ok(())
    }

    async fn find_here(&mut self) -> Whereabouts {
        match self.request.whereabouts(self.place) {
            Whereabouts::Elsewhere => Whereabouts::Elsewhere,
            Whereabouts::Here => {
                self.stage = Stage::Here;
                let found = self.request.ask_here(self.place).await;
                self.stage = Stage::Elsewhere;
                found.unwrap_or(Whereabouts::Elsewhere)
            }
        }
    }
}

impl<R: MappedRequest> Drop for Lookup<'_, R> {
    fn drop(&mut self) {
        if let Stage::Here = self.stage {
            drop(self.request.ask_elsewhere(self.place));
        }
        self.request.end(self.place);
    }
}

enum Progress<F> {
    Running(Pin<Box<F>>),
    Over(Result<(), Fault>),
}

impl<F: Future<Output = Result<(), Fault>>> Progress<F> {
    fn advance(&mut self, context: &mut Context<'_>) {
        if let Self::Running(future) = self
            && let Poll::Ready(outcome) = future.as_mut().poll(context)
        {
            drop(replace(self, Self::Over(outcome)));
        }
    }
}

fn overall<F>(running: &[Progress<F>]) -> Poll<Result<(), Fault>> {
    let failure = running.iter().find_map(|progress| match progress {
        Progress::Over(outcome) => outcome.err(),
        Progress::Running(_) => None,
    });
    let is_over = running
        .iter()
        .all(|progress| matches!(progress, Progress::Over(_)));
    match (failure, is_over) {
        (Some(fault), _) => Poll::Ready(Err(fault)),
        (None, true) => Poll::Ready(Ok(())),
        (None, false) => Poll::Pending,
    }
}

async fn launched<F>(mut starts: impl Iterator<Item = Result<F, Fault>>) -> Result<(), Fault>
where
    F: Future<Output = Result<(), Fault>>,
{
    let mut running = Vec::new();
    let launching = poll_fn(|context| {
        Poll::Ready(starts.by_ref().try_for_each(|start| {
            start.map(|future| {
                let mut progress = Progress::Running(Box::pin(future));
                progress.advance(context);
                running.push(progress);
            })
        }))
    });
    launching.await?;
    poll_fn(|context| {
        running
            .iter_mut()
            .for_each(|progress| progress.advance(context));
        overall(&running)
    })
    .await
}
