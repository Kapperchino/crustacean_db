use std::{ffi::c_void, ptr::NonNull};

use bytes::Bytes;
use crustacean_backup::{
    keys::WorkerStatus,
    progress::{Epoch, Findings, Progress, Publicity, Span},
    uid::Uid,
    wire::Writer,
};
use crustacean_core::{
    tag::{Locality, Tag},
    version::Version,
};
use crustacean_exported::exported;

use crate::{database::FlowDatabase, flow::RawCompletion, host::FlowHost, memory::Items};

#[repr(C)]
#[derive(Clone, Copy)]
pub struct RawTag {
    locality: i8,
    id: u16,
}

impl From<RawTag> for Tag {
    fn from(tag: RawTag) -> Self {
        Self {
            locality: Locality(tag.locality),
            id: tag.id,
        }
    }
}

impl From<Tag> for RawTag {
    fn from(tag: Tag) -> Self {
        Self {
            locality: tag.locality.0,
            id: tag.id,
        }
    }
}

#[repr(C)]
pub struct RawEpoch {
    epoch: u64,
    begin: i64,
    end: i64,
    router_tags: i32,
}

impl From<&RawEpoch> for (Epoch, Span) {
    fn from(raw: &RawEpoch) -> Self {
        (
            Epoch(raw.epoch),
            Span {
                router_tags: raw.router_tags,
                begin: Version(raw.begin),
                end: Version(raw.end),
            },
        )
    }
}

impl From<RawEpoch> for (Epoch, Span) {
    fn from(raw: RawEpoch) -> Self {
        Self::from(&raw)
    }
}

#[repr(C)]
pub struct RawStatus {
    epoch: u64,
    version: i64,
    tag: RawTag,
    total_tags: i32,
}

impl From<&RawStatus> for WorkerStatus {
    fn from(raw: &RawStatus) -> Self {
        Self {
            epoch: Epoch(raw.epoch),
            version: Version(raw.version),
            tag: raw.tag.into(),
            total_tags: raw.total_tags,
        }
    }
}

#[repr(C)]
pub struct StartVisitor {
    context: *mut c_void,
    visit: extern "C-unwind" fn(*mut c_void, u64, RawTag, i64),
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_backup_unfinished(
    id: Uid,
    epochs: Items<RawEpoch>,
    statuses: Items<RawStatus>,
    visitor: StartVisitor,
) {
    let (epochs, statuses) = unsafe { (epochs.as_slice(), statuses.as_slice()) };
    statuses
        .iter()
        .map(WorkerStatus::from)
        .try_fold(Progress::default(), |progress, status| {
            progress.recorded(&status)
        })
        .expect("an epoch has one number of tags")
        .unfinished(&FlowHost { id: id.0 }, epochs.iter().map(Into::into))
        .iter()
        .flat_map(|unfinished| {
            unfinished
                .starts
                .iter()
                .map(|(tag, start)| (unfinished.epoch, *tag, *start))
        })
        .for_each(|(epoch, tag, start)| {
            (visitor.visit)(visitor.context, epoch.0, tag.into(), start.0);
        });
}

fn encoded(findings: &Findings) -> Bytes {
    let writer = Writer::default().i32(findings.statuses.len() as i32);
    let writer = findings
        .statuses
        .iter()
        .fold(writer, |writer, status| status.write(writer));
    match &findings.jobs {
        None => writer.bytes(&[0]),
        Some(jobs) => writer.bytes(&[1]).text(jobs),
    }
    .finish()
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_backup_findings(
    database: NonNull<c_void>,
    id: Uid,
    row_limit: i32,
    logging: i32,
    completion: RawCompletion,
) -> u64 {
    let database = unsafe { FlowDatabase::retained(database) };
    let publicity = match logging {
        0 => Publicity::Silent,
        _ => Publicity::Reported,
    };
    completion.run(async move {
        Findings::gather(
            &FlowHost { id: id.0 },
            &database,
            row_limit as usize,
            publicity,
        )
        .await
        .map(|findings| encoded(&findings))
    })
}
