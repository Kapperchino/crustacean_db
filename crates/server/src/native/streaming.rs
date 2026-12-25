use anyhow::Result;
use crustacean_core::{
    error::ErrorCode,
    key::{KeyRange, successor},
    protocol::{Continuation, Direction, Row},
};
use crustacean_wire::{
    domain::Flag,
    interface::{common::Rows, storage::KeyValuesStreamReply, stream::Acknowledgement},
    peer::{Mailbox, Peer},
    reply::ReplyPromise,
};

use crate::{
    native::scene::{Limits, Scene},
    query::Page,
};

const UNACKNOWLEDGED_BYTES: i64 = 2_000_000;

enum Progress {
    Ongoing(KeyRange),
    Finished,
    Cancelled,
}

pub struct RangeStream {
    pub peer: Peer,
    pub reply: ReplyPromise<KeyValuesStreamReply>,
    pub scene: Scene,
    pub limits: Limits,
}

struct Window {
    mailbox: Mailbox,
    parts: u16,
    sent: i64,
    acknowledged: i64,
}

impl Window {
    async fn open(&mut self) -> Result<Result<(), ErrorCode>> {
        let mut consumer = Ok(());
        while consumer.is_ok() && self.sent - self.acknowledged >= UNACKNOWLEDGED_BYTES {
            consumer = self
                .mailbox
                .next::<Result<Acknowledgement, ErrorCode>>()
                .await?
                .map(|acknowledgement| self.acknowledged = acknowledgement.bytes);
        }
        Ok(consumer)
    }
}

impl RangeStream {
    pub async fn run(self, range: KeyRange) -> Result<()> {
        let mut window = Window {
            mailbox: self.peer.mailbox(),
            parts: 0,
            sent: 0,
            acknowledged: 0,
        };
        let mut progress = Progress::Ongoing(range);
        while let Progress::Ongoing(range) = progress {
            progress = match window.open().await? {
                Ok(()) => self.send_part(&mut window, range).await?,
                Err(_) => Progress::Cancelled,
            };
        }
        match progress {
            Progress::Finished => {
                self.peer
                    .answer(self.reply, Err(ErrorCode::END_OF_STREAM))
                    .await
            }
            Progress::Ongoing(_) | Progress::Cancelled => Ok(()),
        }
    }

    async fn send_part(&self, window: &mut Window, range: KeyRange) -> Result<Progress> {
        let Page { rows, continuation } = self.scene.page(&range, self.limits);
        let remaining = rows.last().map(|row| match self.limits.direction() {
            Direction::Forward => range.since(&successor(&row.key)),
            Direction::Reverse => range.until(&row.key),
        });
        let part = KeyValuesStreamReply {
            acknowledge: (window.parts == 0).then(|| window.mailbox.token()),
            sequence: window.parts,
            rows: Rows(self.scene.relative_rows(rows)),
            version: self.scene.version,
            more: continuation,
            cached: Flag::Off,
        };
        window.parts = window.parts.wrapping_add(1);
        window.sent += part.rows.0.iter().map(Row::payload).sum::<usize>() as i64;
        self.peer.answer(self.reply, Ok(part)).await?;
        Ok(match (continuation, remaining) {
            (Continuation::More, Some(remaining)) => Progress::Ongoing(remaining),
            _ => Progress::Finished,
        })
    }
}
