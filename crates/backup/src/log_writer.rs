use std::{
    cell::{Cell, RefCell},
    rc::Rc,
};

use bytes::Bytes;
use crustacean_core::version::Version;
use crustacean_runtime::{
    fault::Fault,
    promise::{Promise, Promised},
};

use crate::{messages::Moment, services::LogFile, uid::Uid};

const BLOCK_HEADER: [u8; 4] = 4110_u32.to_le_bytes();
const PADDING: u8 = 0xff;

pub struct LogWriter<F: LogFile> {
    pub job: Uid,
    pub begin: Version,
    pub file: F,
    block_bytes: i64,
    block_end: Cell<i64>,
    latest: RefCell<Promised<()>>,
}

impl<F: LogFile> LogWriter<F> {
    pub fn new(job: Uid, begin: Version, file: F, block_bytes: i32) -> Rc<Self> {
        Rc::new(Self {
            job,
            begin,
            file,
            block_bytes: i64::from(block_bytes),
            block_end: Cell::new(0),
            latest: RefCell::new(Promised::settled(Ok(()))),
        })
    }

    pub async fn add(self: Rc<Self>, at: Moment, text: Bytes) -> Result<(), Fault> {
        let written = Promise::default();
        let previous = self.latest.replace(written.promised());
        previous.await?;
        let header = record_header(at, text.len());
        let room = self.block_end.get() - self.file.size();
        if ((header.len() + text.len()) as i64) > room {
            self.start_block(room).await?;
        }
        self.file.append(header).await?;
        self.file.append(text).await?;
        written.settle(Ok(()));
        Ok(())
    }

    async fn start_block(&self, room: i64) -> Result<(), Fault> {
        if room > 0 {
            let padding = vec![PADDING; room as usize];
            self.file.append(padding.into()).await?;
        }
        self.block_end.set(self.block_end.get() + self.block_bytes);
        self.file.append(Bytes::from_static(&BLOCK_HEADER)).await
    }
}

fn record_header(at: Moment, length: usize) -> Bytes {
    [
        at.version.0.to_be_bytes().as_slice(),
        &at.sub.to_be_bytes(),
        &(length as i32).to_be_bytes(),
    ]
    .concat()
    .into()
}
