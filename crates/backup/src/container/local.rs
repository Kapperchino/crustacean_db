use std::{cell::RefCell, ffi::CStr};

use bytes::Bytes;
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Odds, Operation, Setting, Site},
};

const SMALL_BLOCKS: Site = Site {
    component: "BackupContainerLocalDirectory",
    number: 1,
};
const REDUCED: f64 = 0.01;

pub trait Sheet: 'static {
    fn write(&self, offset: i64, contents: Bytes) -> Operation<()>;
    fn truncate(&self, bytes: i64) -> Operation<()>;
    fn sync(&self) -> Operation<()>;
    fn publish(self) -> Operation<()>;
}

pub trait Folder: Host {
    fn block_bytes(&self) -> i64;
    fn sabotage(&self, context: &'static CStr) -> Result<(), Fault>;
}

pub struct Draft<F: Folder, S: Sheet> {
    folder: F,
    block_bytes: i64,
    text: RefCell<Text<S>>,
}

struct Text<S> {
    sheet: Option<S>,
    pending: Vec<u8>,
    written: i64,
}

impl<S> Text<S> {
    fn bytes(&self) -> i64 {
        self.written + self.pending.len() as i64
    }

    fn sheet(&self) -> Result<&S, Fault> {
        self.sheet
            .as_ref()
            .ok_or_else(|| Fault::violated("a finished file is not written again"))
    }
}

impl<F: Folder, S: Sheet> Draft<F, S> {
    pub fn start(folder: F, sheet: S) -> Self {
        let block_bytes = match folder.misbehaves(SMALL_BLOCKS, Odds::Usual) {
            true => folder.between(100..20_000),
            false => folder.block_bytes(),
        };
        Self {
            folder,
            block_bytes,
            text: RefCell::new(Text {
                sheet: Some(sheet),
                pending: Vec::new(),
                written: 0,
            }),
        }
    }

    pub fn bytes(&self) -> i64 {
        self.text.borrow().bytes()
    }

    pub async fn append(&self, contents: &[u8]) -> Result<(), Fault> {
        let pending = {
            let mut text = self.text.borrow_mut();
            text.pending.extend_from_slice(contents);
            text.pending.len() as i64
        };
        match pending >= self.block_bytes {
            true => self.flush(self.block_bytes).await,
            false => Ok(()),
        }
    }

    pub async fn finish(&self) -> Result<(), Fault> {
        let pending = self.text.borrow().pending.len() as i64;
        self.flush(pending).await?;
        let truncated = {
            let text = self.text.borrow();
            text.sheet()?.truncate(text.bytes())
        };
        truncated.await?;
        let synced = self.text.borrow().sheet()?.sync();
        synced.await?;
        let sheet = self.text.borrow_mut().sheet.take();
        let sheet = sheet.ok_or_else(|| Fault::violated("a file is finished once"))?;
        sheet.publish().await?;
        self.folder
            .sabotage(c"BackupContainerLocalDirectory::finish")
    }

    async fn flush(&self, bytes: i64) -> Result<(), Fault> {
        match bytes {
            0 => Ok(()),
            bytes => {
                let written = self.write(bytes)?;
                self.folder
                    .sabotage(c"BackupContainerLocalDirectory::flush")?;
                written.await
            }
        }
    }

    fn write(&self, bytes: i64) -> Result<Operation<()>, Fault> {
        let mut text = self.text.borrow_mut();
        let rest = text.pending.split_off(bytes as usize);
        let block = std::mem::replace(&mut text.pending, rest);
        let written = text.sheet()?.write(text.written, block.into());
        text.written += bytes;
        Ok(written)
    }
}

pub fn is_listed(path: &str, setting: Setting) -> bool {
    let is_link = setting == Setting::Simulated && path.ends_with(".lnk");
    !is_link && !path.ends_with(".part") && !path.ends_with(".temp")
}

fn named_block(path: &str) -> i64 {
    let name = path.rsplit_once(',').map_or("", |(_, number)| number);
    let digits = name.find(|letter: char| !letter.is_ascii_digit());
    name[..digits.unwrap_or(name.len())].parse().unwrap_or(0)
}

pub fn simulated_block(host: &impl Host, path: &str) -> i64 {
    let block = match named_block(path) {
        0 => host.between(10_000..1_000_000),
        block => block,
    };
    match host.uniform() < REDUCED {
        true => block / host.between(1..3),
        false => block,
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(C)]
pub struct ReadAhead {
    pub blocks: i64,
    pub reads: i64,
    pub cached: i64,
}

impl ReadAhead {
    pub fn simulated(host: &impl Host) -> Self {
        let blocks = host.between(0..3);
        let reads = host.between(1..3);
        Self {
            blocks,
            reads,
            cached: host.between(0..3),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unfinished_files_are_hidden() {
        assert!(is_listed("logs/log,1,2,ab,64", Setting::Simulated));
        assert!(!is_listed("logs/log,1.temp", Setting::Real));
        assert!(!is_listed("logs/log,1.part", Setting::Real));
        assert!(!is_listed("logs/log.lnk", Setting::Simulated));
        assert!(is_listed("logs/log.lnk", Setting::Real));
    }

    #[test]
    fn a_name_ends_with_its_block_size() {
        assert_eq!(named_block("logs/log,1,2,ab,1048576"), 1_048_576);
        assert_eq!(named_block("logs/log,1,2,ab,64.old"), 64);
        assert_eq!(named_block("properties/log_end_version"), 0);
        assert_eq!(named_block("snapshots/snapshot,x"), 0);
    }
}
