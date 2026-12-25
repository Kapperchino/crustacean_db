use crustacean_runtime::{fault::Fault, host::Operation};
use crustacean_wire::uid::Uid;
use crustacean_worker::{
    cabinet::{Access, Cabinet},
    disk_store::Folder,
};
use futures::FutureExt;

use crate::{
    flow::{RawOperation, finished, raised, started},
    host::FlowFile,
    memory::{Collector, Items, collected},
};

pub type RawText = Items<u8>;
pub type Texts = Collector<RawText>;

unsafe extern "C-unwind" {
    fn crustacean_worker_files(folder: RawText, suffix: RawText, names: Texts);
    fn crustacean_worker_directories(folder: RawText, names: Texts);
    fn crustacean_worker_holds(folder: RawText, name: RawText) -> i32;
    fn crustacean_worker_open(folder: RawText, name: RawText, access: Access) -> *mut RawOperation;
    fn crustacean_worker_remove(folder: RawText, name: RawText) -> *mut RawOperation;
    fn crustacean_worker_fresh_id(id: *mut RawUid);
    fn crustacean_worker_complain(folder: RawText, purpose: RawText, name: RawText);
}

#[derive(Clone, Copy)]
#[repr(C)]
pub struct RawUid([u64; 2]);

impl RawUid {
    pub const NONE: Self = Self([0; 2]);
}

impl From<Uid> for RawUid {
    fn from(id: Uid) -> Self {
        Self([id.first, id.second])
    }
}

impl From<RawUid> for Uid {
    fn from(RawUid([first, second]): RawUid) -> Self {
        Self { first, second }
    }
}

pub struct Name(pub String);

impl From<RawText> for Name {
    fn from(text: RawText) -> Self {
        Self(owned(&text))
    }
}

pub fn owned(text: &RawText) -> String {
    String::from_utf8_lossy(unsafe { text.as_slice() }).into_owned()
}

pub fn raw(text: &str) -> RawText {
    Items::from(text.as_bytes())
}

fn names(visit: impl FnOnce(Texts)) -> Vec<String> {
    let names: Vec<Name> = collected(visit);
    names.into_iter().map(|Name(name)| name).collect()
}

pub struct DataFolder(String);

impl DataFolder {
    pub fn at(path: &RawText) -> Self {
        Self(owned(path))
    }
}

impl Folder for DataFolder {
    fn files(&self, suffix: &str) -> Vec<String> {
        names(|found| unsafe { crustacean_worker_files(raw(&self.0), raw(suffix), found) })
    }

    fn directories(&self) -> Vec<String> {
        names(|found| unsafe { crustacean_worker_directories(raw(&self.0), found) })
    }

    fn holds(&self, name: &str) -> bool {
        unsafe { crustacean_worker_holds(raw(&self.0), raw(name)) != 0 }
    }
}

impl Cabinet for DataFolder {
    type Paper = FlowFile;

    fn open(&self, name: &str, access: Access) -> Operation<FlowFile> {
        let opening = unsafe { crustacean_worker_open(raw(&self.0), raw(name), access) };
        started(opening)
            .map(|opened| opened.and_then(FlowFile::received))
            .boxed_local()
    }

    fn holds(&self, name: &str) -> bool {
        Folder::holds(self, name)
    }

    fn remove(&self, name: &str) -> Operation<()> {
        finished(unsafe { crustacean_worker_remove(raw(&self.0), raw(name)) })
    }

    fn fresh_id(&self) -> Uid {
        let mut id = RawUid::NONE;
        unsafe { crustacean_worker_fresh_id(&mut id) };
        id.into()
    }

    fn complain(&self, purpose: &str, name: &str) {
        unsafe { crustacean_worker_complain(raw(&self.0), raw(purpose), raw(name)) };
    }
}

pub fn required<T>(outcome: Result<T, Fault>) -> T {
    outcome.unwrap_or_else(raised)
}
