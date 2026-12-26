use std::{ffi::CStr, mem::ManuallyDrop, rc::Rc};

use bytes::Bytes;
use crustacean_backup::container::local::{
    Draft, Folder, ReadAhead, Sheet, is_listed, simulated_block,
};
use crustacean_exported::exported;
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Hosted, Operation},
};
use crustacean_storage::host::File;

use crate::{
    flow::{Outcome, RawCompletion, RawOperation, finished},
    host::{FlowFile, FlowHost, RawFile},
    memory::Items,
};

unsafe extern "C-unwind" {
    fn crustacean_folder_sabotage(context: Items<u8>) -> Outcome;
    fn crustacean_folder_publish(file: *mut RawFile, path: Items<u8>) -> *mut RawOperation;
}

const HOST: FlowHost = FlowHost { id: [0; 2] };

#[derive(Clone)]
struct FlowFolder {
    block_bytes: i64,
}

impl Hosted for FlowFolder {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &HOST
    }
}

impl Folder for FlowFolder {
    fn block_bytes(&self) -> i64 {
        self.block_bytes
    }

    fn sabotage(&self, context: &'static CStr) -> Result<(), Fault> {
        let outcome = unsafe { crustacean_folder_sabotage(context.to_bytes().into()) };
        outcome.finished()
    }
}

struct FlowSheet {
    file: FlowFile,
    path: Bytes,
}

impl Sheet for FlowSheet {
    fn write(&self, offset: i64, contents: Bytes) -> Operation<()> {
        let (first, length) = (contents.as_ptr(), contents.len());
        unsafe { self.file.write_from(first, length, offset, contents) }
    }

    fn truncate(&self, bytes: i64) -> Operation<()> {
        self.file.truncate(bytes)
    }

    fn sync(&self) -> Operation<()> {
        self.file.sync()
    }

    fn publish(self) -> Operation<()> {
        let file = ManuallyDrop::new(self.file);
        finished(unsafe { crustacean_folder_publish(file.as_ptr(), self.path.as_ref().into()) })
    }
}

pub struct FlowDraft(Rc<Draft<FlowFolder, FlowSheet>>);

#[exported]
pub unsafe extern "C-unwind" fn crustacean_folder_draft_start(
    file: u64,
    path: Items<u8>,
    block_bytes: i64,
) -> *mut FlowDraft {
    let sheet = FlowSheet {
        file: FlowFile::received(file).expect("an opened file exists"),
        path: unsafe { path.to_bytes() },
    };
    let draft = Draft::start(FlowFolder { block_bytes }, sheet);
    Box::into_raw(Box::new(FlowDraft(Rc::new(draft))))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_folder_draft_drop(draft: *mut FlowDraft) {
    drop(unsafe { Box::from_raw(draft) });
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_folder_draft_bytes(draft: *const FlowDraft) -> i64 {
    unsafe { &*draft }.0.bytes()
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_folder_draft_append(
    draft: *const FlowDraft,
    contents: Items<u8>,
    completion: RawCompletion,
) -> u64 {
    let draft = unsafe { &*draft }.0.clone();
    let contents = unsafe { contents.to_bytes() };
    completion.run(async move { draft.append(&contents).await })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_folder_draft_finish(
    draft: *const FlowDraft,
    completion: RawCompletion,
) -> u64 {
    let draft = unsafe { &*draft }.0.clone();
    completion.run(async move { draft.finish().await })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_folder_lists(path: Items<u8>) -> i32 {
    let path = String::from_utf8_lossy(unsafe { path.as_slice() });
    is_listed(&path, HOST.setting()).into()
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_folder_simulated_block(path: Items<u8>) -> i64 {
    let path = String::from_utf8_lossy(unsafe { path.as_slice() });
    simulated_block(&HOST, &path)
}

#[exported]
pub extern "C-unwind" fn crustacean_folder_simulated_read_ahead() -> ReadAhead {
    ReadAhead::simulated(&HOST)
}
