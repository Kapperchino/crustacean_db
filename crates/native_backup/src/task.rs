use std::{cell::RefCell, collections::BTreeMap, rc::Rc};

use bytes::Bytes;
use crustacean_backup::{database::Row, task_bucket::task::Task};
use crustacean_core::version::Version;
use crustacean_runtime::{
    host::{Host, Operation},
    permits::{Permit, Permits},
    priority::Priority,
};
use futures::FutureExt;

struct Sheet {
    key: Bytes,
    deadline: Version,
    parameters: BTreeMap<Bytes, Bytes>,
}

struct Assignment<H: Host> {
    sheet: RefCell<Sheet>,
    extending: Rc<Permits<H>>,
}

pub struct NativeTask<H: Host>(Rc<Assignment<H>>);

impl<H: Host> Clone for NativeTask<H> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}

impl<H: Host> NativeTask<H> {
    pub fn blank(host: H) -> Self {
        Self(Rc::new(Assignment {
            sheet: RefCell::new(Sheet {
                key: Bytes::new(),
                deadline: Version(0),
                parameters: BTreeMap::new(),
            }),
            extending: Permits::new(host, 1),
        }))
    }
}

impl<H: Host> Task for NativeTask<H> {
    type Hold = Permit<H>;

    fn key(&self) -> Bytes {
        self.0.sheet.borrow().key.clone()
    }

    fn deadline(&self) -> Version {
        self.0.sheet.borrow().deadline
    }

    fn postpone(&self, deadline: Version) {
        self.0.sheet.borrow_mut().deadline = deadline;
    }

    fn claim(&self, key: &Bytes, deadline: Version) {
        let mut sheet = self.0.sheet.borrow_mut();
        sheet.key = key.clone();
        sheet.deadline = deadline;
    }

    fn find(&self, name: &[u8]) -> Option<Bytes> {
        self.0.sheet.borrow().parameters.get(name).cloned()
    }

    fn demand(&self, name: &[u8]) -> Bytes {
        let mut sheet = self.0.sheet.borrow_mut();
        let name = Bytes::copy_from_slice(name);
        sheet.parameters.entry(name).or_default().clone()
    }

    fn set(&self, name: &[u8], value: &[u8]) {
        let (name, value) = (Bytes::copy_from_slice(name), Bytes::copy_from_slice(value));
        self.0.sheet.borrow_mut().parameters.insert(name, value);
    }

    fn parameters(&self) -> Vec<Row> {
        let sheet = self.0.sheet.borrow();
        let parameters = sheet.parameters.iter();
        parameters
            .map(|(key, value)| Row {
                key: key.clone(),
                value: value.clone(),
            })
            .collect()
    }

    fn hold(&self) -> Operation<Permit<H>> {
        self.0
            .extending
            .clone()
            .take(1, Priority::DEFAULT_YIELD)
            .boxed_local()
    }
}
