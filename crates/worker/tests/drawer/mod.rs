use std::{
    cell::{Cell, RefCell},
    collections::BTreeMap,
    fmt::{Debug, Formatter},
    rc::Rc,
};

use bytes::Bytes;
use crustacean_core::error::ErrorCode;
use crustacean_runtime::{fault::Fault, host::Operation, promise::Promise};
use crustacean_wire::uid::Uid;
use crustacean_worker::cabinet::{Access, Cabinet, Paper};
use futures::{FutureExt, TryFutureExt};

use crate::bench::ready;

pub const FRESH: Uid = Uid {
    first: 0x0123_4567_89ab_cdef,
    second: 0xfedc_ba98_7654_3210,
};

type Files = Rc<RefCell<BTreeMap<String, Vec<u8>>>>;

#[derive(Clone, Default)]
pub enum Reading {
    #[default]
    Immediate,
    After(Promise<()>),
}

#[derive(Clone, Default)]
pub struct Drawer {
    pub files: Files,
    pub opened: Rc<RefCell<Vec<Access>>>,
    pub complaints: Rc<Cell<usize>>,
    pub refusal: Rc<Cell<Option<Fault>>>,
    pub reading: Reading,
}

impl Drawer {
    pub fn holding(name: &str, contents: &[u8]) -> Self {
        let drawer = Self::default();
        drawer
            .files
            .borrow_mut()
            .insert(name.to_owned(), contents.to_vec());
        drawer
    }

    pub fn contents(&self, name: &str) -> Vec<u8> {
        self.files.borrow()[name].clone()
    }
}

pub struct Sheet {
    reading: Reading,
    files: Files,
    name: String,
}

impl Debug for Sheet {
    fn fmt(&self, formatter: &mut Formatter) -> std::fmt::Result {
        formatter.write_str(&self.name)
    }
}

impl Paper for Sheet {
    fn size(&self) -> Operation<i64> {
        ready(Ok(self.files.borrow()[&self.name].len() as i64))
    }

    fn read(&self, length: i64) -> Operation<Bytes> {
        let contents = &self.files.borrow()[&self.name];
        let contents = Bytes::copy_from_slice(&contents[..length as usize]);
        match &self.reading {
            Reading::Immediate => ready(Ok(contents)),
            Reading::After(arrival) => arrival.promised().map_ok(move |()| contents).boxed_local(),
        }
    }

    fn write(&self, contents: Vec<u8>) -> Operation<()> {
        self.files.borrow_mut().insert(self.name.clone(), contents);
        ready(Ok(()))
    }

    fn sync(&self) -> Operation<()> {
        ready(Ok(()))
    }
}

impl Cabinet for Drawer {
    type Paper = Sheet;

    fn open(&self, name: &str, access: Access) -> Operation<Sheet> {
        self.opened.borrow_mut().push(access);
        let sheet = Sheet {
            reading: self.reading.clone(),
            files: self.files.clone(),
            name: name.to_owned(),
        };
        let missing = !self.holds(name);
        ready(match (self.refusal.get(), access) {
            (Some(refusal), _) => Err(refusal),
            (None, Access::Locked | Access::ReadOnly) if missing => {
                Err(Fault::genuine(ErrorCode::FILE_NOT_FOUND))
            }
            _ => Ok(sheet),
        })
    }

    fn holds(&self, name: &str) -> bool {
        self.files.borrow().contains_key(name)
    }

    fn remove(&self, name: &str) -> Operation<()> {
        self.files.borrow_mut().remove(name);
        ready(Ok(()))
    }

    fn fresh_id(&self) -> Uid {
        FRESH
    }

    fn complain(&self, _purpose: &str, _name: &str) {
        self.complaints.set(self.complaints.get() + 1);
    }
}

pub struct Written {
    pub release: &'static str,
    pub name: &'static str,
    pub contents: Vec<u8>,
}

pub fn written_by_upstream() -> Vec<Written> {
    include_str!("../upstream/files.txt")
        .lines()
        .map(|line| {
            let fields: Vec<&str> = line.split(' ').collect();
            let mut contents: Vec<u8> = (0..fields[3].len())
                .step_by(2)
                .map(|at| u8::from_str_radix(&fields[3][at..at + 2], 16).unwrap())
                .collect();
            contents.resize(fields[2].parse().unwrap(), 0);
            Written {
                release: fields[0],
                name: fields[1],
                contents,
            }
        })
        .collect()
}
