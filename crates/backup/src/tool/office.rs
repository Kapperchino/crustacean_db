use std::{cell::Cell, rc::Rc};

use crustacean_runtime::{
    fault::Fault,
    host::{Host, Operation},
};

use crate::{
    container::{shelf::Shelf, telling::Calendar},
    database::Database,
    file::{
        cleaning::CleaningKnobs,
        depot::{Depot, Shop},
        submission::Place,
    },
    layers::{publishing::Rhythm, report::Vitals},
    replica::mirror::Mirror,
    tool::console::Terminal,
    uid::Uid,
};

#[derive(Clone, Copy, Debug, PartialEq)]
#[repr(C)]
pub struct OfficeKnobs {
    pub interval_seconds: i64,
    pub versions_per_second: i64,
    pub tasks: i64,
    pub spin_seconds: f64,
    pub rhythm: Rhythm,
    pub cleaning: CleaningKnobs,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[repr(C)]
pub struct Requests {
    pub failed: i64,
    pub successful: i64,
    pub bytes_sent: i64,
}

pub trait Office: Clone + 'static {
    type Host: Host;
    type Database: Database;
    type Depot: Depot<Host = Self::Host, Database = Self::Database>;
    type Mirror: Mirror<Host = Self::Host, Database = Self::Database>;
    type Shelf: Shelf<Host = Self::Host>;
    type Calendar: Calendar;
    type Terminal: Terminal;

    fn host(&self) -> &Self::Host;
    fn terminal(&self) -> &Self::Terminal;
    fn calendar(&self) -> Self::Calendar;
    fn time_format(&self) -> String;
    fn knobs(&self) -> OfficeKnobs;
    fn unique_id(&self) -> Uid;
    fn agent_id(&self) -> Uid;
    fn trace(&self);
    fn has_file(&self, path: &str) -> bool;
    fn save(&self, path: &str, contents: &[u8]) -> Result<(), Fault>;
    fn connect(&self, cluster_file: &str) -> Result<Self::Database, Fault>;
    fn join(&self, cluster_file: &str) -> Result<Self::Database, String>;
    fn files(&self) -> Shop<Self::Depot>;
    fn mirror(&self, source: &Self::Database) -> Shop<Self::Mirror>;
    fn open(&self, place: &Place) -> Result<Self::Shelf, Fault>;
    fn opening_error(&self) -> String;
    fn create(&self, shelf: &Self::Shelf) -> Operation<()>;
    fn delete(&self, shelf: &Self::Shelf, deleted: Rc<Cell<i32>>) -> Operation<()>;
    fn containers(&self, place: &Place) -> Operation<Vec<String>>;
    fn address_towards(&self, database: &Self::Database) -> Result<String, Fault>;
    fn vitals(&self, database: &Self::Database, address: &str) -> Vitals;
    fn requests(&self) -> Requests;
}
