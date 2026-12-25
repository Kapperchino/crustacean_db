use bytes::Bytes;
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Operation},
};

use crate::{database::Database, task_bucket::task::Task, uid::Uid};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Tally {
    ChecksStarted,
    Failures,
    TasksStarted,
    Idle,
    ChecksFinished,
}

pub trait Workshop: Clone + 'static {
    type Host: Host;
    type Database: Database;
    type Task: Task;
    type Craft: Craft<Self>;

    fn host(&self) -> &Self::Host;
    fn unique_id(&self) -> Uid;
    fn row_limit(&self) -> usize;
    fn blank_task(&self) -> Self::Task;
    fn craft(&self, kind: Option<&Bytes>) -> Result<Option<Self::Craft>, Fault>;
    fn count(&self, tally: Tally);
    fn publish_tallies(&self);
}

pub type TransactionOf<W> = <<W as Workshop>::Database as Database>::Transaction;

pub trait Craft<W: Workshop>: 'static {
    fn execute(&self, database: &W::Database, task: &W::Task) -> Operation<()>;
    fn finish(&self, transaction: &TransactionOf<W>, task: &W::Task) -> Operation<()>;
    fn blame(&self, database: &W::Database, task: &W::Task, fault: Fault) -> Operation<()>;
}
