use bytes::Bytes;
use crustacean_backup::{
    database::{Database, Row, Rows},
    uid::Uid,
};
use crustacean_runtime::{fault::Fault, host::Host};

use crate::refusal::Refusal;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Connection {
    Server,
    Broadcast,
}

pub trait Records: Clone + 'static {
    type Host: Host;
    type Database: Database;
    fn host(&self) -> &Self::Host;
    fn database(&self, connection: Connection) -> Self::Database;
    fn unique_id(&self) -> Uid;
    fn protocol(&self) -> u64;
    fn row_limit(&self) -> usize;
}

pub struct Whole(pub Vec<Row>);

impl Whole {
    pub fn new(rows: Rows, limit: usize) -> Result<Self, Refusal> {
        match rows {
            Rows::Complete(rows) if rows.len() < limit => Ok(Self(rows)),
            Rows::Complete(_) | Rows::Limited(_) => Err(Refusal::contradiction(
                "a system range is read as a whole at once",
            )),
        }
    }
}

pub fn suffix<'a>(key: &'a Bytes, prefix: &[u8]) -> Result<&'a [u8], Fault> {
    let suffix = key.strip_prefix(prefix);
    let expected = || Refusal::contradiction("a row of a system range has the prefix of the range");
    Ok(suffix.ok_or_else(expected)?)
}
