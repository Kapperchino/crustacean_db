use bytes::Bytes;
use crustacean_runtime::fault::Fault;

use crate::mutation::Knob;

pub trait Dialect: 'static {
    fn knob(&self, document: Bytes) -> Result<Knob, Fault>;
}
