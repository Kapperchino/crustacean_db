use bytes::Bytes;
use crustacean_exported::exported;
use crustacean_runtime::{codec::Coded, coded, fault::Fault};
use crustacean_status::{
    layers::{Horizon, Tree, Value},
    multi_version::Report,
};

use crate::{
    memory::{Collector, Items},
    status::asked,
};

struct Document(Tree);

impl Coded for Document {
    fn write(&self, output: &mut Vec<u8>) {
        Value::Tree(self.0.clone()).write(output);
    }

    fn read(input: &mut Bytes) -> Result<Self, Fault> {
        match Value::read(input)? {
            Value::Tree(tree) => Ok(Self(tree)),
            _ => Err(Fault::violated("a status document is an object")),
        }
    }
}

struct Merger {
    target: Document,
    source: Document,
}

coded!(Merger { target, source });

fn deliver(tree: Tree, receiver: &Collector<Items<u8>>) {
    let mut answer = Vec::new();
    Value::Tree(tree).write(&mut answer);
    receiver.extend([Items::from(answer.as_slice())]);
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_layers_merge(
    question: Items<u8>,
    horizon: u64,
    receiver: Collector<Items<u8>>,
) {
    let Merger { target, source } = unsafe { asked(&question) };
    let mut merged = target.0;
    Horizon(horizon).merge(&mut merged, source.0);
    deliver(merged, &receiver);
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_layers_clean(
    question: Items<u8>,
    horizon: u64,
    receiver: Collector<Items<u8>>,
) {
    let document: Document = unsafe { asked(&question) };
    deliver(Horizon(horizon).clean(document.0), &receiver);
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_layers_report_versions(
    question: Items<u8>,
    receiver: Collector<Items<u8>>,
) {
    let report: Report = unsafe { asked(&question) };
    deliver(report.into(), &receiver);
}
