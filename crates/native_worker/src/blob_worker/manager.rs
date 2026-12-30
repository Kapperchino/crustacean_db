use std::rc::Rc;

use crustacean_granules::worker::world::{Manager, Notice, Pace, Status};
use crustacean_native_network::service::{Caller, Outflow};
use crustacean_runtime::{fault::Fault, host::Operation};
use crustacean_wire::{domain::Flag, interface::blob_worker::GranuleStatusReply, uid::Uid};
use futures::{FutureExt, future::ready};

const WAITING_BYTES: i64 = 10_000;

#[derive(Clone)]
pub enum NativeManager {
    Nobody,
    Listening(Rc<Outflow<GranuleStatusReply>>),
}

impl NativeManager {
    pub fn listening(caller: Caller<GranuleStatusReply>) -> Self {
        let outflow = Outflow::open(caller, WAITING_BYTES);
        outflow.map_or(Self::Nobody, |outflow| Self::Listening(Rc::new(outflow)))
    }
}

impl PartialEq for NativeManager {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Nobody, Self::Nobody) => true,
            (Self::Listening(one), Self::Listening(other)) => Rc::ptr_eq(one, other),
            _ => false,
        }
    }
}

fn flag(is_raised: bool) -> Flag {
    match is_raised {
        true => Flag::On,
        false => Flag::Off,
    }
}

impl Manager for NativeManager {
    fn ready(&self) -> Operation<()> {
        match self {
            Self::Nobody => ready(Ok(())).boxed_local(),
            Self::Listening(outflow) => {
                let outflow = outflow.clone();
                async move { outflow.ready().await }.boxed_local()
            }
        }
    }

    fn send(&self, status: &Status) -> Result<(), Fault> {
        let Status {
            granule, notice, ..
        } = status;
        let [first, second] = granule.0;
        match self {
            Self::Nobody => Ok(()),
            Self::Listening(outflow) => outflow.send(|consignment| GranuleStatusReply {
                acknowledge: consignment.acknowledge,
                sequence: consignment.sequence,
                range: status.range.clone(),
                split: flag(*notice != Notice::Mergeable),
                write_hot_split: flag(*notice == Notice::Split(Pace::WriteHot)),
                initial_split_too_big: flag(*notice == Notice::TooBig),
                continue_epoch: status.continued.epoch,
                continue_sequence: status.continued.seqno,
                granule: Uid { first, second },
                start_version: status.since,
                blocked_version: status.blocked,
                merge_candidate: flag(*notice == Notice::Mergeable),
                original_epoch: status.original.epoch,
                original_sequence: status.original.seqno,
                proposed_split_key: status.proposed_split.clone(),
            }),
        }
    }

    fn refuse(&self, fault: Fault) {
        match self {
            Self::Nobody => {}
            Self::Listening(outflow) => outflow.end(fault.code),
        }
    }

    fn limit(&self) {}
}
