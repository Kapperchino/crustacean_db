use bytes::Bytes;

use crate::{address::RequestStream, codes, reply::ReplyPromise, requests, table};

codes!(WaitState: i32 => {
    Disk = 0,
    Network = 1,
    Running = 2,
});

table!(ProcessInterface = 985636 => { actor_lineage: RequestStream });

table!(ProcessInterfaceRequest = 7632546 => { reply: ReplyPromise<ProcessInterface> });

table!(StateSamples => { state: WaitState, samples: Bytes });

table!(LineageSample = 15785634 => { time: f64, states: Vec<StateSamples> });

table!(ActorLineageReply = 1887656 => { samples: Vec<LineageSample> });

table!(ActorLineageRequest = 11654765 => {
    first_state: WaitState,
    last_state: WaitState,
    begin: i64,
    end: i64,
    reply: ReplyPromise<ActorLineageReply>,
});

requests! {
    ProcessInterfaceRequest -> ProcessInterface,
    ActorLineageRequest -> ActorLineageReply,
}
