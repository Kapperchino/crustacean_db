use crustacean_wire::interface::lineage::*;

use crate::support::*;

const STATES: [WaitState; 3] = [WaitState::Disk, WaitState::Network, WaitState::Running];

#[test]
fn lineage() {
    let mut golden = Golden::load(
        "lineage/",
        "servers/lineage.txt",
        include_str!("recorded/lineage.txt"),
    );
    golden.answer(
        "process",
        ProcessInterface {
            actor_lineage: stream(1),
        },
    );
    golden.message("get_process", ProcessInterfaceRequest { reply: reply(2) });
    golden.message(
        "get_lineage",
        ActorLineageRequest {
            first_state: WaitState::Network,
            last_state: WaitState::Running,
            begin: 3,
            end: 4,
            reply: reply(5),
        },
    );
    golden.each_answer("lineage", |size| ActorLineageReply {
        samples: many(size, |index| LineageSample {
            time: 6.5 + index as f64,
            states: hashed(index, |state| StateSamples {
                state: STATES[state],
                samples: numbered("sample", state),
            }),
        }),
    });
    golden.finish();
}
