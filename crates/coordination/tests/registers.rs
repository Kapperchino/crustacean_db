mod town;

use bytes::Bytes;
use crustacean_coordination::{
    coordinators::Coordinators,
    generation::Generation,
    identity::Identity,
    register::{Decision, Promise, Register},
};
use crustacean_runtime::{host::Operation, tasks::TaskId};
use town::{Mood, Town, for_each_seed};

const FIRST: &str = "simple:first@1.0.0.1:1";

fn settled<T: 'static>(town: &Town, operation: Operation<T>) -> T {
    let (sender, mut receiver) = futures::channel::oneshot::channel();
    TaskId::detach(Box::pin(async move {
        drop(sender.send(operation.await));
    }));
    town.live_until(crustacean_runtime::host::Host::now(town) + 60.0);
    receiver
        .try_recv()
        .expect("the operation is kept")
        .expect("the operation finishes")
        .expect("the operation succeeds")
}

#[test]
fn a_register_keeps_its_documented_promises() {
    for_each_seed(1..=50, |seed| {
        let town = Town::founded(seed, Mood::Calm);
        let cluster = town.found_cluster(FIRST, 1);
        let first = Generation {
            number: 0,
            owner: town.fresh_identity(),
        };
        let value = Bytes::from_static(b"Value1");
        let empty = settled(&town, cluster.read(0, first).answer);
        assert_eq!(
            empty,
            Register {
                promised: first,
                written: Generation::ZERO,
                value: None,
            }
        );
        assert_eq!(
            settled(&town, cluster.write(0, first, &value).answer),
            first
        );
        let written = settled(&town, cluster.read(0, Generation::ZERO).answer);
        assert_eq!(
            written,
            Register {
                promised: first,
                written: first,
                value: Some(value),
            }
        );
        assert_eq!(cluster.register(0), written);
    });
}

#[test]
fn a_register_never_moves_backwards_and_never_breaks_a_promise() {
    for_each_seed(1..=200, |seed| {
        let town = Town::founded(seed, Mood::Calm);
        (0..400_u64).fold(Register::default(), |before, step| {
            let generation = Generation {
                number: town.below(1 + step / 8),
                owner: Identity {
                    first: town.below(3),
                    second: 0,
                },
            };
            let value = Bytes::from(step.to_string());
            let after = match town.below(2) {
                0 => match before.clone().promise(generation) {
                    Promise::Raised(after) => {
                        assert!(before.promised < generation && after.promised == generation);
                        after
                    }
                    Promise::Unchanged(after) => {
                        assert!(generation <= after.promised && after == before);
                        after
                    }
                },
                _ => match before.clone().accept(generation, value.clone()) {
                    Decision::Accepted(after) => {
                        assert!(before.promised <= generation && before.written < generation);
                        assert_eq!((after.written, &after.value), (generation, &Some(value)));
                        after
                    }
                    Decision::Refused(after) => {
                        assert!(after == before && after.newest() >= generation);
                        after
                    }
                },
            };
            assert!(before.promised <= after.promised && before.written <= after.written);
            assert_eq!(
                Register::stored(Some(after.document()), &town),
                Ok(after.clone())
            );
            after
        });
    });
}
