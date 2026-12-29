use std::{cell::RefCell, collections::VecDeque, rc::Rc};

use crustacean_bench::{bench::Bench, dice::Dice};
use crustacean_core::error::ErrorCode;
use crustacean_native_client::{
    multi_version::{Initialization, Origin, Protocol},
    switching::{Change, Held, Naming, Opening, SharedState, Situation, share},
};
use crustacean_runtime::{
    eventual::Eventual,
    fault::Fault,
    host::{Hosted, Operation},
};
use futures::{FutureExt, future::ready};

const OLD: Fault = Fault::genuine(ErrorCode::TRANSACTION_TOO_OLD);
const FATAL: Fault = Fault::genuine(ErrorCode::OPERATION_FAILED);
const CURRENT: Protocol = Protocol(0x0fdb_00b0_7300_0000);
const PATCHED: Protocol = Protocol(0x0fdb_00b0_7300_0001);
const LATER: Protocol = Protocol(0x0fdb_00b0_7400_0000);

#[test]
fn a_change_of_protocol_is_answered_by_the_client_at_hand() {
    let usual = Situation {
        initialization: Initialization::Created,
        known: Some(CURRENT),
        next: LATER,
        client: Some(Origin::Loaded),
        libraries_open: Opening::AtOnce,
    };
    let cases = [
        (usual, Change::Connect),
        (
            Situation {
                initialization: Initialization::Closed,
                ..usual
            },
            Change::Ignore,
        ),
        (
            Situation {
                next: PATCHED,
                ..usual
            },
            Change::Refresh,
        ),
        (
            Situation {
                known: None,
                next: CURRENT,
                ..usual
            },
            Change::Connect,
        ),
        (
            Situation {
                client: None,
                ..usual
            },
            Change::Disconnect,
        ),
        (
            Situation {
                libraries_open: Opening::WhenReady,
                ..usual
            },
            Change::ConnectWhenReady,
        ),
        (
            Situation {
                client: Some(Origin::BuiltIn),
                libraries_open: Opening::WhenReady,
                ..usual
            },
            Change::Connect,
        ),
    ];
    for (situation, change) in cases {
        assert_eq!(situation.change(), change, "{situation:?}");
    }
}

#[derive(Clone)]
struct Cluster {
    bench: Bench,
    told: Rc<RefCell<Vec<&'static str>>>,
    naming: Naming,
    names: Rc<RefCell<VecDeque<Result<(), Fault>>>>,
    held: Held,
}

impl Cluster {
    fn tell(&self, step: &'static str) {
        self.told.borrow_mut().push(step);
    }
}

impl Hosted for Cluster {
    type Host = Bench;

    fn host(&self) -> &Bench {
        &self.bench
    }
}

impl SharedState for Cluster {
    fn naming(&self) -> Naming {
        self.naming
    }

    fn read_name(&self) -> Operation<()> {
        self.tell("read");
        ready(self.names.borrow_mut().pop_front().unwrap()).boxed_local()
    }

    fn recover(&self, fault: Fault) -> Operation<()> {
        self.tell("recover");
        let outcome = match fault == OLD {
            true => Ok(()),
            false => Err(fault),
        };
        ready(outcome).boxed_local()
    }

    fn held(&self) -> Held {
        self.held
    }

    fn create(&self) {
        self.tell("create");
    }

    fn refuse(&self) {
        self.tell("refuse");
    }

    fn join(&self) -> Operation<()> {
        self.tell("join");
        ready(Ok(())).boxed_local()
    }
}

#[test]
fn databases_of_one_cluster_share_a_state() {
    use Naming::{ByCluster, ByConnection};
    let cases = [
        (ByConnection, vec![], Held::Nothing, Ok(()), "create"),
        (
            ByCluster,
            vec![Err(OLD), Ok(())],
            Held::OwnVersion,
            Ok(()),
            "read recover read join",
        ),
        (
            ByCluster,
            vec![Ok(())],
            Held::OtherVersion,
            Ok(()),
            "read refuse",
        ),
        (
            ByCluster,
            vec![Err(FATAL)],
            Held::Nothing,
            Err(FATAL),
            "read recover",
        ),
    ];
    for (naming, names, held, outcome, told) in cases {
        let cluster = Cluster {
            bench: Bench::new(Dice::seeded(1)),
            told: Rc::default(),
            naming,
            names: Rc::new(RefCell::new(names.into())),
            held,
        };
        let work = Eventual::launch(share(cluster.clone()));
        assert_eq!(work.outcome(), Some(&outcome));
        assert_eq!(cluster.told.borrow().join(" "), told);
    }
}
