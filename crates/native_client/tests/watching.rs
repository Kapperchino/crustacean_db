use std::{cell::RefCell, collections::VecDeque, rc::Rc};

use crustacean_bench::{bench::Bench, dice::Dice};
use crustacean_core::{error::ErrorCode, version::Version};
use crustacean_native_client::watching::{Rests, Watching, watch};
use crustacean_runtime::{
    eventual::Eventual,
    fault::Fault,
    host::{Hosted, Operation},
    priority::Priority,
};
use futures::{
    FutureExt,
    future::{pending, ready},
};

const MOVED: Fault = Fault::genuine(ErrorCode::WRONG_SHARD_SERVER);
const BROKEN: Fault = Fault::genuine(ErrorCode::BROKEN_PROMISE);
const RESTS: Rests = Rests {
    moved: 1.0,
    overloaded: 2.0,
    repeated: 3.0,
    priority: Priority::DEFAULT_DELAY,
};

#[derive(Clone)]
struct Client {
    bench: Bench,
    replies: Rc<RefCell<VecDeque<Result<i64, Fault>>>>,
    commits: Rc<RefCell<VecDeque<i64>>>,
    cluster: Cluster,
    told: Rc<RefCell<Vec<String>>>,
}

#[derive(Clone, Copy)]
enum Cluster {
    Steady,
    Changed,
}

impl Client {
    fn new(
        replies: impl IntoIterator<Item = Result<i64, Fault>>,
        commits: impl IntoIterator<Item = i64>,
        cluster: Cluster,
    ) -> Self {
        Self {
            bench: Bench::new(Dice::seeded(1)),
            replies: Rc::new(RefCell::new(replies.into_iter().collect())),
            commits: Rc::new(RefCell::new(commits.into_iter().collect())),
            cluster,
            told: Rc::default(),
        }
    }

    fn tell(&self, step: impl Into<String>) {
        self.told.borrow_mut().push(step.into());
    }

    fn told(&self) -> String {
        self.told.borrow().join(" ")
    }
}

impl Hosted for Client {
    type Host = Bench;

    fn host(&self) -> &Bench {
        &self.bench
    }
}

impl Watching for Client {
    fn locate(&self) -> Operation<()> {
        self.tell("locate");
        ready(Ok(())).boxed_local()
    }

    fn begin(&self) {}

    fn ask(&self, version: Version) -> Operation<i64> {
        self.tell(format!("ask {}", version.0));
        match self.replies.borrow_mut().pop_front() {
            Some(reply) => ready(reply).boxed_local(),
            None => pending().boxed_local(),
        }
    }

    fn cluster_changed(&self) -> Operation<()> {
        match self.cluster {
            Cluster::Steady => pending().boxed_local(),
            Cluster::Changed => ready(Ok(())).boxed_local(),
        }
    }

    fn answered(&self) {}

    fn committed(&self, _version: Version) -> Operation<i64> {
        ready(Ok(self.commits.borrow_mut().pop_front().unwrap_or(0))).boxed_local()
    }

    fn forget(&self) {
        self.tell("forget");
    }

    fn explain(&self, _fault: Fault) {}

    fn settle(&self, version: Version) {
        self.tell(format!("={}", version.0));
    }
}

#[test]
fn a_change_is_reported_once_it_is_committed() {
    let client = Client::new([Ok(7)], [9], Cluster::Steady);
    let work = Eventual::launch(watch(client.clone(), Version(5), RESTS));
    assert_eq!(work.outcome(), Some(&Ok(())));
    assert_eq!(client.told(), "locate ask 5 =7");
}

#[test]
fn a_change_lost_in_a_recovery_is_watched_again() {
    let client = Client::new(
        [Ok(7), Ok(50_000_008)],
        [50_000_007, 50_000_009],
        Cluster::Steady,
    );
    let work = Eventual::launch(watch(client.clone(), Version(5), RESTS));
    assert_eq!(work.outcome(), Some(&Ok(())));
    assert_eq!(client.told(), "locate ask 5 locate ask 50000007 =50000008");
}

#[test]
fn a_moved_shard_is_looked_up_again() {
    let client = Client::new([Err(MOVED), Ok(7)], [8], Cluster::Steady);
    let work = Eventual::launch(watch(client.clone(), Version(5), RESTS));
    client.bench.run_for(5.0);
    assert_eq!(work.outcome(), Some(&Ok(())));
    assert_eq!(client.told(), "locate ask 5 forget locate ask 5 =7");
}

#[test]
fn an_unknown_error_is_reported_after_a_rest() {
    let client = Client::new([Err(BROKEN)], [], Cluster::Steady);
    let work = Eventual::launch(watch(client.clone(), Version(5), RESTS));
    client.bench.run_for(2.0);
    assert_eq!(work.outcome(), None);
    client.bench.run_for(2.0);
    assert_eq!(work.outcome(), Some(&Err(BROKEN)));
}

#[test]
fn a_changed_cluster_ends_the_hope_for_a_reply() {
    let client = Client::new([], [], Cluster::Changed);
    let work = Eventual::launch(watch(client.clone(), Version(5), RESTS));
    client.bench.run_for(9.0);
    assert_eq!(work.outcome(), None);
    assert_eq!(client.told(), "locate ask 5");
}
