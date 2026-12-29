use std::rc::Rc;

use crustacean_log::facility::{Facility, Pace};
use crustacean_runtime::{
    crew::Crew,
    host::{Host, Operation},
    trigger::Watched,
};
use crustacean_storage::{host::Volume, queue::DiskQueue};
use futures::FutureExt;

use super::deadline::{Condition, Limit, watched};

const LONGEST_COMMIT: Limit = Limit {
    seconds: 200.0,
    activity: c"TLogCommit",
};
const DEGRADED_AFTER: f64 = 5.0;

pub struct Workshop<H: Host, V: Volume> {
    pub host: H,
    pub queue: Rc<DiskQueue<V>>,
    pub crew: Rc<Crew>,
    pub condition: Rc<Watched<Condition>>,
}

impl<H: Host, V: Volume> Facility for Workshop<H, V> {
    fn commit_queue(&self) -> Operation<()> {
        let (host, condition) = (self.host.clone(), self.condition.clone());
        let committed = self.queue.commit().boxed_local();
        async move { watched(host, LONGEST_COMMIT, DEGRADED_AFTER, &condition, committed).await }
            .boxed_local()
    }

    fn adopt(&self, work: Operation<()>) {
        self.crew.add(work);
    }

    fn pace(&self) -> Pace {
        Pace::Hurried
    }
}
