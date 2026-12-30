use std::rc::Rc;

use crustacean_core::version::Version;
use crustacean_native_client::feed::progress::Progress;
use crustacean_native_network::station::Native;
use crustacean_runtime::host::{Hosted, Operation};
use futures::{FutureExt, TryFutureExt, future::try_join_all};

use crate::feeds::course::Course;

#[derive(Clone)]
pub struct Vigil {
    host: Native,
    course: Rc<Course>,
}

impl Vigil {
    pub fn over(host: &Native, course: &Rc<Course>) -> Self {
        Self {
            host: host.clone(),
            course: course.clone(),
        }
    }

    pub fn course(&self) -> &Rc<Course> {
        &self.course
    }
}

impl Hosted for Vigil {
    type Host = Native;

    fn host(&self) -> &Native {
        &self.host
    }
}

impl Progress for Vigil {
    fn end(&self) -> Version {
        self.course.end()
    }

    fn returned(&self) -> Version {
        self.course.returned.get()
    }

    fn most_seen(&self) -> Version {
        self.course.most_seen.get()
    }

    fn is_caught_up(&self) -> bool {
        self.course.behind.get() == 0
    }

    fn is_consumed(&self) -> bool {
        self.course.batches.is_empty()
    }

    fn servers_reach(&self, version: Version) -> Operation<()> {
        let servers = self.course.servers().into_iter();
        let late = servers.filter(|server| server.version() < version);
        let reached = late.map(|server| {
            server.wish(version);
            server.reaches(version)
        });
        let reached: Vec<_> = reached.collect();
        try_join_all(reached).map_ok(drop).boxed_local()
    }

    fn servers_drained(&self) -> Option<Operation<()>> {
        let sources = self.course.sources().into_iter();
        let waiting = sources.filter(|source| !source.is_empty());
        let emptied: Vec<_> = waiting.map(|source| source.emptied()).collect();
        (!emptied.is_empty()).then(|| try_join_all(emptied).map_ok(drop).boxed_local())
    }

    fn returns(&self, version: Version) -> Operation<()> {
        self.course.returned.at_least(version).boxed_local()
    }

    fn consumed(&self) -> Operation<()> {
        self.course.batches.emptied().boxed_local()
    }

    fn restarted(&self) -> Operation<()> {
        self.course.restarted().boxed_local()
    }

    fn standing_changed(&self) -> Operation<()> {
        self.course.behind.next_change().boxed_local()
    }

    fn advance(&self, version: Version) {
        self.course.returned.set(version);
    }
}
