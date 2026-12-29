use crustacean_core::chained::ChainedMap;
use crustacean_runtime::event::{Event, Severity};

use crate::{identity::Id, urgency::Cause};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Part {
    ProposedSource,
    QueuedSource,
    LaunchedSource,
    LaunchedDestination,
}

type Counts = [[u32; 4]; Cause::ALL.len()];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Overflow {
    Counted,
    Summarized,
}

#[derive(Default)]
pub struct Census(ChainedMap<Id, Counts>);

impl Census {
    pub fn count(&mut self, servers: &[Id], cause: Cause, part: Part) {
        servers.iter().for_each(|server| {
            let mut counts = self.0.get(server).copied().unwrap_or_default();
            counts[cause as usize][part as usize] += 1;
            self.0.insert(*server, counts);
        });
    }

    pub fn clear(&mut self) {
        self.0.clear();
    }

    pub fn of(&self, server: Id, cause: Cause, part: Part) -> u32 {
        self.0
            .get(&server)
            .map_or(0, |counts| counts[cause as usize][part as usize])
    }

    pub fn report(&self, limit: usize, overflow: Overflow) -> Vec<Event> {
        let listed = self.0.iter().take(limit).map(|(server, counts)| {
            Cause::ALL
                .into_iter()
                .filter(|cause| counts[*cause as usize].iter().any(|count| *count > 0))
                .fold(
                    Event::info(c"DDQueueServerCounter").detail(c"ServerId", *server),
                    |event, cause| {
                        let [proposed, queued, left, arrived] = counts[cause as usize];
                        event.detail(
                            cause.counter(),
                            format!("{proposed} {queued} {left} {arrived}"),
                        )
                    },
                )
        });
        let excess = (self.0.len() > limit).then(|| {
            let event = Event::new(Severity::Warning, c"DDQueueServerCounterTooMany")
                .detail(c"Servers", self.0.len());
            match overflow {
                Overflow::Counted => event,
                Overflow::Summarized => event
                    .detail(
                        c"RemainedLaunchedSources",
                        self.beyond(limit, Part::LaunchedSource),
                    )
                    .detail(
                        c"RemainedLaunchedDestinations",
                        self.beyond(limit, Part::LaunchedDestination),
                    ),
            }
        });
        listed.chain(excess).collect()
    }

    fn beyond(&self, limit: usize, part: Part) -> String {
        self.0
            .iter()
            .skip(limit)
            .filter(|(_, counts)| counts.iter().any(|parts| parts[part as usize] > 0))
            .map(|(server, _)| server.summary() + ",")
            .collect()
    }
}
