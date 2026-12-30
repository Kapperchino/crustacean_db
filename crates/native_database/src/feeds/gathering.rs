use std::{cell::RefCell, rc::Rc};

use crustacean_core::version::Version;
use crustacean_native_client::feed::{
    cursor::Cursor,
    gathering::{Content, Gathering, gather},
    merge::Round as Turn,
    part::follow_part,
};
use crustacean_native_network::station::Native;
use crustacean_runtime::{
    fault::Fault,
    host::{Hosted, Operation},
    shared::Shared,
};
use crustacean_wire::interface::feeds::VersionedMutations;
use futures::{
    FutureExt,
    future::{pending, select_all},
};

use crate::feeds::{
    course::Source,
    part::{Output, Scout},
    pursuit::{Pursuer, Round},
};

const LAST_EPOCH_END: &[u8] = b"\xff\xff/globals/lastEpochEnd";

struct Table {
    pursuer: Pursuer,
    sources: Vec<Source>,
    outputs: Vec<Output>,
    heads: RefCell<Vec<Option<VersionedMutations>>>,
    united: RefCell<Option<VersionedMutations>>,
}

#[derive(Clone)]
struct Gatherer(Rc<Table>);

impl Hosted for Gatherer {
    type Host = Native;

    fn host(&self) -> &Native {
        self.0.pursuer.host()
    }
}

fn joined(mut whole: VersionedMutations, part: VersionedMutations) -> VersionedMutations {
    let first = part.mutations.first();
    if first.is_some_and(|mutation| mutation.first != LAST_EPOCH_END) {
        whole.mutations.extend(part.mutations);
    }
    whole
}

impl Gathering for Gatherer {
    fn streams(&self) -> usize {
        self.0.sources.len()
    }

    fn failed(&self) -> Operation<()> {
        let endings: Vec<_> = self
            .0
            .sources
            .iter()
            .map(|source| source.failed())
            .collect();
        match endings.is_empty() {
            true => pending().boxed_local(),
            false => select_all(endings)
                .map(|(ending, _, _)| ending)
                .boxed_local(),
        }
    }

    fn hear(&self, stream: usize) -> Operation<i64> {
        let table = self.0.clone();
        async move {
            let batch = table.outputs[stream].next().await?;
            let version = batch.version;
            table.heads.borrow_mut()[stream] = Some(batch);
            Ok(version.0)
        }
        .boxed_local()
    }

    fn is_consumed(&self) -> bool {
        self.0.pursuer.0.course.batches.is_empty()
    }

    fn consumed(&self) -> Operation<()> {
        self.0.pursuer.0.course.batches.emptied().boxed_local()
    }

    fn returned(&self) -> Version {
        self.0.pursuer.0.course.returned.get()
    }

    fn advance(&self, version: Version) {
        self.0.pursuer.0.course.returned.set(version);
    }

    fn next(&self) -> Version {
        self.0.pursuer.0.begin.get()
    }

    fn unite(&self, round: &Turn) -> Content {
        let mut heads = self.0.heads.borrow_mut();
        let parts = round.streams.iter();
        let united = parts
            .filter_map(|stream| heads[*stream].take())
            .reduce(joined);
        self.0.pursuer.0.begin.set(Version(round.version.0 + 1));
        let content = match &united {
            Some(batch) if !batch.mutations.is_empty() => Content::Mutations,
            _ => Content::Nothing,
        };
        self.0.united.replace(united);
        content
    }

    fn deliver(&self) {
        let united = self.0.united.take();
        let batches = &self.0.pursuer.0.course.batches;
        batches.put(united.into_iter().collect());
    }
}

pub async fn gathered(pursuer: Pursuer, round: Round) -> Result<(), Fault> {
    let cursor = Cursor::over(pursuer.0.begin.get(), pursuer.0.course.end());
    let outputs: Vec<Output> = round.sources.iter().map(|_| Output::default()).collect();
    let scouts = round.sources.iter().zip(&round.servers).zip(&outputs);
    let scouts = scouts.map(|((source, server), output)| Scout {
        pursuer: pursuer.clone(),
        replaced: round.replaced.clone(),
        source: source.clone(),
        server: server.clone(),
        output: output.clone(),
        heard: Rc::default(),
    });
    let parts: Vec<Shared<()>> = scouts
        .map(|scout| Shared::launch(follow_part(scout, cursor)))
        .collect();
    let gathering = gather(Gatherer(Rc::new(Table {
        heads: RefCell::new(vec![None; outputs.len()]),
        sources: round.sources,
        united: RefCell::default(),
        outputs,
        pursuer,
    })));
    let outcome = gathering.await;
    drop(parts);
    outcome
}
