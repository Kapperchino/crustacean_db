use crustacean_core::version::Version;
use crustacean_runtime::{
    event::{Event, Severity},
    eventual::Eventual,
    fault::Fault,
    host::Host,
    last_first::LastFirst,
    priority::Priority,
};

const FIRST: Version = Version(1);

pub type Servers = LastFirst<Eventual<Version>>;

pub async fn popped_transaction_state(
    host: &impl Host,
    generations: LastFirst<Servers>,
    longest_wait: f64,
) -> Result<Version, Fault> {
    let first: LastFirst<Eventual<()>> = generations
        .iter()
        .map(|servers| Eventual::quorum(servers.to_vec(), 1))
        .collect();
    let every = Eventual::all(first.to_vec());
    let limit = Eventual::launch(host.pause(longest_wait, Priority::DEFAULT_DELAY));
    every.or(limit.clone()).await?;
    if limit.is_settled() {
        host.report(Event::new(Severity::Alarm, c"PoppedTxsNotReady"));
    }
    let servers = generations.iter().flat_map(|servers| servers.iter());
    servers
        .filter_map(|popped| popped.outcome().copied())
        .try_fold(FIRST, |latest, popped| {
            popped.map(|popped| popped.max(latest))
        })
}
