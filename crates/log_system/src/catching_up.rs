use crustacean_core::version::Version;
use crustacean_runtime::{
    event::Event,
    eventual::Eventual,
    fault::Fault,
    host::{Host, Operation},
    last_first::LastFirst,
};

use crate::history::Uid;

const EVERYTHING: Version = Version(i64::MAX);

pub trait Laggards {
    type Host: Host;
    type Round;
    fn host(&self) -> &Self::Host;
    fn servers(&self) -> Vec<Uid>;
    fn recovered(&self) -> Version;
    fn open_round(&self, recovered: Version) -> Self::Round;
    fn ask(&self, round: &Self::Round, server: usize) -> Operation<Version>;
    fn publish(&self, recovered: Version);
}

pub async fn track_recovery(laggards: impl Laggards) -> Result<(), Fault> {
    loop {
        let recovered = answers(&laggards).await?;
        let recovered = recovered.into_iter().fold(EVERYTHING, Version::min);
        laggards.host().report(
            Event::info(c"TLogRecoveredVersion")
                .unnamed()
                .detail(c"RecoveredVersion", recovered.0),
        );
        laggards.publish(recovered);
    }
}

fn answers(laggards: &impl Laggards) -> impl Future<Output = Result<Vec<Version>, Fault>> {
    let recovered = laggards.recovered();
    let round = laggards.open_round(recovered);
    let servers = laggards.servers();
    let answers = servers.iter().enumerate();
    let answers: LastFirst<Eventual<Version>> = answers
        .map(|(place, server)| {
            laggards.host().report(
                Event::info(c"WaitingForTLogRecovery")
                    .unnamed()
                    .detail(c"Tlog", server.abbreviated())
                    .detail(c"PrevRecoveredVersion", recovered.0),
            );
            Eventual::launch(laggards.ask(&round, place))
        })
        .collect();
    drop(round);
    async move {
        Eventual::all(answers.to_vec()).await?;
        let versions = answers.iter().filter_map(Eventual::outcome);
        versions.copied().collect()
    }
}
