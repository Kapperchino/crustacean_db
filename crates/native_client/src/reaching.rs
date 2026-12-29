use crustacean_core::{error::ErrorCode, version::Version};
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
};
use futures::TryFutureExt;

use crate::{race::first, reading::Rest};

pub trait Reaching: Host {
    fn proxies_changed(&self) -> Operation<()>;
    fn ask(&self) -> Operation<()>;
    fn accept(&self) -> Version;
    fn complain(&self, fault: Fault);
}

#[derive(Clone, Copy)]
enum Heard {
    NewProxies,
    Reply,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Stage {
    Behind,
    Reached,
}

async fn attempt(reaching: &impl Reaching, wanted: Version, rest: Rest) -> Result<Stage, Fault> {
    let heard = first(
        reaching.proxies_changed().map_ok(|()| Heard::NewProxies),
        reaching.ask().map_ok(|()| Heard::Reply),
    )
    .await?;
    match heard {
        Heard::NewProxies => Ok(Stage::Behind),
        Heard::Reply if reaching.accept() >= wanted => Ok(Stage::Reached),
        Heard::Reply => reaching
            .pause(rest.seconds, rest.priority)
            .await
            .map(|()| Stage::Behind),
    }
}

pub async fn reach(
    reaching: impl Reaching,
    wanted: Version,
    rest: Rest,
    jittered: f64,
) -> Result<(), Fault> {
    let mut stage = Stage::Behind;
    while stage == Stage::Behind {
        stage = match attempt(&reaching, wanted, rest).await {
            Err(Fault {
                code:
                    ErrorCode::BATCH_TRANSACTION_THROTTLED | ErrorCode::GRV_PROXY_MEMORY_LIMIT_EXCEEDED,
                ..
            }) => reaching
                .pause_about(jittered, Priority::DEFAULT_DELAY)
                .await
                .map(|()| Stage::Behind)?,
            outcome => outcome.inspect_err(|fault| reaching.complain(*fault))?,
        };
    }
    Ok(())
}
