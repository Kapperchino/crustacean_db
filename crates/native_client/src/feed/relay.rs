use crustacean_core::version::Version;
use crustacean_runtime::{
    eventual::Eventual,
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
    tasks::{awaited, checkpoint},
};
use futures::future::{Either, select};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Delivery {
    pub first: Version,
    pub last: Version,
    pub least_of_server: Version,
    pub has_mutations: bool,
    pub is_latest: bool,
}

pub trait Relay: Host + Clone + 'static {
    fn failed(&self) -> Operation<()>;
    fn is_current(&self) -> bool;
    fn is_consumed(&self) -> bool;
    fn consumed(&self) -> Operation<()>;
    fn returned(&self) -> Version;
    fn next(&self) -> Version;
    fn advance(&self, version: Version);
    fn hear(&self) -> Operation<()>;
    fn adopt(&self) -> Delivery;
    fn deliver(&self);
    fn catch_up(&self);
    fn server_version(&self) -> Version;
    fn raise_server(&self, version: Version);
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Standing {
    Behind,
    Latest,
}

pub async fn relay(desk: impl Relay) -> Result<(), Fault> {
    let failed = desk.failed();
    let passing = Eventual::launch(pass_on(desk.clone())).into_future();
    let (Either::Left((outcome, _)) | Either::Right((outcome, _))) = select(failed, passing).await;
    outcome
}

async fn settle(desk: &impl Relay) -> Result<(), Fault> {
    awaited(desk.consumed()).await?;
    desk.pause(0.0, Priority::DEFAULT_DELAY).await
}

async fn return_through(desk: &impl Relay, version: Version) -> Result<(), Fault> {
    if version > desk.returned() {
        desk.advance(version);
    }
    match desk.is_current() {
        true => Ok(()),
        false => {
            checkpoint().await;
            Err(Fault::violated("only an abandoned stream is replaced"))
        }
    }
}

async fn pass_on(desk: impl Relay) -> Result<(), Fault> {
    settle(&desk).await?;
    assert!(desk.is_consumed());
    return_through(&desk, Version(desk.next().0 - 1)).await?;
    let mut standing = Standing::Behind;
    loop {
        desk.hear().await?;
        let delivery = desk.adopt();
        if delivery.has_mutations {
            assert!(delivery.first > desk.returned());
            desk.deliver();
            settle(&desk).await?;
        }
        return_through(&desk, delivery.last).await?;
        if standing == Standing::Behind && delivery.is_latest {
            standing = Standing::Latest;
            desk.catch_up();
        }
        let least = delivery.least_of_server;
        if least > desk.server_version() {
            desk.raise_server(least);
        }
        checkpoint().await;
    }
}
