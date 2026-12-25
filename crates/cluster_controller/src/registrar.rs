use crustacean_runtime::{
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
};

const GATHERING: f64 = 0.001;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Standing {
    Unrecorded,
    Recorded,
    Serving,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Proxies {
    Provisional,
    Permanent,
}

pub trait Registry {
    type Host: Host;
    fn host(&self) -> &Self::Host;
    fn listen(&self);
    fn summons(&self) -> Operation<()>;
    fn announce(&self) -> Result<(), Fault>;
    fn standing(&self) -> Standing;
    fn publish_logs(&self);
    fn register(&self, proxies: Proxies) -> Operation<()>;
}

pub async fn keep_registered(registry: impl Registry) -> Result<(), Fault> {
    registry.listen();
    loop {
        registry.summons().await?;
        let host = registry.host();
        host.pause(GATHERING, Priority::DEFAULT_DELAY).await?;
        registry.listen();
        registry.announce()?;
        match registry.standing() {
            Standing::Unrecorded => registry.register(Proxies::Provisional).await?,
            Standing::Recorded => {}
            Standing::Serving => {
                registry.publish_logs();
                registry.register(Proxies::Permanent).await?;
            }
        }
    }
}
