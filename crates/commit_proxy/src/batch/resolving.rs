use crustacean_runtime::{
    fault::Fault,
    host::{Host, Operation},
};

use super::{
    BatchDesk, Domain, Encryption, Measure, Milestone, Phase, Queue, Visit, queueing::ResetRule,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Headers {
    Plain,
    Authenticated,
}

pub trait Resolving: BatchDesk {
    fn resolver_reset_rule(&self) -> ResetRule;
    fn last_resolver_reset(&self) -> f64;
    fn reset_resolvers(&self);
    fn ask_resolvers(&self) -> Result<(), Fault>;
    fn headers(&self) -> Headers;
    fn ask_ciphers(&self, domains: &[Domain]);
    fn release_versions_later(&self);
    fn rulings(&self) -> Operation<()>;
    fn ciphers(&self) -> Operation<()>;
}

pub async fn resolve(batch: &impl Resolving) -> Result<(), Fault> {
    let host = batch.host();
    let asked = host.now();
    let _visit = Visit::begin(batch, Phase::Resolution);
    batch.ask_resolvers()?;
    let encryption = batch.encryption();
    match encryption {
        Encryption::Disabled => {}
        Encryption::ClusterAware => batch.ask_ciphers(&common_domains(batch)),
        Encryption::DomainAware => {
            let tenants = (0..batch.size()).filter_map(|index| batch.tenant(index));
            let domains: Vec<_> = common_domains(batch).into_iter().chain(tenants).collect();
            batch.ask_ciphers(&domains);
        }
    }
    batch.release_versions_later();
    let since_reset = host.now() - batch.last_resolver_reset();
    if batch
        .resolver_reset_rule()
        .is_due(batch.behind(Queue::Logs), since_reset)
    {
        batch.reset_resolvers();
    }
    batch.rulings().await?;
    batch.measure(Measure::Resolution, host.now() - asked);
    batch.mark(Milestone::Resolved);
    match encryption {
        Encryption::Disabled => Ok(()),
        Encryption::ClusterAware | Encryption::DomainAware => batch.ciphers().await,
    }
}

fn common_domains(batch: &impl Resolving) -> Vec<Domain> {
    let header = match batch.headers() {
        Headers::Plain => None,
        Headers::Authenticated => Some(Domain::HEADER),
    };
    [Domain::SYSTEM, Domain::DEFAULT]
        .into_iter()
        .chain(header)
        .collect()
}
