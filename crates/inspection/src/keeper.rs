use crustacean_runtime::{
    coded,
    fault::Fault,
    host::{Host, Operation},
};

use crate::{patience::within, settings::is_late};

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Health {
    pub reaches_service: bool,
    pub reaches_proxy: bool,
    pub updated: f64,
}

coded!(Health {
    reaches_service,
    reaches_proxy,
    updated
});

impl Health {
    fn unreachable(host: &impl Host) -> Self {
        Self {
            reaches_service: false,
            reaches_proxy: false,
            updated: host.now(),
        }
    }
}

pub async fn health(
    host: impl Host,
    patience: f64,
    examination: Option<Operation<Health>>,
) -> Result<Health, Fault> {
    let found = match examination {
        Some(examination) => within(&host, patience, examination).await,
        None => Ok(Health::unreachable(&host)),
    };
    match found {
        Err(fault) if is_late(&fault) => Ok(Health::unreachable(&host)),
        settled => settled,
    }
}
