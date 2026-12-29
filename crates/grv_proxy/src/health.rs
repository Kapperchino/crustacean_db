use std::convert::Infallible;

use crustacean_runtime::{fault::Fault, host::Operation};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Depth {
    Summary,
    Detailed,
}

pub trait HealthDesk: 'static {
    fn request(&self) -> Operation<Depth>;
    fn reply(&self, depth: Depth);
}

pub async fn report_health(desk: impl HealthDesk) -> Result<Infallible, Fault> {
    loop {
        let depth = desk.request().await?;
        desk.reply(depth);
    }
}
