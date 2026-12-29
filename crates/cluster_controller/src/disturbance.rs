use crustacean_runtime::{fault::Fault, host::Operation};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Recovery {
    Underway,
    Complete,
}

pub trait Lookout {
    fn disturbance(&self) -> Operation<()>;
    fn recovery(&self) -> Recovery;
    fn register(&self);
}

pub async fn relay_disturbances(lookout: impl Lookout) -> Result<(), Fault> {
    let mut recovery = Recovery::Underway;
    while recovery == Recovery::Underway {
        lookout.disturbance().await?;
        recovery = lookout.recovery();
        match recovery {
            Recovery::Underway => lookout.register(),
            Recovery::Complete => {}
        }
    }
    Ok(())
}
