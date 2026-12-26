use crustacean_runtime::{
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
    tasks::awaited,
};

const MOST_FAILURES: usize = 11;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Suspect {
    Gone,
    Known,
}

pub trait Quarantine: Host {
    fn hear(&self) -> Operation<()>;
    fn suspect(&self) -> Suspect;
    fn begin(&self);
    fn write(&self);
    fn commit(&self) -> Operation<()>;
    fn recover(&self, fault: Fault) -> Operation<()>;
    fn give_up(&self);
    fn let_go(&self);
}

async fn isolate(quarantine: &impl Quarantine) -> Result<(), Fault> {
    quarantine.begin();
    let mut failures = 0;
    quarantine.write();
    let mut outcome = quarantine.commit().await;
    while let Err(fault) = outcome {
        awaited(quarantine.recover(fault)).await?;
        failures += 1;
        outcome = match failures == MOST_FAILURES {
            true => {
                quarantine.give_up();
                Ok(())
            }
            false => {
                quarantine.write();
                quarantine.commit().await
            }
        };
    }
    quarantine.let_go();
    Ok(())
}

pub async fn quarantine(quarantine: impl Quarantine) -> Result<(), Fault> {
    loop {
        awaited(quarantine.hear()).await?;
        quarantine.pause(0.0, Priority::DEFAULT_DELAY).await?;
        if quarantine.suspect() == Suspect::Known {
            isolate(&quarantine).await?;
        }
    }
}
