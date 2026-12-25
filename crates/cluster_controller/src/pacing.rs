use crustacean_runtime::{fault::Fault, host::Host, priority::Priority};

#[derive(Clone, Copy, Debug)]
pub struct Interlude {
    pub seconds: f64,
    pub laps: u32,
}

impl Interlude {
    pub async fn pass(self, host: &impl Host) -> Result<(), Fault> {
        let lap = self.seconds / f64::from(self.laps);
        for _ in 0..self.laps {
            host.pause(lap, Priority::LOW).await?;
        }
        Ok(())
    }
}
