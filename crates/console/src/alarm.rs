use crustacean_runtime::{eventual::Eventual, fault::Fault, host::Host, priority::Priority};

use crate::desk::Desk;

const DELAY: &str = "\nWARNING: Long delay (Ctrl-C to interrupt)\n";
const PATIENCE: f64 = 5.0;
const STATUS_PATIENCE: f64 = 7.0;

pub struct Alarm<D: Desk> {
    desk: D,
    armed: Option<Eventual<()>>,
}

impl<D: Desk> Alarm<D> {
    pub fn new(desk: D) -> Self {
        Self { desk, armed: None }
    }

    pub fn armed(&self) -> Option<Eventual<()>> {
        self.armed.clone()
    }

    pub fn silence(&mut self) {
        self.armed.take().inspect(Eventual::cancel);
    }

    pub fn arm(&mut self) {
        let desk = self.desk.clone();
        self.replace(async move {
            desk.host().pause(PATIENCE, Priority::DEFAULT_DELAY).await?;
            desk.warn(DELAY);
            desk.show_status().await
        });
    }

    pub fn arm_for_status(&mut self) {
        let desk = self.desk.clone();
        self.replace(async move {
            desk.host()
                .pause(STATUS_PATIENCE, Priority::DEFAULT_DELAY)
                .await?;
            desk.warn(DELAY);
            Ok(())
        });
    }

    fn replace(&mut self, work: impl Future<Output = Result<(), Fault>> + 'static) {
        self.silence();
        self.armed = Some(Eventual::launch(work));
    }
}
