use std::rc::Rc;

use crustacean_cluster_controller::headquarters::command;
use crustacean_runtime::{eventual::Eventual, fault::Fault};
use crustacean_wire::interface::worker::ControllerInterface;

use super::{bench::Bench, court::Court, switchboard::Inboxes};
use crate::{household::Household, whereabouts::Whereabouts};

pub struct Reign {
    pub household: Rc<Household>,
    pub whereabouts: Whereabouts,
    pub interface: ControllerInterface,
    pub inboxes: Rc<Inboxes>,
    pub defeat: Eventual<()>,
}

struct Session(Rc<Court>);

impl Drop for Session {
    fn drop(&mut self) {
        self.0.adjourn();
    }
}

impl Reign {
    pub async fn hold(self) -> Result<(), Fault> {
        let cluster = self.whereabouts.current();
        let court = Court::open(&self.household, self.interface, self.inboxes, cluster)?;
        let session = Session(court.clone());
        let outcome = command(Bench::new(court, self.whereabouts, self.defeat)).await;
        drop(session);
        outcome
    }
}
