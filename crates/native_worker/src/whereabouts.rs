use std::{cell::RefCell, fs, rc::Rc};

use bytes::Bytes;
use crustacean_core::error::ErrorCode;
use crustacean_native_network::cluster::Cluster;
use crustacean_runtime::{event::Event, fault::Fault, host::Host};

use crate::household::Household;

const HEADING: &str =
    "# DO NOT EDIT!\n# This file is auto-generated, it is not to be edited by hand";
const MALFORMED: Fault = Fault::genuine(ErrorCode::CONNECTION_STRING_INVALID);

#[derive(Clone)]
pub struct Whereabouts {
    household: Rc<Household>,
    cluster: Rc<RefCell<Cluster>>,
}

impl Whereabouts {
    pub fn new(household: Rc<Household>, cluster: Rc<RefCell<Cluster>>) -> Self {
        Self { household, cluster }
    }

    pub fn current(&self) -> Cluster {
        self.cluster.borrow().clone()
    }

    pub fn file(&self) -> String {
        self.household.cluster_file.display().to_string()
    }

    pub fn move_to(&self, connection: &Bytes) -> Result<(), Fault> {
        let moved: Cluster = String::from_utf8_lossy(connection)
            .parse()
            .map_err(|_| MALFORMED)?;
        let contents = format!("{HEADING}\n{moved}\n");
        let written = fs::write(&self.household.cluster_file, contents);
        written.iter().for_each(|()| {
            let updated = Event::info(c"ClusterFileUpdated")
                .unnamed()
                .detail(c"ConnectionString", moved.to_string());
            self.household.host().report(updated);
        });
        self.cluster.replace(moved);
        Ok(())
    }
}
