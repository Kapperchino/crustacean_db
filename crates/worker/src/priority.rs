use bytes::Bytes;
use crustacean_runtime::{
    event::{Event, Reporter, Severity},
    fault::Fault,
    host::{Host, Setting},
};

use crate::stamped::{IDENTITY_FILES, opened, stamped, taken};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Eligibility {
    Included,
    Excluded,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ControllerPriority {
    pub class_fitness: u8,
    pub eligibility: Eligibility,
    pub data_center_fitness: u8,
}

impl ControllerPriority {
    pub fn encoded(self) -> Vec<u8> {
        let excluded = match self.eligibility {
            Eligibility::Included => 0,
            Eligibility::Excluded => 1,
        };
        stamped(
            IDENTITY_FILES,
            &[self.class_fitness, excluded, self.data_center_fitness],
        )
    }

    pub fn read(host: &impl Host, path: &str, file: Bytes) -> Result<Option<Self>, Fault> {
        let mut contents = opened(host, file)?;
        let [class_fitness, excluded, data_center_fitness] = taken(host, &mut contents)?;
        let priority = Self {
            class_fitness,
            eligibility: match excluded {
                0 => Eligibility::Included,
                _ => Eligibility::Excluded,
            },
            data_center_fitness,
        };
        match (contents.len(), host.setting()) {
            (0, _) => Ok(Some(priority)),
            (_, Setting::Simulated) => {
                Err(Fault::violated("a fitness file ends after the priority"))
            }
            (_, Setting::Real) => {
                host.report(
                    Event::new(Severity::Alarm, c"FitnessFileCorrupted")
                        .by(Reporter::Nobody)
                        .detail(c"filePath", path.to_owned()),
                );
                Ok(None)
            }
        }
    }
}
