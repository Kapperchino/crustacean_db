use std::cell::{Cell, RefCell};

use bytes::Bytes;
use crustacean_core::error::ErrorCode;
use crustacean_native_client::wishes::{Parameter, Refusal};
use crustacean_runtime::fault::Fault;

use crate::tuning::Tuning;

const FIRST_API_WITH_SNAPSHOTS_OF_OWN_WRITES: i32 = 300;
const LARGEST_NUMBER: i64 = i32::MAX as i64;
const LARGEST_PERCENTAGE: i64 = 100;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Given {
    pub code: i32,
    pub value: Option<Bytes>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Consequence {
    Nothing,
    Relocated(Option<Bytes>),
    MovedToZone(Option<Bytes>),
}

pub struct Conduct {
    defaults: RefCell<Vec<Given>>,
    snapshots: Cell<i32>,
    most_watches: Cell<usize>,
    most_locations: Cell<usize>,
    doubt: Cell<f64>,
    absolute_most_watches: i64,
}

fn default_for(code: i32) -> Option<i32> {
    match code {
        405 | 500..=503 | 701 => Some(code),
        504 => Some(20),
        505 => Some(23),
        506 => Some(505),
        700 => Some(1100),
        702 => Some(712),
        _ => None,
    }
}

fn refused(refusal: Refusal) -> Fault {
    Fault::genuine(refusal.into())
}

impl Conduct {
    pub fn new(api_version: i32, tuning: &Tuning) -> Self {
        Self {
            defaults: RefCell::default(),
            snapshots: Cell::new(i32::from(
                api_version >= FIRST_API_WITH_SNAPSHOTS_OF_OWN_WRITES,
            )),
            most_watches: Cell::new(tuning.most_watches),
            most_locations: Cell::new(tuning.most_locations),
            doubt: Cell::new(0.0),
            absolute_most_watches: tuning.absolute_most_watches,
        }
    }

    pub fn defaults(&self) -> Vec<Given> {
        self.defaults.borrow().clone()
    }

    pub fn snapshots(&self) -> i32 {
        self.snapshots.get()
    }

    pub fn most_watches(&self) -> usize {
        self.most_watches.get()
    }

    pub fn doubt(&self) -> f64 {
        self.doubt.get()
    }

    pub fn most_locations(&self) -> usize {
        self.most_locations.get()
    }

    fn show_in_snapshots(&self, parameter: Parameter<'_>, step: i32) -> Result<(), Fault> {
        parameter.absent().map_err(refused)?;
        self.snapshots.set(self.snapshots.get() + step);
        Ok(())
    }

    pub fn choose(&self, code: i32, value: Option<&[u8]>) -> Result<Consequence, Fault> {
        let parameter = Parameter(value);
        let owned = || value.map(Bytes::copy_from_slice);
        let number = |range| parameter.number(range).map_err(refused);
        match (default_for(code), code) {
            (Some(code), _) => {
                let value = owned();
                self.defaults.borrow_mut().push(Given { code, value });
                Ok(Consequence::Nothing)
            }
            (None, 10) => {
                let most = number(0..=LARGEST_NUMBER)?;
                self.most_locations.set(most as usize);
                Ok(Consequence::Nothing)
            }
            (None, 20) => {
                let most = number(0..=self.absolute_most_watches)?;
                self.most_watches.set(most as usize);
                Ok(Consequence::Nothing)
            }
            (None, 22) => Ok(Consequence::Relocated(owned())),
            (None, 26) => self
                .show_in_snapshots(parameter, 1)
                .map(|()| Consequence::Nothing),
            (None, 27) => self
                .show_in_snapshots(parameter, -1)
                .map(|()| Consequence::Nothing),
            (None, 21) => Ok(Consequence::MovedToZone(owned())),
            (None, 900) => {
                let percentage = number(0..=LARGEST_PERCENTAGE)?;
                self.doubt
                    .set(percentage as f64 / LARGEST_PERCENTAGE as f64);
                Ok(Consequence::Nothing)
            }
            (None, 800) => parameter
                .absent()
                .map(|()| Consequence::Nothing)
                .map_err(refused),
            _ => Err(Fault::genuine(ErrorCode::INVALID_OPTION)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn options_of_a_database_become_defaults_of_its_transactions() {
        let conduct = Conduct::new(730, &Tuning::default());
        let second = 1_000_i64.to_le_bytes();
        assert_eq!(conduct.choose(500, Some(&second)), Ok(Consequence::Nothing));
        assert_eq!(conduct.choose(506, None), Ok(Consequence::Nothing));
        let codes: Vec<i32> = conduct.defaults().iter().map(|given| given.code).collect();
        assert_eq!(codes, [500, 505]);
        let unknown = Err(Fault::genuine(ErrorCode::INVALID_OPTION));
        assert_eq!(conduct.choose(999, None), unknown);
    }

    #[test]
    fn limits_are_checked() {
        let conduct = Conduct::new(730, &Tuning::default());
        let refused = Err(Fault::genuine(ErrorCode::INVALID_OPTION_VALUE));
        let too_many = (Tuning::default().absolute_most_watches + 1).to_le_bytes();
        assert_eq!(conduct.choose(20, Some(&too_many)), refused);
        assert_eq!(conduct.choose(26, Some(b"x")), refused);
        assert_eq!(conduct.choose(27, None), Ok(Consequence::Nothing));
        assert_eq!(conduct.snapshots(), 0);
        assert_eq!(Conduct::new(200, &Tuning::default()).snapshots(), 0);
    }
}
