use crustacean_runtime::fault::Fault;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Halted {
    Moot,
    Failed(Fault),
}

impl From<Fault> for Halted {
    fn from(fault: Fault) -> Self {
        Self::Failed(fault)
    }
}

pub fn unless_moot<T>(outcome: Result<T, Halted>) -> Result<Option<T>, Fault> {
    match outcome {
        Ok(value) => Ok(Some(value)),
        Err(Halted::Moot) => Ok(None),
        Err(Halted::Failed(fault)) => Err(fault),
    }
}
