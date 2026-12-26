use crustacean_runtime::{
    fault::Fault,
    host::{Host, Operation},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Access {
    ReadWrite,
    ReadOnly,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Counted {
    Everything,
    Mutations,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Load {
    pub mutations: usize,
    pub write_conflicts: usize,
    pub bytes: u64,
    pub mutation_bytes: u64,
    pub counted: Counted,
    pub limit: u64,
    pub access: Access,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Departure {
    Leaving,
    Empty,
    Forbidden,
    TooLarge,
}

impl From<Load> for Departure {
    fn from(load: Load) -> Self {
        let bytes = match load.counted {
            Counted::Everything => load.bytes,
            Counted::Mutations => load.mutation_bytes,
        };
        match (load.mutations + load.write_conflicts, load.access) {
            (0, _) => Self::Empty,
            (_, Access::ReadOnly) => Self::Forbidden,
            (_, Access::ReadWrite) if bytes > load.limit => Self::TooLarge,
            (_, Access::ReadWrite) => Self::Leaving,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Watches {
    None,
    Waiting,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Afterlife {
    Kept,
    Reset,
}

pub trait Committing: Host {
    fn commit(&self) -> Operation<()>;
    fn sample(&self);
    fn watches(&self) -> Watches;
    fn set_up_watches(&self);
    fn cancel_watches(&self, fault: Fault);
    fn spoil_stamp(&self);
    fn afterlife(&self) -> Afterlife;
    fn reset(&self);
}

fn part(committing: &impl Committing) {
    if committing.afterlife() == Afterlife::Reset {
        committing.reset();
    }
}

pub async fn commit(committing: impl Committing) -> Result<(), Fault> {
    let outcome = committing.commit().await;
    if outcome.is_ok() {
        committing.sample();
    }
    match (outcome, committing.watches()) {
        (Ok(()), Watches::Waiting) => committing.set_up_watches(),
        (Err(fault), Watches::Waiting) => committing.cancel_watches(fault),
        (_, Watches::None) => {}
    }
    if outcome.is_err() {
        committing.spoil_stamp();
    }
    part(&committing);
    outcome
}

#[cfg(test)]
mod tests {
    use super::*;

    const LOAD: Load = Load {
        mutations: 1,
        write_conflicts: 1,
        bytes: 30,
        mutation_bytes: 10,
        counted: Counted::Everything,
        limit: 30,
        access: Access::ReadWrite,
    };

    #[test]
    fn transactions_are_refused_in_order() {
        let empty = Load {
            mutations: 0,
            write_conflicts: 0,
            access: Access::ReadOnly,
            ..LOAD
        };
        let forbidden = Load {
            limit: 0,
            access: Access::ReadOnly,
            ..LOAD
        };
        let large = Load { limit: 29, ..LOAD };
        let old = Load {
            counted: Counted::Mutations,
            ..large
        };
        assert_eq!(Departure::from(LOAD), Departure::Leaving);
        assert_eq!(Departure::from(empty), Departure::Empty);
        assert_eq!(Departure::from(forbidden), Departure::Forbidden);
        assert_eq!(Departure::from(large), Departure::TooLarge);
        assert_eq!(Departure::from(old), Departure::Leaving);
    }
}
