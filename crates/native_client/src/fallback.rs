use crustacean_runtime::{
    fault::Fault,
    host::{Host, Operation},
};

use crate::chart::Direction;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Bound {
    Begin,
    End,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Extent {
    Empty,
    Rows,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Finding {
    pub direction: Direction,
    pub more: bool,
    pub from_first_key: bool,
    pub to_last_key: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Reach {
    pub from_start: bool,
    pub to_end: bool,
}

impl Finding {
    pub fn reach(&self) -> Reach {
        Reach {
            from_start: self.from_first_key && (self.direction == Direction::Forward || !self.more),
            to_end: self.to_last_key && (self.direction == Direction::Backward || !self.more),
        }
    }
}

pub trait Fallback: Host {
    fn resolve(&self, bound: Bound) -> Operation<()>;
    fn extent(&self) -> Extent;
    fn read(&self) -> Operation<()>;
    fn finding(&self) -> Finding;
    fn finish(&self, reach: Reach);
}

pub async fn read_resolved(fallback: impl Fallback) -> Result<(), Fault> {
    let begin = fallback.resolve(Bound::Begin);
    let end = fallback.resolve(Bound::End);
    begin.await?;
    end.await?;
    if fallback.extent() == Extent::Rows {
        fallback.read().await?;
        fallback.finish(fallback.finding().reach());
    }
    Ok(())
}
