use crustacean_runtime::host::Operation;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Pace {
    Hurried,
    Unhurried,
}

pub trait Facility {
    fn commit_queue(&self) -> Operation<()>;
    fn adopt(&self, work: Operation<()>);
    fn pace(&self) -> Pace;
}
