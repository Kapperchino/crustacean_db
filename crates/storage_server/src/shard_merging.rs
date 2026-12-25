use std::ops::Range;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Tenure {
    Unassigned,
    Readable,
    Unsettled,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Plot {
    pub tenure: Tenure,
    pub shard: u64,
    pub desired: u64,
}

impl Plot {
    fn joins(&self, next: &Self) -> bool {
        self.tenure != Tenure::Unsettled && self == next
    }
}

pub fn estates(plots: &[Plot]) -> impl Iterator<Item = Range<usize>> {
    plots
        .chunk_by(Plot::joins)
        .scan(0, |end, estate| {
            let begin = *end;
            *end += estate.len();
            Some(begin..*end)
        })
        .filter(|estate| estate.len() > 1)
}
