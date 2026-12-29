use std::convert::Infallible;

use crustacean_runtime::{fault::Fault, host::Operation};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Recruitment {
    Ours,
    Another,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Lineage {
    Next,
    Same,
    Distant,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Commits {
    Awaited,
    Accepted,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Sighting {
    pub recruitment: Recruitment,
    pub lineage: Lineage,
    pub commits: Commits,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum View {
    Nothing,
    OldGenerations,
    SourceGeneration,
    CurrentGeneration,
}

impl From<Sighting> for View {
    fn from(sighting: Sighting) -> Self {
        match (sighting.recruitment, sighting.lineage, sighting.commits) {
            (Recruitment::Another, _, _) => Self::Nothing,
            (Recruitment::Ours, Lineage::Next, _) => Self::OldGenerations,
            (Recruitment::Ours, Lineage::Same, _) => Self::SourceGeneration,
            (Recruitment::Ours, Lineage::Distant, Commits::Accepted) => Self::CurrentGeneration,
            (Recruitment::Ours, Lineage::Distant, Commits::Awaited) => Self::Nothing,
        }
    }
}

pub trait Follower: 'static {
    fn sighting(&self) -> Sighting;
    fn adopt(&self, view: View);
    fn news(&self) -> Operation<()>;
}

pub async fn follow_log_system(follower: impl Follower) -> Result<Infallible, Fault> {
    loop {
        follower.adopt(View::from(follower.sighting()));
        follower.news().await?;
    }
}
