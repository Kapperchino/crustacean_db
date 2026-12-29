use std::iter::once;

use crustacean_core::{tag::Tag, version::Version};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Tenure {
    pub until: Version,
    pub tag: Tag,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reach {
    HeldTags,
    EveryTag,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Pop {
    pub version: Version,
    pub reach: Reach,
    pub every_tag_after: Version,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Popped {
    pub tags: Vec<Tag>,
    pub held: usize,
    pub every_tag_after: Version,
}

impl Pop {
    pub fn over(&self, held: &[Tenure], every: &[Tenure], current: Tag) -> Popped {
        let overdue = self.version > self.every_tag_after;
        let every_tag_after = match overdue {
            true => Version::LAST,
            false => self.every_tag_after,
        };
        match (overdue, self.reach) {
            (true, _) | (false, Reach::EveryTag) => Popped {
                tags: self.tags(every, self.kept(every), current),
                held: held.len(),
                every_tag_after,
            },
            (false, Reach::HeldTags) => {
                let kept = self.kept(held);
                Popped {
                    tags: self.tags(held, kept, current),
                    held: kept,
                    every_tag_after,
                }
            }
        }
    }

    fn kept(&self, history: &[Tenure]) -> usize {
        history
            .iter()
            .rposition(|tenure| tenure.until >= self.version)
            .map_or(0, |last| last + 1)
    }

    fn tags(&self, history: &[Tenure], kept: usize, current: Tag) -> Vec<Tag> {
        let (kept, passed) = history.split_at(kept);
        let serving = kept.last().map_or(current, |tenure| tenure.tag);
        passed
            .iter()
            .rev()
            .map(|tenure| tenure.tag)
            .chain(once(serving))
            .collect()
    }
}
