#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Coordinator {
    Kept,
    Excluded,
    Unreachable,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ExclusionCheck {
    pub tolerance: i32,
    pub excluded: i32,
}

impl ExclusionCheck {
    pub fn of(coordinators: &[Coordinator]) -> Self {
        let count = |kind| coordinators.iter().filter(|held| **held == kind).count() as i32;
        Self {
            tolerance: (coordinators.len() as i32 - 1) / 2 - count(Coordinator::Unreachable),
            excluded: count(Coordinator::Excluded),
        }
    }

    pub fn is_safe(&self) -> bool {
        self.excluded <= self.tolerance
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unreachable_coordinators_use_up_the_tolerance() {
        use Coordinator::{Excluded, Kept, Unreachable};
        let is_safe = |coordinators: &[Coordinator]| ExclusionCheck::of(coordinators).is_safe();
        assert!(is_safe(&[Kept]));
        assert!(!is_safe(&[Excluded]));
        assert!(is_safe(&[Excluded, Kept, Kept]));
        assert!(!is_safe(&[Excluded, Unreachable, Kept]));
        assert!(is_safe(&[Excluded, Unreachable, Kept, Kept, Kept]));
    }
}
