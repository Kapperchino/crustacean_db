#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Ring {
    pub newest: usize,
    pub length: usize,
}

impl Ring {
    fn place(&self, age_rank: usize) -> usize {
        (self.newest + 1 + age_rank) % self.length
    }

    pub fn find(&self, version: i64, held: impl Fn(usize) -> i64) -> Option<usize> {
        let mut earlier = 0..self.length;
        while !earlier.is_empty() {
            let middle = earlier.start + earlier.len() / 2;
            earlier = match held(self.place(middle)) < version {
                true => middle + 1..earlier.end,
                false => earlier.start..middle,
            };
        }
        Some(earlier.start)
            .filter(|rank| *rank < self.length)
            .map(|rank| self.place(rank))
            .filter(|place| held(*place) == version)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_held_version_is_found_wherever_the_ring_begins() {
        let versions = [0, 0, 5, 7, 9, 12];
        for newest in 0..versions.len() {
            let ring = Ring {
                newest,
                length: versions.len(),
            };
            let held = |place: usize| {
                let rank = (place + 2 * versions.len() - newest - 1) % versions.len();
                versions[rank]
            };
            for version in [5, 7, 9, 12] {
                let place = ring.find(version, held).expect("the version is held");
                assert_eq!(held(place), version);
            }
            for version in [1, 6, 11, 13] {
                assert_eq!(ring.find(version, held), None);
            }
        }
    }
}
