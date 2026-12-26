use std::cmp::Ordering;

use crustacean_core::version::Version;

use super::heap::Heap;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Head {
    version: Version,
    stream: usize,
}

impl PartialOrd for Head {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(other.version.cmp(&self.version))
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Round {
    pub version: Version,
    pub streams: Vec<usize>,
}

#[derive(Clone, Debug, Default)]
pub struct Merge(Heap<Head>);

impl Merge {
    pub fn offer(&mut self, stream: usize, version: Version) {
        self.0.push(Head { version, stream });
    }

    pub fn next_round(&mut self) -> Option<Round> {
        let version = self.0.top()?.version;
        let mut streams = Vec::new();
        while self.0.top().is_some_and(|head| head.version == version) {
            streams.extend(self.0.pop().map(|head| head.stream));
        }
        Some(Round { version, streams })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_round_takes_every_stream_at_the_lowest_version() {
        let mut merge = Merge::default();
        [(0, 7), (1, 5), (2, 5), (3, 6)]
            .into_iter()
            .for_each(|(stream, version)| merge.offer(stream, Version(version)));
        let mut round = merge.next_round().unwrap();
        round.streams.sort();
        assert_eq!((round.version, round.streams), (Version(5), vec![1, 2]));
        assert_eq!(merge.next_round().unwrap().streams, [3]);
        assert_eq!(merge.next_round().unwrap().streams, [0]);
        assert_eq!(merge.next_round(), None);
    }
}
