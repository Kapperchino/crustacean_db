use std::collections::BTreeMap;

use crustacean_core::version::Version;
use crustacean_runtime::{
    fault::Fault,
    promise::{Promise, Promised},
};

use crate::{
    faults::OPERATION_OBSOLETE,
    network::{Identity, Turn},
    reader::Spill,
};

const NEARLY_NOW: f64 = 1.0e-6;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Mark {
    pub begin: Version,
    pub spill: Spill,
}

#[derive(Default)]
struct Track {
    marks: BTreeMap<i32, Promise<Mark>>,
    updated: f64,
}

pub struct Trackers {
    tracks: BTreeMap<[u64; 2], Track>,
    in_flight: i32,
    expiration: f64,
}

pub struct Expiry {
    pub expired: Vec<Promise<Mark>>,
    pub next: f64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Continuation {
    Agreed,
    Contradicted,
}

fn is_open(mark: &Promise<Mark>) -> bool {
    mark.promised().outcome().is_none()
}

impl Trackers {
    pub fn new(in_flight: i32, expiration: f64) -> Self {
        Self {
            tracks: BTreeMap::new(),
            in_flight,
            expiration,
        }
    }

    fn track(&mut self, cursor: Identity) -> &mut Track {
        self.tracks.entry(cursor.0).or_default()
    }

    pub fn retire(&mut self, turn: Turn, first: Mark) -> Result<Vec<Promise<Mark>>, Fault> {
        let is_late = turn.sequence >= self.in_flight;
        let oldest = turn.sequence.saturating_sub(self.in_flight);
        match is_late && !self.tracks.contains_key(&turn.cursor.0) {
            true => Err(Fault::genuine(OPERATION_OBSOLETE)),
            false => {
                let marks = &mut self.track(turn.cursor).marks;
                if turn.sequence == 0 {
                    marks.entry(0).or_insert_with(|| {
                        let promise = Promise::default();
                        promise.settle(Ok(first));
                        promise
                    });
                }
                let current = marks.split_off(&(oldest + 1));
                let retired = std::mem::replace(marks, current);
                Ok(retired.into_values().filter(is_open).collect())
            }
        }
    }

    pub fn await_turn(&mut self, turn: Turn, now: f64) -> Result<Promised<Mark>, Fault> {
        let track = self.track(turn.cursor);
        match track.marks.first_key_value() {
            Some((first, _)) if turn.sequence < *first => Err(Fault::genuine(OPERATION_OBSOLETE)),
            _ => {
                track.updated = now;
                Ok(track.marks.entry(turn.sequence).or_default().promised())
            }
        }
    }

    pub fn touch(&mut self, turn: Turn, now: f64) {
        self.track(turn.cursor).updated = now;
    }

    pub fn following(&mut self, turn: Turn) -> Promise<Mark> {
        let marks = &mut self.track(turn.cursor).marks;
        marks
            .entry(turn.sequence.wrapping_add(1))
            .or_default()
            .clone()
    }

    pub fn expire(&mut self, now: f64) -> Expiry {
        let expiration = self.expiration;
        let mut next = expiration;
        let expired = self
            .tracks
            .extract_if(.., |_, track| {
                let remaining = track.updated + expiration - now;
                let is_expired = remaining < NEARLY_NOW;
                if !is_expired {
                    next = next.min(remaining);
                }
                is_expired
            })
            .flat_map(|(_, track)| track.marks.into_values())
            .filter(is_open)
            .collect();
        Expiry { expired, next }
    }
}

impl Mark {
    pub fn follow(self, next: &Promise<Self>) -> Continuation {
        match next.promised().outcome() {
            None => {
                next.settle(Ok(self));
                Continuation::Agreed
            }
            Some(Ok(known)) if known.begin == self.begin => Continuation::Agreed,
            Some(_) => Continuation::Contradicted,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const CURSOR: Identity = Identity([7, 7]);

    fn turn(sequence: i32) -> Turn {
        Turn {
            cursor: CURSOR,
            sequence,
        }
    }

    fn mark(begin: i64) -> Mark {
        Mark {
            begin: Version(begin),
            spill: Spill::Partial,
        }
    }

    #[test]
    fn extreme_sequences_are_refused_or_wait_for_their_turn() {
        [i32::MIN, -1, i32::MAX].into_iter().for_each(|sequence| {
            let mut trackers = Trackers::new(2, 60.0);
            let unknown = trackers.retire(turn(sequence), mark(1)).map(|_| ());
            let expected = match sequence >= 2 {
                true => Err(Fault::genuine(OPERATION_OBSOLETE)),
                false => Ok(()),
            };
            assert_eq!(unknown, expected);
            assert!(trackers.retire(turn(0), mark(1)).is_ok());
            assert!(trackers.retire(turn(sequence), mark(1)).is_ok());
            let _awaited = trackers.await_turn(turn(sequence), 0.0);
            let next = trackers.following(turn(sequence));
            let expected = match sequence {
                -1 => Continuation::Contradicted,
                _ => Continuation::Agreed,
            };
            assert_eq!(mark(5).follow(&next), expected);
        });
    }

    fn sequences(trackers: &Trackers) -> Vec<i32> {
        trackers.tracks[&CURSOR.0].marks.keys().copied().collect()
    }

    #[test]
    fn a_late_sequence_of_an_unknown_cursor_is_obsolete() {
        let mut trackers = Trackers::new(3, 60.0);
        let late = trackers
            .retire(turn(3), mark(1))
            .map(|retired| retired.len());
        assert_eq!(late, Err(Fault::genuine(OPERATION_OBSOLETE)));
        assert!(trackers.retire(turn(2), mark(1)).is_ok());
    }

    #[test]
    fn the_first_sequence_begins_where_it_asks_and_later_ones_wait() {
        let mut trackers = Trackers::new(3, 60.0);
        assert!(trackers.retire(turn(1), mark(9)).is_ok());
        let second = trackers.await_turn(turn(1), 0.0).expect("it is current");
        assert!(second.outcome().is_none());
        assert!(trackers.retire(turn(0), mark(4)).is_ok());
        let first = trackers.await_turn(turn(0), 0.0).expect("it is current");
        assert_eq!(first.outcome(), Some(Ok(mark(4))));
        assert_eq!(
            mark(6).follow(&trackers.following(turn(0))),
            Continuation::Agreed
        );
        assert_eq!(second.outcome(), Some(Ok(mark(6))));
        assert_eq!(
            mark(5).follow(&trackers.following(turn(0))),
            Continuation::Contradicted
        );
    }

    #[test]
    fn sequences_beyond_the_window_are_retired() {
        let mut trackers = Trackers::new(3, 60.0);
        (0..3).for_each(|sequence| {
            assert!(trackers.retire(turn(sequence), mark(1)).is_ok());
            assert!(trackers.await_turn(turn(sequence), 0.0).is_ok());
        });
        let retired = trackers
            .retire(turn(4), mark(1))
            .map(|retired| retired.len());
        assert_eq!(retired, Ok(1));
        assert_eq!(sequences(&trackers), [2]);
        let outdated = trackers.await_turn(turn(1), 0.0).map(|_| ());
        assert_eq!(outdated, Err(Fault::genuine(OPERATION_OBSOLETE)));
    }

    #[test]
    fn idle_cursors_expire() {
        let mut trackers = Trackers::new(3, 60.0);
        assert!(trackers.await_turn(turn(1), 10.0).is_ok());
        let early = trackers.expire(50.0);
        assert!(early.expired.is_empty());
        assert_eq!(early.next, 20.0);
        let late = trackers.expire(70.0);
        assert_eq!(late.expired.len(), 1);
        assert_eq!(late.next, 60.0);
        assert!(trackers.tracks.is_empty());
    }
}
