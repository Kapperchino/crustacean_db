use std::{
    hash::{BuildHasher, RandomState},
    ops::RangeInclusive,
};

pub fn random(range: RangeInclusive<i64>) -> i64 {
    let choices = (range.end() - range.start() + 1).unsigned_abs();
    let drawn = RandomState::new().hash_one(0) % choices;
    range.start() + drawn as i64
}
