use bytes::Bytes;
use crustacean_core::{error::ErrorCode, metrics::Metrics};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Remainder {
    Whole,
    Unfinished,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Fairness {
    pub limit: Metrics,
    pub share: f64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Splits {
    points: Vec<Bytes>,
    last: Bytes,
    used: Metrics,
}

impl Splits {
    pub fn after(last: Bytes, used: Metrics) -> Self {
        Self {
            points: Vec::new(),
            last,
            used,
        }
    }

    pub fn starting_at(begin: Bytes) -> Self {
        Self {
            points: vec![begin.clone()],
            last: begin,
            used: Metrics::default(),
        }
    }

    pub fn used(&self) -> Metrics {
        self.used
    }

    pub fn last(&self) -> &Bytes {
        &self.last
    }

    pub fn points(&self) -> &[Bytes] {
        &self.points
    }

    pub fn take(&mut self, points: Vec<Bytes>, used: Metrics) -> Result<(), ErrorCode> {
        let is_ordered = points.first().is_none_or(|first| *first > self.last);
        let taken = is_ordered
            .then_some(points)
            .ok_or(ErrorCode::ALL_ALTERNATIVES_FAILED)?;
        self.last = taken.last().unwrap_or(&self.last).clone();
        self.points.extend(taken);
        self.used = used;
        Ok(())
    }

    pub fn drop_small_end(&mut self, fairness: Fairness) -> Remainder {
        let is_small = self.used.fits(&(fairness.limit * fairness.share));
        match self.points.as_slice() {
            [.., previous, _] if is_small => {
                self.last = previous.clone();
                self.points.pop();
                Remainder::Unfinished
            }
            _ => Remainder::Whole,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Chunk {
    pub begin: Bytes,
    pub points: Vec<Bytes>,
}

pub fn joined(begin: Bytes, end: Bytes, chunks: Vec<Chunk>) -> Vec<Bytes> {
    let mut points: Vec<Bytes> = chunks
        .into_iter()
        .flat_map(|chunk| [chunk.begin].into_iter().chain(chunk.points))
        .skip(1)
        .collect();
    points.insert(0, begin);
    let is_closed = points.last() == Some(&end);
    points.extend((!is_closed).then_some(end));
    points
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MeasureTrouble {
    Moved,
    Early,
    Fatal,
}

impl From<ErrorCode> for MeasureTrouble {
    fn from(code: ErrorCode) -> Self {
        match code {
            ErrorCode::WRONG_SHARD_SERVER | ErrorCode::ALL_ALTERNATIVES_FAILED => Self::Moved,
            ErrorCode::FUTURE_VERSION => Self::Early,
            _ => Self::Fatal,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn keys(text: &'static str) -> Vec<Bytes> {
        text.split_terminator(',').map(Bytes::from).collect()
    }

    #[test]
    fn a_small_end_is_joined_with_the_piece_before_it() {
        let fairness = Fairness {
            limit: Metrics::of_bytes(30),
            share: 2.0 / 3.0,
        };
        let mut splits = Splits::starting_at(Bytes::from("a"));
        splits.take(keys("b,c"), Metrics::of_bytes(21)).unwrap();
        assert_eq!(splits.drop_small_end(fairness), Remainder::Whole);
        splits.take(keys(""), Metrics::of_bytes(20)).unwrap();
        assert_eq!(splits.drop_small_end(fairness), Remainder::Unfinished);
        assert_eq!(
            (splits.points(), splits.last()),
            (&*keys("a,b"), &Bytes::from("b"))
        );
    }

    #[test]
    fn points_out_of_order_are_refused() {
        let mut splits = Splits::after(Bytes::from("c"), Metrics::default());
        let refused = splits.take(keys("c,d"), Metrics::of_bytes(1));
        assert_eq!(refused, Err(ErrorCode::ALL_ALTERNATIVES_FAILED));
        assert_eq!(splits, Splits::after(Bytes::from("c"), Metrics::default()));
    }

    #[test]
    fn chunks_are_joined_at_shard_boundaries() {
        let chunk = |begin: &'static str, points| Chunk {
            begin: Bytes::from(begin),
            points: keys(points),
        };
        let join = |chunks| joined(Bytes::from("b"), Bytes::from("x"), chunks);
        assert_eq!(join(vec![chunk("a", "c"), chunk("m", "")]), keys("b,c,m,x"));
        assert_eq!(join(vec![chunk("a", "c,x")]), keys("b,c,x"));
        assert_eq!(join(vec![chunk("a", "")]), keys("b,x"));
    }
}
