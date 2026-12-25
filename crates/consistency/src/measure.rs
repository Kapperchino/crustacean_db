#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Selection {
    Chosen,
    PassedOver,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Sample {
    pub size: i64,
    pub probability: f64,
    pub weight: i64,
    pub selection: Selection,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SizeBounds {
    pub min: i64,
    pub max: i64,
    pub tolerance: i64,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct SplitRules {
    pub longest_key: usize,
    pub unfairness: f64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Position {
    PageStart,
    Later,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Fit {
    Fine,
    TooSmall,
    TooLarge,
}

#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct Measured {
    pub keys: usize,
    pub bytes: i64,
    pub sampled_bytes: i64,
    pub sampled_keys: usize,
    pub uncertain_keys: usize,
    pub variance: f64,
    first_bytes: i64,
    split_after: Option<i64>,
}

const DEVIATIONS: f64 = 7.0;
const FEWEST_UNCERTAIN_KEYS: usize = 30;
const FEWEST_SAMPLED_KEYS: usize = 5;

impl Measured {
    pub fn add(&mut self, position: Position, key: &[u8], sample: Sample, scale: &Scale) {
        self.keys += 1;
        self.bytes += sample.size;
        self.variance +=
            sample.probability * (1.0 - sample.probability) * (sample.weight as f64).powi(2);
        match sample.selection {
            Selection::Chosen => self.add_chosen(position, key, sample, scale),
            Selection::PassedOver => {}
        }
    }

    fn add_chosen(&mut self, position: Position, key: &[u8], sample: Sample, scale: &Scale) {
        self.sampled_bytes += sample.weight;
        self.sampled_keys += 1;
        self.uncertain_keys += usize::from(sample.probability < 1.0);
        self.first_bytes += match position {
            Position::PageStart => sample.weight,
            Position::Later => 0,
        };
        self.split_after = self
            .split_after
            .or_else(|| scale.divides(key, self.sampled_bytes));
    }

    pub fn is_divisible(&self, bounds: &SizeBounds) -> bool {
        self.sampled_keys > FEWEST_SAMPLED_KEYS && self.can_split(bounds)
    }

    pub fn can_split(&self, bounds: &SizeBounds) -> bool {
        let rest = self.split_after.map(|split| self.sampled_bytes - split);
        rest.is_some_and(|rest| rest > 0 && rest >= bounds.min)
    }

    pub fn deviation(&self) -> f64 {
        self.variance.sqrt()
    }

    pub fn fit(&self, bounds: &SizeBounds) -> Fit {
        let cushion = 3 * bounds.tolerance;
        match self.sampled_bytes {
            bytes if bytes < bounds.min - cushion => Fit::TooSmall,
            bytes if bytes - self.first_bytes > bounds.max + cushion => Fit::TooLarge,
            _ => Fit::Fine,
        }
    }

    pub fn surprise(&self) -> Option<f64> {
        let error = (self.bytes - self.sampled_bytes).abs() as f64;
        let deviation = self.deviation();
        (self.uncertain_keys > FEWEST_UNCERTAIN_KEYS && error > DEVIATIONS * deviation)
            .then(|| error / deviation)
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Scale {
    pub bounds: SizeBounds,
    pub rules: SplitRules,
}

impl Scale {
    fn divides(&self, key: &[u8], bytes: i64) -> Option<i64> {
        let largest = self.bounds.max as f64 * self.rules.unfairness / 2.0;
        let fair = bytes >= self.bounds.min && bytes as f64 <= largest;
        (fair && key.len() <= self.rules.longest_key).then_some(bytes)
    }
}
