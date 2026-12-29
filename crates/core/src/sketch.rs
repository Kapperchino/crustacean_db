const CORRECTION: f64 = 1.009_886_528_622_274_4;
const A: f64 = 6.0 / 35.0;
const B: f64 = -3.0 / 5.0;
const C: f64 = 10.0 / 7.0;
const LEAST: f64 = 1e-18;

struct Scientific {
    significand: f64,
    exponent: i32,
}

fn scientific(value: f64) -> Scientific {
    const BIAS: u64 = 1_022;
    let bits = value.to_bits();
    let exponent = (bits >> 52 & 0x7ff) as i32 - BIAS as i32;
    Scientific {
        significand: f64::from_bits(bits & !(0x7ff << 52) | BIAS << 52),
        exponent,
    }
}

fn quick_logarithm(value: f64) -> f64 {
    let Scientific {
        significand,
        exponent,
    } = scientific(value);
    let s = significand.mul_add(2.0, -1.0);
    let cubic = A.mul_add(s, B).mul_add(s, C);
    cubic.mul_add(s, f64::from(exponent)) - 1.0
}

fn quick_power(index: f64) -> f64 {
    let exponent = index.floor();
    let d0 = B.mul_add(B, -(3.0 * A * C));
    let constant = (2.0 * B * B).mul_add(B, -(9.0 * A * B * C));
    let d1 = (-(27.0 * A * A)).mul_add(index - exponent, constant);
    let root = d1.mul_add(d1, -(4.0 * d0 * d0 * d0)).sqrt();
    let p = ((d1 - root) / 2.0).cbrt();
    let significand = -(B + p + d0 / p) / (3.0 * A) + 1.0;
    significand / 2.0 * 2f64.powi(exponent as i32 + 1)
}

#[derive(Clone, Debug)]
pub struct Sketch {
    growth: f64,
    scale: f64,
    middle: usize,
    zeros: u64,
    population: u64,
    buckets: Vec<u32>,
    least: f64,
    greatest: f64,
    sum: f64,
}

impl Sketch {
    pub fn accurate_to(error: f64) -> Self {
        let growth = (1.0 + error) / (1.0 - error);
        let scale = CORRECTION * 2f64.ln() / growth.ln();
        let middle = (quick_logarithm(1.0 / LEAST) * scale).ceil() as usize;
        Self {
            growth,
            scale,
            middle,
            zeros: 0,
            population: 0,
            buckets: vec![0; 2 * middle],
            least: f64::MAX,
            greatest: -f64::MAX,
            sum: 0.0,
        }
    }

    fn place(&self, sample: f64) -> usize {
        ((quick_logarithm(sample) * self.scale).ceil() + self.middle as f64) as usize
    }

    fn value(&self, place: usize) -> f64 {
        let index = (place as f64 - self.middle as f64) / self.scale;
        quick_power(index) * 2.0 / (1.0 + self.growth)
    }

    pub fn add(&mut self, sample: f64) {
        match sample <= LEAST {
            true => self.zeros += 1,
            false => {
                let place = self.place(sample).min(self.buckets.len() - 1);
                self.buckets[place] += 1;
            }
        }
        self.population += 1;
        self.sum += sample;
        self.greatest = self.greatest.max(sample);
        self.least = self.least.min(sample);
    }

    pub fn clear(&mut self) {
        self.buckets.fill(0);
        self.zeros = 0;
        self.population = 0;
        self.sum = 0.0;
        self.least = f64::MAX;
        self.greatest = -f64::MAX;
    }

    pub fn population(&self) -> u64 {
        self.population
    }

    pub fn least(&self) -> f64 {
        self.least
    }

    pub fn greatest(&self) -> f64 {
        self.greatest
    }

    pub fn mean(&self) -> f64 {
        match self.population {
            0 => 0.0,
            population => self.sum / population as f64,
        }
    }

    pub fn median(&self) -> f64 {
        self.percentile(0.5)
    }

    pub fn percentile(&self, share: f64) -> f64 {
        let rank = (share * self.population.saturating_sub(1) as f64) as u64;
        match self.population == 0 || rank < self.zeros {
            true => 0.0,
            false => {
                let mut count = self.zeros;
                let place = self.buckets.iter().position(|bucket| {
                    count += u64::from(*bucket);
                    rank < count
                });
                place.map_or(-1.0, |place| self.value(place))
            }
        }
    }
}
