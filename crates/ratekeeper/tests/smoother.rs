use crustacean_ratekeeper::smoother::{Smoother, Trend};

const DIGEST: u64 = 10048633653585462760;

struct Rolls(u32);

impl Rolls {
    fn next(&mut self) -> u32 {
        self.0 = self.0.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
        self.0 >> 16
    }
}

struct Digest(u64);

impl Digest {
    fn record(&mut self, value: f64) {
        self.0 = (self.0 ^ value.to_bits()).wrapping_mul(0x0100_0000_01b3);
    }
}

#[test]
fn estimates_have_the_bits_of_the_cpp_smoothers() {
    let mut rolls = Rolls(7);
    let mut digest = Digest(0);
    let mut smoother = Smoother::new(1.7);
    let mut trend = Trend::new(2.0, 10.0);
    let mut now = 0.0;
    (0..20_000).for_each(|_| {
        if !rolls.next().is_multiple_of(3) {
            now += f64::from(rolls.next()) / 7919.0;
        }
        let amount = (f64::from(rolls.next()) - 20_000.0) / 3.0;
        match rolls.next() % 6 {
            0 => smoother.add(amount, now),
            1 => smoother.set_total(amount, now),
            2 => {
                let forecast = smoother.forecast(now);
                assert_eq!(forecast, smoother.estimate(now));
                digest.record(forecast);
            }
            3 => digest.record(smoother.rate(now)),
            4 => trend.add(amount, now),
            _ => {
                digest.record(trend.estimate(now));
                digest.record(trend.rate(now));
                if rolls.next().is_multiple_of(50) {
                    smoother.reset(amount);
                }
            }
        }
    });
    assert_eq!(digest.0, DIGEST);
}
