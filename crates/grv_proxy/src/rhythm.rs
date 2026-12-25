use std::cell::Cell;

#[derive(Clone, Copy, Debug)]
pub struct Tempo {
    pub shortest: f64,
    pub longest: f64,
    pub latency_fraction: f64,
    pub smoothing: f64,
}

pub struct Rhythm {
    tempo: Tempo,
    interval: Cell<f64>,
    started: Cell<f64>,
}

impl Rhythm {
    const INSTANT: f64 = 1e-15;

    pub fn new(tempo: Tempo) -> Self {
        Self {
            tempo,
            interval: Cell::new(tempo.shortest),
            started: Cell::new(0.0),
        }
    }

    pub fn until_next(&self, now: f64) -> f64 {
        (self.interval.get() - (now - self.started.get())).max(0.0)
    }

    pub fn restart(&self, now: f64) -> f64 {
        let elapsed = now - self.started.replace(now);
        match elapsed == 0.0 {
            true => Self::INSTANT,
            false => elapsed,
        }
    }

    pub fn learn(&self, latency: f64) {
        let Tempo {
            shortest,
            longest,
            latency_fraction,
            smoothing,
        } = self.tempo;
        let target = latency * latency_fraction;
        let smoothed = target.mul_add(smoothing, self.interval.get() * (1.0 - smoothing));
        self.interval.set(smoothed.min(longest).max(shortest));
    }
}
