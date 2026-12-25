use crustacean_runtime::{
    event::{Event, Severity},
    host::Host,
};

const LEAST_RATIO: f64 = 0.000_001;
const LARGEST_MIRROR: usize = 2;
const UNKNOWN_CPU: f64 = 100.0;

#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct Figures {
    pub metrics: Option<Metrics>,
    pub cpu: Option<f64>,
    pub data_in_flight: i64,
    pub read_in_flight: i64,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Metrics {
    pub load: i64,
    pub read_load: i64,
    pub available: i64,
    pub capacity: i64,
    pub queue: i64,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum InFlight {
    Ignored,
    Counted(f64),
}

#[repr(C)]
#[derive(Clone, Copy, Debug)]
pub struct SpaceRules {
    pub cutoff: f64,
    pub target: f64,
    pub least_ratio: f64,
    pub buffer: f64,
    pub least_space: i64,
}

pub struct Crew<'a>(Vec<&'a Figures>);

impl<'a> FromIterator<&'a Figures> for Crew<'a> {
    fn from_iter<I: IntoIterator<Item = &'a Figures>>(members: I) -> Self {
        Self(members.into_iter().collect())
    }
}

impl Crew<'_> {
    pub fn load(&self, in_flight: InFlight, rules: &SpaceRules, host: &impl Host) -> i64 {
        let ratio = self.least_ratio(in_flight);
        let squeeze = rules.cutoff / rules.cutoff.min(ratio).max(LEAST_RATIO);
        let multiplier = match self.0.len() > LARGEST_MIRROR {
            true => squeeze * squeeze,
            false => squeeze,
        };
        if ratio < rules.target {
            host.report(
                Event::new(Severity::Warning, c"DiskNearCapacity")
                    .once_per_second()
                    .detail(c"AvailableSpaceRatio", ratio),
            );
        }
        let stored = self.average_load() as f64;
        let expected = match in_flight {
            InFlight::Ignored => stored,
            InFlight::Counted(penalty) => {
                penalty.mul_add(self.data_in_flight_each() as f64, stored)
            }
        };
        (expected * multiplier) as i64
    }

    pub fn read_load(&self, in_flight: InFlight) -> f64 {
        let known = self.metrics().count();
        let total: f64 = self.metrics().map(|it| it.read_load as f64).sum();
        let current = match known {
            0 => 0.0,
            _ => total / known as f64,
        };
        let coming = match in_flight {
            InFlight::Ignored => 0.0,
            InFlight::Counted(penalty) => {
                penalty * self.read_in_flight() as f64 / self.0.len() as f64
            }
        };
        current + coming
    }

    pub fn data_in_flight(&self) -> i64 {
        self.0.iter().map(|it| it.data_in_flight).sum()
    }

    pub fn read_in_flight(&self) -> i64 {
        self.0.iter().map(|it| it.read_in_flight).sum()
    }

    pub fn average_cpu(&self) -> f64 {
        let total: f64 = self.0.iter().map(|it| it.cpu.unwrap_or(UNKNOWN_CPU)).sum();
        match self.0.len() {
            0 => 0.0,
            count => total / count as f64,
        }
    }

    pub fn longest_queue(&self) -> Option<i64> {
        self.0.iter().try_fold(0, |longest: i64, member| {
            member.metrics.map(|it| longest.max(it.queue))
        })
    }

    pub fn least_space(&self, in_flight: InFlight) -> i64 {
        let spaces = self.spaces(in_flight).map(|space| space.free);
        spaces.min().unwrap_or(i64::MAX)
    }

    pub fn least_ratio(&self, in_flight: InFlight) -> f64 {
        self.spaces(in_flight)
            .map(|space| space.ratio())
            .fold(1.0, f64::min)
    }

    pub fn has_room(&self, ratio: f64, rules: &SpaceRules) -> bool {
        let in_flight = InFlight::Counted(1.0);
        let floor = rules.least_ratio + rules.buffer;
        let roomy = |member: &&Figures| {
            let metrics = member.metrics;
            metrics.is_some_and(|metrics| Space::of(&metrics).ratio() >= floor)
        };
        self.least_ratio(in_flight) >= ratio
            && self.least_space(in_flight) > rules.least_space
            && self.0.iter().all(roomy)
    }

    fn metrics(&self) -> impl Iterator<Item = &Metrics> {
        self.0.iter().filter_map(|member| member.metrics.as_ref())
    }

    fn average_load(&self) -> i64 {
        let known = self.metrics().count();
        let total: i64 = self.metrics().map(|it| it.load).sum();
        let total = match known < self.0.len() {
            true => total * 2,
            false => total,
        };
        total.checked_div(known as i64).unwrap_or(0)
    }

    fn data_in_flight_each(&self) -> i64 {
        let total = self.data_in_flight() as u64;
        total.checked_div(self.0.len() as u64).unwrap_or(0) as i64
    }

    fn spaces(&self, in_flight: InFlight) -> impl Iterator<Item = Space> {
        self.0.iter().filter_map(move |member| {
            let space = Space::of(member.metrics.as_ref()?);
            let coming = match in_flight {
                InFlight::Ignored => 0,
                InFlight::Counted(_) => member.data_in_flight,
            };
            Some(Space {
                free: space.free - coming,
                ..space
            })
        })
    }
}

pub struct Space {
    free: i64,
    capacity: i64,
}

impl Space {
    pub fn of(metrics: &Metrics) -> Self {
        Self {
            free: metrics.available,
            capacity: metrics.capacity,
        }
    }

    pub fn ratio(&self) -> f64 {
        match self.capacity {
            0 => 0.0,
            capacity => self.free.max(0) as f64 / capacity as f64,
        }
    }
}
