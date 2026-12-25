use std::collections::HashMap;

use crustacean_runtime::{event::Event, host::Host};

use crate::tag::{Tag, TagName};

#[derive(Clone, Debug, PartialEq)]
pub struct BusyTag {
    pub tag: Tag,
    pub rate: f64,
    pub busyness: f64,
}

#[derive(Clone, Copy, Debug)]
pub struct Sampling {
    pub sample_rate: f64,
    pub least_rate: i64,
}

#[derive(Clone, Copy, Debug)]
pub struct Interval {
    pub elapsed: f64,
    pub total: f64,
}

#[derive(Clone, Debug)]
struct Tally {
    tag: Tag,
    count: i64,
}

#[derive(Clone, Copy, Debug)]
pub struct Increase {
    pub previous: i32,
    pub amount: i32,
}

#[derive(Debug)]
pub struct TopTags {
    tallies: Vec<Tally>,
    limit: usize,
}

impl TopTags {
    pub fn new(limit: usize) -> Self {
        assert!(limit > 0, "at least one tag is tracked");
        Self {
            tallies: Vec::with_capacity(limit),
            limit,
        }
    }

    pub fn increase(&mut self, tag: &Tag, increase: Increase) {
        let Increase { previous, amount } = increase;
        let known = self.tallies.iter().position(|tally| tally.tag == *tag);
        match known {
            Some(place) => {
                let tally = &mut self.tallies[place];
                assert_eq!(i64::from(previous), tally.count, "counts agree");
                tally.count += i64::from(amount);
            }
            None if self.tallies.len() < self.limit => {
                assert_eq!(previous, 0, "an untracked tag is new while there is room");
                self.tallies.push(Tally {
                    tag: tag.clone(),
                    count: i64::from(amount),
                });
            }
            None => {
                let count = i64::from(previous.wrapping_add(amount));
                let least = self
                    .tallies
                    .iter_mut()
                    .min_by_key(|tally| tally.count)
                    .expect("at least one tag is tracked");
                if least.count < count {
                    *least = Tally {
                        tag: tag.clone(),
                        count,
                    };
                }
            }
        }
    }

    pub fn busiest(&self, interval: Interval, sampling: Sampling) -> Vec<BusyTag> {
        self.tallies
            .iter()
            .map(|tally| BusyTag {
                tag: tally.tag.clone(),
                rate: (tally.count as f64 / sampling.sample_rate) / interval.elapsed,
                busyness: tally.count as f64 / interval.total,
            })
            .filter(|busy| busy.rate > sampling.least_rate as f64)
            .collect()
    }

    pub fn clear(&mut self) {
        self.tallies.clear();
    }
}

pub struct TagCounter<H> {
    host: H,
    counts: HashMap<Tag, i64>,
    total: i64,
    top: TopTags,
    started: f64,
    busiest: Vec<BusyTag>,
}

impl<H: Host> TagCounter<H> {
    pub fn new(host: H, tracked: usize) -> Self {
        Self {
            host,
            counts: HashMap::new(),
            total: 0,
            top: TopTags::new(tracked),
            started: 0.0,
            busiest: Vec::new(),
        }
    }

    pub fn add<'a>(&mut self, tags: impl Iterator<Item = TagName<'a>>, cost: u64) {
        tags.map(TagName::to_tag).for_each(|tag| {
            let count = self.counts.entry(tag.clone()).or_default();
            let increase = Increase {
                previous: *count as i32,
                amount: cost as i32,
            };
            self.top.increase(&tag, increase);
            *count = count.wrapping_add_unsigned(cost);
        });
        self.total = self.total.wrapping_add_unsigned(cost);
    }

    pub fn start_interval(&mut self, sampling: Sampling) {
        let now = self.host.now();
        let interval = Interval {
            elapsed: now - self.started,
            total: self.total as f64,
        };
        let measurable = self.started > 0.0 && sampling.sample_rate > 0.0 && interval.elapsed > 0.0;
        self.busiest = match measurable {
            true => self.top.busiest(interval, sampling),
            false => Vec::new(),
        };
        if measurable {
            self.report();
        }
        self.counts.clear();
        self.total = 0;
        self.top.clear();
        self.started = now;
    }

    pub fn busiest(&self) -> &[BusyTag] {
        &self.busiest
    }

    fn report(&self) {
        let summary = Event::info(c"BusiestReadTag");
        let busiest = self
            .busiest
            .iter()
            .reduce(|busiest, busy| match busy.rate > busiest.rate {
                true => busy,
                false => busiest,
            });
        self.host.report(match busiest {
            Some(busy) => busy.describe(summary),
            None => summary.detail(c"TagCost", 0.0),
        });
        self.busiest
            .iter()
            .for_each(|busy| self.host.report(busy.describe(Event::info(c"BusyReadTag"))));
    }
}

impl BusyTag {
    fn describe(&self, event: Event) -> Event {
        event
            .detail(c"Tag", self.tag.text())
            .detail(c"TagCost", self.rate)
            .detail(c"FractionalBusyness", self.busyness)
    }
}
