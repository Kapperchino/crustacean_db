use std::collections::BTreeMap;

use crate::world::Service;

#[derive(Clone, Copy, Debug, Default, PartialEq)]
struct Span {
    start: f64,
    end: Option<f64>,
}

impl Span {
    fn starting(start: f64) -> Self {
        Self { start, end: None }
    }

    fn duration(self, now: f64) -> f64 {
        self.end.unwrap_or(now) - self.start
    }
}

const UNKNOWN: i64 = i64::MAX;

#[derive(Debug)]
pub struct Recoveries {
    service: Service,
    version: i64,
    spans: BTreeMap<i64, Span>,
}

impl Recoveries {
    pub fn new(service: Service, now: f64) -> Self {
        Self {
            service,
            version: UNKNOWN,
            spans: match service {
                Service::Recovering => BTreeMap::from([(UNKNOWN, Span::starting(now))]),
                Service::Accepting => BTreeMap::new(),
            },
        }
    }

    pub fn turn_to(&mut self, service: Service, latest_version: i64, now: f64) {
        match (self.service, service) {
            (Service::Accepting, Service::Recovering) => {
                self.version = match latest_version {
                    0 => UNKNOWN,
                    version => version,
                };
                let elapsed = self
                    .spans
                    .get(&self.version)
                    .map_or(0.0, |span| span.duration(now));
                self.spans
                    .insert(self.version, Span::starting(now - elapsed));
            }
            (Service::Recovering, Service::Accepting) => {
                self.spans.entry(self.version).or_default().end = Some(now);
            }
            (Service::Recovering, Service::Recovering)
            | (Service::Accepting, Service::Accepting) => {}
        }
        self.service = service;
    }

    pub fn learn_version(&mut self, latest_version: i64) {
        if self.version == UNKNOWN
            && let Some(span) = self.spans.remove(&UNKNOWN)
        {
            self.version = latest_version;
            self.spans.insert(latest_version, span);
        }
    }

    pub fn keep_latest(&mut self, most: f64) {
        while self.spans.len() as f64 > most {
            self.spans.pop_first();
        }
    }

    pub fn duration_since(&self, version: i64, now: f64) -> f64 {
        self.spans
            .range(version..)
            .fold(0.0, |total, (_, span)| total + span.duration(now))
    }
}
