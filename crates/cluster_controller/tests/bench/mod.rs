#![allow(dead_code)]

use std::{
    cell::{Cell, RefCell},
    ffi::CStr,
    ops::Range,
    rc::Rc,
};

use crustacean_cluster_controller::{
    address::{Address, Contact, Ip, Origin},
    class::{Fitness, ProcessClass},
    configuration::{Backups, Configuration, Expectations, Extent, Replication},
    locality::{Attribute, Label},
    policy::Policy,
    scene::{Cluster, Controller, Lag, Patience, Preferences, Scene},
    selection::Effort,
    worker::{Candidacy, Disk, Health, Reach, Standing, Tenure, Worker, WorkerId, Workforce},
};
use crustacean_runtime::{
    event::{Event, Severity, Value},
    fault::Fault,
    host::{Host, Odds, Operation, Setting, Site},
    priority::Priority,
};
use futures::{
    FutureExt,
    future::{LocalBoxFuture, ready},
};

#[derive(Default)]
struct Ledger {
    state: Cell<u64>,
    naps: Cell<usize>,
    events: RefCell<Vec<Event>>,
    preferred: RefCell<Vec<Vec<Vec<u8>>>>,
}

#[derive(Clone)]
pub struct Bench {
    ledger: Rc<Ledger>,
    setting: Setting,
}

impl Bench {
    pub fn seeded(seed: u64, setting: Setting) -> Self {
        let bench = Self {
            ledger: Rc::default(),
            setting,
        };
        bench.ledger.state.set(seed);
        bench
    }

    pub fn resting(self, naps: usize) -> Self {
        self.ledger.naps.set(naps);
        self
    }

    pub fn draw(&self) -> u64 {
        let state = self.ledger.state.get().wrapping_add(0x9E37_79B9_7F4A_7C15);
        self.ledger.state.set(state);
        let mixed = (state ^ (state >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        let mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        mixed ^ (mixed >> 31)
    }

    pub fn below(&self, end: usize) -> usize {
        self.between(0..end as i64) as usize
    }

    pub fn pick<T: Copy>(&self, choices: &[T]) -> T {
        choices[self.below(choices.len())]
    }

    pub fn errors(&self) -> usize {
        let events = self.ledger.events.borrow();
        events
            .iter()
            .filter(|event| event.severity == Severity::Error)
            .count()
    }

    pub fn kinds(&self) -> Vec<&'static CStr> {
        let events = self.ledger.events.borrow();
        events.iter().map(|event| event.kind).collect()
    }

    pub fn said(&self, kind: &CStr, detail: &CStr) -> Vec<String> {
        let events = self.ledger.events.borrow();
        let details = events
            .iter()
            .filter(|event| event.kind == kind)
            .flat_map(|event| &event.details);
        details
            .filter(|known| known.name == detail)
            .map(|known| match &known.value {
                Value::Number(number) => number.to_string(),
                Value::Real(number) => number.to_string(),
                Value::Text(text) => String::from_utf8_lossy(text).into_owned(),
            })
            .collect()
    }

    pub fn preferred(&self) -> Vec<Vec<Vec<u8>>> {
        self.ledger.preferred.borrow().clone()
    }
}

impl Preferences for Bench {
    fn prefer(&self, data_centers: &[Label]) {
        let order = data_centers.iter().flatten();
        self.ledger
            .preferred
            .borrow_mut()
            .push(order.map(|label| label.to_vec()).collect());
    }
}

fn unused<T: 'static>() -> Operation<T> {
    async { Err(Fault::INTERNAL) }.boxed_local()
}

impl Host for Bench {
    fn setting(&self) -> Setting {
        self.setting
    }

    fn spawn(&self, _task: LocalBoxFuture<'static, ()>) {}

    fn now(&self) -> f64 {
        0.0
    }

    fn priority(&self) -> Priority {
        Priority::DEFAULT_DELAY
    }

    fn set_priority(&self, _priority: Priority) {}

    fn pause(&self, _seconds: f64, _priority: Priority) -> Operation<()> {
        let left = self.ledger.naps.get().checked_sub(1);
        self.ledger.naps.set(left.unwrap_or(0));
        ready(left.map(|_| ()).ok_or(Fault::CANCELLED)).boxed_local()
    }

    fn pause_about(&self, seconds: f64, priority: Priority) -> Operation<()> {
        self.pause(seconds, priority)
    }

    fn hand_over(&self, _priority: Priority) -> Operation<()> {
        unused()
    }

    fn give_way(&self, _priority: Priority) -> Option<Operation<()>> {
        None
    }

    fn breathe(&self) -> Option<Operation<()>> {
        None
    }

    fn misbehaves(&self, _site: Site, _odds: Odds) -> bool {
        self.draw().is_multiple_of(4)
    }

    fn uniform(&self) -> f64 {
        (self.draw() >> 11) as f64 / (1_u64 << 53) as f64
    }

    fn between(&self, range: Range<i64>) -> i64 {
        assert!(range.start < range.end, "a draw needs a choice");
        let width = (range.end - range.start) as u64;
        range.start + (self.draw() % width) as i64
    }

    fn skewed(&self, range: Range<i64>) -> i64 {
        self.between(range)
    }

    fn report(&self, event: Event) {
        self.ledger.events.borrow_mut().push(event);
    }
}

pub fn name(prefix: &str, number: usize) -> &'static [u8] {
    format!("{prefix}{number}").leak().as_bytes()
}

#[derive(Clone, Copy)]
pub struct Site3 {
    pub data_center: usize,
    pub hall: usize,
    pub zone: usize,
}

pub fn worker_process(index: usize) -> Label<'static> {
    Some(name("process", 1000 + index))
}

pub fn worker(index: usize, site: Site3, class: ProcessClass) -> Worker<'static> {
    let process = worker_process(index);
    let zone = format!("zone{}-{}-{}", site.data_center, site.hall, site.zone).leak();
    let hall = format!("hall{}-{}", site.data_center, site.hall).leak();
    let labels: [(&'static [u8], &'static [u8]); 4] = [
        (b"zoneid", zone.as_bytes()),
        (b"machineid", zone.as_bytes()),
        (b"data_hall", hall.as_bytes()),
        (b"dcid", name("dc", site.data_center)),
    ];
    let attributes = labels.into_iter().map(|(name, value)| Attribute {
        name,
        value: Some(value),
    });
    Worker {
        index,
        process,
        id: WorkerId([index as u64 * 7919 % 1009, index as u64]),
        contact: Contact {
            primary: Address {
                flags: 0,
                ip: Ip::Four(0x0A00_0000 + index as u32),
                port: 4500,
                origin: Origin::Literal,
            },
            secondary: None,
        },
        class,
        reach: Reach::Steady,
        disk: Disk::Recovered,
        health: Health::Sound,
        standing: Standing::Welcome,
        tenure: Tenure::Free,
        candidacy: Candidacy::Eligible,
        locality: attributes
            .chain([Attribute {
                name: b"processid",
                value: process,
            }])
            .collect(),
    }
}

pub fn random_worker(bench: &Bench, index: usize, data_centers: usize) -> Worker<'static> {
    let site = Site3 {
        data_center: bench.below(data_centers),
        hall: bench.below(3),
        zone: bench.below(3),
    };
    let class = bench.pick(&[
        ProcessClass::Unset,
        ProcessClass::Unset,
        ProcessClass::Log,
        ProcessClass::Transaction,
        ProcessClass::Stateless,
        ProcessClass::Storage,
        ProcessClass::CommitProxy,
        ProcessClass::Tester,
    ]);
    Worker {
        reach: bench.pick(&[
            Reach::Steady,
            Reach::Steady,
            Reach::Steady,
            Reach::Restarting,
            Reach::Unreachable,
        ]),
        health: bench.pick(&[Health::Sound, Health::Sound, Health::Degraded]),
        standing: bench.pick(&[
            Standing::Welcome,
            Standing::Welcome,
            Standing::Welcome,
            Standing::Quarantined,
            Standing::Excluded,
        ]),
        tenure: bench.pick(&[Tenure::Free, Tenure::Free, Tenure::Singleton]),
        ..worker(index, site, class)
    }
}

pub fn single_region(logs: Replication) -> Configuration<'static> {
    Configuration {
        remote_logs: logs.clone(),
        logs,
        storage: Policy::across(2, b"zoneid", Policy::One),
        commit_proxies: 3,
        grv_proxies: 1,
        resolvers: 2,
        log_routers: 0,
        backups: Backups::Enabled,
        extent: Extent::OneRegion,
        regions: Vec::new(),
    }
}

pub fn scene(
    bench: &Bench,
    workers: Vec<Worker<'static>>,
    configuration: Configuration<'static>,
) -> Scene<'static, Bench> {
    let controller = &workers[0];
    Scene {
        host: bench.clone(),
        cluster: Cluster {
            controller: Controller {
                process: controller.process,
                data_center: controller.data_center(),
            },
            master: workers[workers.len() / 2].process,
            workforce: workers.into_iter().collect::<Workforce>(),
            lag: Lag::Acceptable,
            version_difference: 0,
            patience: Patience::Exhausted,
            remote_patience: Patience::Exhausted,
        },
        configuration,
        expectations: Expectations {
            log: Fitness::Unset,
            log_router: Fitness::Unset,
            commit_proxy: Fitness::Unset,
            grv_proxy: Fitness::Unset,
            resolver: Fitness::Unset,
            effort: Effort {
                selections: 6,
                generations: 4,
            },
        },
        preferences: Box::new(bench.clone()),
    }
}
