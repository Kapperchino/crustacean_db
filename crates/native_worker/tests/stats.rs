use std::{
    cell::{Cell, RefCell},
    collections::VecDeque,
    ops::Range,
    rc::Rc,
};

use crustacean_core::error::ErrorCode;
use crustacean_event_log::number::general;
use crustacean_native_worker::{
    counters::Counter,
    samples::{LatencyBands, LatencySample},
};
use crustacean_runtime::{
    event::{Event, Value},
    fault::Fault,
    host::{Host, Odds, Operation, Setting, Site},
    priority::Priority,
};
use crustacean_wire::uid::Uid;
use futures::{
    FutureExt,
    future::{LocalBoxFuture, ready},
};

type Act = Box<dyn Fn(f64)>;

struct Step {
    time: f64,
    act: Act,
}

struct Play {
    now: Cell<f64>,
    end: f64,
    steps: RefCell<VecDeque<Step>>,
    events: RefCell<Vec<Event>>,
}

#[derive(Clone)]
struct Stage(Rc<Play>);

impl Stage {
    fn new(end: f64, steps: impl IntoIterator<Item = Step>) -> Self {
        Self(Rc::new(Play {
            now: Cell::new(0.0),
            end,
            steps: RefCell::new(steps.into_iter().collect()),
            events: RefCell::default(),
        }))
    }

    fn shown(&self) -> Vec<Vec<String>> {
        let events = self.0.events.borrow();
        events.iter().map(details).collect()
    }
}

fn details(event: &Event) -> Vec<String> {
    let details = event.details.iter().map(|detail| {
        let name = detail.name.to_string_lossy();
        match &detail.value {
            Value::Text(text) => format!("{name}={}", String::from_utf8_lossy(text)),
            Value::Real(number) => format!("{name}={}", general(*number)),
            Value::Number(number) => format!("{name}={number}"),
            other => format!("{name}={other:?}"),
        }
    });
    details.collect()
}

impl Host for Stage {
    fn setting(&self) -> Setting {
        Setting::Simulated
    }
    fn spawn(&self, _task: LocalBoxFuture<'static, ()>) {}
    fn now(&self) -> f64 {
        self.0.now.get()
    }
    fn priority(&self) -> Priority {
        Priority(0)
    }
    fn set_priority(&self, _priority: Priority) {}
    fn pause(&self, seconds: f64, _priority: Priority) -> Operation<()> {
        let play = &self.0;
        let until = play.now.get() + seconds;
        let mut steps = play.steps.borrow_mut();
        while let Some(step) = steps.pop_front_if(|step| step.time < until) {
            play.now.set(step.time);
            (step.act)(step.time);
        }
        play.now.set(until);
        ready(match until <= play.end {
            true => Ok(()),
            false => Err(Fault::genuine(ErrorCode::OPERATION_CANCELLED)),
        })
        .boxed_local()
    }
    fn pause_about(&self, seconds: f64, priority: Priority) -> Operation<()> {
        self.pause(seconds, priority)
    }
    fn hand_over(&self, priority: Priority) -> Operation<()> {
        self.pause(0.0, priority)
    }
    fn give_way(&self, _priority: Priority) -> Option<Operation<()>> {
        None
    }
    fn breathe(&self) -> Option<Operation<()>> {
        None
    }
    fn misbehaves(&self, _site: Site, _odds: Odds) -> bool {
        false
    }
    fn scrutinizes(&self) -> bool {
        false
    }
    fn uniform(&self) -> f64 {
        0.5
    }
    fn between(&self, range: Range<i64>) -> i64 {
        range.start
    }
    fn skewed(&self, range: Range<i64>) -> i64 {
        range.start
    }
    fn report(&self, event: Event) {
        self.0.events.borrow_mut().push(event);
    }
}

#[test]
fn a_counter_has_the_numbers_of_the_original() {
    let counter = Counter::new(c"Counted");
    let check = |now, rate, roughness, text: &str| {
        assert_eq!(counter.rate(now), rate, "rate at {now}");
        assert_eq!(counter.roughness(), roughness, "roughness at {now}");
        assert_eq!(counter.described(now), text);
    };
    check(1.0, 0.0, -1.0, "0 -1 0");
    counter.start_over(1.0);
    check(1.0, 0.0, -1.0, "0 -1 0");
    counter.add(1.5, 3);
    counter.add(2.25, 0);
    counter.add(2.5, 1);
    check(3.0, 2.0, 1.2222222222222223, "2 1.22222 4");
    counter.add(4.75, 10);
    check(
        4.75,
        3.7333333333333334,
        5.2844444444444445,
        "3.73333 5.28444 14",
    );
    counter.start_over(4.75);
    check(4.75, 0.0, -1.0, "0 -1 14");
    check(6.0, 0.0, -1.0, "0 -1 14");
    counter.add(6.5, -4);
    check(6.5, -2.2857142857142856, -5.0, "-2.28571 -5 10");
}

const MEASURED: [f64; 12] = [
    0.004, 0.005, 0.0099, 0.01, 0.05, 0.1, 3.0, 0.0, 0.0125, 0.00001, 1e-12, 0.25,
];

fn measurements(measure: impl Fn(f64, f64) + 'static) -> Vec<Step> {
    let measure = Rc::new(measure);
    let steps = MEASURED.into_iter().enumerate().map(|(index, seconds)| {
        let measure = measure.clone();
        Step {
            time: 0.5 + 0.75 * index as f64,
            act: Box::new(move |now| measure(now, seconds)),
        }
    });
    steps.collect()
}

#[test]
fn latency_bands_have_the_numbers_of_the_original() {
    let id = Uid {
        first: 1,
        second: 2,
    };
    let limits = [0.01, 0.1, 0.005, 0.0, -1.0, 0.1];
    let bands = LatencyBands::new(c"Bands", id, &limits, 0.0);
    let measured = bands.clone();
    let mut steps = measurements(move |now, seconds| measured.add(now, seconds));
    let (crowd, filtered) = (bands.clone(), bands.clone());
    steps.extend([
        Step {
            time: 2.0,
            act: Box::new(move |now| (0..5).for_each(|_| crowd.add(now, 0.02))),
        },
        Step {
            time: 2.125,
            act: Box::new(move |now| (0..2).for_each(|_| filtered.leave_out(now))),
        },
    ]);
    steps.sort_by(|one, other| one.time.total_cmp(&other.time));
    let stage = Stage::new(15.0, steps);
    let ended = bands.log(stage.clone()).now_or_never();
    assert!(ended.is_some_and(|outcome| outcome.is_err()));
    let expected = [
        [
            "Elapsed=0",
            "Filtered=0 -1 0",
            "Bandinf=0 -1 0",
            "Band0.010000=0 -1 0",
            "Band0.100000=0 -1 0",
            "Band0.005000=0 -1 0",
        ],
        [
            "Elapsed=5",
            "Filtered=0.4 1 2",
            "Bandinf=0.2 0 1",
            "Band0.010000=0.4 0.0625 2",
            "Band0.100000=1.4 1.92857 7",
            "Band0.005000=0.2 0 1",
        ],
        [
            "Elapsed=5",
            "Filtered=0 -1 2",
            "Bandinf=0.4 0.444444 3",
            "Band0.010000=0 -1 2",
            "Band0.100000=0.2 0 8",
            "Band0.005000=0.6 0.62 4",
        ],
        [
            "Elapsed=5",
            "Filtered=0 -1 2",
            "Bandinf=0 -1 3",
            "Band0.010000=0 -1 2",
            "Band0.100000=0 -1 8",
            "Band0.005000=0 -1 4",
        ],
    ];
    assert_eq!(stage.shown(), expected);
}

#[test]
fn a_latency_sample_has_the_numbers_of_the_original() {
    let id = Uid {
        first: 3,
        second: 4,
    };
    let sample = LatencySample::new(c"Sample", id, 0.0);
    let (measured, late) = (sample.clone(), sample.clone());
    let mut steps = measurements(move |_, seconds| measured.add(seconds));
    steps.push(Step {
        time: 61.0,
        act: Box::new(move |_| late.add(0.5)),
    });
    let stage = Stage::new(120.0, steps);
    let ended = sample.log(stage.clone()).now_or_never();
    assert!(ended.is_some_and(|outcome| outcome.is_err()));
    let expected = [
        [
            "Count=12",
            "Elapsed=60",
            "Min=0",
            "Max=3",
            "Mean=0.286784",
            "Median=0.286784",
            "P25=9.9572e-06",
            "P90=0.099516",
            "P95=0.25248",
            "P99=0.25248",
            "P99.9=0.25248",
        ],
        [
            "Count=1",
            "Elapsed=60",
            "Min=0.5",
            "Max=0.5",
            "Mean=0.5",
            "Median=0.5",
            "P25=0.504973",
            "P90=0.504973",
            "P95=0.504973",
            "P99=0.504973",
            "P99.9=0.504973",
        ],
    ];
    assert_eq!(stage.shown(), expected);
}
