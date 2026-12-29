use std::{cell::RefCell, rc::Rc};

use crustacean_bench::{bench::Bench, dice::Dice};
use crustacean_launch::network_test::{
    Call, EchoClient, EchoServer, Latencies, Load, Stream, Style, echo, rush,
};
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
};
use futures::{
    FutureExt,
    future::{LocalBoxFuture, pending},
};

type Lines = Rc<RefCell<Vec<(Stream, String)>>>;

fn finish(host: &Bench, mut life: LocalBoxFuture<Result<(), Fault>>, seconds: u32) -> bool {
    (0..=10 * seconds).any(|_| {
        let ended = (&mut life).now_or_never();
        host.run_for(0.1);
        ended.is_some()
    })
}

struct Client(Bench, Load, Lines);

impl EchoClient for Client {
    type Host = Bench;

    fn host(&self) -> &Bench {
        &self.0
    }

    fn load(&self) -> Load {
        self.1
    }

    fn clock(&self) -> f64 {
        self.0.now()
    }

    fn ask(&self, server: usize) -> Operation<()> {
        assert!(server < self.1.servers);
        self.0.pause(0.25, Priority::DEFAULT_DELAY)
    }

    fn print(&self, stream: Stream, line: &str) {
        self.2.borrow_mut().push((stream, line.to_owned()));
    }
}

struct Rushed {
    ended: bool,
    lines: Vec<(Stream, String)>,
}

fn rushed(style: Style, requests: Option<u32>, seconds: u32) -> Rushed {
    let (host, lines) = (Bench::new(Dice::seeded(1)), Lines::default());
    let load = Load {
        style,
        clients: 2,
        servers: 3,
        requests,
    };
    let client = Client(host.clone(), load, lines.clone());
    let ended = finish(&host, rush(client).boxed_local(), seconds);
    let lines = lines.take();
    Rushed { ended, lines }
}

#[test]
fn a_client_stops_after_its_requests() {
    let Rushed { ended, lines } = rushed(Style::Conversational, Some(12), 5);
    assert!(ended);
    let speeds: Vec<f64> = lines
        .iter()
        .map(|(stream, line)| {
            assert_eq!(*stream, Stream::Errors);
            assert!(line.ends_with(" us)\n"), "{line}");
            let speed = line.strip_prefix("messages per second: ").unwrap();
            speed.split(' ').next().unwrap().parse().unwrap()
        })
        .collect();
    assert!((1..=3).contains(&speeds.len()), "{speeds:?}");
    assert!(
        (speeds.iter().sum::<f64>() - 12.0).abs() < 2.5,
        "{speeds:?}"
    );
}

#[test]
fn a_scripted_client_prints_its_second_round_only() {
    let Rushed { ended, lines } = rushed(Style::Scripted, None, 5);
    assert!(ended);
    let [(Stream::Output, line)] = lines.as_slice() else {
        panic!("one line is printed: {lines:?}")
    };
    assert_eq!(line.trim_end().split('\t').count(), 3);
}

#[test]
fn an_endless_client_goes_on() {
    let Rushed { ended, lines } = rushed(Style::Conversational, None, 4);
    assert!(!ended);
    assert!(lines.len() >= 3);
}

struct Server {
    host: Bench,
    requests: RefCell<u32>,
    report_at: RefCell<f64>,
    lines: Lines,
}

impl EchoServer for Server {
    type Host = Bench;

    fn host(&self) -> &Bench {
        &self.host
    }

    fn style(&self) -> Style {
        Style::Conversational
    }

    fn clock(&self) -> f64 {
        self.host.now() + 0.5
    }

    fn listen(&self, call: Call) -> Operation<()> {
        match (call, *self.requests.borrow()) {
            (Call::Request, 0) => pending().boxed_local(),
            (Call::Request, _) => self.host.pause(0.0, Priority::DEFAULT_DELAY),
            (Call::Report, _) => {
                let left = *self.report_at.borrow() - self.host.now();
                self.host.pause(left.max(0.0), Priority::DEFAULT_DELAY)
            }
        }
    }

    fn reply(&self) {
        *self.requests.borrow_mut() -= 1;
    }

    fn report_in(&self, seconds: f64) {
        *self.report_at.borrow_mut() = self.host.now() + seconds;
    }

    fn print(&self, stream: Stream, line: &str) {
        self.lines.borrow_mut().push((stream, line.to_owned()));
    }
}

#[test]
fn a_server_reports_its_speed_every_second() {
    let (host, lines) = (Bench::new(Dice::seeded(1)), Lines::default());
    let server = Server {
        host: host.clone(),
        requests: RefCell::new(4),
        report_at: RefCell::new(0.0),
        lines: lines.clone(),
    };
    assert!(!finish(&host, echo(server).boxed_local(), 3));
    let lines = lines.take();
    assert!(lines.len() >= 2);
    assert!(lines[0].1.starts_with("responses per second: "));
    assert!(lines[0].1.contains("(500000.000000 us)"), "{lines:?}");
    assert_eq!(lines[1].1, "responses per second: 0.000000 (nan us)\n");
}

#[test]
fn latencies_have_a_mean_and_a_deviation() {
    let mut latencies = Latencies::default();
    [1.0, 3.0]
        .into_iter()
        .for_each(|seconds| latencies.record(seconds));
    assert_eq!((latencies.mean(), latencies.deviation()), (2.0, 1.0));
}
