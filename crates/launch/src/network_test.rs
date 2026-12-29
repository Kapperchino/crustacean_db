use std::{
    cell::{Cell, RefCell},
    fmt::{Display, Formatter},
    ops::ControlFlow,
    rc::Rc,
};

use crustacean_runtime::{
    calls::{Duty, serve},
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
};
use futures::{FutureExt, future::try_join_all};

const LOGGING_INTERVAL: f64 = 1.0;
const MICROSECONDS: f64 = 1e6;
const SCRIPTED_ROUNDS: u32 = 2;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Style {
    Conversational,
    Scripted,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum Stream {
    Output,
    Errors,
}

#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct Latencies {
    sum: f64,
    squares: f64,
    count: f64,
}

impl Latencies {
    pub fn record(&mut self, seconds: f64) {
        self.sum += seconds;
        self.squares += seconds * seconds;
        self.count += 1.0;
    }

    pub fn mean(&self) -> f64 {
        self.sum / self.count
    }

    pub fn deviation(&self) -> f64 {
        (self.squares / self.count - self.mean() * self.mean()).sqrt()
    }
}

struct Printed {
    value: f64,
    width: usize,
    digits: usize,
}

impl Printed {
    fn plain(value: f64, digits: usize) -> Self {
        Self {
            value,
            width: 0,
            digits,
        }
    }
}

impl Display for Printed {
    fn fmt(&self, line: &mut Formatter) -> std::fmt::Result {
        let Self {
            value,
            width,
            digits,
        } = *self;
        match value.is_nan() {
            true => write!(line, "{:>width$}", "nan"),
            false => write!(line, "{value:>width$.digits$}"),
        }
    }
}

fn scripted(speed: f64, latencies: &Latencies) -> String {
    format!(
        "{}\t{}\t{}\n",
        Printed::plain(speed, 6),
        Printed::plain(latencies.mean() * MICROSECONDS, 3),
        Printed::plain(latencies.deviation() * MICROSECONDS, 3),
    )
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum Call {
    Request,
    Report,
}

pub trait EchoServer: 'static {
    type Host: Host;

    fn host(&self) -> &Self::Host;
    fn style(&self) -> Style;
    fn clock(&self) -> f64;
    fn listen(&self, call: Call) -> Operation<()>;
    fn reply(&self);
    fn report_in(&self, seconds: f64);
    fn print(&self, stream: Stream, line: &str);
}

struct Echo<S> {
    server: S,
    last: Cell<f64>,
    sent: Cell<u32>,
    latencies: RefCell<Latencies>,
}

impl<S: EchoServer> Echo<S> {
    fn reply(&self) {
        let arrived = self.server.host().now();
        self.server.reply();
        let seconds = self.server.clock() - arrived;
        self.latencies.borrow_mut().record(seconds);
        self.sent.set(self.sent.get() + 1);
    }

    fn report(&self) {
        let now = self.server.host().now();
        let speed = f64::from(self.sent.take()) / (now - self.last.replace(now));
        let latencies = self.latencies.take();
        let line = match self.server.style() {
            Style::Scripted => scripted(speed, &latencies),
            Style::Conversational => format!(
                "responses per second: {} ({} us)\n",
                Printed::plain(speed, 6),
                Printed::plain(latencies.mean() * MICROSECONDS, 6),
            ),
        };
        self.server.print(Stream::Errors, &line);
        self.server.report_in(LOGGING_INTERVAL);
    }
}

impl<S: EchoServer> Duty for Echo<S> {
    type Call = Call;

    const CALLS: &'static [Call] = &[Call::Request, Call::Report];

    fn listen(&self, call: Call) -> Operation<()> {
        self.server.listen(call)
    }

    fn answer(&self, call: Call) -> Result<ControlFlow<()>, Fault> {
        match call {
            Call::Request => self.reply(),
            Call::Report => self.report(),
        }
        Ok(ControlFlow::Continue(()))
    }
}

pub async fn echo(server: impl EchoServer) -> Result<(), Fault> {
    server.report_in(LOGGING_INTERVAL);
    let echo = Echo {
        last: Cell::new(server.host().now()),
        sent: Cell::new(0),
        latencies: RefCell::default(),
        server,
    };
    serve(&echo).await
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Load {
    pub style: Style,
    pub clients: usize,
    pub servers: usize,
    pub requests: Option<u32>,
}

pub trait EchoClient: 'static {
    type Host: Host;

    fn host(&self) -> &Self::Host;
    fn load(&self) -> Load;
    fn clock(&self) -> f64;
    fn ask(&self, server: usize) -> Operation<()>;
    fn print(&self, stream: Stream, line: &str);
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Shift {
    Running,
    Over,
}

struct Rush<C> {
    client: C,
    load: Load,
    shift: Cell<Shift>,
    sent: Cell<u32>,
    completed: Cell<u32>,
    latencies: RefCell<Latencies>,
}

impl<C: EchoClient> Rush<C> {
    fn wants(&self, count: u32) -> bool {
        self.load.requests.is_none_or(|requests| count < requests)
    }

    async fn ask_on(&self) -> Result<(), Fault> {
        while self.shift.get() == Shift::Running && self.wants(self.sent.get()) {
            self.sent.set(self.sent.get() + 1);
            let host = self.client.host();
            let started = host.now();
            let server = host.between(0..self.load.servers as i64) as usize;
            self.client.ask(server).await?;
            let seconds = self.client.clock() - started;
            self.latencies.borrow_mut().record(seconds);
            self.completed.set(self.completed.get() + 1);
        }
        Ok(())
    }

    fn logs(&self, logged: u32, round: u32) -> bool {
        match self.load.style {
            Style::Scripted => round <= SCRIPTED_ROUNDS,
            Style::Conversational => self.wants(logged),
        }
    }

    fn report(&self, round: u32, speed: f64) {
        let latencies = self.latencies.take();
        match (self.load.style, round) {
            (Style::Scripted, SCRIPTED_ROUNDS) => {
                self.client
                    .print(Stream::Output, &scripted(speed, &latencies));
            }
            (Style::Scripted, _) => {}
            (Style::Conversational, _) => {
                let latency = Printed {
                    value: latencies.mean() * MICROSECONDS,
                    width: 6,
                    digits: 3,
                };
                let speed = Printed::plain(speed, 6);
                let line = format!("messages per second: {speed} ({latency} us)\n");
                self.client.print(Stream::Errors, &line);
            }
        }
    }

    async fn log(&self) -> Result<(), Fault> {
        let host = self.client.host();
        let mut last = host.now();
        let mut logged = 0;
        let mut round = 1;
        while self.logs(logged, round) {
            host.pause(LOGGING_INTERVAL, Priority::DEFAULT_DELAY)
                .await?;
            let completed = f64::from(self.completed.get() - logged);
            self.report(round, completed / (host.now() - last));
            last = host.now();
            logged = self.completed.get();
            round += 1;
        }
        self.shift.set(Shift::Over);
        Ok(())
    }
}

pub async fn rush(client: impl EchoClient) -> Result<(), Fault> {
    let load = client.load();
    let rush = Rc::new(Rush {
        client,
        load,
        shift: Cell::new(Shift::Running),
        sent: Cell::new(0),
        completed: Cell::new(0),
        latencies: RefCell::default(),
    });
    let asking = (0..load.clients).map(|_| rush.ask_on().boxed_local());
    let work: Vec<_> = asking.chain([rush.log().boxed_local()]).collect();
    try_join_all(work).await.map(drop)
}
