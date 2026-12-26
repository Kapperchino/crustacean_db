use std::{
    io::{self, PipeReader, PipeWriter, Read},
    os::fd::{AsRawFd, RawFd},
    time::{Duration, Instant},
};

use crate::{
    chance,
    journal::{Journal, Severity},
    recipe::Recipe,
};

const PAGE: usize = 4096;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Standing {
    Configured,
    Deconfigured,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Hearing {
    Listening,
    Deaf,
}

pub struct Outlet {
    severity: Severity,
    reader: PipeReader,
    writer: PipeWriter,
    hearing: Hearing,
}

impl Outlet {
    fn open(journal: &Journal, label: &str, severity: Severity) -> Option<Self> {
        let opened = io::pipe();
        let complain = |error: &io::Error| {
            journal.blame_on(
                error,
                "pipe",
                &format!("Unable to construct pipe for {label}"),
            );
        };
        let ends = opened.inspect_err(complain).ok();
        ends.map(|(reader, writer)| Self {
            severity,
            reader,
            writer,
            hearing: Hearing::Listening,
        })
    }

    pub fn entrance(&self) -> RawFd {
        self.writer.as_raw_fd()
    }

    fn pass_on(&mut self, journal: &Journal, label: &str) {
        let mut page = [0; PAGE];
        match self.reader.read(&mut page) {
            Ok(length) => page[..length]
                .split_inclusive(|byte| *byte == b'\n')
                .for_each(|line| journal.note(self.severity, label, &spoken(line))),
            Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
            Err(error) => {
                let text = format!("Error while reading from {label}, no longer logging output");
                journal.blame_on(&error, "read", &text);
                self.hearing = Hearing::Deaf;
            }
        }
    }
}

fn spoken(line: &[u8]) -> Vec<u8> {
    let text = line.split(|byte| *byte == 0).next().unwrap_or_default();
    let end: &[u8] = match line.ends_with(b"\n") {
        true => b"",
        false => b"\n",
    };
    [text, end].concat()
}

pub struct Errand {
    pub recipe: Recipe,
    pub standing: Standing,
    pub output: Option<Outlet>,
    pub errors: Option<Outlet>,
    pub retry_at: Option<Instant>,
    delay: f64,
    last_start: Instant,
}

impl Errand {
    pub fn new(journal: &Journal, recipe: Recipe) -> Self {
        let label = &recipe.label.text;
        Self {
            output: Outlet::open(journal, label, Severity::Info),
            errors: Outlet::open(journal, label, Severity::Error),
            standing: Standing::Configured,
            retry_at: None,
            delay: recipe.delays.initial.into(),
            last_start: Instant::now(),
            recipe,
        }
    }

    pub fn update(&mut self, recipe: Recipe) {
        let delays = recipe.delays;
        let shortest = f64::from(delays.initial);
        self.delay = self.delay.min(delays.longest.into()).max(shortest);
        self.standing = Standing::Configured;
        self.recipe = Recipe {
            memory: self.recipe.memory,
            fitness: self.recipe.fitness,
            ..recipe
        };
    }

    pub fn reset(&mut self) {
        self.delay = self.recipe.delays.initial.into();
        self.retry_at = None;
    }

    pub fn is_due(&self) -> bool {
        self.retry_at.is_none_or(|retry| retry <= Instant::now())
    }

    pub fn started(&mut self, delay: Duration) {
        self.last_start = Instant::now() + delay;
        self.retry_at = None;
    }

    pub fn failed_to_start(&mut self) -> Duration {
        self.last_start = Instant::now();
        let delay = self.next_delay();
        self.retry_at = Some(self.last_start + delay);
        delay
    }

    pub fn next_delay(&mut self) -> Duration {
        let delays = self.recipe.delays;
        let reset_at = self.last_start + Duration::from_secs(delays.reset_interval.into());
        let current = match Instant::now() >= reset_at {
            true => delays.initial.into(),
            false => self.delay,
        };
        let spread = (0.1 * current).ceil() as i64;
        let chosen = current.round() as i64 + chance::random(-spread..=spread);
        self.delay = (delays.backoff * current.max(1.0)).min(delays.longest.into());
        Duration::from_secs(chosen.max(0).unsigned_abs())
    }

    pub fn listened(&self) -> impl Iterator<Item = RawFd> {
        let outlets = self.output.iter().chain(&self.errors);
        let heard = outlets.filter(|outlet| outlet.hearing == Hearing::Listening);
        heard.map(|outlet| outlet.reader.as_raw_fd())
    }

    pub fn pass_on(&mut self, journal: &Journal, ready: RawFd) {
        let label = &self.recipe.label.text;
        let outlets = self.output.iter_mut().chain(&mut self.errors);
        outlets
            .filter(|outlet| outlet.reader.as_raw_fd() == ready)
            .for_each(|outlet| outlet.pass_on(journal, label));
    }
}
