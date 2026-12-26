use std::{
    ffi::OsStr,
    io::{Error, ErrorKind, PipeReader, Read, Result as Started, pipe},
    os::{
        fd::AsRawFd,
        unix::{ffi::OsStrExt, process::CommandExt},
    },
    process::{Child, Command},
    thread::sleep,
    time::Duration,
};

use bytes::Bytes;
use crustacean_core::error::ErrorCode;
use crustacean_runtime::{
    event::{Event, Length, Severity},
    fault::Fault,
    host::{Host, Setting},
    priority::Priority,
};

const ROUND: f64 = 0.1;
const NOT_STARTED: i32 = -1;
const REFUSED: i32 = 1;
const USUAL_DETAIL: usize = 495;
const EXHAUSTED: [i32; 4] = [libc::EAGAIN, libc::ENOMEM, libc::EMFILE, libc::ENFILE];

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Pace {
    Blocking,
    Yielding { longest_delay: f64 },
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Patience {
    Endless,
    Seconds(f64),
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Limits {
    pub patience: Patience,
    pub output: usize,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Program {
    pub path: Bytes,
    pub words: Vec<Bytes>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Stage {
    Running,
    TimedOut,
    Lost,
    Exited(Option<i32>),
}

struct Spawned {
    child: Child,
    pipe: PipeReader,
    output: Vec<u8>,
    filled: usize,
}

fn ended(text: &Bytes) -> &OsStr {
    let length = text.iter().take_while(|byte| **byte != 0).count();
    OsStr::from_bytes(&text[..length])
}

impl Program {
    fn line(&self) -> Vec<u8> {
        self.words.join(&b" "[..])
    }

    fn command(&self) -> Command {
        let path = ended(&self.path);
        let mut command = match path.as_bytes().contains(&b'/') {
            true => Command::new(path),
            false => Command::new(OsStr::from_bytes(&[b"./", path.as_bytes()].concat())),
        };
        let words = self.words.iter().map(ended);
        words.clone().take(1).for_each(|name| {
            command.arg0(name);
        });
        command.args(words.skip(1));
        command
    }

    fn start(&self, limits: &Limits) -> Started<Spawned> {
        let (pipe, writer) = pipe()?;
        let child = {
            let mut command = self.command();
            command.stdout(writer.try_clone()?).stderr(writer);
            command.spawn()?
        };
        unblock(&pipe)?;
        Ok(Spawned {
            child,
            pipe,
            output: vec![0; limits.output],
            filled: 0,
        })
    }

    fn told(&self, event: Event) -> Event {
        event
            .detail(c"Cmd", self.path.clone())
            .detail(c"Args", &self.line()[..])
    }

    fn failure(&self, event: Event, reason: &'static str) -> Event {
        self.told(event.detail(c"Reason", reason))
    }
}

fn unblock(pipe: &PipeReader) -> Started<()> {
    let descriptor = pipe.as_raw_fd();
    let flags = unsafe { libc::fcntl(descriptor, libc::F_GETFL, 0) };
    match unsafe { libc::fcntl(descriptor, libc::F_SETFL, flags | libc::O_NONBLOCK) } {
        -1 => Err(Error::last_os_error()),
        _ => Ok(()),
    }
}

fn warning() -> Event {
    Event::new(Severity::Alarm, c"SpawnProcessFailure").unnamed()
}

impl Spawned {
    fn drain(&mut self) -> Result<(), Fault> {
        let mut received = usize::MAX;
        while received > 0 {
            received = match self.pipe.read(&mut self.output[self.filled..]) {
                Ok(count) => count,
                Err(error) if error.kind() == ErrorKind::WouldBlock => 0,
                Err(_) => Err(Fault::genuine(ErrorCode::INTERNAL_ERROR))?,
            };
            self.filled += received;
        }
        Ok(())
    }

    fn stage(&mut self) -> Result<Stage, Fault> {
        let status = self.child.try_wait();
        self.drain()?;
        Ok(match status {
            Ok(None) => Stage::Running,
            Ok(Some(status)) => Stage::Exited(status.code()),
            Err(_) => Stage::Lost,
        })
    }

    fn shown(&self, event: Event) -> Event {
        let output = &self.output[..self.filled];
        println!("Output bytesRead: {}", self.filled);
        println!("output buffer: {}", String::from_utf8_lossy(output));
        let text: Bytes = output
            .iter()
            .take(self.filled.saturating_sub(1))
            .take_while(|byte| **byte != 0)
            .copied()
            .collect();
        let event = match self.filled > USUAL_DETAIL {
            true => event.limited_to(Length::DetailsUpTo(self.filled as i32)),
            false => event,
        };
        match self.filled {
            0 => event,
            _ => event.detail(c"Output", text),
        }
    }
}

async fn rest(host: &impl Host, pace: Pace) -> Result<(), Fault> {
    match (pace, host.setting()) {
        (Pace::Yielding { .. }, Setting::Real) => host.pause(ROUND, Priority::DEFAULT_DELAY).await,
        _ => {
            sleep(Duration::from_secs_f64(ROUND));
            Ok(())
        }
    }
}

async fn finished(
    host: &impl Host,
    spawned: &mut Spawned,
    patience: Patience,
    pace: Pace,
) -> Result<Stage, Fault> {
    let mut waited = 0.0;
    let mut stage = Stage::Running;
    while stage == Stage::Running {
        stage = match patience {
            Patience::Seconds(most) if waited > most => Stage::TimedOut,
            _ => spawned.stage()?,
        };
        if stage == Stage::Running {
            rest(host, pace).await?;
            waited += ROUND;
        }
    }
    Ok(stage)
}

async fn hold_back(host: &impl Host, pace: Pace) -> Result<(), Fault> {
    match (pace, host.setting()) {
        (Pace::Yielding { longest_delay }, Setting::Simulated) => {
            let delay = (longest_delay - 1.0).max(0.0) + host.uniform();
            let held = Event::info(c"SnapDelaySpawnProcess").unnamed();
            host.report(held.detail(c"SnapDelay", delay));
            host.pause(delay, Priority::DEFAULT_DELAY).await
        }
        _ => Ok(()),
    }
}

async fn watched(
    host: &impl Host,
    program: &Program,
    mut spawned: Spawned,
    patience: Patience,
    pace: Pace,
) -> Result<i32, Fault> {
    let stage = finished(host, &mut spawned, patience, pace).await?;
    let code = match stage {
        Stage::Exited(code) => code.unwrap_or(NOT_STARTED),
        Stage::Running | Stage::TimedOut | Stage::Lost => NOT_STARTED,
    };
    let event = match (stage, code) {
        (Stage::TimedOut, _) => program.failure(warning(), "Command failed, timeout"),
        (_, 0) => {
            let status = Event::info(c"SpawnProcessCommandStatus").unnamed();
            let told = program.told(spawned.shown(status));
            told.detail(c"Errno", i64::from(code))
        }
        _ => {
            let failure = program.failure(spawned.shown(warning()), "Command failed");
            failure.detail(c"Errno", i64::from(code))
        }
    };
    host.report(event);
    Ok(code)
}

pub async fn run(
    host: &impl Host,
    program: &Program,
    limits: Limits,
    pace: Pace,
) -> Result<i32, Fault> {
    hold_back(host, pace).await?;
    match program.start(&limits) {
        Ok(spawned) => watched(host, program, spawned, limits.patience, pace).await,
        Err(error)
            if error
                .raw_os_error()
                .is_some_and(|code| EXHAUSTED.contains(&code)) =>
        {
            host.report(program.failure(warning(), "Command failed to spawn"));
            Ok(NOT_STARTED)
        }
        Err(_) => {
            let failure = program.failure(warning(), "Command failed");
            host.report(failure.detail(c"Errno", i64::from(REFUSED)));
            Ok(REFUSED)
        }
    }
}
