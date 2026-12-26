#[cfg(target_os = "linux")]
mod inotify;
#[cfg(not(target_os = "linux"))]
mod kqueue;

#[cfg(target_os = "linux")]
pub use inotify::Source;
#[cfg(not(target_os = "linux"))]
pub use kqueue::Source;

use std::{os::fd::RawFd, time::Duration};

use crate::{
    journal::{Journal, Severity},
    paths::{self, Links},
    system::{Reported, Signal},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Event {
    Quiet,
    Changed,
    Asked(Signal),
    Spoke(RawFd),
    ChildEnded,
}

impl From<Signal> for Event {
    fn from(signal: Signal) -> Self {
        match signal {
            Signal::Child => Self::ChildEnded,
            request => Self::Asked(request),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Place {
    pub written: String,
    pub path: String,
    pub directory: String,
}

impl Place {
    pub fn find(journal: &Journal, written: String) -> Result<Self, Reported> {
        let path = paths::real(&written).map_err(|_| {
            let text = format!("No configuration file at {written}");
            journal.tell(Severity::Error, &text);
            Reported
        })?;
        Ok(Self::at(journal, written, path))
    }

    pub fn at(journal: &Journal, written: String, path: String) -> Self {
        Self {
            directory: paths::parent(journal, &path, Links::Kept),
            written,
            path,
        }
    }

    pub fn name(&self) -> &str {
        &self.path[self.directory.len()..]
    }
}

fn readable(descriptor: RawFd) -> libc::pollfd {
    libc::pollfd {
        fd: descriptor,
        events: libc::POLLIN,
        revents: 0,
    }
}

fn milliseconds(patience: Option<Duration>) -> libc::c_int {
    patience.map_or(-1, |patience| {
        let whole = patience.as_micros().div_ceil(1000);
        whole.try_into().unwrap_or(libc::c_int::MAX)
    })
}

pub fn wait(
    source: &mut Source,
    journal: &Journal,
    speakers: Vec<RawFd>,
    patience: Option<Duration>,
) -> Vec<Event> {
    let own = source.descriptors();
    let watched = own.iter().chain(&speakers).copied().map(readable);
    let mut watched = watched.collect::<Vec<_>>();
    let count = watched.len() as libc::nfds_t;
    let ready = unsafe { libc::poll(watched.as_mut_ptr(), count, milliseconds(patience)) };
    let (own, speakers) = watched.split_at(own.len());
    let is_ready = |watched: &&libc::pollfd| watched.revents != 0;
    let news = match (ready, own.iter().any(|watched| watched.revents != 0)) {
        (0, _) => vec![Event::Quiet],
        (1.., true) => source.events(journal),
        _ => Vec::new(),
    };
    let speakers = speakers.iter().filter(is_ready);
    let spoken = speakers.map(|speaker| Event::Spoke(speaker.fd));
    let (ended, news): (Vec<_>, Vec<_>) = news
        .into_iter()
        .partition(|event| *event == Event::ChildEnded);
    news.into_iter().chain(spoken).chain(ended).collect()
}
