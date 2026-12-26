use std::{
    fs::{self, File, OpenOptions},
    io,
    os::{
        fd::{AsRawFd, FromRawFd, OwnedFd, RawFd},
        unix::fs::OpenOptionsExt,
    },
};

use libc::{EV_ADD, EV_CLEAR, EV_ONESHOT, NOTE_ATTRIB, NOTE_WRITE, kevent};

use super::{Event, Place};
use crate::{
    journal::{Journal, Severity},
    paths::{self, Links},
    system::{Reported, Signal},
};

const SETTLING: isize = 200;
const SETTLED: usize = 1;
const MOST_EVENTS: usize = 16;

pub struct Source {
    queue: OwnedFd,
    place: Place,
    directory: Option<File>,
    file: Option<File>,
}

struct Ancestor {
    opened: Option<File>,
    path: String,
    missing: Option<String>,
}

fn open(path: &str) -> io::Result<File> {
    let mut options = OpenOptions::new();
    options.read(true).custom_flags(libc::O_EVTONLY).open(path)
}

fn is_absent(error: &io::Error) -> bool {
    error.raw_os_error() == Some(libc::ENOENT)
}

impl Ancestor {
    fn nearest(journal: &Journal, path: String, missing: Option<String>) -> Self {
        match open(&path) {
            Err(error) if is_absent(&error) => {
                let above = paths::parent(journal, &path, Links::Kept);
                Self::nearest(journal, above, Some(path))
            }
            opened => Self {
                opened: opened.ok(),
                path,
                missing,
            },
        }
    }

    fn is_outdated(&self) -> bool {
        self.missing.as_ref().is_some_and(|missing| {
            let found = fs::metadata(missing);
            found.map_or_else(|error| !is_absent(&error), |_| true)
        })
    }
}

fn change(ident: usize, filter: i16, flags: u16, fflags: u32, data: isize) -> kevent {
    kevent {
        ident,
        filter,
        flags,
        fflags,
        data,
        udata: std::ptr::null_mut(),
    }
}

impl Source {
    pub fn open(journal: &Journal, place: Place) -> Result<Self, Reported> {
        let queue = unsafe { libc::kqueue() };
        let queue = match queue {
            ..0 => {
                journal.blame("kqueue", "Unable to create kqueue");
                Err(Reported)
            }
            queue => Ok(unsafe { OwnedFd::from_raw_fd(queue) }),
        }?;
        let mut source = Self {
            queue,
            place,
            directory: None,
            file: None,
        };
        let requests = Signal::REQUESTS.iter();
        requests.for_each(|signal| signal.handle(libc::SIG_IGN));
        Signal::ALL.iter().for_each(|signal| {
            source.register(change(*signal as usize, libc::EVFILT_SIGNAL, EV_ADD, 0, 0));
        });
        source.watch_directory(journal);
        Ok(source)
    }

    fn register(&self, change: kevent) {
        let queue = self.queue.as_raw_fd();
        let nothing = std::ptr::null_mut();
        unsafe { libc::kevent(queue, &change, 1, nothing, 0, std::ptr::null()) };
    }

    fn follow(&self, file: &File, notes: u32) {
        let ident = file.as_raw_fd() as usize;
        self.register(change(
            ident,
            libc::EVFILT_VNODE,
            EV_ADD | EV_CLEAR,
            notes,
            0,
        ));
    }

    fn watch_directory(&mut self, journal: &Journal) {
        let ancestor = Ancestor::nearest(journal, self.place.directory.clone(), None);
        let opened = ancestor.opened.iter();
        opened.for_each(|directory| self.follow(directory, NOTE_WRITE));
        match (&ancestor.opened, ancestor.is_outdated(), &ancestor.missing) {
            (None, _, _) => self.directory = None,
            (Some(_), true, _) => self.watch_directory(journal),
            (Some(_), false, missing) => {
                let text = match missing {
                    None => format!("Watching conf dir {}", ancestor.path),
                    Some(missing) => {
                        format!("Watching parent directory of missing directory {missing}")
                    }
                };
                journal.tell(Severity::Info, &text);
                self.directory = ancestor.opened;
            }
        }
    }

    pub fn configuration(&self) -> &str {
        &self.place.path
    }

    pub fn before_load(&mut self, _: &Journal) -> Result<(), Reported> {
        Ok(())
    }

    pub fn after_load(&mut self, journal: &Journal) {
        self.file = open(&self.place.path).ok();
        let file = self.file.iter();
        file.for_each(|file| self.follow(file, NOTE_WRITE | NOTE_ATTRIB));
        self.watch_directory(journal);
    }

    pub fn descriptors(&self) -> Vec<RawFd> {
        vec![self.queue.as_raw_fd()]
    }

    fn interpret(&self, event: &kevent) -> Option<Event> {
        let directory = self.directory.iter().map(|file| file.as_raw_fd() as usize);
        let is_directory = directory.into_iter().any(|ident| ident == event.ident);
        match (event.filter, is_directory) {
            (libc::EVFILT_SIGNAL, _) => Signal::numbered(event.ident as i32).map(Event::from),
            (libc::EVFILT_VNODE, true) => {
                let flags = EV_ADD | EV_ONESHOT;
                self.register(change(SETTLED, libc::EVFILT_TIMER, flags, 0, SETTLING));
                None
            }
            (libc::EVFILT_VNODE | libc::EVFILT_TIMER, _) => Some(Event::Changed),
            _ => None,
        }
    }

    pub fn events(&mut self, _: &Journal) -> Vec<Event> {
        let mut events = [change(0, 0, 0, 0, 0); MOST_EVENTS];
        let now = libc::timespec {
            tv_sec: 0,
            tv_nsec: 0,
        };
        let queue = self.queue.as_raw_fd();
        let room = MOST_EVENTS as i32;
        let count =
            unsafe { libc::kevent(queue, std::ptr::null(), 0, events.as_mut_ptr(), room, &now) };
        let count = usize::try_from(count).unwrap_or_default();
        let events = events[..count].iter();
        events.filter_map(|event| self.interpret(event)).collect()
    }
}
