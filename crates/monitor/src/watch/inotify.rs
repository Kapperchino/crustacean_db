use std::{
    collections::{BTreeMap, BTreeSet},
    ffi::{CStr, CString},
    fs::{self, File},
    io::{self, Read},
    os::fd::{AsRawFd, FromRawFd, RawFd},
};

use libc::{IN_CLOSE_WRITE, IN_CREATE, IN_MOVED_TO, c_int, inotify_event, signalfd_siginfo};

use super::{Event, Place};
use crate::{
    journal::{Journal, Severity},
    paths::{self, Links},
    system::{Reported, Signal},
};

const PAGE: usize = 4096;
const HEADER: usize = size_of::<inotify_event>();
const SIGNAL: usize = size_of::<signalfd_siginfo>();
const MOST_LINKS: usize = 100;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Route {
    Known,
    Stale,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Presence {
    Present,
    Missing,
}

enum Sight {
    Plain,
    Link(String),
    Missing,
}

pub struct Source {
    notices: File,
    signals: File,
    place: Place,
    file: Option<c_int>,
    directory: Option<c_int>,
    links: BTreeMap<c_int, BTreeSet<String>>,
    route: Route,
}

struct Notice {
    watch: c_int,
    mask: u32,
    name: String,
}

fn opened(descriptor: c_int) -> io::Result<File> {
    match descriptor {
        ..0 => Err(io::Error::last_os_error()),
        descriptor => Ok(unsafe { File::from_raw_fd(descriptor) }),
    }
}

fn is_absent(error: &io::Error) -> bool {
    error.raw_os_error() == Some(libc::ENOENT)
}

fn look(path: &str) -> io::Result<Sight> {
    let found = fs::symlink_metadata(path);
    match found.map(|found| found.file_type().is_symlink()) {
        Err(error) if is_absent(&error) => Ok(Sight::Missing),
        Err(error) => Err(error),
        Ok(false) => Ok(Sight::Plain),
        Ok(true) => {
            fs::read_link(path).map(|target| Sight::Link(target.to_string_lossy().into_owned()))
        }
    }
}

impl Notice {
    fn header(page: &[u8]) -> Option<inotify_event> {
        let header = page.get(..HEADER)?;
        Some(unsafe { std::ptr::read_unaligned(header.as_ptr().cast()) })
    }

    fn after(page: &[u8]) -> Option<&[u8]> {
        page.get(HEADER + Self::header(page)?.len as usize..)
    }

    fn read_all(page: &[u8]) -> Vec<Self> {
        let starts = std::iter::successors(Some(page), |page| Self::after(page));
        starts.filter_map(Self::read).collect()
    }

    fn read(page: &[u8]) -> Option<Self> {
        let event = Self::header(page)?;
        let name = page.get(HEADER..HEADER + event.len as usize)?;
        let name = CStr::from_bytes_until_nul(name).unwrap_or_default();
        Some(Self {
            watch: event.wd,
            mask: event.mask,
            name: name.to_string_lossy().into_owned(),
        })
    }
}

impl Source {
    pub fn open(journal: &Journal, place: Place) -> Result<Self, Reported> {
        let flags = libc::IN_CLOEXEC | libc::IN_NONBLOCK;
        let notices = opened(unsafe { libc::inotify_init1(flags) }).map_err(|error| {
            journal.blame_on(&error, "inotify_init", "Unable to initialize inotify");
            Reported
        })?;
        let set = Signal::set();
        unsafe { libc::sigprocmask(libc::SIG_BLOCK, &set, std::ptr::null_mut()) };
        let flags = libc::SFD_CLOEXEC | libc::SFD_NONBLOCK;
        let signals = opened(unsafe { libc::signalfd(-1, &set, flags) }).map_err(|error| {
            journal.blame_on(&error, "signalfd", "Unable to listen for signals");
            Reported
        })?;
        Ok(Self {
            notices,
            signals,
            place,
            file: None,
            directory: None,
            links: BTreeMap::new(),
            route: Route::Stale,
        })
    }

    pub fn configuration(&self) -> &str {
        &self.place.path
    }

    pub fn descriptors(&self) -> Vec<RawFd> {
        vec![self.notices.as_raw_fd(), self.signals.as_raw_fd()]
    }

    fn add(&self, path: &str, mask: u32) -> io::Result<c_int> {
        let path = CString::new(path)?;
        let queue = self.notices.as_raw_fd();
        match unsafe { libc::inotify_add_watch(queue, path.as_ptr(), mask) } {
            ..0 => Err(io::Error::last_os_error()),
            watch => Ok(watch),
        }
    }

    fn remove(&self, watch: c_int) -> io::Result<()> {
        match unsafe { libc::inotify_rm_watch(self.notices.as_raw_fd(), watch) } {
            ..0 => Err(io::Error::last_os_error()),
            _ => Ok(()),
        }
    }

    fn retire(&self, journal: &Journal, watch: Option<c_int>, title: &str) {
        let removed = watch.map_or(Ok(()), |watch| self.remove(watch));
        removed.unwrap_or_else(|_| {
            let text = format!("Could not remove inotify {title}, continuing...");
            journal.tell(Severity::Info, &text);
        });
    }

    fn follow(
        &self,
        journal: &Journal,
        path: &str,
        mask: u32,
        title: &str,
    ) -> Result<Option<c_int>, Reported> {
        match self.add(path, mask) {
            Ok(watch) => Ok(Some(watch)),
            Err(error) if is_absent(&error) => Ok(None),
            Err(error) => {
                let text = format!("Unable to set watch on configuration file {title}{path}");
                journal.blame_on(&error, "inotify_add_watch", &text);
                Err(Reported)
            }
        }
    }

    pub fn before_load(&mut self, journal: &Journal) -> Result<(), Reported> {
        self.retire(journal, self.directory, "conf dir watch");
        self.retire(journal, self.file, "conf file watch");
        let (path, directory) = (&self.place.path, &self.place.directory);
        self.file = self.follow(journal, path, IN_CLOSE_WRITE, "")?;
        let text = match self.file {
            None => format!("Conf file has been deleted {path}"),
            Some(_) => format!("Watching conf file {path}"),
        };
        journal.tell(Severity::Info, &text);
        let mask = IN_CLOSE_WRITE | IN_MOVED_TO;
        self.directory = self.follow(journal, directory, mask, "parent directory ")?;
        let text = match self.directory {
            None => format!("Conf dir has been deleted {directory}"),
            Some(watch) => format!("Watching conf dir {directory} ({watch})"),
        };
        journal.tell(Severity::Info, &text);
        match (self.directory, self.route) {
            (Some(_), Route::Known) => {}
            _ => self.trace_route(journal)?,
        }
        self.route = Route::Known;
        Ok(())
    }

    pub fn after_load(&mut self, _: &Journal) {}

    fn trace_route(&mut self, journal: &Journal) -> Result<(), Reported> {
        self.links.clear();
        let path = self.place.written.clone();
        let ends = path.match_indices('/').map(|(at, _)| at);
        let ends = ends.filter(|at| *at >= 2).chain([path.len()]);
        ends.filter(|end| *end >= 2).try_fold(
            Presence::Present,
            |presence, end| match presence {
                Presence::Missing => Ok(Presence::Missing),
                Presence::Present => self.trace(journal, path[..end].into(), 0),
            },
        )?;
        Ok(())
    }

    fn trace(
        &mut self,
        journal: &Journal,
        path: String,
        depth: usize,
    ) -> Result<Presence, Reported> {
        let written = self.place.written.clone();
        let look = |path: &str| {
            look(path).map_err(|error| {
                journal.blame_on(&error, "lstat", &format!("Unable to stat {written}"));
                Reported
            })
        };
        match (look(&path)?, depth) {
            (Sight::Plain, _) => Ok(Presence::Present),
            (Sight::Link(_), MOST_LINKS) => {
                let text = format!("Too many nested symlinks in path {written}");
                journal.tell(Severity::Error, &text);
                Err(Reported)
            }
            (Sight::Link(target), _) => {
                let parent = paths::parent(journal, &path, Links::Kept);
                let watch = self.watch_parent(journal, &parent)?;
                self.expect(journal, watch, &parent, &path, "symlink");
                let target = match target.starts_with('/') {
                    true => target,
                    false => paths::joined(&parent, &target),
                };
                self.trace(journal, target, depth + 1)
            }
            (Sight::Missing, _) => {
                let parent = paths::parent(journal, &path, Links::Kept);
                let watch = self.watch_parent(journal, &parent)?;
                match look(&path)? {
                    Sight::Missing => {
                        self.expect(journal, watch, &parent, &path, "missing directory");
                        Ok(Presence::Missing)
                    }
                    _ => {
                        self.remove(watch).unwrap_or_default();
                        self.trace(journal, path, depth)
                    }
                }
            }
        }
    }

    fn watch_parent(&self, journal: &Journal, parent: &str) -> Result<c_int, Reported> {
        self.add(parent, IN_CREATE | IN_MOVED_TO).map_err(|error| {
            let text = format!("Unable to add watch to parent directory {parent}");
            journal.blame_on(&error, "inotify_add_watch", &text);
            Reported
        })
    }

    fn expect(&mut self, journal: &Journal, watch: c_int, parent: &str, path: &str, title: &str) {
        let text = format!("Watching parent directory of {title} {path} ({watch})");
        journal.tell(Severity::Info, &text);
        let name = path.get(parent.len()..).unwrap_or_default();
        self.links.entry(watch).or_default().insert(name.into());
    }

    fn reroute(&mut self, journal: &Journal, notice: &Notice) -> Option<Event> {
        let Notice { watch, mask, name } = notice;
        let text = format!("Changes detected on watched symlink `{name}': ({watch}, {mask:#010x})");
        journal.tell(Severity::Info, &text);
        let written = self.place.written.clone();
        match paths::real(&written) {
            Err(_) => {
                let text = format!("Error calling realpath on `{written}', continuing...");
                journal.tell(Severity::Info, &text);
                None
            }
            Ok(path) => {
                self.place = Place::at(journal, written, path);
                self.links.keys().for_each(|watch| {
                    self.retire(journal, Some(*watch), &format!("watch {watch}"));
                });
                self.route = Route::Stale;
                Some(Event::Changed)
            }
        }
    }

    fn interpret(&mut self, journal: &Journal, notice: &Notice) -> Option<Event> {
        let watch = Some(notice.watch);
        let names = self.links.get(&notice.watch);
        let is_link = names.is_some_and(|names| names.contains(&notice.name));
        let is_file = watch == self.directory && notice.name == self.place.name();
        match (watch == self.file, self.route, is_link, is_file) {
            (true, _, _, _) | (false, _, false, true) => Some(Event::Changed),
            (false, Route::Known, true, _) => self.reroute(journal, notice),
            _ => None,
        }
    }

    pub fn events(&mut self, journal: &Journal) -> Vec<Event> {
        let mut page = [0; PAGE];
        let length = self.signals.read(&mut page).unwrap_or_default();
        let numbers = page[..length].chunks_exact(SIGNAL).map(|signal| {
            let signal = signal.as_ptr().cast::<signalfd_siginfo>();
            unsafe { std::ptr::read_unaligned(signal) }.ssi_signo
        });
        let signals = numbers.filter_map(|number| Signal::numbered(number as c_int));
        let signals = signals.map(Event::from).collect::<Vec<_>>();
        let length = self.notices.read(&mut page).unwrap_or_else(|error| {
            match error.kind() {
                io::ErrorKind::WouldBlock => {}
                _ => journal.blame_on(&error, "read", "Error reading inotify message"),
            }
            0
        });
        let notices = Notice::read_all(&page[..length]);
        let changes = notices
            .iter()
            .filter_map(|notice| self.interpret(journal, notice));
        changes
            .collect::<Vec<_>>()
            .into_iter()
            .chain(signals)
            .collect()
    }
}
