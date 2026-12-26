use std::{
    ffi::{CStr, CString},
    fs::{self, File, OpenOptions},
    io::{self, Write},
    os::{
        fd::{AsRawFd, RawFd},
        unix::fs::OpenOptionsExt,
    },
    process,
    time::Duration,
};

use crustacean_options::ini::Ini;
use libc::{c_int, gid_t, pid_t, uid_t};

use crate::{
    journal::{Journal, described},
    recipe::{Chatter, Recipe},
};

const MONITOR: &str = "fdbmonitor";

pub struct Reported;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Owner {
    pub user: uid_t,
    pub group: gid_t,
}

fn forget_error() {
    #[cfg(target_os = "linux")]
    let last = unsafe { libc::__errno_location() };
    #[cfg(not(target_os = "linux"))]
    let last = unsafe { libc::__error() };
    unsafe { *last = 0 };
}

fn succeeded(result: c_int) -> io::Result<c_int> {
    match result {
        ..0 => Err(io::Error::last_os_error()),
        result => Ok(result),
    }
}

fn terminated(text: &str) -> CString {
    CString::new(text).unwrap_or_default()
}

impl Owner {
    pub fn configured(journal: &Journal, ini: &Ini) -> Result<Self, Reported> {
        let user = ini.value(MONITOR, "user").map(|user| {
            forget_error();
            let found = unsafe { libc::getpwnam(terminated(user).as_ptr()).as_ref() };
            found.map(|found| found.pw_uid).ok_or_else(|| {
                journal.blame("getpwnam", &format!("Unable to lookup user {user}"));
                Reported
            })
        });
        let user = user.transpose()?;
        let group = ini.value(MONITOR, "group").map(|group| {
            forget_error();
            let found = unsafe { libc::getgrnam(terminated(group).as_ptr()).as_ref() };
            found.map(|found| found.gr_gid).ok_or_else(|| {
                journal.blame("getgrnam", &format!("Unable to lookup group {group}"));
                Reported
            })
        });
        let group = group.transpose()?;
        Ok(Self {
            user: user.unwrap_or_else(|| unsafe { libc::geteuid() }),
            group: group.unwrap_or_else(|| unsafe { libc::getegid() }),
        })
    }
}

#[derive(Clone, Copy)]
pub struct Voices {
    pub output: Option<RawFd>,
    pub errors: Option<RawFd>,
}

fn redirect(voice: Option<RawFd>, place: RawFd) {
    voice
        .iter()
        .for_each(|voice| drop(succeeded(unsafe { libc::dup2(*voice, place) })));
}

fn say(text: &str) {
    let mut output = io::stdout();
    writeln!(output, "{text}")
        .and_then(|()| output.flush())
        .unwrap_or_default();
}

fn give_up(text: &str, function: &str) -> ! {
    let error = io::Error::last_os_error();
    let (code, reason) = (error.raw_os_error().unwrap_or_default(), described(&error));
    let line = format!("{text} ({function} error {code}: {reason})\n");
    io::stderr().write_all(line.as_bytes()).unwrap_or_default();
    process::exit(1)
}

fn remove_variable(name: &str) {
    say(&format!("Deleting parent environment variable: '{name}'"));
    succeeded(unsafe { libc::unsetenv(terminated(name).as_ptr()) }).unwrap_or_else(|_| {
        let text = format!("Unable to remove parent environment variable: {name}");
        give_up(&text, "unsetenv")
    });
}

#[cfg(target_os = "linux")]
fn end_with_parent() {
    unsafe { libc::prctl(libc::PR_SET_PDEATHSIG, libc::SIGHUP) };
    let parent = unsafe { libc::getppid() };
    (parent == 1).then(|| process::exit(0));
}

#[cfg(not(target_os = "linux"))]
fn end_with_parent() {}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Signal {
    HangUp = libc::SIGHUP,
    Interrupt = libc::SIGINT,
    Terminate = libc::SIGTERM,
    Child = libc::SIGCHLD,
}

impl Signal {
    pub const REQUESTS: [Self; 3] = [Self::HangUp, Self::Interrupt, Self::Terminate];
    pub const ALL: [Self; 4] = [Self::HangUp, Self::Interrupt, Self::Terminate, Self::Child];

    pub fn numbered(number: c_int) -> Option<Self> {
        Self::ALL
            .into_iter()
            .find(|signal| *signal as c_int == number)
    }

    pub fn description(self) -> String {
        let text = unsafe { libc::strsignal(self as c_int) };
        let text = unsafe { CStr::from_ptr(text) };
        text.to_string_lossy().into_owned()
    }

    pub fn handle(self, disposition: libc::sighandler_t) {
        unsafe { libc::signal(self as c_int, disposition) };
    }

    pub fn set() -> libc::sigset_t {
        let mut set = unsafe { std::mem::zeroed() };
        unsafe { libc::sigemptyset(&mut set) };
        Self::ALL.iter().for_each(|signal| {
            unsafe { libc::sigaddset(&mut set, *signal as c_int) };
        });
        set
    }

    pub fn unblock_all() {
        unsafe { libc::sigprocmask(libc::SIG_UNBLOCK, &Self::set(), std::ptr::null_mut()) };
    }
}

pub fn launch(recipe: &Recipe, voices: Voices, owner: Owner, delay: Duration) -> io::Result<pid_t> {
    match succeeded(unsafe { libc::fork() })? {
        0 => become_child(recipe, voices, owner, delay),
        child => Ok(child),
    }
}

fn become_child(recipe: &Recipe, voices: Voices, owner: Owner, delay: Duration) -> ! {
    Signal::ALL
        .iter()
        .for_each(|signal| signal.handle(libc::SIG_DFL));
    redirect(voices.output, libc::STDOUT_FILENO);
    redirect(voices.errors, libc::STDERR_FILENO);
    let variables = &recipe.manner.removed_variables;
    variables.iter().for_each(|name| remove_variable(name));
    Signal::unblock_all();
    end_with_parent();
    std::thread::sleep(delay);
    let Owner { user, group } = owner;
    let (now_user, now_group) = unsafe { (libc::geteuid(), libc::getegid()) };
    (now_group != group && unsafe { libc::setgid(group) } != 0).then(|| {
        give_up(
            &format!("Unable to set GID to {}", group.cast_signed()),
            "setgid",
        )
    });
    (now_user != user && unsafe { libc::setuid(user) } != 0).then(|| {
        give_up(
            &format!("Unable to set UID to {}", user.cast_signed()),
            "setuid",
        )
    });
    end_with_parent();
    let program = recipe.words.first().cloned().unwrap_or_default();
    let label = &recipe.label.text;
    match recipe.manner.chatter {
        Chatter::Quiet => {}
        Chatter::Spoken => {
            let id = process::id();
            say(&format!("Launching {program} ({id}) for {label}"));
        }
    }
    let words = recipe.words.iter().map(|word| terminated(word));
    let words = words.collect::<Vec<_>>();
    let pointers = words.iter().map(|word| word.as_ptr());
    let pointers = pointers.chain([std::ptr::null()]).collect::<Vec<_>>();
    unsafe { libc::execv(terminated(&program).as_ptr(), pointers.as_ptr()) };
    let error = io::Error::last_os_error();
    let (code, reason) = (error.raw_os_error().unwrap_or_default(), described(&error));
    let line = format!("Unable to launch {program} for {label} (execv error {code}: {reason})\n");
    io::stderr().write_all(line.as_bytes()).unwrap_or_default();
    process::exit(0)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Ending {
    Exited(c_int),
    Signalled(c_int),
    Unknown,
}

impl Ending {
    fn read(status: c_int) -> Self {
        match (libc::WIFEXITED(status), libc::WIFSIGNALED(status)) {
            (true, _) => Self::Exited(libc::WEXITSTATUS(status)),
            (false, true) => Self::Signalled(libc::WTERMSIG(status)),
            (false, false) => Self::Unknown,
        }
    }
}

pub struct Ended {
    pub process: pid_t,
    pub ending: Ending,
}

pub fn next_ended(journal: &Journal) -> Option<Ended> {
    let mut status = 0;
    match succeeded(unsafe { libc::waitpid(-1, &mut status, libc::WNOHANG) }) {
        Ok(0) => None,
        Ok(process) => Some(Ended {
            process,
            ending: Ending::read(status),
        }),
        Err(error) if error.raw_os_error() == Some(libc::ECHILD) => None,
        Err(error) => {
            journal.blame_on(&error, "waitpid", "Error while waiting for child process");
            None
        }
    }
}

pub fn send(process: pid_t, signal: Signal) {
    unsafe { libc::kill(process, signal as c_int) };
}

pub fn wait_for(process: pid_t) {
    unsafe { libc::waitpid(process, std::ptr::null_mut(), 0) };
}

pub fn wait_for_children() {
    unsafe { libc::wait(std::ptr::null_mut()) };
}

pub enum Resident {
    Bytes(u64),
    Unopened,
    Unparsed,
}

impl Resident {
    pub fn of(process: pid_t) -> Self {
        let read = fs::read_to_string(format!("/proc/{process}/statm"));
        let pages = read.map(|text| {
            let pages = text.split_ascii_whitespace().nth(1).map(str::parse::<u64>);
            pages.and_then(Result::ok)
        });
        let page = unsafe { libc::sysconf(libc::_SC_PAGESIZE) }.unsigned_abs();
        match pages {
            Err(_) => Self::Unopened,
            Ok(None) => Self::Unparsed,
            Ok(Some(pages)) => Self::Bytes(pages * page),
        }
    }
}

unsafe extern "C" {
    fn daemon(keeps_directory: c_int, keeps_streams: c_int) -> c_int;
}

pub fn become_daemon(journal: &Journal) -> Result<(), Reported> {
    succeeded(unsafe { daemon(0, 0) }).map_err(|error| {
        journal.blame_on(&error, "daemon", "Unable to daemonize");
        Reported
    })?;
    Journal::open_system_log();
    let ignored = [libc::SIGTSTP, libc::SIGTTOU, libc::SIGTTIN];
    ignored.into_iter().for_each(|signal| {
        unsafe { libc::signal(signal, libc::SIG_IGN) };
    });
    unsafe { libc::setsid() };
    Ok(())
}

pub enum Unlocked {
    Unopened(io::Error),
    Taken(io::Error),
}

pub struct LockFile {
    path: String,
    file: File,
}

impl LockFile {
    pub fn take(path: &str) -> Result<Self, Unlocked> {
        let mut options = OpenOptions::new();
        let options = options.read(true).write(true).create(true).truncate(false);
        let file = options.mode(0o640).open(path).map_err(Unlocked::Unopened)?;
        succeeded(unsafe { libc::lockf(file.as_raw_fd(), libc::F_LOCK, 0) })
            .map_err(Unlocked::Taken)?;
        Ok(Self {
            path: path.into(),
            file,
        })
    }

    pub fn sign(&mut self) {
        let line = format!("{}\n", process::id());
        self.file.write_all(line.as_bytes()).unwrap_or_default();
    }

    pub fn remove(&self) {
        fs::remove_file(&self.path).unwrap_or_default();
    }
}
