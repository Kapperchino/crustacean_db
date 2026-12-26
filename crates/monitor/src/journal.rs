use std::{
    ffi::{CStr, CString},
    io::{self, Write},
    time::{SystemTime, UNIX_EPOCH},
};

use libc::c_int;

const LONGEST: usize = 4095;
const MONITOR: &str = "fdbmonitor";
const IDENTITY: &CStr = c"fdbmonitor";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Severity {
    Info = 10,
    Warn = 20,
    WarnAlways = 30,
    Error = 40,
}

impl Severity {
    fn priority(self) -> c_int {
        match self {
            Self::Info => libc::LOG_INFO,
            Self::Warn => libc::LOG_NOTICE,
            Self::WarnAlways => libc::LOG_WARNING,
            Self::Error => libc::LOG_ERR,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Outlet {
    Console,
    System,
}

pub struct Journal {
    pub group: String,
    pub outlet: Outlet,
}

impl Journal {
    pub fn open_system_log() {
        let options = libc::LOG_PID | libc::LOG_NDELAY;
        unsafe { libc::openlog(IDENTITY.as_ptr(), options, libc::LOG_DAEMON) };
    }

    pub fn note(&self, severity: Severity, process: &str, text: &[u8]) {
        let group = &self.group;
        match self.outlet {
            Outlet::Console => {
                let now = SystemTime::now().duration_since(UNIX_EPOCH);
                let time = now.unwrap_or_default().as_secs_f64();
                let severity = severity as i32;
                let title = format!(
                    "Time=\"{time:.6}\" Severity=\"{severity}\" LogGroup=\"{group}\" \
                     Process=\"{process}\": "
                );
                let line = [title.as_bytes(), text].concat();
                io::stderr().write_all(&line).unwrap_or_default();
            }
            Outlet::System => {
                let text = &text[..text.len().min(LONGEST)];
                let title = format!("LogGroup=\"{group}\" Process=\"{process}\": ");
                let line = CString::new([title.as_bytes(), text].concat()).unwrap_or_default();
                unsafe { libc::syslog(severity.priority(), c"%s".as_ptr(), line.as_ptr()) };
            }
        }
    }

    pub fn tell(&self, severity: Severity, text: &str) {
        self.note(severity, MONITOR, format!("{text}\n").as_bytes());
    }

    pub fn blame(&self, function: &str, text: &str) {
        self.blame_on(&io::Error::last_os_error(), function, text);
    }

    pub fn blame_on(&self, error: &io::Error, function: &str, text: &str) {
        let (code, reason) = (error.raw_os_error().unwrap_or_default(), described(error));
        self.tell(
            Severity::Error,
            &format!("{text} ({function} error {code}: {reason})"),
        );
    }
}

pub fn described(error: &io::Error) -> String {
    let reason = unsafe { libc::strerror(error.raw_os_error().unwrap_or_default()) };
    unsafe { CStr::from_ptr(reason) }
        .to_string_lossy()
        .into_owned()
}
