use std::time::Duration;

use rustix::time::{ClockId, Timespec, clock_gettime};
use sysinfo::{Pid, ProcessRefreshKind, ProcessesToUpdate, System, get_current_pid};

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Process {
    pub cpu_seconds: f64,
    pub main_thread_seconds: f64,
    pub virtual_bytes: u64,
    pub resident_bytes: u64,
}

fn seconds(clock: ClockId) -> f64 {
    let Timespec { tv_sec, tv_nsec } = clock_gettime(clock);
    Duration::new(tv_sec as u64, tv_nsec as u32).as_secs_f64()
}

impl Process {
    pub fn own() -> Option<Self> {
        let own: Pid = get_current_pid().ok()?;
        let mut system = System::new();
        system.refresh_processes_specifics(
            ProcessesToUpdate::Some(&[own]),
            true,
            ProcessRefreshKind::nothing().with_memory(),
        );
        let process = system.process(own)?;
        Some(Self {
            cpu_seconds: seconds(ClockId::ProcessCPUTime),
            main_thread_seconds: seconds(ClockId::ThreadCPUTime),
            virtual_bytes: process.virtual_memory(),
            resident_bytes: process.memory(),
        })
    }
}
