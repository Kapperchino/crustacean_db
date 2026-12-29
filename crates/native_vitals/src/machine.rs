use std::net::IpAddr;

use sysinfo::Networks;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Memory {
    pub total: u64,
    pub available: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Load {
    pub idle: u64,
    pub total: u64,
}

impl Load {
    pub fn busy_since(self, earlier: Self) -> f64 {
        let total = self.total.wrapping_sub(earlier.total);
        let idle = self.idle.wrapping_sub(earlier.idle);
        match total {
            0 => 0.0,
            total => 1.0 - idle as f64 / total as f64,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Traffic {
    pub sent_bytes: u64,
    pub received_bytes: u64,
    pub sent_packets: u64,
}

impl Traffic {
    pub fn through(address: IpAddr) -> Option<Self> {
        let networks = Networks::new_with_refreshed_list();
        let mut interfaces = networks.values();
        let own = interfaces.find(|interface| {
            let mut places = interface.ip_networks().iter();
            places.any(|place| place.addr == address)
        })?;
        Some(Self {
            sent_bytes: own.total_transmitted(),
            received_bytes: own.total_received(),
            sent_packets: own.total_packets_transmitted(),
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Machine {
    pub memory: Memory,
    pub load: Load,
    pub traffic: Traffic,
}

impl Machine {
    pub fn seen_from(address: IpAddr) -> Option<Self> {
        Some(Self {
            memory: Memory::of_machine()?,
            load: Load::of_machine()?,
            traffic: Traffic::through(address)?,
        })
    }
}

#[cfg(target_os = "macos")]
mod system {
    use std::mem::{MaybeUninit, size_of};

    use libc::{
        HOST_CPU_LOAD_INFO, HOST_VM_INFO64, KERN_SUCCESS, host_cpu_load_info, host_statistics64,
        integer_t, mach_port_t, vm_statistics64,
    };
    use rustix::param::page_size;

    use super::{Load, Memory};

    const USER: usize = 0;
    const SYSTEM: usize = 1;
    const IDLE: usize = 2;
    const NICE: usize = 3;

    #[allow(deprecated)]
    fn host() -> mach_port_t {
        unsafe { libc::mach_host_self() }
    }

    fn told<T: Copy>(topic: i32) -> Option<T> {
        let mut told = MaybeUninit::<T>::zeroed();
        let mut words = (size_of::<T>() / size_of::<integer_t>()) as u32;
        let outcome =
            unsafe { host_statistics64(host(), topic, told.as_mut_ptr().cast(), &mut words) };
        (outcome == KERN_SUCCESS).then(|| unsafe { told.assume_init() })
    }

    impl Memory {
        pub fn of_machine() -> Option<Self> {
            let pages: vm_statistics64 = told(HOST_VM_INFO64)?;
            let bytes = |pages: u32| u64::from(pages) * page_size() as u64;
            let available = bytes(pages.free_count);
            let taken = [pages.active_count, pages.inactive_count, pages.wire_count];
            Some(Self {
                total: available + taken.map(bytes).iter().sum::<u64>(),
                available,
            })
        }
    }

    impl Load {
        pub fn of_machine() -> Option<Self> {
            let load: host_cpu_load_info = told(HOST_CPU_LOAD_INFO)?;
            let ticks = |state: usize| u64::from(load.cpu_ticks[state]);
            Some(Self {
                idle: ticks(IDLE),
                total: [USER, SYSTEM, IDLE, NICE].map(ticks).iter().sum(),
            })
        }
    }
}

#[cfg(not(target_os = "macos"))]
mod system {
    use super::{Load, Memory};

    impl Memory {
        pub fn of_machine() -> Option<Self> {
            None
        }
    }

    impl Load {
        pub fn of_machine() -> Option<Self> {
            None
        }
    }
}
