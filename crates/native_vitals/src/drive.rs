use std::path::Path;

use rustix::fs::statvfs;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Space {
    pub total: u64,
    pub free: u64,
}

impl Space {
    pub fn around(folder: &Path) -> Option<Self> {
        let held = statvfs(folder).ok()?;
        Some(Self {
            total: held.f_blocks * held.f_frsize,
            free: held.f_bavail * held.f_frsize,
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Activity {
    pub reads: u64,
    pub writes: u64,
    pub read_nanoseconds: u64,
    pub write_nanoseconds: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Drive {
    pub space: Space,
    pub activity: Activity,
}

impl Drive {
    pub fn under(folder: &Path) -> Option<Self> {
        Some(Self {
            space: Space::around(folder)?,
            activity: Activity::under(folder)?,
        })
    }
}

#[cfg(target_os = "macos")]
mod system {
    use std::{ffi::CStr, iter::successors, path::Path};

    use libc::KERN_SUCCESS;
    use objc2_core_foundation::{
        CFDictionary, CFNumber, CFRetained, CFString, CFType, kCFAllocatorDefault,
    };
    use objc2_io_kit::{
        IOBSDNameMatching, IOObjectConformsTo, IOObjectRelease, IORegistryEntryCreateCFProperty,
        IORegistryEntryGetParentEntry, IOServiceGetMatchingService, io_registry_entry_t,
        kIOMainPortDefault, kIOServicePlane,
    };
    use rustix::fs::statfs;

    use super::Activity;

    const DRIVER: &CStr = c"IOBlockStorageDriver";
    const NOTHING: io_registry_entry_t = 0;

    struct Entry(io_registry_entry_t);

    impl Drop for Entry {
        fn drop(&mut self) {
            IOObjectRelease(self.0);
        }
    }

    impl Entry {
        fn held(entry: io_registry_entry_t) -> Option<Self> {
            (entry != NOTHING).then_some(Self(entry))
        }

        fn of_device(name: &CStr) -> Option<Self> {
            let wanted = unsafe { IOBSDNameMatching(kIOMainPortDefault, 0, name.as_ptr()) }?;
            let wanted = CFRetained::<CFDictionary>::from(&wanted);
            let found = unsafe { IOServiceGetMatchingService(kIOMainPortDefault, Some(wanted)) };
            Self::held(found)
        }

        fn parent(&self) -> Option<Self> {
            let mut parent = NOTHING;
            let plane = kIOServicePlane.as_ptr().cast_mut().cast();
            let outcome = unsafe { IORegistryEntryGetParentEntry(self.0, plane, &mut parent) };
            Self::held(parent).filter(|_| outcome == KERN_SUCCESS)
        }

        fn is_driver(&self) -> bool {
            unsafe { IOObjectConformsTo(self.0, DRIVER.as_ptr().cast_mut().cast()) }
        }

        fn statistics(&self) -> Option<CFRetained<CFDictionary<CFString, CFType>>> {
            let name = CFString::from_static_str("Statistics");
            let found = unsafe {
                IORegistryEntryCreateCFProperty(self.0, Some(&name), kCFAllocatorDefault, 0)
            };
            let found = found?.downcast::<CFDictionary>().ok()?;
            Some(unsafe { CFRetained::cast_unchecked(found) })
        }
    }

    fn device(folder: &Path) -> Option<Vec<u8>> {
        let mounted = statfs(folder).ok()?;
        let name = mounted.f_mntfromname.iter().map(|letter| *letter as u8);
        let name: Vec<u8> = name.take_while(|letter| *letter != 0).collect();
        let last = name.rsplit(|letter| *letter == b'/').next()?;
        Some([last, b"\0"].concat())
    }

    impl Activity {
        pub fn under(folder: &Path) -> Option<Self> {
            let device = device(folder)?;
            let device = Entry::of_device(CStr::from_bytes_with_nul(&device).ok()?);
            let driver = successors(device, Entry::parent).find(Entry::is_driver)?;
            let statistics = driver.statistics()?;
            let number = |name| {
                let found = statistics.get(&CFString::from_static_str(name))?;
                let number = found.downcast::<CFNumber>().ok()?;
                number.as_i64().map(|number| number as u64)
            };
            Some(Self {
                reads: number("Operations (Read)")?,
                writes: number("Operations (Write)")?,
                read_nanoseconds: number("Total Time (Read)")?,
                write_nanoseconds: number("Total Time (Write)")?,
            })
        }
    }
}

#[cfg(not(target_os = "macos"))]
mod system {
    use std::path::Path;

    use super::Activity;

    impl Activity {
        pub fn under(_folder: &Path) -> Option<Self> {
            None
        }
    }
}
