use std::{
    ffi::{CStr, CString},
    fmt,
    mem::MaybeUninit,
};

use libc::{c_int, tm};

const DATE: &CStr = c"%Y/%m/%d.%H:%M:%S";
const DATE_WITH_ZONE: &CStr = c"%Y/%m/%d.%H:%M:%S%z";
const STAMP: &CStr = c"%Y-%m-%d-%H-%M-%S";
const DATE_LENGTH: usize = 19;
const ZONE_LENGTH: usize = 5;
const LONGEST: usize = 128;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct LocalTime(pub i64);

struct Zone {
    seconds_east: i64,
}

impl Zone {
    fn parse(text: &str) -> Option<Self> {
        let text = CString::new(text).ok()?;
        let (mut hours, mut minutes): (c_int, c_int) = (0, 0);
        let found =
            unsafe { libc::sscanf(text.as_ptr(), c"%3d%2d".as_ptr(), &mut hours, &mut minutes) };
        let minutes = match hours < 0 {
            true => -minutes,
            false => minutes,
        };
        (found == 2).then(|| Self {
            seconds_east: i64::from(hours) * 3600 + i64::from(minutes) * 60,
        })
    }
}

impl LocalTime {
    pub fn parse(text: &str) -> Option<Self> {
        let date = CString::new(text.get(..DATE_LENGTH)?).ok()?;
        let zone = &text.as_bytes()[DATE_LENGTH..];
        let zone = String::from_utf8_lossy(&zone[..zone.len().min(ZONE_LENGTH)]);
        let mut fields: tm = unsafe { MaybeUninit::zeroed().assume_init() };
        fields.tm_isdst = -1;
        let rest = unsafe { libc::strptime(date.as_ptr(), DATE.as_ptr(), &mut fields) };
        let zone = Zone::parse(&zone).filter(|_| !rest.is_null())?;
        let epochs = unsafe { libc::mktime(&mut fields) };
        Some(Self(epochs + fields.tm_gmtoff - zone.seconds_east))
    }

    pub fn with_zone(text: &str, pattern: &CStr) -> Option<Self> {
        let text = CString::new(text).ok()?;
        let mut fields: tm = unsafe { MaybeUninit::zeroed().assume_init() };
        let rest = unsafe { libc::strptime(text.as_ptr(), pattern.as_ptr(), &mut fields) };
        let seconds_east = fields.tm_gmtoff;
        let epochs = unsafe { libc::timegm(&mut fields) };
        (!rest.is_null() && epochs != -1).then(|| Self(epochs - seconds_east))
    }

    pub fn formatted(self, pattern: &CStr) -> Option<String> {
        let mut fields: tm = unsafe { MaybeUninit::zeroed().assume_init() };
        let mut text = [0_u8; LONGEST];
        let found = unsafe { libc::localtime_r(&self.0, &mut fields) };
        (!found.is_null()).then(|| {
            let length = unsafe {
                libc::strftime(
                    text.as_mut_ptr().cast(),
                    text.len(),
                    pattern.as_ptr(),
                    &fields,
                )
            };
            String::from_utf8_lossy(&text[..length]).into_owned()
        })
    }
}

impl fmt::Display for LocalTime {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.formatted(DATE_WITH_ZONE).ok_or(fmt::Error)?)
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Timestamp(pub f64);

impl fmt::Display for Timestamp {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let seconds = LocalTime(self.0 as i64);
        let microseconds = (1e6 * (self.0 - seconds.0 as f64)) as i32;
        let stamp = seconds.formatted(STAMP).ok_or(fmt::Error)?;
        write!(formatter, "{stamp}.{microseconds:06}")
    }
}
