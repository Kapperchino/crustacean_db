use std::ffi::{CStr, CString, c_char};

const DECIMAL: i32 = 10;
const DETECTED: i32 = 0;

struct Reading<N> {
    number: N,
    length: usize,
    rest: usize,
}

fn read<N>(text: &str, convert: impl Fn(*const c_char, *mut *mut c_char) -> N) -> Reading<N> {
    let text = text.split('\0').next().unwrap_or_default();
    let text = CString::new(text).unwrap_or_default();
    let mut end = std::ptr::null_mut();
    let number = convert(text.as_ptr(), &mut end);
    let rest = unsafe { CStr::from_ptr(end) }.count_bytes();
    Reading {
        number,
        length: text.count_bytes() - rest,
        rest,
    }
}

impl<N> Reading<N> {
    fn whole(self) -> Option<N> {
        (self.rest == 0).then_some(self.number)
    }

    fn leading(self) -> Option<N> {
        (self.length > 0).then_some(self.number)
    }
}

fn unsigned(text: &str, base: i32) -> Reading<u64> {
    read(text, |text, end| unsafe { libc::strtoull(text, end, base) })
}

pub fn whole(text: &str) -> Option<u64> {
    unsigned(text, DECIMAL).whole()
}

pub fn whole_in_any_base(text: &str) -> Option<u64> {
    unsigned(text, DETECTED).whole()
}

pub fn leading(text: &str) -> Option<u64> {
    unsigned(text, DECIMAL).leading()
}

pub fn real(text: &str) -> Option<f64> {
    read(text, |text, end| unsafe { libc::strtod(text, end) }).whole()
}

pub fn leading_real(text: &str) -> Option<f64> {
    read(text, |text, end| unsafe { libc::strtod(text, end) }).leading()
}

pub fn size(text: &str) -> u64 {
    let digits = unsigned(text, DECIMAL);
    let unit = match digits.length {
        0 => "none",
        length => &text[length..],
    };
    let factor = match unit {
        "B" => 1,
        "KB" => 1_000,
        "KiB" => 1 << 10,
        "MB" => 1_000_000,
        "" | "MiB" => 1 << 20,
        "GB" => 1_000_000_000,
        "GiB" => 1 << 30,
        "TB" => 1_000_000_000_000,
        "TiB" => 1 << 40,
        _ => 0,
    };
    digits.number.wrapping_mul(factor)
}
