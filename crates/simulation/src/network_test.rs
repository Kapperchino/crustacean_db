use crustacean_launch::network_test::{Stream, Style};

use crate::memory::{Items, flagged};

mod echo;
mod rush;

unsafe extern "C-unwind" {
    fn crustacean_network_test_is_scripted() -> i32;
    fn crustacean_network_test_clock() -> f64;
    fn crustacean_network_test_print(stream: Stream, line: Items<u8>);
}

fn style() -> Style {
    let scripted = unsafe { crustacean_network_test_is_scripted() };
    flagged(scripted, Style::Scripted, Style::Conversational)
}

fn clock() -> f64 {
    unsafe { crustacean_network_test_clock() }
}

fn print(stream: Stream, line: &str) {
    unsafe { crustacean_network_test_print(stream, Items::from(line.as_bytes())) };
}
