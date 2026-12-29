use crustacean_runtime::event::{Event, Severity};

pub trait Journal {
    fn notices(&self, severity: Severity) -> bool;
    fn write(&self, time: f64, event: Event);
    fn flush(&self, time: f64);
}

pub struct Silence;

impl Journal for Silence {
    fn notices(&self, _severity: Severity) -> bool {
        false
    }

    fn write(&self, _time: f64, _event: Event) {}

    fn flush(&self, _time: f64) {}
}
