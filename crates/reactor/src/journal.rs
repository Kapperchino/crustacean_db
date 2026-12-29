use std::rc::Rc;

use crustacean_runtime::event::{Event, Severity};

pub trait Journal {
    fn notices(&self, severity: Severity) -> bool;
    fn write(&self, time: f64, event: Event);
    fn flush(&self, time: f64);
}

impl<J: Journal> Journal for Rc<J> {
    fn notices(&self, severity: Severity) -> bool {
        self.as_ref().notices(severity)
    }

    fn write(&self, time: f64, event: Event) {
        self.as_ref().write(time, event);
    }

    fn flush(&self, time: f64) {
        self.as_ref().flush(time);
    }
}

pub struct Silence;

impl Journal for Silence {
    fn notices(&self, _severity: Severity) -> bool {
        false
    }

    fn write(&self, _time: f64, _event: Event) {}

    fn flush(&self, _time: f64) {}
}
