use std::{cell::RefCell, panic::Location};

use crustacean_runtime::{
    assertion::{Surroundings, install},
    event::Event,
    fault::Fault,
    host::Host,
};

type Report = Box<dyn Fn(Event)>;

thread_local! {
    static REPORT: RefCell<Option<Report>> = const { RefCell::new(None) };
}

fn call(work: &mut dyn FnMut()) -> Result<(), Fault> {
    work();
    Ok(())
}

fn tell(expectation: &str, place: &Location<'_>) {
    let (file, line) = (place.file(), place.line());
    eprintln!("Assertion {expectation} failed @ {file} {line}");
    let event = Event::error(c"InternalError").unnamed();
    let event = event
        .because(Fault::INTERNAL)
        .detail(c"FailedAssertion", expectation.to_owned())
        .detail(c"File", file.to_owned())
        .detail(c"Line", i64::from(line));
    REPORT.with_borrow(|report| report.iter().for_each(|report| report(event.clone())));
}

pub fn testify(host: impl Host) {
    REPORT.set(Some(Box::new(move |event| host.report(event))));
    install(Surroundings {
        catcher: call,
        witness: tell,
    });
}
