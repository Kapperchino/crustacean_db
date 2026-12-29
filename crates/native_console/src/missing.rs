use crustacean_console::desk::Availability;
use crustacean_core::error::ErrorCode;
use crustacean_runtime::{fault::Fault, host::Operation};
use futures::{FutureExt, future::ready};

pub const MISSING: Fault = Fault::genuine(ErrorCode::UNSUPPORTED_OPERATION);

const COMMANDS: [&[u8]; 14] = [
    b"blobkey",
    b"blobrange",
    b"blobrestore",
    b"changefeed",
    b"configuretenant",
    b"createtenant",
    b"deletetenant",
    b"gettenant",
    b"listtenants",
    b"metacluster",
    b"renametenant",
    b"tenant",
    b"tenantgroup",
    b"usetenant",
];

pub fn availability(command: &[u8]) -> Availability {
    match COMMANDS.contains(&command) {
        true => Availability::Missing,
        false => Availability::Available,
    }
}

pub fn missing<T: 'static>() -> Operation<T> {
    ready(Err(MISSING)).boxed_local()
}
