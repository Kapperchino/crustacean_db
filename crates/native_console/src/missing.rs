use crustacean_console::desk::Availability;
use crustacean_core::error::ErrorCode;
use crustacean_runtime::{fault::Fault, host::Operation};
use futures::{FutureExt, future::ready};

pub const MISSING: Fault = Fault::genuine(ErrorCode::UNSUPPORTED_OPERATION);

const COMMANDS: [&[u8]; 4] = [b"blobkey", b"blobrange", b"blobrestore", b"changefeed"];

pub fn availability(command: &[u8]) -> Availability {
    match COMMANDS.contains(&command) {
        true => Availability::Missing,
        false => Availability::Available,
    }
}

pub fn missing<T: 'static>() -> Operation<T> {
    ready(Err(MISSING)).boxed_local()
}
