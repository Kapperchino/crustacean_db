use std::rc::{Rc, Weak};

use crustacean_core::{error::ErrorCode, key::KeyRange};
use crustacean_runtime::{event::Event, eventual::Eventual, fault::Fault, host::Host};
use crustacean_storage_server::arriving::Arriving;

use super::{
    state::{State, Update},
    territory::Fetcher,
};

pub struct NoFetch;

impl<H: Host> Fetcher<H> for NoFetch {
    fn fetch(
        &self,
        state: &Rc<State<H>>,
        range: &KeyRange,
        _: Weak<Arriving<Update>>,
    ) -> Eventual<()> {
        let refused = Fault::genuine(ErrorCode::UNSUPPORTED_OPERATION);
        state.host.report(
            Event::error(c"UnsupportedStorageRequest")
                .detail(c"Request", "a shard from another server")
                .detail(c"Range", range),
        );
        state.trouble.settle(Err(refused));
        Eventual::settled(Err(refused))
    }
}
