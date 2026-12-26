use std::collections::BTreeMap;

use crustacean_core::address::Address;
use crustacean_runtime::event::Event;
use crustacean_wire::uid::Uid;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Versions {
    pub latest: i64,
    pub durable: i64,
}

#[derive(Default)]
pub struct StorageVersions(BTreeMap<Address, BTreeMap<Uid, Versions>>);

impl StorageVersions {
    pub fn of(&mut self, address: Address, server: Uid) -> &mut Versions {
        let servers = self.0.entry(address).or_default();
        servers.entry(server).or_default()
    }

    pub fn described(&self, address: Address) -> Vec<Event> {
        let servers = self.0.get(&address).into_iter().flatten();
        servers
            .map(|(server, versions)| {
                Event::info(c"StorageVersionInfo")
                    .unnamed()
                    .detail(c"UID", server.abbreviated())
                    .detail(c"Version", versions.latest)
                    .detail(c"DurableVersion", versions.durable)
            })
            .collect()
    }
}
