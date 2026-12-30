use crustacean_native_network::station::Native;
use crustacean_status::roles::Purpose;
use crustacean_wire::interface::{management::StorageMetadata, storage::StorageServerInterface};

use super::moments::in_greenwich;
use crate::controller::translation::store_name;

#[derive(Clone)]
pub struct Stocked {
    pub server: StorageServerInterface,
    pub metadata: Option<StorageMetadata>,
}

impl Stocked {
    pub fn purpose(&self) -> Purpose {
        match self.server.testing_pair {
            Some(_) => Purpose::Testing,
            None => Purpose::Serving,
        }
    }

    pub fn address(&self, station: &Native) -> crustacean_core::address::Address {
        station.place(&self.server.get_value).contact.primary
    }

    pub fn describe_metadata(&self) -> Option<bytes::Bytes> {
        self.metadata.as_ref().map(|metadata| {
            let document = crustacean_status::json::Object::default()
                .with("created_time_datetime", in_greenwich(metadata.created))
                .with("created_time_timestamp", metadata.created)
                .with("storage_engine", store_name(metadata.store.kind));
            document.to_text().into()
        })
    }
}
