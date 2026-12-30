use std::{path::PathBuf, rc::Rc};

use bytes::Bytes;
use crustacean_coordination::{folders::coordinators_within, renaming::Renaming};
use crustacean_native_coordinator::store::LocalStore;
use crustacean_native_files::disk::Disk;
use crustacean_reactor::reactor::Reactor;
use crustacean_runtime::{
    event::Event,
    fault::Fault,
    host::{Host, Hosted},
};
use futures::future::try_join_all;

use crate::council::REGISTER_FILES;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KeyChange {
    pub folder: PathBuf,
    pub old: String,
    pub new: String,
}

impl KeyChange {
    pub async fn perform(self, disk: Disk) -> Result<(), Fault> {
        let host: Reactor = disk.host().clone();
        host.report(
            Event::info(c"CoordChangeClusterKey")
                .unnamed()
                .detail(c"DataFolder", self.folder.display().to_string())
                .detail(c"NewClusterKey", self.new.clone())
                .detail(c"OldClusterKey", self.old.clone()),
        );
        let folders = coordinators_within(&host, &self.folder).map_err(|_| Fault::IO)?;
        let changes = folders.into_iter().map(|folder| {
            let store = LocalStore::in_folder(disk.clone(), folder, REGISTER_FILES);
            let renaming = Renaming {
                old: Bytes::from(self.old.clone()),
                new: Bytes::from(self.new.clone()),
            };
            renaming.apply(host.clone(), Rc::new(store))
        });
        try_join_all(changes).await.map(drop)
    }
}
