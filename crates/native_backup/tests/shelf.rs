use std::rc::Rc;

use std::{fs, path::PathBuf};

use bytes::Bytes;
use crustacean_backup::{
    container::{
        path::Folders,
        shelf::{Contents, Presence, Shelf, read_whole},
    },
    services::LogFile,
};
use crustacean_native_backup::shelf::FolderShelf;
use crustacean_reactor::{
    journal::Silence,
    offload::Offload,
    reactor::{Pace, Reactor},
};
use crustacean_runtime::fault::Fault;

struct Room {
    reactor: Reactor,
    root: PathBuf,
}

impl Room {
    fn named(name: &str) -> Self {
        let name = format!("crustacean-shelf-{name}-{}", std::process::id());
        Self {
            reactor: Reactor::new(Pace::default(), Silence).expect("a reactor"),
            root: std::env::temp_dir().join(name),
        }
    }

    fn shelf(&self) -> FolderShelf<Reactor> {
        let offload = Offload::with_threads(4, self.reactor.bell()).expect("threads");
        FolderShelf::at(
            self.reactor.clone(),
            offload,
            Rc::default(),
            self.root.to_str().expect("a readable path"),
        )
    }

    fn run<T: 'static>(
        &self,
        work: impl Future<Output = Result<T, Fault>> + 'static,
    ) -> Result<T, Fault> {
        self.reactor.block_on(work).expect("a running reactor")
    }
}

impl Drop for Room {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.root).unwrap_or_default();
    }
}

#[test]
fn a_file_appears_once_it_is_finished() {
    let room = Room::named("finish");
    let shelf = room.shelf();
    let path = "logs/0000/0000/log,1,2,ab,64";
    let seen = room.run(async move {
        let missing = shelf.find().await?;
        let nothing = shelf.list("", Folders::Every).await?;
        let page = shelf.create(path).await?;
        page.append(Bytes::from(vec![7; 3 << 19])).await?;
        page.append(Bytes::from_static(b"tail")).await?;
        let hidden = shelf.list("", Folders::Every).await?;
        page.finish().await?;
        let listed = shelf.list("logs", Folders::Every).await?;
        Ok((missing, nothing, hidden, page.size(), listed))
    });
    let (missing, nothing, hidden, size, listed) = seen.expect("a working folder");
    assert_eq!(missing, Presence::Missing);
    assert!(nothing.is_empty() && hidden.is_empty());
    assert_eq!(size, (3 << 19) + 4);
    let listed: Vec<_> = listed
        .iter()
        .map(|file| (&*file.path, file.bytes))
        .collect();
    assert_eq!(listed, [(path, size)]);
    let written = fs::read(room.root.join(path)).expect("a finished file");
    assert!(written.starts_with(&[7; 3 << 19]) && written.ends_with(b"\x07tail"));
}

#[test]
fn files_are_read_listed_in_order_and_removed() {
    let room = Room::named("order");
    let shelf = room.shelf();
    let seen = room.run(async move {
        shelf.store("b/2", Bytes::from_static(b"two")).await?;
        shelf.store("b/1", Bytes::from_static(b"one")).await?;
        shelf.store("a/x/9", Bytes::from_static(b"nine")).await?;
        shelf.store("z", Bytes::from_static(b"last")).await?;
        let whole = read_whole(&shelf, "a/x/9").await?;
        let part = shelf.open("z").await?.read(2, 100).await?;
        let absent = shelf.open("b/3").await.err();
        shelf.delete("b/1").await?;
        shelf.delete("b/1").await?;
        let every = shelf.list("", Folders::Every).await?;
        let erased = shelf.erase().await?;
        Ok((whole, part, absent, every, erased, shelf.find().await?))
    });
    let (whole, part, absent, every, erased, left) = seen.expect("a working folder");
    assert_eq!((&*whole, &*part), (&b"nine"[..], &b"st"[..]));
    assert_eq!(absent, Some(Fault::MISSING));
    let every: Vec<_> = every.iter().map(|file| &*file.path).collect();
    assert_eq!(every, ["z", "a/x/9", "b/2"]);
    assert_eq!(erased, 7);
    assert_eq!(left, Presence::Missing);
}
