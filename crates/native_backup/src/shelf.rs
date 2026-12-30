use std::{
    ffi::CStr,
    fs::{self, OpenOptions},
    io,
    os::unix::fs::FileExt,
    path::{Path, PathBuf},
    rc::Rc,
    sync::Arc,
};

use bytes::Bytes;
use crustacean_backup::{
    container::{
        entry::Listed,
        local::{Draft, Folder, Sheet, is_listed},
        path::Folders,
        place::joined,
        shelf::{Contents, Knobs, Presence, Shelf, write_whole},
    },
    file::depot::{Block, Persistence, Source},
    services::LogFile,
    uid::Uid,
};
use crustacean_core::error::ErrorCode;
use crustacean_reactor::offload::Offload;
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Hosted, Operation, Setting},
    priority::Priority,
};
use futures::FutureExt;

use crate::settings::Tuning;

const PLATFORM: Fault = Fault::genuine(ErrorCode(1500));

pub fn file_fault(error: io::Error) -> Fault {
    match error.kind() {
        io::ErrorKind::NotFound => Fault::MISSING,
        _ => Fault::IO,
    }
}

fn platform_fault(_: io::Error) -> Fault {
    PLATFORM
}

fn settle_folder(path: &Path) -> io::Result<()> {
    path.parent()
        .map_or(Ok(()), |folder| fs::File::open(folder)?.sync_all())
}

pub fn random_id(host: &impl Host) -> Uid {
    let quarter = || host.between(0..1 << 32) as u64;
    Uid([(); 2].map(|()| quarter() << 32 | quarter()))
}

struct Listing {
    files: Vec<Listed>,
    folders: Vec<String>,
}

fn known(outcome: io::Result<fs::Metadata>) -> io::Result<Option<fs::Metadata>> {
    match outcome {
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        outcome => outcome.map(Some),
    }
}

impl Listing {
    fn of(root: &str, folder: &str) -> io::Result<Self> {
        let place = joined(root, folder);
        let entries = fs::read_dir(&place).into_iter().flatten();
        let mut names = entries
            .map(|entry| Ok(entry?.file_name().to_string_lossy().into_owned()))
            .collect::<io::Result<Vec<_>>>()?;
        names.sort_unstable();
        let listing = Self {
            files: Vec::new(),
            folders: Vec::new(),
        };
        names.into_iter().try_fold(listing, |mut listing, name| {
            let metadata = known(fs::metadata(joined(&place, &name)))?;
            let path = match folder {
                "" => name,
                folder => joined(folder, &name),
            };
            match metadata {
                Some(metadata) if metadata.is_dir() => listing.folders.push(path),
                Some(metadata) if metadata.is_file() => listing.files.push(Listed {
                    path,
                    bytes: metadata.len() as i64,
                }),
                _ => {}
            }
            Ok(listing)
        })
    }

    fn below(root: &str, folder: &str) -> io::Result<Vec<Listed>> {
        let Self { files, folders } = Self::of(root, folder)?;
        folders.iter().try_fold(files, |mut files, folder| {
            files.extend(Self::below(root, folder)?);
            Ok(files)
        })
    }
}

fn erase(path: &Path) -> io::Result<i32> {
    let erased = fs::read_dir(path)?.try_fold(1, |erased, entry| {
        let entry = entry?;
        let more = match entry.file_type()?.is_dir() {
            true => erase(&entry.path()),
            false => fs::remove_file(entry.path()).map(|()| 1),
        };
        more.map(|more| erased + more)
    })?;
    fs::remove_dir(path).map(|()| erased)
}

fn remove(path: &str) -> io::Result<()> {
    match fs::remove_file(path) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        removed => removed,
    }
}

#[derive(Clone)]
struct Hands(Offload);

impl Hands {
    fn run<T: Clone + Send + 'static>(
        &self,
        explain: fn(io::Error) -> Fault,
        work: impl FnOnce() -> io::Result<T> + Send + 'static,
    ) -> Operation<T> {
        let work = move || work().map_err(explain);
        let done = self.0.run(Priority::DISK_IO_COMPLETE, work);
        async move { done.await? }.boxed_local()
    }
}

struct Book {
    hands: Hands,
    file: Arc<fs::File>,
    name: String,
}

#[derive(Clone)]
pub struct FolderBook(Rc<Book>);

fn read_up_to(file: &fs::File, offset: i64, bytes: i64) -> io::Result<Bytes> {
    let mut found = vec![0; bytes as usize];
    let mut filled = 0;
    let mut latest = file.read_at(&mut found, offset as u64)?;
    while latest > 0 {
        filled += latest;
        latest = file.read_at(&mut found[filled..], (offset as usize + filled) as u64)?;
    }
    found.truncate(filled);
    Ok(found.into())
}

impl Contents for FolderBook {
    fn size(&self) -> Operation<i64> {
        let file = self.0.file.clone();
        let measure = move || Ok(file.metadata()?.len() as i64);
        self.0.hands.run(file_fault, measure)
    }

    fn name(&self) -> String {
        self.0.name.clone()
    }

    fn read(&self, offset: i64, bytes: i64) -> Operation<Bytes> {
        let file = self.0.file.clone();
        let read = move || read_up_to(&file, offset, bytes);
        self.0.hands.run(file_fault, read)
    }
}

impl Source for FolderBook {
    fn name(&self) -> String {
        self.0.name.clone()
    }

    fn read(&self, Block { offset, bytes }: Block, _persistence: Persistence) -> Operation<Bytes> {
        Contents::read(self, offset, bytes)
    }
}

pub struct FolderSheet {
    hands: Hands,
    file: Arc<fs::File>,
    draft: PathBuf,
    path: PathBuf,
}

impl Sheet for FolderSheet {
    fn write(&self, offset: i64, contents: Bytes) -> Operation<()> {
        let file = self.file.clone();
        let write = move || file.write_all_at(&contents, offset as u64);
        self.hands.run(file_fault, write)
    }

    fn truncate(&self, bytes: i64) -> Operation<()> {
        let file = self.file.clone();
        self.hands
            .run(file_fault, move || file.set_len(bytes as u64))
    }

    fn sync(&self) -> Operation<()> {
        let file = self.file.clone();
        self.hands.run(file_fault, move || file.sync_all())
    }

    fn publish(self) -> Operation<()> {
        let Self {
            hands, draft, path, ..
        } = self;
        hands.run(file_fault, move || {
            fs::rename(&draft, &path)?;
            settle_folder(&path)
        })
    }
}

#[derive(Clone)]
pub struct Workplace<H> {
    host: H,
    tuning: Rc<Tuning>,
}

impl<H: Host> Hosted for Workplace<H> {
    type Host = H;

    fn host(&self) -> &H {
        &self.host
    }
}

impl<H: Host> Folder for Workplace<H> {
    fn block_bytes(&self) -> i64 {
        self.tuning.written_block
    }

    fn sabotage(&self, _context: &'static CStr) -> Result<(), Fault> {
        Ok(())
    }
}

struct Page<H: Host> {
    name: String,
    draft: Draft<Workplace<H>, FolderSheet>,
}

pub struct FolderPage<H: Host>(Rc<Page<H>>);

impl<H: Host> Clone for FolderPage<H> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}

impl<H: Host> LogFile for FolderPage<H> {
    fn name(&self) -> String {
        self.0.name.clone()
    }

    fn size(&self) -> i64 {
        self.0.draft.bytes()
    }

    fn append(&self, contents: Bytes) -> Operation<()> {
        let page = self.0.clone();
        async move { page.draft.append(&contents).await }.boxed_local()
    }

    fn finish(&self) -> Operation<()> {
        let page = self.0.clone();
        async move { page.draft.finish().await }.boxed_local()
    }
}

#[derive(Clone)]
pub struct FolderShelf<H> {
    host: H,
    hands: Hands,
    root: Rc<str>,
    tuning: Rc<Tuning>,
}

impl<H: Host> FolderShelf<H> {
    pub fn at(host: H, offload: Offload, tuning: Rc<Tuning>, root: &str) -> Self {
        Self {
            hands: Hands(offload),
            root: root.into(),
            tuning,
            host,
        }
    }

    pub fn erase(&self) -> Operation<i32> {
        let root = PathBuf::from(&*self.root);
        self.hands.run(platform_fault, move || erase(&root))
    }

    fn place(&self, path: &str) -> String {
        joined(&self.root, path)
    }
}

impl<H: Host> Shelf for FolderShelf<H> {
    type Host = H;
    type Contents = FolderBook;
    type File = FolderPage<H>;

    fn host(&self) -> &H {
        &self.host
    }

    fn knobs(&self) -> &Knobs {
        &self.tuning.shelf
    }

    fn unique_id(&self) -> Uid {
        random_id(&self.host)
    }

    fn url(&self) -> String {
        format!("file://{}", self.root)
    }

    fn find(&self) -> Operation<Presence> {
        let root = self.root.to_string();
        self.hands
            .run(platform_fault, move || Ok(Path::new(&root).is_dir()))
            .map(|found| {
                found.map(|found| match found {
                    true => Presence::Present,
                    false => Presence::Missing,
                })
            })
            .boxed_local()
    }

    fn list(&self, folder: &str, _folders: Folders) -> Operation<Vec<Listed>> {
        let (root, folder) = (self.root.to_string(), folder.to_owned());
        self.hands.run(platform_fault, move || {
            let mut files = Listing::below(&root, &folder)?;
            files.retain(|file| is_listed(&file.path, Setting::Real));
            Ok(files)
        })
    }

    fn open(&self, path: &str) -> Operation<FolderBook> {
        let (hands, name) = (self.hands.clone(), path.to_owned());
        let place = self.place(path);
        let opened = hands.run(file_fault, move || fs::File::open(place).map(Arc::new));
        async move {
            let file = opened.await?;
            Ok(FolderBook(Rc::new(Book { hands, file, name })))
        }
        .boxed_local()
    }

    fn create(&self, path: &str) -> Operation<FolderPage<H>> {
        let (hands, name) = (self.hands.clone(), path.to_owned());
        let place = PathBuf::from(self.place(path));
        let draft = PathBuf::from(format!("{}.{}.temp", place.display(), self.unique_id()));
        let folder = Workplace {
            host: self.host.clone(),
            tuning: self.tuning.clone(),
        };
        let fresh = draft.clone();
        let made = hands.run(file_fault, move || {
            fresh.parent().map_or(Ok(()), fs::create_dir_all)?;
            let mut options = OpenOptions::new();
            let options = options.read(true).write(true).create(true).truncate(true);
            options.open(fresh).map(Arc::new)
        });
        async move {
            let sheet = FolderSheet {
                file: made.await?,
                path: place,
                hands,
                draft,
            };
            let draft = Draft::start(folder, sheet);
            Ok(FolderPage(Rc::new(Page { name, draft })))
        }
        .boxed_local()
    }

    fn store(&self, path: &str, contents: Bytes) -> Operation<()> {
        let (shelf, path) = (self.clone(), path.to_owned());
        async move { write_whole(&shelf, &path, contents).await }.boxed_local()
    }

    fn delete(&self, path: &str) -> Operation<()> {
        let place = self.place(path);
        self.hands.run(platform_fault, move || remove(&place))
    }
}
