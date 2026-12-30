use std::{
    cell::Cell,
    fs::{self, OpenOptions},
    io,
    os::unix::fs::FileExt,
    path::{Path, PathBuf},
    rc::Rc,
    sync::Arc,
};

use crustacean_core::error::ErrorCode;
use crustacean_reactor::{offload::Offload, reactor::Reactor};
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Hosted, Operation},
    priority::Priority,
    promise::Promised,
};
use crustacean_storage::{
    host::{File, Opening, PageRun, Removal, Volume},
    page::{PAGE_SIZE, Page},
};
use futures::FutureExt;

use crate::mount::Mount;

const THREADS: usize = 16;
const PARTIAL: &str = ".part";
const ZEROS: i64 = 1 << 20;
const REMOVAL_STEP: i64 = 500_000_000;
const REMOVAL_INTERVAL: f64 = 1.0;

fn fault(error: io::Error) -> Fault {
    match error.kind() {
        io::ErrorKind::NotFound => Fault::MISSING,
        io::ErrorKind::PermissionDenied => Fault::genuine(ErrorCode::FILE_NOT_WRITABLE),
        _ => Fault::IO,
    }
}

fn settle_folder(path: &Path) -> io::Result<()> {
    let folder = path
        .parent()
        .filter(|folder| !folder.as_os_str().is_empty());
    fs::File::open(folder.unwrap_or(Path::new(".")))?.sync_all()
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Naming {
    Final,
    Partial,
}

#[derive(Clone)]
pub struct Disk {
    reactor: Reactor,
    offload: Offload,
    mount: Mount,
}

impl Disk {
    pub fn new(reactor: Reactor) -> io::Result<Self> {
        let offload = Offload::with_threads(THREADS, reactor.bell())?;
        Ok(Self {
            reactor,
            offload,
            mount: Mount::Any,
        })
    }

    pub fn on(self, mount: Mount) -> Self {
        Self { mount, ..self }
    }

    fn run<T: Clone + Send + 'static>(
        &self,
        work: impl FnOnce() -> io::Result<T> + Send + 'static,
    ) -> Promised<Result<T, Fault>> {
        let work = move || work().map_err(fault);
        self.offload.run(Priority::DISK_IO_COMPLETE, work)
    }

    async fn shrink_away(self, file: Arc<fs::File>, size: i64) -> Result<(), Fault> {
        let mut left = size;
        while left > 0 {
            let shrunk = file.clone();
            let shrinking = self.run(move || {
                shrunk.set_len(left as u64)?;
                shrunk.sync_all()
            });
            shrinking.await??;
            let interval = REMOVAL_INTERVAL;
            self.pause(interval, Priority::DEFAULT_DELAY).await?;
            left -= REMOVAL_STEP;
        }
        Ok(())
    }
}

impl Hosted for Disk {
    type Host = Reactor;

    fn host(&self) -> &Reactor {
        &self.reactor
    }
}

struct Opened {
    disk: Disk,
    file: Arc<fs::File>,
    path: PathBuf,
    naming: Cell<Naming>,
}

#[derive(Clone)]
pub struct DiskFile(Rc<Opened>);

impl DiskFile {
    fn run<T: Clone + Send + 'static>(
        &self,
        work: impl FnOnce(&fs::File) -> io::Result<T> + Send + 'static,
    ) -> Operation<T> {
        let file = self.0.file.clone();
        let done = self.0.disk.run(move || work(&file));
        async move { done.await? }.boxed_local()
    }
}

fn read_pages(file: &fs::File, offset: i64, count: usize) -> io::Result<Vec<Page>> {
    let mut bytes = vec![0; count * PAGE_SIZE];
    let mut filled = 0;
    let mut latest = file.read_at(&mut bytes, offset as u64)?;
    while latest > 0 {
        filled += latest;
        latest = file.read_at(&mut bytes[filled..], (offset as usize + filled) as u64)?;
    }
    let (pages, _) = bytes[..filled].as_chunks::<PAGE_SIZE>();
    Ok(pages.iter().copied().map(Page::from).collect())
}

fn write_pages(file: &fs::File, offset: i64, pages: &[Page]) -> io::Result<()> {
    let bytes: Vec<&[u8]> = pages.iter().map(|page| &page.as_bytes()[..]).collect();
    file.write_all_at(&bytes.concat(), offset as u64)
}

fn write_zeros(file: &fs::File, offset: i64, length: i64) -> io::Result<()> {
    let zeros = vec![0; ZEROS.min(length) as usize];
    (offset..offset + length)
        .step_by(ZEROS as usize)
        .try_for_each(|place| {
            let len = ZEROS.min(offset + length - place) as usize;
            file.write_all_at(&zeros[..len], place as u64)
        })
}

impl File for DiskFile {
    fn size(&self) -> Operation<i64> {
        self.run(|file| Ok(file.metadata()?.len() as i64))
    }

    fn read(&self, offset: i64, pages: usize) -> Operation<Vec<Page>> {
        self.run(move |file| read_pages(file, offset, pages))
    }

    fn write(&self, offset: i64, pages: PageRun) -> Operation<()> {
        let pages = pages.as_slice().to_vec();
        self.run(move |file| write_pages(file, offset, &pages))
    }

    fn zero(&self, offset: i64, length: i64) -> Operation<()> {
        self.run(move |file| write_zeros(file, offset, length))
    }

    fn truncate(&self, size: i64) -> Operation<()> {
        self.run(move |file| file.set_len(size as u64))
    }

    fn sync(&self) -> Operation<()> {
        let path = self.0.path.clone();
        match self.0.naming.replace(Naming::Final) {
            Naming::Final => self.run(fs::File::sync_all),
            Naming::Partial => self.run(move |file| {
                file.sync_all()?;
                fs::rename(partial(&path), &path)?;
                settle_folder(&path)
            }),
        }
    }
}

fn partial(path: &Path) -> PathBuf {
    let mut name = path.as_os_str().to_owned();
    name.push(PARTIAL);
    name.into()
}

impl Volume for Disk {
    type File = DiskFile;

    fn open(&self, path: &str, opening: Opening) -> Operation<DiskFile> {
        let (disk, path) = (self.clone(), PathBuf::from(path));
        let naming = match opening {
            Opening::Existing => Naming::Final,
            Opening::Creating | Opening::Replacing => Naming::Partial,
        };
        let (place, mount) = (path.clone(), self.mount);
        let opened = self.run(move || {
            let mut options = OpenOptions::new();
            options.read(true).write(true);
            let file = match naming {
                Naming::Final => options.open(place),
                Naming::Partial => options.create(true).truncate(true).open(partial(&place)),
            }?;
            let file = mount.admit(file)?;
            file.try_lock().map_err(io::Error::from)?;
            Ok(Arc::new(file))
        });
        async move {
            Ok(DiskFile(Rc::new(Opened {
                file: opened.await??,
                disk,
                path,
                naming: Cell::new(naming),
            })))
        }
        .boxed_local()
    }

    fn remove(&self, path: &str, removal: Removal) -> Operation<()> {
        let (disk, path) = (self.clone(), PathBuf::from(path));
        let removed = self.run(move || {
            let file = OpenOptions::new().write(true).open(&path)?;
            fs::remove_file(&path)?;
            match removal {
                Removal::Eventual => {}
                Removal::Durable => settle_folder(&path)?,
            }
            let size = file.metadata()?.len() as i64;
            Ok((Arc::new(file), size))
        });
        async move {
            let (file, size) = removed.await??;
            disk.shrink_away(file, size).await
        }
        .boxed_local()
    }
}
