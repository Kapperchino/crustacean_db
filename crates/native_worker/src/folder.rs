use std::{
    fs::{self, File, OpenOptions},
    io::{self, Read, Write},
    path::PathBuf,
    rc::Rc,
};

use bytes::Bytes;
use crustacean_core::error::ErrorCode;
use crustacean_native_files::mount::Mount;
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Operation},
};
use crustacean_wire::uid::Uid;
use crustacean_worker::{
    cabinet::{Access, Cabinet, Paper},
    disk_store::{DiskStore, Folder},
};
use futures::FutureExt;
use rustix::fs::{FlockOperation, fcntl_lock};

const PARTIAL: &str = ".part";
const VALIDATION: &str = "_validate";

fn fault(error: io::Error) -> Fault {
    match error.kind() {
        io::ErrorKind::NotFound => Fault::MISSING,
        io::ErrorKind::PermissionDenied => Fault::genuine(ErrorCode::FILE_NOT_WRITABLE),
        io::ErrorKind::WouldBlock => Fault::genuine(ErrorCode::LOCK_FILE_FAILURE),
        _ => Fault::IO,
    }
}

fn done<T: 'static>(outcome: io::Result<T>) -> Operation<T> {
    let outcome = outcome.map_err(fault);
    async move { outcome }.boxed_local()
}

fn locked(file: File) -> io::Result<File> {
    fcntl_lock(&file, FlockOperation::NonBlockingLockExclusive)?;
    Ok(file)
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum Destination {
    InPlace,
    Replacing { partial: PathBuf, path: PathBuf },
}

struct Sheet {
    file: File,
    destination: Destination,
}

#[derive(Clone)]
pub struct Document(Rc<Sheet>);

impl Document {
    fn contents(&self) -> io::Result<Bytes> {
        let mut contents = Vec::new();
        (&self.0.file).read_to_end(&mut contents)?;
        Ok(contents.into())
    }

    fn settle(&self) -> io::Result<()> {
        self.0.file.sync_all()?;
        match &self.0.destination {
            Destination::InPlace => Ok(()),
            Destination::Replacing { partial, path } => fs::rename(partial, path),
        }
    }
}

impl Paper for Document {
    fn size(&self) -> Operation<i64> {
        let size = self.0.file.metadata().map(|metadata| metadata.len() as i64);
        done(size)
    }

    fn read(&self, _length: i64) -> Operation<Bytes> {
        done(self.contents())
    }

    fn write(&self, contents: Vec<u8>) -> Operation<()> {
        done((&self.0.file).write_all(&contents))
    }

    fn sync(&self) -> Operation<()> {
        done(self.settle())
    }
}

#[derive(Clone, Debug)]
pub struct DataFolder {
    path: PathBuf,
    mount: Mount,
}

impl DataFolder {
    pub fn prepared(path: PathBuf, mount: Mount) -> io::Result<Self> {
        fs::create_dir_all(&path)?;
        let path = fs::canonicalize(path)?;
        mount.admit(File::open(&path)?)?;
        Ok(Self { path, mount })
    }

    pub fn path(&self) -> String {
        self.path.to_string_lossy().into_owned()
    }

    pub fn stores(&self, host: &impl Host) -> Result<Vec<DiskStore>, Fault> {
        DiskStore::discovered(host, self)
    }

    pub fn request_validation(&self) -> io::Result<()> {
        File::create(self.path.join(VALIDATION))?.sync_all()
    }

    fn opened(&self, name: &str, access: Access) -> io::Result<Document> {
        let path = self.path.join(name);
        let (mut existing, mut replacing) = (OpenOptions::new(), OpenOptions::new());
        existing.read(true).write(true);
        replacing.write(true).create(true).truncate(true);
        let partial = self.path.join(format!("{name}{PARTIAL}"));
        let sheet = match access {
            Access::ReadOnly => Sheet {
                file: self.mount.admit(File::open(path)?)?,
                destination: Destination::InPlace,
            },
            Access::Locked => Sheet {
                file: locked(self.mount.admit(existing.open(path)?)?)?,
                destination: Destination::InPlace,
            },
            Access::Replacement => Sheet {
                file: self.mount.admit(replacing.open(&partial)?)?,
                destination: Destination::Replacing { partial, path },
            },
            Access::LockedReplacement => Sheet {
                file: locked(self.mount.admit(replacing.open(&partial)?)?)?,
                destination: Destination::Replacing { partial, path },
            },
        };
        Ok(Document(Rc::new(sheet)))
    }

    fn names(&self) -> Vec<String> {
        let entries = fs::read_dir(&self.path).into_iter().flatten().flatten();
        let names = entries.map(|entry| entry.file_name().to_string_lossy().into_owned());
        let mut names: Vec<String> = names.collect();
        names.sort();
        names
    }
}

impl Cabinet for DataFolder {
    type Paper = Document;

    fn open(&self, name: &str, access: Access) -> Operation<Document> {
        done(self.opened(name, access))
    }

    fn holds(&self, name: &str) -> bool {
        self.path.join(name).exists()
    }

    fn remove(&self, name: &str) -> Operation<()> {
        done(fs::remove_file(self.path.join(name)))
    }

    fn fresh_id(&self) -> Uid {
        Uid::random()
    }

    fn complain(&self, purpose: &str, name: &str) {
        let path = self.path.join(name);
        eprintln!(
            "ERROR: error creating or opening {purpose} file `{}'.",
            path.display()
        );
    }
}

impl Folder for DataFolder {
    fn files(&self, suffix: &str) -> Vec<String> {
        let mut names = self.names();
        names.retain(|name| name.ends_with(suffix) && self.path.join(name).is_file());
        names
    }

    fn directories(&self) -> Vec<String> {
        let mut names = self.names();
        names.retain(|name| self.path.join(name).is_dir());
        names
    }

    fn holds(&self, name: &str) -> bool {
        self.path.join(name).exists()
    }
}
