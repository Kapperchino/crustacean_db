use std::{
    cell::RefCell,
    fs::{self, File},
    io::{self, Write},
    path::{Path, PathBuf},
};

use crustacean_core::error::ErrorCode;
use crustacean_native_client::connection::Connection;
use crustacean_native_network::cluster::{Cluster, Coordinator};
use crustacean_runtime::fault::Fault;

const HEADING: &str =
    "# DO NOT EDIT!\n# This file is auto-generated, it is not to be edited by hand\n";
const DRAFT: &str = "tmp";

const INVALID: Fault = Fault::genuine(ErrorCode::CONNECTION_STRING_INVALID);
const NO_FILE: Fault = Fault::genuine(ErrorCode::NO_CLUSTER_FILE_FOUND);

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Origin {
    Memory,
    File(PathBuf),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Copy {
    Current,
    Other(Option<Cluster>),
}

pub struct Record {
    origin: Origin,
    cluster: RefCell<Cluster>,
    consulted: RefCell<Option<Coordinator>>,
}

pub fn parsed(text: &[u8]) -> Result<Cluster, Fault> {
    let connection = Connection::try_from(text).map_err(Fault::genuine)?;
    let coordinator = |text: &bytes::Bytes| {
        let text = String::from_utf8_lossy(text);
        text.parse().map_err(|_| INVALID)
    };
    let coordinators = connection.coordinators.iter().map(coordinator);
    let key = String::from_utf8_lossy(&connection.key.text).into_owned();
    Cluster::new(key, coordinators.collect::<Result<_, _>>()?).ok_or(INVALID)
}

fn read(path: &Path) -> Result<Cluster, Fault> {
    let text = fs::read(path).map_err(|_| NO_FILE)?;
    parsed(&text)
}

pub fn described(cluster: &Cluster) -> String {
    format!("{HEADING}{cluster}\n")
}

pub fn replace(path: &Path, text: &str) -> io::Result<()> {
    let draft = path.with_extension(DRAFT);
    let mut file = File::create(&draft)?;
    file.write_all(text.as_bytes())?;
    file.sync_all()?;
    fs::rename(draft, path)
}

impl From<Cluster> for Record {
    fn from(cluster: Cluster) -> Self {
        Self {
            origin: Origin::Memory,
            cluster: RefCell::new(cluster),
            consulted: RefCell::default(),
        }
    }
}

impl Record {
    pub fn open(path: PathBuf) -> Result<Self, Fault> {
        Ok(Self {
            cluster: RefCell::new(read(&path)?),
            consulted: RefCell::default(),
            origin: Origin::File(path),
        })
    }

    pub fn origin(&self) -> &Origin {
        &self.origin
    }

    pub fn consult(&self, coordinator: Coordinator) {
        self.consulted.replace(Some(coordinator));
    }

    pub fn consulted(&self) -> Option<Coordinator> {
        self.consulted.borrow().clone()
    }

    pub fn cluster(&self) -> Cluster {
        self.cluster.borrow().clone()
    }

    pub fn copy(&self) -> Copy {
        match &self.origin {
            Origin::Memory => Copy::Current,
            Origin::File(path) => match read(path).ok() {
                Some(stored) if stored == self.cluster() => Copy::Current,
                stored => Copy::Other(stored),
            },
        }
    }

    pub fn adopt(&self, cluster: Cluster) -> io::Result<()> {
        let text = described(&cluster);
        self.cluster.replace(cluster);
        match &self.origin {
            Origin::Memory => Ok(()),
            Origin::File(path) => replace(path, &text),
        }
    }
}
