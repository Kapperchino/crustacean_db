use std::{
    cell::RefCell,
    env, fs, io,
    path::{Path, PathBuf},
    rc::Rc,
};

use crustacean_backup::container::place::{RelativePaths, Threshold};
use crustacean_core::error::ErrorCode;
use crustacean_runtime::{fault::Fault, host::Host};
use crustacean_web::blob::address::Reading;

use crate::settings::Tuning;

const PLATFORM: Fault = Fault::genuine(ErrorCode(1500));
const INVALID_URL: Fault = Fault::genuine(ErrorCode(2314));

#[derive(Clone)]
pub struct Gate<H> {
    host: H,
    refusal: Rc<RefCell<String>>,
    agent_proxy: Option<String>,
    tuning: Rc<Tuning>,
}

impl<H: Host> Gate<H> {
    pub fn open(host: H, agent_proxy: Option<String>, tuning: Rc<Tuning>) -> Self {
        Self {
            tuning,
            agent_proxy,
            refusal: Rc::default(),
            host,
        }
    }

    pub fn decline<T>(&self, explanation: &str) -> Result<T, Fault> {
        self.refuse(explanation);
        Err(INVALID_URL)
    }
}

fn resolved(path: &Path) -> io::Result<PathBuf> {
    match (fs::canonicalize(path), path.parent(), path.file_name()) {
        (Err(error), Some(parent), Some(name)) if error.kind() == io::ErrorKind::NotFound => {
            let parent = match parent.as_os_str().is_empty() {
                true => env::current_dir(),
                false => resolved(parent),
            };
            parent.map(|parent| parent.join(name))
        }
        (found, ..) => found,
    }
}

fn named_folders(path: &str) -> io::Result<Vec<String>> {
    let folders = fs::read_dir(path)?
        .filter_map(Result::ok)
        .filter(|entry| entry.path().is_dir());
    let mut names: Vec<String> = folders
        .map(|entry| entry.file_name().to_string_lossy().into_owned())
        .collect();
    names.sort_unstable();
    Ok(names)
}

impl<H: Host> Threshold for Gate<H> {
    type Host = H;

    fn host(&self) -> &H {
        &self.host
    }

    fn relative_paths(&self) -> RelativePaths {
        self.tuning.relative_paths
    }

    fn absolute(&self, path: &str) -> Result<String, Fault> {
        resolved(Path::new(path))
            .map(|path| path.to_string_lossy().into_owned())
            .map_err(|_| PLATFORM)
    }

    fn folders(&self, path: &str) -> Vec<String> {
        named_folders(path).unwrap_or_default()
    }

    fn agent_proxy(&self) -> Option<String> {
        self.agent_proxy.clone()
    }

    fn reading<'a>(&self, proxy: Option<&'a str>) -> Reading<'a> {
        Reading {
            proxy,
            defaults: self.tuning.store.defaults,
            signature: self.tuning.store.signature,
        }
    }

    fn refusal(&self) -> String {
        self.refusal.borrow().clone()
    }

    fn refuse(&self, explanation: &str) {
        self.refusal.replace(explanation.to_owned());
    }
}
