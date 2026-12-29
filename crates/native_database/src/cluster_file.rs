use std::{
    env,
    path::{Path, PathBuf},
};

use crustacean_core::error::ErrorCode;
use crustacean_runtime::fault::Fault;

pub const USUAL_FILE: &str = "/usr/local/etc/foundationdb/fdb.cluster";
const FILE_HERE: &str = "fdb.cluster";
const FILE_VARIABLE: &str = "FDB_CLUSTER_FILE";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Finding {
    Named,
    Usual,
}

pub struct ClusterFile {
    pub path: PathBuf,
    finding: Finding,
}

impl ClusterFile {
    pub fn sought(named: Option<&str>) -> Self {
        let named = named.filter(|path| !path.is_empty()).map(str::to_owned);
        match named.or_else(|| env::var(FILE_VARIABLE).ok()) {
            Some(path) => Self {
                path: path.into(),
                finding: Finding::Named,
            },
            None => Self {
                path: match Path::new(FILE_HERE).exists() {
                    true => FILE_HERE.into(),
                    false => USUAL_FILE.into(),
                },
                finding: Finding::Usual,
            },
        }
    }

    pub fn complaint(&self, fault: Fault) -> String {
        let path = self.path.display();
        let ErrorCode(code) = fault.code;
        let reason = fault.code.description();
        match (fault.code, self.finding) {
            (ErrorCode::CONNECTION_STRING_INVALID, _) => {
                format!("Invalid cluster file `{path}': {code} {reason}\n")
            }
            (ErrorCode::NO_CLUSTER_FILE_FOUND, Finding::Usual) => format!(
                "Unable to read cluster file `./fdb.cluster' or `{USUAL_FILE}' and \
                 {FILE_VARIABLE} unset: {code} {reason}\n"
            ),
            (ErrorCode::NO_CLUSTER_FILE_FOUND, Finding::Named) => {
                format!("Unable to read cluster file `{path}': {code} {reason}\n")
            }
            _ => format!("Unexpected error loading cluster file `{path}': {code} {reason}\n"),
        }
    }
}
