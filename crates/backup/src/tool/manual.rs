use crate::tool::{program::Program, settings::Audience};

const BACKUP_AGENT: &str = include_str!("manual/backup_agent.txt");
const BACKUP: &str = include_str!("manual/backup.txt");
const RESTORE: &str = include_str!("manual/restore.txt");
const REPLICA_AGENT: &str = include_str!("manual/replica_agent.txt");
const REPLICA: &str = include_str!("manual/replica.txt");
const TLS: &str = include_str!("manual/tls.txt");
const BLOB_CREDENTIALS: &str = include_str!("manual/blob_credentials.txt");
const PARALLEL_RESTORE: &str = concat!(
    " NOTE: Fast restore aims to support the same fdbrestore option list.\n",
    "       But fast restore is still under development. The options may not be fully supported.\n",
    " Supported options are: --dest-cluster-file, -r, --waitfordone, --logdir\n",
);
const DEVELOPERS: &str =
    "  --deep         For describe operations, do not use cached metadata.  Warning: Very slow\n";

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Release {
    pub package: String,
    pub version: String,
    pub source: String,
    pub protocol: u64,
    pub build: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Manual {
    pub release: Release,
    pub cluster_file: String,
    pub time_format: String,
    pub interval_seconds: i64,
    pub url_forms: Vec<String>,
}

impl Release {
    pub fn title(&self) -> String {
        format!("FoundationDB {} (v{})\n", self.package, self.version)
    }

    pub fn details(&self) -> String {
        let (title, source, protocol) = (self.title(), &self.source, self.protocol);
        format!("{title}source version {source}\nprotocol {protocol:x}\n")
    }
}

impl Manual {
    pub fn usage(&self, program: Program, audience: Audience) -> String {
        let (note, text) = match program {
            Program::BackupAgent => ("", BACKUP_AGENT),
            Program::Backup => ("", BACKUP),
            Program::Restore => ("", RESTORE),
            Program::ParallelRestore => (PARALLEL_RESTORE, RESTORE),
            Program::ReplicaAgent => ("", REPLICA_AGENT),
            Program::Replica => ("", REPLICA),
        };
        let developers = match audience {
            Audience::Everyone => "",
            Audience::Developers => DEVELOPERS,
        };
        let filled = [
            ("{package}", self.release.package.as_str()),
            ("{version}", self.release.version.as_str()),
            ("{cluster_file}", self.cluster_file.as_str()),
            ("{time_format}", self.time_format.as_str()),
            ("{interval}", self.interval_seconds.to_string().as_str()),
            ("{urls}", self.urls().as_str()),
            ("{tls}", TLS),
            ("{blob_credentials}", BLOB_CREDENTIALS),
            ("{developers}", developers),
        ]
        .into_iter()
        .fold(text.to_string(), |text, (place, words)| {
            text.replace(place, words)
        });
        format!("{note}{filled}")
    }

    fn urls(&self) -> String {
        let forms = self.url_forms.iter();
        let forms: String = forms
            .map(|form| format!("                     {form}\n"))
            .collect();
        format!("                 Backup URL forms:\n\n{forms}\n")
    }
}
