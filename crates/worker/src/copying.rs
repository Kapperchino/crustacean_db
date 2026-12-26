use bytes::Bytes;
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Setting},
};

use crate::spawning::{Limits, Pace, Program, run};

const MAKE_FOLDER: &str = "/bin/mkdir";
const COPY: &str = "/bin/cp";
const LONGEST_DELAY: f64 = 10.0;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Copy {
    pub payload: Bytes,
    pub id: String,
    pub folder: String,
    pub role: String,
    pub version: String,
}

fn words<const N: usize>(words: [&str; N]) -> Vec<Bytes> {
    words
        .iter()
        .map(|word| Bytes::copy_from_slice(word.as_bytes()))
        .collect()
}

fn program<const N: usize>(line: [&'static str; N], folders: &[&String]) -> Program {
    let folders = folders.iter().map(|folder| folder.as_str());
    let words: Vec<Bytes> = line
        .into_iter()
        .chain(folders)
        .map(|word| Bytes::copy_from_slice(word.as_bytes()))
        .collect();
    Program {
        path: words[0].clone(),
        words,
    }
}

impl Copy {
    fn command(&self) -> Vec<Bytes> {
        let text = self.payload.strip_suffix(b" ").unwrap_or(&self.payload);
        text.split(|byte| *byte == b' ')
            .map(|word| self.payload.slice_ref(word))
            .collect()
    }

    fn ordered(&self) -> Program {
        let command = self.command();
        let about = words([
            "--path",
            &self.folder,
            "--version",
            &self.version,
            "--role",
            &self.role,
            "--uid",
            &self.id,
        ]);
        Program {
            path: command[0].clone(),
            words: command.into_iter().chain(about).collect(),
        }
    }

    async fn rehearsed(&self, host: &impl Host, limits: Limits) -> Result<i32, Fault> {
        let from = format!("{}/.", self.folder);
        let to = format!("{}-snap-{}-{}", self.folder, self.id, self.role);
        let pace = Pace::Yielding {
            longest_delay: LONGEST_DELAY,
        };
        match run(host, &program([MAKE_FOLDER], &[&to]), limits, pace).await? {
            0 => {
                let copying = program([COPY, "-a"], &[&from, &to]);
                run(host, &copying, limits, Pace::Blocking).await
            }
            code => Ok(code),
        }
    }

    pub async fn made(&self, host: &impl Host, limits: Limits) -> Result<i32, Fault> {
        match host.setting() {
            Setting::Simulated => self.rehearsed(host, limits).await,
            Setting::Real => {
                let pace = Pace::Yielding { longest_delay: 0.0 };
                run(host, &self.ordered(), limits, pace).await
            }
        }
    }
}
