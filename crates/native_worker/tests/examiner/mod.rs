#![allow(dead_code)]

use std::{
    env, fs,
    process::{Child, Command, Stdio},
};

use crate::town::{Town, eventually};

pub struct Verdict {
    pub bytes: u64,
    pub complaints: Vec<String>,
}

struct Checker(Child);

impl Checker {
    fn begin(town: &Town) -> Self {
        let checker = Command::new(env::var("CRUSTACEAN_REFERENCE_SERVER").unwrap())
            .current_dir(&town.folder)
            .args(["-r", "consistencycheck", "-C", "fdb.cluster", "-L", "."])
            .stdout(Stdio::null())
            .spawn();
        Self(checker.unwrap())
    }
}

impl Drop for Checker {
    fn drop(&mut self) {
        self.0.kill().unwrap();
        self.0.wait().unwrap();
    }
}

fn field(line: &str, name: &str) -> Option<u64> {
    let after = line.split_once(&format!(" {name}=\""))?.1;
    after.split_once('"')?.0.parse().ok()
}

pub fn checked(town: &Town) -> Verdict {
    let checker = Checker::begin(town);
    let mark = format!(".{}.", checker.0.id() as u16);
    let lines = eventually(600, "a finished round of the original's check", || {
        let files = fs::read_dir(&town.folder).unwrap().flatten();
        let traces = files.filter(|file| file.file_name().to_string_lossy().contains(&mark));
        let texts = traces.map(|trace| fs::read(trace.path()).unwrap());
        let text = texts.collect::<Vec<_>>().concat();
        let text = String::from_utf8_lossy(&text).into_owned();
        let rounds = text
            .matches("\"ConsistencyCheck_StartingOrResuming\"")
            .count();
        (rounds > 1).then(|| text.lines().map(str::to_owned).collect::<Vec<_>>())
    });
    drop(checker);
    let read = lines
        .iter()
        .filter_map(|line| field(line, "BytesReadInthisRound"));
    let is_complaint =
        |line: &&String| line.contains("nconsistent") || line.contains("Severity=\"40\"");
    Verdict {
        bytes: read.max().unwrap_or(0),
        complaints: lines.iter().filter(is_complaint).cloned().collect(),
    }
}
