#[allow(dead_code)]
mod town;

use std::{
    fs,
    path::PathBuf,
    process::{Child, Command, Output, Stdio},
};

use town::{Town, eventually, free_port};

const PROGRAM: &str = env!("CARGO_BIN_EXE_crustacean-worker");

struct Site(PathBuf);

impl Site {
    fn new(cluster: &str) -> Self {
        let folder = std::env::temp_dir().join(format!("crustacean-programs-{}", free_port()));
        fs::create_dir_all(folder.join("data/one")).unwrap();
        fs::write(folder.join("fdb.cluster"), cluster).unwrap();
        Self(folder)
    }

    fn rename(&self, words: &[&str]) -> Output {
        let mut command = Command::new(PROGRAM);
        command
            .current_dir(&self.0)
            .args(["-r", "changeclusterkey", "-C", "fdb.cluster", "-d", "data"])
            .args(words);
        command.output().unwrap()
    }
}

impl Drop for Site {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.0).unwrap_or_default();
    }
}

#[test]
fn a_cluster_key_is_changed_only_to_a_new_and_sound_one() {
    let site = Site::new("old:key@127.0.0.1:1");
    let refused = |words: &[&str], reason: &str| {
        let output = site.rename(words);
        let complaint = String::from_utf8_lossy(&output.stderr).into_owned();
        assert_eq!(output.status.code(), Some(1));
        assert!(complaint.contains(reason), "{complaint}");
    };
    refused(&[], "please specify --new-cluster-key");
    refused(&["--new-cluster-key", "old:key"], "the same as the old one");
    refused(&["--new-cluster-key", "nonsense"], "Invalid cluster key");
    let changed = site.rename(&["--new-cluster-key", "new:key"]);
    assert_eq!(changed.status.code(), Some(0));
}

struct Checker(Child);

impl Drop for Checker {
    fn drop(&mut self) {
        self.0.kill().unwrap_or_default();
        self.0.wait().map(drop).unwrap_or_default();
    }
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn a_check_runs_until_it_is_suspended() {
    let town = Town::found(&["unset"]);
    town.keeps("apple", "red");
    let logs = town.folder.join("check");
    fs::create_dir_all(&logs).unwrap();
    let child = Command::new(PROGRAM)
        .current_dir(&town.folder)
        .args(["-r", "consistencycheck", "-C", "fdb.cluster", "-L", "check"])
        .stdin(Stdio::null())
        .spawn()
        .unwrap();
    let _checker = Checker(child);
    let told = |kind: &str| {
        let files = fs::read_dir(&logs).unwrap().flatten();
        let texts = files.map(|file| fs::read_to_string(file.path()).unwrap_or_default());
        let marked = format!("Type=\"{kind}\"");
        texts
            .map(|text| text.matches(&marked).count())
            .sum::<usize>()
    };
    let seen = |what: &str, kind: &str, times: usize| {
        eventually(90, what, || (told(kind) >= times).then_some(()));
    };
    seen("a finished round", "ConsistencyCheck_FinishedCheck", 1);
    let suspended = told("ConsistencyCheck_Suspended");
    town.console("consistencycheck off");
    seen(
        "the suspension",
        "ConsistencyCheck_Suspended",
        suspended + 1,
    );
    let begun = told("ConsistencyCheck_StartingOrResuming");
    town.console("consistencycheck on");
    seen(
        "the return",
        "ConsistencyCheck_StartingOrResuming",
        begun + 1,
    );
    assert_eq!(told("TestFailure"), 0);
}
