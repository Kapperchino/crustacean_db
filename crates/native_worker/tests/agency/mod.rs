use std::{
    os::unix::fs::symlink,
    process::{Child, Command, Stdio},
};

use crate::town::Town;

pub struct Agency(pub Child);

impl Drop for Agency {
    fn drop(&mut self) {
        self.0.kill().unwrap_or_default();
        self.0.wait().map(drop).unwrap_or_default();
    }
}

pub fn tool(town: &Town, name: &str) -> Command {
    let program = town.folder.join(name);
    if !program.exists() {
        symlink(
            std::env::var("CRUSTACEAN_REFERENCE_BACKUP").unwrap(),
            &program,
        )
        .unwrap();
    }
    let mut command = Command::new(program);
    command.current_dir(&town.folder).stdin(Stdio::null());
    command
}

pub fn ordered(town: &Town, name: &str, words: &[&str]) -> String {
    let output = tool(town, name).args(words).output().unwrap();
    let said = String::from_utf8([output.stdout, output.stderr].concat()).unwrap();
    assert!(output.status.success(), "{name} {words:?}: {said}");
    said
}

pub fn agency(town: &Town) -> Agency {
    let agent = tool(town, "backup_agent")
        .args(["-C", "fdb.cluster"])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn();
    Agency(agent.unwrap())
}
