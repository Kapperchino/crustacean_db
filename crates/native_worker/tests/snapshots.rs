#[allow(dead_code)]
mod town;

use std::{
    collections::BTreeSet,
    fs,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
};

use town::{Program, Town, eventually, free_port};

const ENGINES: &str = "single storage_engine=ssd-redwood-1 log_engine=ssd-redwood-1";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Copying {
    Works,
    FailsForStorage,
}

impl Copying {
    fn script(self, copies: &Path) -> String {
        let refusal = match self {
            Self::Works => "",
            Self::FailsForStorage => "[ \"$role\" = storage ] && exit 7\n",
        };
        let copies = copies.display();
        format!(
            "#!/bin/sh\n\
             while [ $# -gt 0 ]; do\n\
             case \"$1\" in --path) path=$2;; --role) role=$2;; esac; shift\n\
             done\n\
             {refusal}cp -R \"$path\" \"{copies}/$role\" && echo \"copied $role\"\n"
        )
    }
}

struct Shelf {
    copies: PathBuf,
    program: String,
}

fn shelf(copying: Copying) -> Shelf {
    let folder = std::env::temp_dir().join(format!("crustacean-copies-{}", free_port()));
    let copies = folder.join("copies");
    fs::create_dir_all(&copies).unwrap();
    let program = folder.join("copy.sh");
    fs::write(&program, copying.script(&copies)).unwrap();
    fs::set_permissions(&program, fs::Permissions::from_mode(0o755)).unwrap();
    Shelf {
        copies,
        program: program.display().to_string(),
    }
}

fn copied(shelf: &Shelf) -> BTreeSet<String> {
    let entries = fs::read_dir(&shelf.copies).unwrap().flatten();
    let names = entries.map(|entry| entry.file_name().to_string_lossy().into_owned());
    names.collect()
}

fn snapped(copying: Copying, runs: usize) -> (String, BTreeSet<String>) {
    let shelf = shelf(copying);
    let allowed = ["--whitelist_binpath", &shelf.program];
    let mut town = Town::gathering("stateless", &allowed);
    let storage = town.join(Program::Native, "storage");
    let log = town.join(Program::Native, "log");
    town.create(ENGINES);
    town.keeps("before", "snapshot");
    let said = town.console(&format!("snapshot {} --to somewhere", shelf.program));
    town.keeps("after", "snapshot");
    eventually(30, "the reports of the program", || {
        let told = [storage, log].map(|member| town.events_of(member, "ExecTraceWorker").len());
        (told.iter().sum::<usize>() >= runs).then_some(())
    });
    (said, copied(&shelf))
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn native_processes_run_the_program_of_a_snapshot() {
    let (said, copies) = snapped(Copying::Works, 2);
    assert!(said.contains("Snapshot command succeeded"), "{said}");
    assert!(copies.contains("storage") && copies.contains("tlog"));
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn a_program_that_fails_is_told() {
    let (said, copies) = snapped(Copying::FailsForStorage, 1);
    assert!(said.contains("Snapshot command failed 2501"), "{said}");
    assert!(!copies.contains("storage"));
}
