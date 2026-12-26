use std::cell::RefCell;

use crustacean_launch::{
    folder::{Disk, Encryption, Folder, Prepared, Unprepared},
    settings::Switch,
    stop::Stop,
};
use crustacean_runtime::{event::Event, fault::Fault};

const KEY_FILE: &str = "test_encryption_key";
const PROCESS: &str = "0123456789abcdef0123456789abcdef";
const USUAL: Encryption = Encryption {
    compresses: 0,
    authenticates: 0,
    algorithm: 5,
    is_configurable: 1,
    encodes_locations: 0,
};

struct Shelf {
    root: String,
    folders: Vec<(String, Vec<String>)>,
    files: Vec<String>,
    deeds: RefCell<Vec<String>>,
}

impl Shelf {
    fn new(root: &str, folders: &[(&str, &[&str])], files: &[&str]) -> Self {
        let owned = |names: &[&str]| names.iter().map(|name| name.to_string()).collect();
        let folders = folders
            .iter()
            .map(|(name, files)| (name.to_string(), owned(files)));
        Self {
            root: root.into(),
            folders: folders.collect(),
            files: owned(files),
            deeds: RefCell::default(),
        }
    }

    fn did(&self, deed: String) -> Result<(), Fault> {
        self.deeds.borrow_mut().push(deed);
        Ok(())
    }

    fn prepare(&self, restarting: Switch) -> Result<Prepared, Unprepared> {
        let folder = Folder {
            disk: self,
            path: &self.root,
            key_file: KEY_FILE,
        };
        folder.prepare(restarting, USUAL)
    }
}

impl Disk for Shelf {
    fn folders(&self, _: &str) -> Result<Vec<String>, Fault> {
        let folders = self.folders.iter().map(|(name, _)| name.clone());
        Ok([".".to_string(), "..".into()]
            .into_iter()
            .chain(folders)
            .collect())
    }

    fn files(&self, path: &str) -> Result<Vec<String>, Fault> {
        let mut folders = self.folders.iter();
        let inside = folders.find(|(name, _)| path == format!("{}/{name}", self.root));
        Ok(inside.map_or_else(|| self.files.clone(), |(_, files)| files.clone()))
    }

    fn absolute(&self, path: &str) -> Result<String, Fault> {
        Ok(path.into())
    }

    fn erase(&self, path: &str) -> Result<(), Fault> {
        self.did(format!("erase {path}"))
    }

    fn create(&self, path: &str) -> Result<(), Fault> {
        self.did(format!("create {path}"))
    }

    fn delete(&self, path: &str) -> Result<(), Fault> {
        self.did(format!("delete {path}"))
    }

    fn rename(&self, from: &str, to: &str) -> Result<(), Fault> {
        self.did(format!("rename {from} {to}"))
    }

    fn record(&self, _: Event) {}
}

fn refusal(prepared: Result<Prepared, Unprepared>) -> Stop {
    match prepared {
        Err(Unprepared::Refused(stop)) => stop,
        other => panic!("{other:?}"),
    }
}

#[test]
fn a_new_simulation_starts_with_an_empty_folder() {
    let shelf = Shelf::new("sim", &[(PROCESS, &[])], &["restartInfo.ini", KEY_FILE]);
    let prepared = shelf.prepare(Switch::Off).expect("the folder is usable");
    assert_eq!(prepared.restoring, Switch::Off);
    assert_eq!(*shelf.deeds.borrow(), ["erase sim", "create sim"]);
}

#[test]
fn strange_contents_are_refused() {
    let strange = Shelf::new("sim", &[("photos", &[])], &[]);
    let expected =
        "ERROR: Data folder `sim' had non fdb file `photos'; please use clean, fdb-only folder\n";
    assert_eq!(
        refusal(strange.prepare(Switch::Off)),
        Stop::refused(expected)
    );
    let full = Shelf::new("sim", &[], &["letter"]);
    let expected = "ERROR: Data folder `sim' is non-empty; please use clean, fdb-only folder\n";
    assert_eq!(refusal(full.prepare(Switch::Off)), Stop::refused(expected));
    let empty = Shelf::new("sim", &[], &[]);
    assert!(matches!(
        refusal(empty.prepare(Switch::On)),
        Stop::Unstartable(_)
    ));
}

#[test]
fn a_snapshot_is_put_back() {
    let root = std::env::temp_dir().join(format!("launch-folder-{}", std::process::id()));
    std::fs::create_dir_all(&root).expect("the folder for temporary files is writable");
    let saved = "[RESTORE]\nisRestoring=1\nBackupFailed=0\nRestoreSnapUID=77\n\
                 [META]\nencryptHeaderAuthTokenEnabled=1\nenableConfigurableEncryption=false\n";
    std::fs::write(root.join("restartInfo.ini"), saved).expect("the folder exists");
    let root = root.to_str().expect("a plain path");
    let logs = format!("{PROCESS}-snap-77-tlog");
    let stores = format!("{PROCESS}-snap-77-storage");
    let older = format!("{PROCESS}-snap-66-storage");
    let shelf = Shelf::new(
        root,
        &[
            (PROCESS, &["fdb.cluster", "fitness", "storage-1"]),
            (&logs, &["log-1", "storage-1", "fdb.cluster"]),
            (&stores, &[]),
            (&older, &["storage-1"]),
        ],
        &["restartInfo.ini"],
    );
    let prepared = shelf.prepare(Switch::On).expect("the folder is usable");
    std::fs::remove_dir_all(root).expect("the folder was just written");
    assert_eq!(prepared.restoring, Switch::On);
    assert_eq!(
        prepared.encryption,
        Encryption {
            authenticates: 1,
            is_configurable: 0,
            ..USUAL
        }
    );
    assert_eq!(
        *shelf.deeds.borrow(),
        [
            format!("delete {root}/{PROCESS}/storage-1"),
            format!("delete {root}/{older}/storage-1"),
            format!("erase {root}/{stores}"),
            format!("erase {root}/{older}"),
            format!("rename {root}/{logs}/log-1 {root}/{PROCESS}/log-1"),
            format!("rename {root}/{older}/storage-1 {root}/{PROCESS}/storage-1"),
        ]
    );
}
