use std::fs;

use crustacean_options::{ini::Ini, number};
use crustacean_runtime::{
    event::{Event, Severity},
    fault::Fault,
};

use crate::{settings::Switch, stop::Stop};

const RESTART_FILE: &str = "restartInfo.ini";
const CLUSTER_FILE: &str = "fdb.cluster";
const FITNESS_FILE: &str = "fitness";
const SNAPSHOT: &str = "snap";
const PROCESS_FOLDER: usize = 32;
const ITSELF: [&str; 2] = [".", ".."];
const ALLOWED_FOLDERS: [&str; 5] = [".", "..", "backups", "unittests", "fdbblob"];
const RESTORE: &str = "RESTORE";
const META: &str = "META";
const SAVED_ROLES: [(&str, &str); 3] = [
    ("tlog", "log"),
    ("storage", "storage"),
    ("coord", "coordination"),
];

pub trait Disk {
    fn folders(&self, path: &str) -> Result<Vec<String>, Fault>;
    fn files(&self, path: &str) -> Result<Vec<String>, Fault>;
    fn absolute(&self, path: &str) -> Result<String, Fault>;
    fn erase(&self, path: &str) -> Result<(), Fault>;
    fn create(&self, path: &str) -> Result<(), Fault>;
    fn delete(&self, path: &str) -> Result<(), Fault>;
    fn rename(&self, from: &str, to: &str) -> Result<(), Fault>;
    fn record(&self, event: Event);
}

#[derive(Debug)]
pub enum Unprepared {
    Refused(Stop),
    Failed(Fault),
}

impl From<Fault> for Unprepared {
    fn from(fault: Fault) -> Self {
        Self::Failed(fault)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(C)]
pub struct Encryption {
    pub compresses: i32,
    pub authenticates: i32,
    pub algorithm: i32,
    pub is_configurable: i32,
    pub encodes_locations: i32,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(C)]
pub struct Prepared {
    pub encryption: Encryption,
    pub restoring: Switch,
}

pub struct Folder<'a, D> {
    pub disk: &'a D,
    pub path: &'a str,
    pub key_file: &'a str,
}

fn is_snapshot(folder: &str) -> bool {
    folder.contains(SNAPSHOT)
}

fn leading_number(ini: &Ini, key: &str) -> Option<i32> {
    let text = ini.value(RESTORE, key)?;
    Some(number::leading(text).unwrap_or_default() as i32)
}

impl<D: Disk> Folder<'_, D> {
    pub fn prepare(
        &self,
        restarting: Switch,
        encryption: Encryption,
    ) -> Result<Prepared, Unprepared> {
        self.check_folders()?;
        self.check_files(restarting)?;
        match restarting {
            Switch::Off => {
                self.disk.erase(self.path)?;
                self.disk.create(self.path)?;
                Ok(Prepared {
                    encryption,
                    restoring: Switch::Off,
                })
            }
            Switch::On => Ok(self.reopen(encryption)?),
        }
    }

    fn check_folders(&self) -> Result<(), Unprepared> {
        let folders = self.disk.folders(self.path)?;
        let strange = folders.iter().find(|folder| {
            let is_expected = folder.len() == PROCESS_FOLDER || is_snapshot(folder);
            !is_expected && !ALLOWED_FOLDERS.contains(&folder.as_str())
        });
        strange.map_or(Ok(()), |strange| {
            let path = self.path;
            let event = Event::error(c"IncompatibleDirectoryFound")
                .detail(c"DataFolder", path.to_owned())
                .detail(c"SuspiciousFile", strange.clone());
            self.disk.record(event);
            Err(Unprepared::Refused(Stop::refused(format!(
                "ERROR: Data folder `{path}' had non fdb file `{strange}'; please use clean, \
                 fdb-only folder\n"
            ))))
        })
    }

    fn check_files(&self, restarting: Switch) -> Result<(), Unprepared> {
        let path = self.path;
        let files = self.disk.files(path)?;
        let is_strange = |file: &&String| *file != RESTART_FILE && *file != self.key_file;
        match (restarting, files.iter().find(is_strange), files.is_empty()) {
            (Switch::Off, Some(strange), _) => {
                let event = Event::error(c"IncompatibleFileFound")
                    .detail(c"DataFolder", path.to_owned())
                    .detail(c"FileName", strange.clone());
                self.disk.record(event);
                Err(Unprepared::Refused(Stop::refused(format!(
                    "ERROR: Data folder `{path}' is non-empty; please use clean, fdb-only folder\n"
                ))))
            }
            (Switch::On, _, true) => {
                let event = Event::new(Severity::Alarm, c"FileNotFound")
                    .detail(c"DataFolder", path.to_owned());
                self.disk.record(event);
                Err(Unprepared::Refused(Stop::Unstartable(format!(
                    "ERROR: Data folder `{path}' is empty, but restarting option selected. Run \
                     Phase 1 test first\n"
                ))))
            }
            _ => Ok(()),
        }
    }

    fn reopen(&self, usual: Encryption) -> Result<Prepared, Fault> {
        let path = self.disk.absolute(self.path)?;
        let saved = fs::read(format!("{path}/{RESTART_FILE}")).unwrap_or_default();
        let ini = Ini::read(&saved);
        let restoring = leading_number(&ini, "isRestoring").unwrap_or_default();
        let failed = leading_number(&ini, "BackupFailed").unwrap_or(1);
        match (restoring, failed) {
            (0, _) | (_, 1..) | (_, ..0) => Ok(()),
            (_, 0) => {
                let id = ini.value(RESTORE, "RestoreSnapUID").unwrap_or_default();
                self.restore(&path, id)
            }
        }?;
        let truth = |key: &str, usual: i32| ini.truth(META, key).map_or(usual, i32::from);
        let algorithm = ini.number(META, "encryptHeaderAuthTokenAlgo");
        Ok(Prepared {
            encryption: Encryption {
                compresses: truth("enableBlobGranuleEncryption", 0),
                authenticates: truth("encryptHeaderAuthTokenEnabled", 0),
                algorithm: algorithm.map_or(usual.algorithm, |algorithm| algorithm as i32),
                is_configurable: truth("enableConfigurableEncryption", usual.is_configurable),
                encodes_locations: truth("enableShardEncodeLocationMetadata", 0),
            },
            restoring: match restoring {
                1.. => Switch::On,
                _ => Switch::Off,
            },
        })
    }

    fn restore(&self, path: &str, id: &str) -> Result<(), Fault> {
        let folders = self.disk.folders(path)?;
        let folders = folders.iter().map(String::as_str);
        let folders = folders.filter(|folder| !ITSELF.contains(folder));
        let folders = folders.collect::<Vec<_>>();
        let event = Event::info(c"RestoringDataFolder").detail(c"DataFolder", path.to_owned());
        self.disk.record(event);
        self.disk
            .record(Event::info(c"RestoreSnapUID").detail(c"UID", id.to_owned()));
        let is_restored = |folder: &&&str| folder.contains(id);
        let mut others = folders.iter().filter(|folder| !is_restored(folder));
        others.try_for_each(|folder| self.clear(&format!("{path}/{folder}")))?;
        folders
            .iter()
            .try_for_each(|folder| self.tidy(&format!("{path}/{folder}"), folder, id))?;
        folders
            .iter()
            .try_for_each(|folder| self.bring_back(path, folder))
    }

    fn clear(&self, folder: &str) -> Result<(), Fault> {
        let files = self.disk.files(folder)?;
        let mut unwanted = files
            .iter()
            .filter(|file| *file != CLUSTER_FILE && *file != FITNESS_FILE);
        unwanted.try_for_each(|file| {
            let file = format!("{folder}/{file}");
            let event =
                Event::info(c"DeletingNonSnapfiles").detail(c"FileBeingDeleted", file.clone());
            self.disk.record(event);
            self.disk.delete(&file)
        })
    }

    fn tidy(&self, path: &str, folder: &str, id: &str) -> Result<(), Fault> {
        match (folder.contains(id), is_snapshot(folder)) {
            (false, true) => self.disk.erase(path),
            (false, false) => Ok(()),
            (true, _) => match self.disk.files(path)?.is_empty() {
                false => Ok(()),
                true => {
                    let event = Event::info(c"RemovingEmptySnapDirectory")
                        .detail(c"DirBeingDeleted", path.to_owned());
                    self.disk.record(event);
                    self.disk.erase(path)
                }
            },
        }
    }

    fn bring_back(&self, path: &str, folder: &str) -> Result<(), Fault> {
        let mut saved = SAVED_ROLES.iter().filter(|_| is_snapshot(folder));
        let role = saved.find(|(mark, _)| folder.contains(mark));
        let source = format!("{path}/{folder}");
        let end = folder.floor_char_boundary(PROCESS_FOLDER);
        let destination = format!("{path}/{}", &folder[..end]);
        role.map_or(Ok(()), |(_, role)| {
            let files = self.disk.files(&source)?;
            let mut files = files
                .iter()
                .filter(|file| *file != CLUSTER_FILE && file.contains(role));
            files.try_for_each(|file| {
                let (from, to) = (format!("{source}/{file}"), format!("{destination}/{file}"));
                let event = Event::info(c"RenamingSnapFile")
                    .detail(c"Oldname", from.clone())
                    .detail(c"Newname", to.clone());
                self.disk.record(event);
                self.disk.rename(&from, &to)
            })
        })
    }
}
