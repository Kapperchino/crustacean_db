use std::{
    fs, io,
    path::{Path, PathBuf},
};

use crustacean_runtime::{event::Event, host::Host};

const COORDINATOR_FILE: &str = "coordination-";

pub fn coordinators_within(host: &impl Host, folder: &Path) -> io::Result<Vec<PathBuf>> {
    let mut processes: Vec<PathBuf> = entries(folder)?
        .into_iter()
        .filter(|entry| entry.is_dir())
        .collect();
    processes.sort();
    let mut coordinators = Vec::new();
    for process in processes {
        host.report(
            Event::info(c"UpdatingCoordDataForProcess")
                .unnamed()
                .detail(c"ProcessDataDir", process.to_string_lossy().into_owned()),
        );
        if entries(&process)?
            .iter()
            .any(|entry| is_coordinator_file(entry))
        {
            coordinators.push(process);
        }
    }
    Ok(coordinators)
}

fn entries(folder: &Path) -> io::Result<Vec<PathBuf>> {
    fs::read_dir(folder)?
        .map(|entry| entry.map(|entry| entry.path()))
        .collect()
}

fn is_coordinator_file(entry: &Path) -> bool {
    entry
        .file_name()
        .is_some_and(|name| name.to_string_lossy().starts_with(COORDINATOR_FILE))
}
