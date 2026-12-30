use std::{
    collections::BTreeSet,
    fs,
    path::{Path, PathBuf},
};

use crustacean_knobs::book::kind_of;
use crustacean_native_worker::honoured::HONOURED;

const CRATES: [&str; 6] = [
    "native_worker",
    "native_coordinator",
    "native_database",
    "native_files",
    "native_network",
    "native_redwood",
];

fn sources(folder: &Path) -> Vec<PathBuf> {
    let entries = fs::read_dir(folder).unwrap().flatten();
    entries
        .flat_map(|entry| match entry.path().is_dir() {
            true => sources(&entry.path()),
            false => vec![entry.path()],
        })
        .collect()
}

fn read_settings(text: &str) -> Vec<String> {
    let names = text.split("table::").skip(1).map(|rest| {
        let end = rest.find(|letter: char| !letter.is_ascii_alphanumeric() && letter != '_');
        &rest[..end.unwrap_or(rest.len())]
    });
    names
        .filter(|name| {
            !name.is_empty() && !name.contains(|letter: char| letter.is_ascii_lowercase())
        })
        .map(str::to_ascii_lowercase)
        .collect()
}

#[test]
fn every_setting_that_is_read_is_listed_as_honoured() {
    let crates = Path::new(env!("CARGO_MANIFEST_DIR")).parent().unwrap();
    let folders = CRATES.map(|name| crates.join(name).join("src"));
    let files = folders.iter().flat_map(|folder| sources(folder));
    let read: BTreeSet<String> = files
        .filter_map(|file| fs::read_to_string(file).ok())
        .flat_map(|text| read_settings(&text))
        .filter(|name| kind_of(name).is_some())
        .collect();
    let listed: BTreeSet<String> = HONOURED.iter().map(|name| (*name).to_owned()).collect();
    let forgotten: Vec<_> = read.difference(&listed).collect();
    let idle: Vec<_> = listed.difference(&read).collect();
    assert!(
        forgotten.is_empty() && idle.is_empty(),
        "src/honoured.rs lacks {forgotten:?} and has too many {idle:?}"
    );
}
