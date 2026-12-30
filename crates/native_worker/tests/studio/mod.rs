#![allow(dead_code)]

use std::{
    collections::BTreeSet,
    fs,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
};

use crate::town::Program;

const COPIER: &str = r#"#!/bin/sh
while [ $# -gt 0 ]; do
  case "$1" in
    --path) from="$2" ;;
    --role) role="$2" ;;
  esac
  shift
done
mkdir -p "$(dirname "$0")/taken" && cp -Rp "$from" "$(dirname "$0")/taken/$role"
"#;

pub struct Studio(PathBuf);

impl Studio {
    pub fn open(program: Program) -> Self {
        let name = format!("crustacean-studio-{}-{program:?}", std::process::id());
        let folder = std::env::temp_dir().join(name);
        fs::create_dir_all(&folder).unwrap();
        let copier = folder.join("copier.sh");
        fs::write(&copier, COPIER).unwrap();
        fs::set_permissions(&copier, fs::Permissions::from_mode(0o755)).unwrap();
        Self(folder)
    }

    pub fn copier(&self) -> String {
        self.0.join("copier.sh").display().to_string()
    }

    pub fn taken(&self) -> BTreeSet<String> {
        let roles = fs::read_dir(self.0.join("taken")).unwrap().flatten();
        roles
            .map(|role| role.file_name().to_string_lossy().into_owned())
            .collect()
    }

    pub fn restore(&self, into: &Path) {
        fs::remove_dir_all(into).unwrap();
        fs::create_dir_all(into).unwrap();
        self.taken().iter().for_each(|role| {
            let files = fs::read_dir(self.0.join("taken").join(role)).unwrap();
            files.flatten().for_each(|file| {
                let name = file.file_name().to_string_lossy().into_owned();
                let owner = match name.as_str() {
                    name if name.starts_with("storage") => "storage",
                    name if name.starts_with("log") => "tlog",
                    _ => "coord",
                };
                if owner == role && file.path().is_file() {
                    fs::copy(file.path(), into.join(name)).unwrap();
                }
            });
        });
    }
}

impl Drop for Studio {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.0).unwrap_or_default();
    }
}
