use std::{
    fs::{self, File},
    io,
    os::unix::fs::MetadataExt,
    path::Path,
};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Mount {
    #[default]
    Any,
    Device(u64),
}

fn device(path: &Path) -> Result<u64, String> {
    let known = fs::metadata(path).map(|metadata| metadata.dev());
    known.map_err(|_| format!("Could not get device id from `{}'", path.display()))
}

impl Mount {
    pub fn at(path: &str) -> Result<Self, String> {
        let path = Path::new(path);
        let own = device(path)?;
        let above = path.parent().map(device).transpose()?;
        match above == Some(own) {
            true => Err(format!("`{}' is not a mount point", path.display())),
            false => Ok(Self::Device(own)),
        }
    }

    pub fn admit(self, file: File) -> io::Result<File> {
        match self {
            Self::Any => Ok(file),
            Self::Device(expected) => match file.metadata()?.dev() == expected {
                true => Ok(file),
                false => Err(io::Error::other("the file is not on the chosen disk")),
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_folder_inside_a_disk_is_no_mount_point() {
        let folder = std::env::temp_dir();
        let refused = Mount::at(&folder.to_string_lossy()).unwrap_err();
        assert!(refused.ends_with("is not a mount point"), "{refused}");
        let missing = Mount::at("/no/such/folder").unwrap_err();
        assert!(missing.starts_with("Could not get device id"), "{missing}");
    }

    #[test]
    fn a_file_on_another_disk_is_refused() {
        let file = || File::open("/").unwrap();
        let root = Mount::at("/").unwrap();
        assert!(root.admit(file()).is_ok());
        assert!(Mount::Any.admit(file()).is_ok());
        assert!(Mount::Device(u64::MAX).admit(file()).is_err());
    }
}
