use std::{
    ffi::{CStr, CString, OsStr, c_void},
    fs, io,
    os::{fd::FromRawFd, unix::ffi::OsStrExt},
    path::{Path, PathBuf},
    ptr::{self, NonNull},
};

use crustacean_core::error::ErrorCode;
use crustacean_runtime::{
    event::{Event, Severity},
    fault::Fault,
    host::Host,
};

use crate::{library_symbols::SYMBOLS, multi_version::Protocol};

const LONGEST_THREAD_NAME: usize = 15;
const OLDEST_RELEASE: Protocol = Protocol(0x0fdb_00b0_6300_0000);
const FLAGS: u64 = 0xf << 60;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Afterlife {
    Kept,
    Removed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Loaded(NonNull<c_void>);

fn last_error() -> String {
    let text = unsafe { libc::dlerror().as_ref() };
    text.map_or_else(String::new, |text| {
        unsafe { CStr::from_ptr(text) }
            .to_string_lossy()
            .into_owned()
    })
}

fn blamed(event: Event, cause: &io::Error) -> Event {
    let code = cause.raw_os_error().unwrap_or_default();
    event
        .detail(c"UnixErrorCode", format!("{code:x}"))
        .detail(c"UnixError", cause.to_string())
}

fn text_of(path: &Path) -> &[u8] {
    path.as_os_str().as_bytes()
}

fn terminated(path: &Path) -> Result<CString, Fault> {
    CString::new(text_of(path)).map_err(|_| Fault::genuine(ErrorCode::PLATFORM_ERROR))
}

impl Loaded {
    pub fn open(host: &impl Host, path: &Path, afterlife: Afterlife) -> Result<Self, Fault> {
        let name = terminated(path)?;
        let known = unsafe { libc::dlopen(name.as_ptr(), libc::RTLD_NOLOAD | libc::RTLD_LAZY) };
        known
            .is_null()
            .then_some(())
            .ok_or(Fault::genuine(ErrorCode::EXTERNAL_CLIENT_ALREADY_LOADED))?;
        let library = unsafe { libc::dlopen(name.as_ptr(), libc::RTLD_LAZY | libc::RTLD_LOCAL) };
        let library = NonNull::new(library).ok_or_else(|| {
            let failed = Event::new(Severity::Warning, c"LoadLibraryFailed");
            host.report(
                failed
                    .detail(c"Library", text_of(path))
                    .detail(c"Error", last_error()),
            );
            let refused = Event::error(c"ErrorLoadingExternalClientLibrary");
            host.report(refused.detail(c"LibraryPath", text_of(path)));
            Fault::genuine(ErrorCode::PLATFORM_ERROR)
        })?;
        match afterlife {
            Afterlife::Kept => Ok(()),
            Afterlife::Removed => fs::remove_file(path).map_err(|cause| {
                let failed = Event::error(c"ErrorUnlinkingTempClientLibraryFile");
                host.report(blamed(failed, &cause).detail(c"LibraryPath", text_of(path)));
                Fault::genuine(ErrorCode::PLATFORM_ERROR)
            }),
        }?;
        Ok(Self(library))
    }

    pub fn symbol(&self, name: &str) -> *mut c_void {
        CString::new(name).map_or(ptr::null_mut(), |name| unsafe {
            libc::dlsym(self.0.as_ptr(), name.as_ptr())
        })
    }

    fn function(&self, host: &impl Host, name: &str) -> Result<*mut c_void, Fault> {
        let symbol = CString::new(name).map_err(|_| Fault::INTERNAL)?;
        let function = unsafe { libc::dlsym(self.0.as_ptr(), symbol.as_ptr()) };
        if function.is_null() {
            let failed = Event::new(Severity::Warning, c"LoadFunctionFailed");
            host.report(
                failed
                    .detail(c"Function", name.to_owned())
                    .detail(c"Error", last_error()),
            );
        }
        Ok(function)
    }

    pub fn functions(
        &self,
        host: &impl Host,
        path: &Path,
        api_version: i32,
    ) -> Result<Vec<*mut c_void>, Fault> {
        let find = |symbol: &crate::library_symbols::Symbol| {
            let function = self.function(host, symbol.name)?;
            match function.is_null() && symbol.is_required(api_version) {
                true => {
                    let missing = Event::error(c"ErrorLoadingFunction");
                    host.report(
                        missing
                            .detail(c"LibraryPath", text_of(path))
                            .detail(c"Function", symbol.name),
                    );
                    Err(Fault::genuine(ErrorCode::API_FUNCTION_MISSING))
                }
                false => Ok(function),
            }
        };
        SYMBOLS.iter().map(find).collect()
    }
}

fn vacant(folder: &Path, name: &OsStr) -> Result<(PathBuf, fs::File), io::Error> {
    let pattern = [name.as_bytes(), b"-XXXXXX"].concat();
    let pattern = folder.join(OsStr::from_bytes(&pattern));
    let mut pattern = CString::new(text_of(&pattern))?.into_bytes_with_nul();
    let file = unsafe { libc::mkstemp(pattern.as_mut_ptr().cast()) };
    match file {
        ..0 => Err(io::Error::last_os_error()),
        file => {
            pattern.pop();
            let path = PathBuf::from(OsStr::from_bytes(&pattern));
            Ok((path, unsafe { fs::File::from_raw_fd(file) }))
        }
    }
}

fn copied(host: &impl Host, path: &Path, folder: &Path) -> Result<PathBuf, Fault> {
    let failed = |kind: &'static CStr, cause: &io::Error| {
        host.report(blamed(Event::error(kind), cause).detail(c"LibraryPath", text_of(path)));
        Fault::genuine(ErrorCode::PLATFORM_ERROR)
    };
    let mut source = fs::File::open(path).map_err(|_| {
        let missing = Event::info(c"ExternalClientNotFound");
        host.report(missing.detail(c"LibraryPath", text_of(path)));
        Fault::MISSING
    })?;
    let name = path.file_name().unwrap_or_default();
    let (copy, mut target) = vacant(folder, name)
        .map_err(|cause| failed(c"ExternalClientCopyFailedWriteError", &cause))?;
    host.report(
        Event::info(c"CopyingExternalClient")
            .detail(c"FileName", name.as_bytes())
            .detail(c"LibraryPath", text_of(path))
            .detail(c"TempPath", text_of(&copy)),
    );
    let mut contents = Vec::new();
    io::Read::read_to_end(&mut source, &mut contents)
        .map_err(|cause| failed(c"ExternalClientCopyFailedReadError", &cause))?;
    io::Write::write_all(&mut target, &contents)
        .map_err(|cause| failed(c"ExternalClientCopyFailedWriteError", &cause))?;
    Ok(copy)
}

pub fn copies(
    host: &impl Host,
    path: &Path,
    threads: usize,
    folder: &Path,
) -> Result<Vec<PathBuf>, Fault> {
    match threads {
        0 => Err(Fault::violated("a loaded client runs on a thread")),
        1 => Ok(vec![path.to_owned()]),
        _ => (0..threads).map(|_| copied(host, path, folder)).collect(),
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Release {
    pub protocol: Protocol,
    pub name: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Support {
    Full,
    Ended,
}

impl Release {
    pub fn read(text: &str) -> Result<Self, Fault> {
        let parts: Vec<&str> = text.split(',').collect();
        match (text, &parts[..]) {
            ("unknown", _) => Ok(Self {
                protocol: Protocol(0),
                name: "unknown".into(),
            }),
            (_, [name, _, protocol]) => u64::from_str_radix(protocol, 16)
                .ok()
                .filter(|protocol| protocol & !FLAGS != 0)
                .map(|protocol| Self {
                    protocol: Protocol(protocol),
                    name: (*name).into(),
                })
                .ok_or_else(|| Fault::violated("a client names its protocol version")),
            _ => Err(Fault::violated(
                "a client names its release, source and protocol version",
            )),
        }
    }

    pub fn support(&self) -> Support {
        match self.protocol.0 & !FLAGS >= OLDEST_RELEASE.0 {
            true => Support::Full,
            false => Support::Ended,
        }
    }

    pub fn thread_name(&self, thread: usize) -> String {
        let names = [
            format!("fdb-{}-{thread}", self.name),
            format!("fdb-{}", self.name),
        ];
        names
            .into_iter()
            .find(|name| name.len() <= LONGEST_THREAD_NAME)
            .unwrap_or_else(|| "fdb-external".into())
    }

    pub fn trace_identifier(&self, base: &str, thread: usize) -> String {
        format!("{base}_v{}t{thread}", self.name.replace('.', "_"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn release(name: &str) -> Release {
        Release {
            protocol: Protocol(1),
            name: name.into(),
        }
    }

    #[test]
    fn a_release_is_read_from_the_version_text() {
        let read = Release::read("7.3.63,5140696da2df5a38,fdb00b073000000").unwrap();
        assert_eq!(read.name, "7.3.63");
        assert_eq!(read.protocol, Protocol(0x0fdb_00b0_7300_0000));
        assert_eq!(read.support(), Support::Full);
        let old = Release::read("6.2.30,a,fdb00b062010001").unwrap();
        assert_eq!(old.support(), Support::Ended);
        assert_eq!(Release::read("unknown").unwrap().support(), Support::Ended);
        assert!(Release::read("7.3.63").is_err() && Release::read("7,a,0").is_err());
    }

    #[test]
    fn a_thread_name_fits_the_system() {
        assert_eq!(release("7.3.63").thread_name(12), "fdb-7.3.63-12");
        assert_eq!(release("7.3.63-1234").thread_name(1), "fdb-7.3.63-1234");
        assert_eq!(release("7.3.63-SNAPSHOT").thread_name(1), "fdb-external");
    }

    #[test]
    fn traces_of_threads_are_told_apart() {
        let identifier = release("7.3.63").trace_identifier("42", 3);
        assert_eq!(identifier, "42_v7_3_63t3");
    }

    #[test]
    fn every_symbol_is_named_once() {
        let mut names: Vec<_> = SYMBOLS.iter().map(|symbol| symbol.name).collect();
        names.sort_unstable();
        names.dedup();
        assert_eq!(names.len(), SYMBOLS.len());
        let required = |version| {
            let symbols = SYMBOLS.iter();
            symbols.filter(|symbol| symbol.is_required(version)).count()
        };
        assert!(required(730) > required(630) && required(630) > 40);
    }
}
