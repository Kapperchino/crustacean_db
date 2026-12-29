use std::{
    cell::{Cell, RefCell},
    fs::{self, File, OpenOptions},
    io::{self, ErrorKind, Write},
    path::{Path, PathBuf},
    sync::mpsc::{Receiver, Sender, channel},
    thread::{self, JoinHandle},
    time::Duration,
};

use crate::format::Format;

const RETRY: Duration = Duration::from_millis(100);
const REOPENING: Duration = Duration::from_secs(1);
const EMPTY_FILE_BYTES: u64 = 1;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Place {
    pub directory: PathBuf,
    pub process: String,
    pub opening: String,
    pub partial_suffix: String,
    pub most_bytes: u64,
}

enum Command {
    Write(String),
    Roll,
    Report(Sender<()>),
}

struct Rolling {
    place: Place,
    format: Format,
    index: u32,
    path: PathBuf,
    file: File,
}

impl Place {
    fn path(&self, index: u32, extension: &str) -> PathBuf {
        let width = index.ilog10();
        let Self {
            process,
            opening,
            partial_suffix,
            ..
        } = self;
        let name = format!("{process}.{opening}.{width}.{index}.{extension}{partial_suffix}");
        self.directory.join(name)
    }

    fn own_files(&self, ending: &str) -> io::Result<Vec<String>> {
        let names = fs::read_dir(&self.directory)?
            .filter_map(Result::ok)
            .filter_map(|entry| entry.file_name().into_string().ok())
            .filter(|name| name.starts_with(&self.process) && name.ends_with(ending));
        let mut names: Vec<String> = names.collect();
        names.sort_unstable_by(|first, second| second.cmp(first));
        Ok(names)
    }

    fn finish(&self, path: &Path) -> io::Result<()> {
        let finished = path
            .to_str()
            .filter(|_| !self.partial_suffix.is_empty())
            .and_then(|path| path.strip_suffix(&self.partial_suffix));
        finished.map_or(Ok(()), |finished| fs::rename(path, finished))
    }

    fn tidy(&self, extension: &str) -> io::Result<()> {
        if !self.partial_suffix.is_empty() {
            self.own_files(&self.partial_suffix)?
                .iter()
                .try_for_each(|name| self.finish(&self.directory.join(name)))?;
        }
        let mut total = 0;
        self.own_files(extension)?.iter().try_for_each(|name| {
            let path = self.directory.join(name);
            match total < self.most_bytes {
                true => {
                    total += fs::metadata(path)?.len() + EMPTY_FILE_BYTES;
                    Ok(())
                }
                false => fs::remove_file(path),
            }
        })
    }

    fn create(&self, index: u32, extension: &str) -> io::Result<File> {
        let mut options = OpenOptions::new();
        let created = options.write(true).create_new(true);
        created.open(self.path(index, extension))
    }

    fn open(&self, last: u32, extension: &str) -> (u32, File) {
        let mut index = last + 1;
        let mut created = self.create(index, extension);
        while let Err(error) = &created {
            match error.kind() {
                ErrorKind::AlreadyExists => index += 1,
                _ => {
                    let path = self.path(index, extension);
                    eprintln!(
                        "ERROR: could not create trace log file `{}' ({error})",
                        path.display()
                    );
                    thread::sleep(REOPENING);
                }
            }
            created = self.create(index, extension);
        }
        (index, created.expect("the file was created"))
    }
}

impl Rolling {
    fn open(place: Place, format: Format, last: u32) -> Self {
        if place.most_bytes > 0 {
            place.tidy(format.extension()).unwrap_or_default();
        }
        let (index, file) = place.open(last, format.extension());
        let mut rolling = Self {
            path: place.path(index, format.extension()),
            place,
            format,
            index,
            file,
        };
        rolling.write(format.header());
        rolling
    }

    fn write(&mut self, text: &str) {
        let mut left = text.as_bytes();
        while !left.is_empty() {
            match self.file.write(left) {
                Ok(written) => left = &left[written..],
                Err(error) if error.kind() == ErrorKind::Interrupted => {}
                Err(error) => {
                    eprintln!("Unexpected error [{error}] when flushing trace log.");
                    thread::sleep(RETRY);
                }
            }
        }
    }

    fn close(mut self) -> (Place, Format, u32) {
        self.write(self.format.footer());
        self.place.finish(&self.path).unwrap_or_default();
        (self.place, self.format, self.index)
    }

    fn roll(self) -> Self {
        let (place, format, index) = self.close();
        Self::open(place, format, index)
    }

    fn serve(commands: Receiver<Command>, place: Place, format: Format) {
        let mut rolling = Self::open(place, format, 0);
        for command in commands {
            match command {
                Command::Write(text) => rolling.write(&text),
                Command::Roll => rolling = rolling.roll(),
                Command::Report(listener) => listener.send(()).unwrap_or_default(),
            }
        }
        rolling.close();
    }
}

pub struct Writer {
    commands: RefCell<Option<Sender<Command>>>,
    thread: Cell<Option<JoinHandle<()>>>,
}

impl Writer {
    pub fn start(place: Place, format: Format) -> io::Result<Self> {
        let (commands, received) = channel();
        let builder = thread::Builder::new().name("fdb-trace-log".to_owned());
        let thread = builder.spawn(move || Rolling::serve(received, place, format))?;
        Ok(Self {
            commands: RefCell::new(Some(commands)),
            thread: Cell::new(Some(thread)),
        })
    }

    fn send(&self, command: Command) {
        if let Some(commands) = self.commands.borrow().as_ref() {
            commands.send(command).unwrap_or_default();
        }
    }

    pub fn write(&self, text: String) {
        self.send(Command::Write(text));
    }

    pub fn roll(&self) {
        self.send(Command::Roll);
    }

    pub fn settle(&self) {
        let (listener, settled) = channel();
        self.send(Command::Report(listener));
        settled.recv().unwrap_or_default();
    }

    pub fn close(&self) {
        drop(self.commands.take());
        self.thread
            .take()
            .into_iter()
            .for_each(|thread| thread.join().unwrap_or_default());
    }
}

impl Drop for Writer {
    fn drop(&mut self) {
        self.close();
    }
}
