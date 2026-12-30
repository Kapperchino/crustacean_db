use std::{cell::RefCell, io, rc::Rc};

use crustacean_event_log::log::{EventLog, Settings};
use crustacean_native_network::cluster::Cluster;
use crustacean_reactor::journal::Journal;
use crustacean_runtime::event::{Event, Severity};

use crate::client_log::{Client, DESCRIPTION, Rank, own_address};

struct Early {
    time: f64,
    event: Event,
}

struct Promise {
    settings: Settings,
    early: Vec<Early>,
}

enum Book {
    Absent,
    Promised(Promise),
    Nowhere(EventLog),
    Located(EventLog),
}

impl Promise {
    fn kept(self, prepare: impl FnOnce(&EventLog)) -> io::Result<EventLog> {
        let log = EventLog::open(self.settings)?;
        prepare(&log);
        let early = self.early.into_iter();
        early.for_each(|Early { time, event }| log.write(time, event));
        Ok(log)
    }
}

impl Book {
    fn opened(self) -> io::Result<Self> {
        match self {
            Self::Promised(promise) => promise.kept(|_| {}).map(Self::Nowhere),
            book => Ok(book),
        }
    }

    fn located(self, client: Client, time: f64, cluster: &Cluster) -> io::Result<Self> {
        let locate = |log: &EventLog| log.locate(own_address(cluster));
        match self {
            Self::Promised(Promise { settings, early }) => {
                let settings = Settings {
                    address: Some(own_address(cluster)),
                    ..settings
                };
                let promise = Promise { settings, early };
                let describe = |log: &EventLog| log.annotate_all(DESCRIPTION, client.description());
                let log = promise.kept(describe)?;
                log.write(time, client.started());
                Ok(Self::Located(log))
            }
            Self::Nowhere(log) => {
                locate(&log);
                log.write(time, client.started());
                Ok(Self::Located(log))
            }
            book => Ok(book),
        }
    }

    fn log(&self) -> Option<&EventLog> {
        match self {
            Self::Absent | Self::Promised(_) => None,
            Self::Nowhere(log) | Self::Located(log) => Some(log),
        }
    }
}

#[derive(Clone)]
pub struct ClientJournal {
    client: Client,
    book: Rc<RefCell<Book>>,
}

impl ClientJournal {
    pub fn new(api_version: i32, settings: Option<Settings>) -> Self {
        let book = settings.map_or(Book::Absent, |settings| {
            Book::Promised(Promise {
                settings,
                early: Vec::new(),
            })
        });
        Self {
            client: Client {
                rank: Rank::Primary,
                api_version,
            },
            book: Rc::new(RefCell::new(book)),
        }
    }

    pub fn open(&self) -> io::Result<()> {
        let book = self.book.replace(Book::Absent).opened()?;
        self.book.replace(book);
        Ok(())
    }

    pub fn open_at(&self, time: f64, cluster: &Cluster) -> io::Result<()> {
        let book = self.book.replace(Book::Absent);
        let book = book.located(self.client, time, cluster)?;
        self.book.replace(book);
        Ok(())
    }

    pub fn close(&self) {
        let book = self.book.replace(Book::Absent);
        book.log().into_iter().for_each(EventLog::close);
    }
}

impl Journal for ClientJournal {
    fn notices(&self, severity: Severity) -> bool {
        match &*self.book.borrow() {
            Book::Absent => false,
            Book::Promised(_) => true,
            Book::Nowhere(log) | Book::Located(log) => log.notices(severity),
        }
    }

    fn write(&self, time: f64, event: Event) {
        match &mut *self.book.borrow_mut() {
            Book::Absent => {}
            Book::Promised(promise) => promise.early.push(Early { time, event }),
            Book::Nowhere(log) | Book::Located(log) => log.write(time, event),
        }
    }

    fn flush(&self, time: f64) {
        let book = self.book.borrow();
        book.log().into_iter().for_each(|log| log.flush(time));
    }
}

#[cfg(test)]
mod tests {
    use std::fs;

    use crustacean_event_log::format::Format;
    use crustacean_native_network::cluster::Coordinator;

    use super::*;

    fn settings(name: &str) -> Settings {
        let directory = std::env::temp_dir().join(format!("{name}-{}", fastrand::u64(..)));
        fs::create_dir_all(&directory).unwrap();
        Settings {
            directory,
            base: "trace".to_owned(),
            address: None,
            identifier: None,
            group: "town".to_owned(),
            format: Format::Json,
            least_severity: Severity::Info,
            roll_bytes: 10 << 20,
            most_bytes: 100 << 20,
            partial_suffix: String::new(),
        }
    }

    fn cluster() -> Cluster {
        Cluster::found(
            "town:hall".into(),
            vec![Coordinator::Address("127.0.0.1:4500".parse().unwrap())],
        )
    }

    fn written(settings: &Settings) -> (String, String) {
        let file = fs::read_dir(&settings.directory).unwrap().next();
        let path = file.unwrap().unwrap().path();
        let name = path.file_name().unwrap().to_string_lossy().into_owned();
        let text = fs::read_to_string(&path).unwrap();
        fs::remove_dir_all(&settings.directory).unwrap();
        (name, text)
    }

    fn kinds(text: &str) -> Vec<&str> {
        let kinds = text.split("\"Type\": \"").skip(1);
        kinds.filter_map(|kind| kind.split('"').next()).collect()
    }

    #[test]
    fn early_events_are_written_once_the_log_opens() {
        let settings = settings("early");
        let journal = ClientJournal::new(730, Some(settings.clone()));
        journal.write(1.0, Event::info(c"ProgramStart"));
        journal.open_at(2.0, &cluster()).unwrap();
        journal.write(3.0, Event::info(c"Later"));
        journal.close();
        let (name, text) = written(&settings);
        let own = format!("trace.127.0.0.1.{}.", std::process::id() as u16);
        assert!(name.starts_with(&own), "{name}");
        assert_eq!(kinds(&text), ["ProgramStart", "ClientStart", "Later"]);
        assert_eq!(text.matches("ClientDescription").count(), 3);
    }

    #[test]
    fn a_log_without_a_place_learns_it_from_the_database() {
        let settings = settings("nowhere");
        let journal = ClientJournal::new(730, Some(settings.clone()));
        journal.open().unwrap();
        journal.write(1.0, Event::info(c"ProgramStart"));
        journal.open_at(2.0, &cluster()).unwrap();
        journal.open_at(3.0, &cluster()).unwrap();
        journal.close();
        let (name, text) = written(&settings);
        assert!(name.starts_with("trace.0.0.0.0."), "{name}");
        assert_eq!(kinds(&text), ["ProgramStart", "ClientStart"]);
        assert_eq!(text.matches("\"Machine\"").count(), 1);
    }

    #[test]
    fn nothing_is_kept_when_no_log_was_asked_for() {
        let journal = ClientJournal::new(730, None);
        journal.open_at(1.0, &cluster()).unwrap();
        assert!(!journal.notices(Severity::Error));
    }
}
