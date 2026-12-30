#![allow(dead_code)]

use std::{
    cell::RefCell,
    collections::BTreeMap,
    env, fs,
    io::Read,
    net::TcpListener,
    path::{Path, PathBuf},
    process::{Child, Command, Output, Stdio},
    rc::Rc,
    time::Duration,
};

use bytes::Bytes;
use crustacean_backup::database::{Transaction, transact};
use crustacean_core::{
    address::{Address, Contact},
    key::KeyRange,
};
use crustacean_knobs::book::Knobs;
use crustacean_native_database::database::NativeDatabase;
use crustacean_native_files::disk::Disk;
use crustacean_native_network::station::{Native, NativeNetwork};
use crustacean_native_redwood::store::{NativeStore, Pantry, Sizes};
use crustacean_reactor::{
    journal::Journal,
    reactor::{Pace, Reactor},
};
use crustacean_redwood_pager::{
    envelope::Envelope,
    header::{CommitHeader, Edition},
    pager::Disposal,
};
use crustacean_redwood_tree::foundation::{Authentication, Mode, Wishes, World};
use crustacean_runtime::{
    event::{Event, Severity},
    fault::Fault,
};
use crustacean_storage::table::{Limits, Order};
use crustacean_tls::settings::Settings;
use crustacean_transport::station::Role;

pub const SCARCE_DISK: [&str; 4] = [
    "--knob_min_available_space_ratio",
    "0.0001",
    "--knob_min_available_space",
    "1000000",
];
pub const WISHES: Wishes = Wishes {
    mode: Some(Mode::Disabled),
    encoding: None,
    authentication: Authentication::Absent,
    world: World::Real,
};
pub const EVERYTHING: Limits = Limits {
    rows: usize::MAX >> 1,
    bytes: i64::MAX >> 1,
};
pub const DURABLE_AFTER: Duration = Duration::from_secs(14);
pub const LARGEST_BATCH: usize = 2_000_000;

pub type Contents = BTreeMap<Bytes, Bytes>;

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Parting {
    Closed,
    Abandoned,
}

pub struct Town {
    pub folder: PathBuf,
    pub port: u16,
    pub page_size: usize,
    server: Option<Child>,
}

#[derive(Clone, Default)]
pub struct Alarms(pub Rc<RefCell<Vec<Event>>>);

impl Journal for Alarms {
    fn notices(&self, severity: Severity) -> bool {
        !matches!(
            severity,
            Severity::Debug | Severity::Verbose | Severity::Info
        )
    }
    fn write(&self, _time: f64, event: Event) {
        if self.notices(event.severity) {
            self.0.borrow_mut().push(event);
        }
    }
    fn flush(&self, _time: f64) {}
}

pub fn page_size_of(path: &str) -> u32 {
    let mut page = vec![0; 4096];
    let mut file = fs::File::open(path).unwrap();
    file.read_exact(&mut page).unwrap();
    let envelope = Envelope::of(&page).unwrap();
    match CommitHeader::decode(envelope.payload()).unwrap() {
        Edition::Current(header) => header.page_size,
        foreign => panic!("{foreign:?}"),
    }
}

pub fn program(name: &str) -> String {
    env::var(name).unwrap()
}

impl Town {
    pub fn found() -> Self {
        Self::found_with_pages(Sizes::USUAL.page)
    }

    pub fn found_with_pages(page_size: usize) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        drop(listener);
        let folder = env::temp_dir().join(format!("crustacean-exchange-{port}"));
        fs::create_dir_all(&folder).unwrap();
        fs::write(
            folder.join("fdb.cluster"),
            format!("town:hall@127.0.0.1:{port}"),
        )
        .unwrap();
        let mut town = Self {
            folder,
            port,
            page_size,
            server: None,
        };
        town.start();
        let engines = "storage_engine=ssd-redwood-1 log_engine=ssd-redwood-1";
        let created = town.console(&format!("configure new single {engines}"));
        assert!(created.contains("Database created"), "{created}");
        town
    }

    pub fn start(&mut self) {
        let output = fs::File::create(self.folder.join("output")).unwrap();
        let server = Command::new(program("CRUSTACEAN_REFERENCE_SERVER"))
            .current_dir(&self.folder)
            .args(["-p", &format!("127.0.0.1:{}", self.port)])
            .args(["-C", "fdb.cluster", "-d", "data", "-L", "."])
            .args(SCARCE_DISK)
            .args([
                "--knob_redwood_default_page_size",
                &self.page_size.to_string(),
            ])
            .stdin(Stdio::null())
            .stdout(output.try_clone().unwrap())
            .stderr(output)
            .spawn();
        self.server = Some(server.unwrap());
    }

    pub fn kill(&mut self) {
        self.server.take().into_iter().for_each(|mut server| {
            server.kill().unwrap();
            server.wait().unwrap();
        });
    }

    pub fn console(&self, commands: &str) -> String {
        self.console_within(60, commands)
    }

    pub fn console_within(&self, seconds: u32, commands: &str) -> String {
        let Output { stdout, stderr, .. } = Command::new(program("CRUSTACEAN_REFERENCE_CONSOLE"))
            .current_dir(&self.folder)
            .args(["-C", "fdb.cluster", "--timeout", &seconds.to_string()])
            .args(["--exec", commands])
            .output()
            .unwrap();
        String::from_utf8([stdout, stderr].concat()).unwrap()
    }

    pub fn stores(&self, prefix: &str) -> Vec<String> {
        let files = fs::read_dir(self.folder.join("data")).unwrap().flatten();
        let paths = files.map(|file| file.path());
        let names = paths.map(|path| path.to_str().unwrap().to_owned());
        names
            .filter(|path| {
                let name = Path::new(path).file_name().unwrap().to_str().unwrap();
                name.starts_with(prefix) && name.ends_with(".redwood-v1")
            })
            .collect()
    }

    pub fn visit<T: 'static>(
        &self,
        work: impl AsyncFnOnce(NativeDatabase) -> Result<T, Fault> + 'static,
    ) -> T {
        let reactor = Reactor::new(Pace::default(), Alarms::default()).unwrap();
        let nowhere = Contact {
            primary: "127.0.0.1:1".parse::<Address>().unwrap(),
            secondary: None,
        };
        let network: NativeNetwork = Native::open(
            reactor.clone(),
            Role::Client,
            nowhere,
            &Knobs::default(),
            Settings::default(),
        );
        let database = NativeDatabase::open(&network, self.folder.join("fdb.cluster")).unwrap();
        let visited = database.clone();
        let outcome = reactor.block_on(async move { work(visited).await });
        database.close();
        network.station().close();
        outcome.unwrap().unwrap()
    }

    pub fn write(&self, changes: Vec<Change>) {
        self.visit(async move |database| {
            let mut rest = changes.as_slice();
            while !rest.is_empty() {
                let sizes = rest.iter().scan(0, |total, change| {
                    *total += change.bytes();
                    Some(*total)
                });
                let fitting = sizes.take_while(|total| *total < LARGEST_BATCH).count();
                let (batch, later) = rest.split_at(fitting.max(1));
                transact(&database, async |transaction| {
                    batch.iter().try_for_each(|change| match change {
                        Change::Set(key, value) => transaction.set(key, value),
                        Change::Clear(range) => transaction.clear(range),
                    })
                })
                .await?;
                rest = later;
            }
            Ok(())
        });
    }

    pub fn read(&self) -> Contents {
        self.visit(async |database| {
            let mut contents = Contents::new();
            let mut begin = Bytes::from_static(b"row/");
            let mut is_finished = false;
            while !is_finished {
                let range = KeyRange::new(begin.clone(), Bytes::from_static(b"row0")).unwrap();
                let rows = transact(&database, async |transaction| {
                    transaction.scan(&range, 200).await
                });
                let rows = rows.await?.every();
                is_finished = rows.is_empty();
                contents.extend(rows.into_iter().map(|row| (row.key, row.value)));
                begin = contents
                    .last_key_value()
                    .map_or(begin, |(key, _)| Bytes::from([&key[..], b"\0"].concat()));
            }
            Ok(contents)
        })
    }
}

impl Drop for Town {
    fn drop(&mut self) {
        self.server.iter_mut().for_each(|server| {
            server.kill().unwrap_or_default();
            server.wait().map(drop).unwrap_or_default();
        });
        if env::var("CRUSTACEAN_KEEP").is_err() {
            fs::remove_dir_all(&self.folder).unwrap_or_default();
        }
    }
}

#[derive(Clone)]
pub enum Change {
    Set(Bytes, Bytes),
    Clear(KeyRange),
}

impl Change {
    pub fn bytes(&self) -> usize {
        match self {
            Self::Set(key, value) => key.len() + value.len() + 100,
            Self::Clear(range) => range.begin().len() + range.end().len() + 100,
        }
    }

    pub fn apply(&self, contents: &mut Contents) {
        match self {
            Self::Set(key, value) => {
                contents.insert(key.clone(), value.clone());
            }
            Self::Clear(range) => {
                contents.retain(|key, _| key < range.begin() || key >= range.end());
            }
        }
    }
}

pub struct Dice(pub u64);

impl Dice {
    pub fn below(&mut self, limit: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 >> 16) % limit
    }
}

pub fn key(number: u64) -> Bytes {
    Bytes::from(format!("row/{number:06}"))
}

pub fn changes(dice: &mut Dice, count: usize) -> Vec<Change> {
    (0..count)
        .map(|_| match dice.below(60) {
            0 => {
                let begin = dice.below(20_000);
                let end = begin + 1 + dice.below(1_500);
                Change::Clear(KeyRange::new(key(begin), key(end)).unwrap())
            }
            1 => {
                let length = 5_000 + dice.below(85_000) as usize;
                let value = vec![dice.below(256) as u8; length];
                Change::Set(key(dice.below(20_000)), value.into())
            }
            _ => {
                let length = dice.below(400) as usize;
                let value = vec![dice.below(256) as u8; length];
                Change::Set(key(dice.below(20_000)), value.into())
            }
        })
        .collect()
}

pub fn natively<T: 'static>(
    path: String,
    parting: Parting,
    work: impl AsyncFnOnce(NativeStore<Disk>) -> Result<T, Fault> + 'static,
) -> T {
    attempt(path, parting, &Alarms::default(), work).unwrap()
}

pub fn attempt<T: 'static>(
    path: String,
    parting: Parting,
    alarms: &Alarms,
    work: impl AsyncFnOnce(NativeStore<Disk>) -> Result<T, Fault> + 'static,
) -> Result<T, Fault> {
    let reactor = Reactor::new(Pace::default(), alarms.clone()).unwrap();
    let disk = Disk::new(reactor.clone()).unwrap();
    let pantry = Pantry::for_the_process(256 << 20);
    let store = NativeStore::open(disk, path, pantry, Sizes::USUAL, WISHES);
    let whole = async move {
        store.opened().await?;
        let result = work(store.clone()).await?;
        match parting {
            Parting::Closed => store.close(Disposal::Keep).await?,
            Parting::Abandoned => {}
        }
        Ok::<T, Fault>(result)
    };
    reactor.block_on(whole).unwrap()
}

pub async fn rows(store: &NativeStore<Disk>, range: &KeyRange) -> Result<Contents, Fault> {
    let rows = store.scan(range, EVERYTHING, Order::Ascending).await?;
    Ok(rows.into_iter().map(|row| (row.key, row.value)).collect())
}

pub fn assert_same(found: &Contents, expected: &Contents, what: &str) {
    let missing = expected.keys().filter(|key| !found.contains_key(*key));
    let surplus = found.keys().filter(|key| !expected.contains_key(*key));
    let (missing, surplus) = (missing.count(), surplus.count());
    assert_eq!((missing, surplus), (0, 0), "{what}: missing and surplus");
    assert!(found == expected, "{what}: other values");
}

pub fn users() -> KeyRange {
    KeyRange::new(Bytes::from_static(b"row/"), Bytes::from_static(b"row0")).unwrap()
}
