mod town;

use std::{
    collections::BTreeSet,
    fs,
    path::{Path, PathBuf},
    thread,
    time::Duration,
};

use crustacean_core::key::KeyRange;
use crustacean_runtime::fault::Fault;
use town::{Alarms, DURABLE_AFTER, Dice, Parting, Town, attempt, changes, rows};

const PAGE: usize = 8192;
const HEADER_BYTES: usize = 51;
const BACKUP_HEADER: usize = 4096;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Damage {
    Payload,
    Header,
    Zeroed,
    Misplaced,
    FirstHeader,
    BothHeaders,
    CutShort,
}

impl Damage {
    const ALL: [Self; 7] = [
        Self::Payload,
        Self::Header,
        Self::Zeroed,
        Self::Misplaced,
        Self::FirstHeader,
        Self::BothHeaders,
        Self::CutShort,
    ];

    fn inflict(self, bytes: &mut Vec<u8>, page: usize) {
        let start = page * PAGE;
        match self {
            Self::Payload => bytes[start + 3_000] ^= 0x10,
            Self::Header => bytes[start + 30] ^= 0x10,
            Self::Zeroed => bytes[start..start + PAGE].fill(0),
            Self::Misplaced => {
                let mut others = (page + 1..bytes.len() / PAGE).map(|other| other * PAGE);
                let other = others.find(|other| bytes[*other] == 1).unwrap();
                bytes.copy_within(other..other + PAGE, start);
            }
            Self::FirstHeader => bytes[HEADER_BYTES + 20] ^= 0x10,
            Self::BothHeaders => {
                bytes[HEADER_BYTES + 20] ^= 0x10;
                bytes[BACKUP_HEADER + HEADER_BYTES + 20] ^= 0x10;
            }
            Self::CutShort => bytes.truncate(start),
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
struct Complaint {
    kind: String,
    error: String,
}

fn everything_natively(path: String) -> (Result<usize, Fault>, BTreeSet<Complaint>) {
    let alarms = Alarms::default();
    let read = attempt(path, Parting::Abandoned, &alarms, async |store| {
        Ok(rows(&store, &KeyRange::everything()).await?.len())
    });
    let events = alarms.0.take();
    let complaints = events.iter().map(|event| {
        let printed = format!("{event:?}");
        let kind = event.kind.to_string_lossy().into_owned();
        let code = printed.split("ErrorCode(").nth(1).unwrap_or("");
        let error = code.split(')').next().unwrap_or("").to_owned();
        Complaint { kind, error }
    });
    let complaints = complaints.collect();
    (read, complaints)
}

fn field(line: &str, name: &str) -> String {
    let marked = format!(" {name}=\"");
    let found = line.split(&marked).nth(1);
    let value = found.and_then(|rest| rest.split('"').next());
    value.unwrap_or("").to_owned()
}

fn complaints_of_original(town: &Town) -> BTreeSet<Complaint> {
    let files = fs::read_dir(&town.folder).unwrap().flatten();
    let traces = files.map(|file| file.path()).filter(|path| {
        let name = path.file_name().unwrap().to_string_lossy();
        name.starts_with("trace.")
    });
    let texts = traces.map(|path| fs::read(path).unwrap());
    texts
        .flat_map(|text| {
            let text = String::from_utf8_lossy(&text).into_owned();
            let lines = text.lines().filter(|line| {
                let severity = field(line, "Severity");
                line.contains("Redwood") && matches!(severity.as_str(), "20" | "30" | "40")
            });
            let complaints = lines.map(|line| Complaint {
                kind: field(line, "Type"),
                error: field(line, "ErrorCode"),
            });
            complaints.collect::<Vec<_>>()
        })
        .collect()
}

fn forget_events(town: &Town) {
    let files = fs::read_dir(&town.folder).unwrap().flatten();
    files
        .map(|file| file.path())
        .filter(|path| {
            path.file_name()
                .unwrap()
                .to_string_lossy()
                .starts_with("trace.")
        })
        .for_each(|path| fs::remove_file(path).unwrap());
}

fn vital_page(file: &str, bytes: &[u8]) -> usize {
    let scratch = format!("{file}.probe.redwood-v1");
    let mut candidates = (100..bytes.len() / PAGE).filter(|page| {
        let page = &bytes[page * PAGE..][..PAGE];
        let holds_rows = page.windows(3).filter(|part| part == b"row").count() > 0;
        page[4] == 2 && page[5] == 1 && holds_rows
    });
    let vital = candidates.find(|page| {
        let mut probed = bytes.to_vec();
        Damage::Payload.inflict(&mut probed, *page);
        fs::write(&scratch, &probed).unwrap();
        everything_natively(scratch.clone()).0.is_err()
    });
    fs::remove_file(&scratch).unwrap();
    vital.expect("a page is in use")
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn damaged_files_are_judged_like_the_original_judges_them() {
    let mut dice = Dice(0x51_7cc1);
    let mut town = Town::found();
    town.write(changes(&mut dice, 8_000));
    thread::sleep(DURABLE_AFTER);
    town.kill();
    let [file]: [String; 1] = town.stores("storage-").try_into().unwrap();
    let sound = fs::read(&file).unwrap();
    let page = vital_page(&file, &sound);
    let folder = Path::new(&file).parent().unwrap().to_owned();
    let spare = town.folder.join("spare");
    copy_folder(&folder, &spare);
    let verdicts = Damage::ALL.map(|damage| {
        let mut bytes = sound.clone();
        damage.inflict(&mut bytes, page);
        fs::write(&file, &bytes).unwrap();
        let (read, ours) = everything_natively(file.clone());
        fs::write(&file, &bytes).unwrap();
        forget_events(&town);
        town.start();
        let served = town.console_within(12, "getrangekeys row/ row0 100000");
        thread::sleep(Duration::from_secs(2));
        town.kill();
        let theirs = complaints_of_original(&town);
        let is_served = served.lines().filter(|line| line.contains("row/")).count() > 1_000;
        copy_folder(&spare, &folder);
        println!(
            "{damage:?}\n  original: served {is_served}, {theirs:?}\n  native: {read:?}, {ours:?}"
        );
        (damage, is_served, theirs, read, ours)
    });
    verdicts
        .iter()
        .for_each(|(damage, is_served, theirs, read, ours)| {
            assert_eq!(*is_served, read.is_ok(), "{damage:?}");
            assert_eq!(*is_served, *damage == Damage::FirstHeader, "{damage:?}");
            let codes = |complaints: &BTreeSet<Complaint>| -> BTreeSet<String> {
                complaints.iter().map(|one| one.error.clone()).collect()
            };
            assert_eq!(codes(theirs), codes(ours), "{damage:?}");
        });
}

fn files(folder: &Path) -> Vec<PathBuf> {
    let entries = fs::read_dir(folder).unwrap().flatten();
    let paths = entries.map(|entry| entry.path());
    paths.filter(|path| path.is_file()).collect()
}

fn copy_folder(from: &Path, to: &Path) {
    fs::create_dir_all(to).unwrap();
    files(to)
        .into_iter()
        .for_each(|stale| fs::remove_file(stale).unwrap());
    files(from).into_iter().for_each(|file| {
        fs::copy(&file, to.join(file.file_name().unwrap())).unwrap();
    });
}
