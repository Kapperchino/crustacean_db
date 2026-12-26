use std::{cell::RefCell, collections::BTreeMap, fs};

use bytes::Bytes;
use crustacean_core::error::ErrorCode;
use crustacean_encryption::json::{Json, Spelling};
use crustacean_management::change::{Caution, Outcome, change_to};
use crustacean_runtime::{
    event::{Event, Reporter, Severity},
    fault::Fault,
    host::Host,
};
use crustacean_status::schema::{self, Kind, Member, Witness, inspect};

use crate::desk::{Desk, Place, Verdict};

const LARGEST: u64 = 100_000;
const IGNORED: [&[u8]; 2] = [b"tss_storage_engine", b"perpetual_storage_wiggle_locality"];
const DIRECT: [&[u8]; 6] = [
    b"storage_migration_type",
    b"tenant_mode",
    b"encryption_at_rest_mode",
    b"storage_engine",
    b"log_engine",
    b"perpetual_storage_wiggle_engine",
];
const UNKNOWN_SETTING: Fault = Fault::genuine(ErrorCode::INVALID_CONFIG_DB_KEY);
const UNCHECKED_FILE: &str =
    "Type `fileconfigure FORCE <FILENAME>' to configure without this check\n";
const UNCHECKED_TOKENS: &str =
    "Type `fileconfigure FORCE <TOKEN...>' to configure without this check\n";

#[derive(Clone, Debug, PartialEq)]
struct Document(Json);

impl Document {
    fn read(contents: &[u8]) -> Option<Self> {
        Json::read(contents, Spelling::Bytes).ok().map(Self)
    }

    fn fields(&self) -> BTreeMap<&[u8], &Json> {
        match &self.0 {
            Json::Object(members) => members
                .iter()
                .map(|member| (&member.name[..], &member.value))
                .collect(),
            _ => BTreeMap::new(),
        }
    }

    fn modes(&self) -> Result<Vec<u8>, Fault> {
        let fields = self.fields();
        let engine = match fields.contains_key(&b"log_engine"[..]) {
            true => &b""[..],
            false => b" log_engine=ssd-2",
        };
        let modes = fields
            .iter()
            .filter(|(name, _)| !IGNORED.contains(name))
            .map(|(name, value)| Ok([b" ", &mode(name, value)?[..]].concat()));
        let modes = modes.collect::<Result<Vec<_>, Fault>>()?;
        Ok([&modes.concat()[..], engine].concat())
    }
}

fn mode(name: &[u8], value: &Json) -> Result<Vec<u8>, Fault> {
    match value {
        Json::Integer(number) => {
            Ok([name, b":=", (*number as i32).to_string().as_bytes()].concat())
        }
        Json::Text(text) if DIRECT.contains(&name) => Ok([name, b"=", text].concat()),
        Json::Text(text) => Ok(text.clone()),
        Json::Array(_) => Ok([name, b"=", &value.spelled(Spelling::Bytes)].concat()),
        Json::Null | Json::Boolean(_) | Json::Real(_) | Json::Object(_) => Err(UNKNOWN_SETTING),
    }
}

impl schema::Json for Document {
    fn kind(&self) -> Kind {
        match self.0 {
            Json::Null => Kind::Null,
            Json::Boolean(_) => Kind::Truth,
            Json::Integer(_) => Kind::Integer,
            Json::Real(_) => Kind::Real,
            Json::Text(_) => Kind::Text,
            Json::Array(_) => Kind::Array,
            Json::Object(_) => Kind::Object,
        }
    }

    fn members(&self) -> Vec<Member<Self>> {
        let fields = self.fields().into_iter();
        fields
            .map(|(name, value)| Member {
                name: Bytes::copy_from_slice(name),
                value: Self(value.clone()),
            })
            .collect()
    }

    fn member(&self, name: &[u8]) -> Option<Self> {
        self.fields().get(name).map(|value| Self((*value).clone()))
    }

    fn items(&self) -> Result<Vec<Self>, Fault> {
        let items = self.0.as_array();
        items
            .map(|items| items.iter().cloned().map(Self).collect())
            .ok_or(Fault::genuine(ErrorCode::UNKNOWN_ERROR))
    }

    fn text(&self) -> Result<Bytes, Fault> {
        let text = self.0.as_text().map(Bytes::copy_from_slice);
        text.ok_or(Fault::genuine(ErrorCode::UNKNOWN_ERROR))
    }

    fn equals(&self, other: &Self) -> bool {
        self == other
    }

    fn written(&self) -> Bytes {
        self.0.spelled(Spelling::Bytes).into()
    }
}

struct Complaints<'a, D: Desk> {
    desk: &'a D,
    text: RefCell<Vec<u8>>,
}

impl<D: Desk> Witness for Complaints<'_, D> {
    fn cover(&self, _path: &[u8]) {}

    fn complain(&self, text: &[u8]) {
        self.text.borrow_mut().extend_from_slice(text);
    }

    fn report(&self, event: Event) {
        self.desk.host().report(event);
    }
}

pub fn load(host: &impl Host, path: &[u8]) -> Result<Vec<u8>, Fault> {
    let name = String::from_utf8_lossy(path);
    let refuse = |kind, code| {
        let event = Event::info(kind).by(Reporter::Nobody);
        host.report(event.detail(c"Filename", path));
        Err(Fault::genuine(code))
    };
    match fs::metadata(&*name).map(|file| file.len()) {
        Err(_) => refuse(c"ReadFileBytes_FileNotFound", ErrorCode::FILE_NOT_FOUND),
        Ok(size) if size > LARGEST => {
            refuse(c"ReadFileBytes_FileTooLarge", ErrorCode::FILE_TOO_LARGE)
        }
        Ok(_) => fs::read(&*name).map_err(|_| Fault::genuine(ErrorCode::IO_ERROR)),
    }
}

fn objections<D: Desk>(desk: &D, document: &Document) -> Result<Option<Vec<u8>>, Fault> {
    let schema = Document::read(&desk.schema()?)
        .ok_or_else(|| Fault::violated("the configuration schema is JSON"))?;
    let complaints = Complaints {
        desk,
        text: RefCell::default(),
    };
    let verdict = inspect(&complaints, Severity::Error, &schema, document, b"", b"")?;
    Ok(match verdict {
        schema::Verdict::Permitted => None,
        schema::Verdict::Refused => Some(complaints.text.into_inner()),
    })
}

fn report<D: Desk>(desk: &D, outcome: Outcome) -> Result<Verdict, Fault> {
    let refuse = |complaint: &str| {
        desk.warn(complaint);
        Ok(Verdict::Failed)
    };
    let hinder = |complaint: &str, advice: &str| {
        desk.warn(complaint);
        desk.tell(advice);
        Ok(Verdict::Failed)
    };
    let succeed = |news: &str| {
        desk.tell(news);
        Ok(Verdict::Done)
    };
    match outcome {
        Outcome::NothingAsked => refuse("ERROR: No options provided\n"),
        Outcome::Conflicting => refuse("ERROR: Conflicting options\n"),
        Outcome::Unknown => refuse("ERROR: Unknown option\n"),
        Outcome::Incomplete => refuse(
            "ERROR: Must specify both a replication level and a storage engine when creating a \
             new database\n",
        ),
        Outcome::Invalid => refuse("ERROR: These changes would make the configuration invalid\n"),
        Outcome::AlreadyCreated => {
            refuse("ERROR: Database already exists! To change configuration, don't say `new'\n")
        }
        Outcome::Created => succeed("Database created\n"),
        Outcome::Unavailable => hinder("ERROR: The database is unavailable\n", UNCHECKED_FILE),
        Outcome::StorageElsewhere => hinder(
            "ERROR: All storage servers must be in one of the known regions\n",
            UNCHECKED_FILE,
        ),
        Outcome::RegionNotReplicated => hinder(
            "ERROR: When usable_regions > 1, All regions with priority >= 0 must be fully \
             replicated before changing the configuration\n",
            UNCHECKED_FILE,
        ),
        Outcome::SeveralActiveRegions => hinder(
            "ERROR: When changing usable_regions, only one region can have priority >= 0\n",
            UNCHECKED_FILE,
        ),
        Outcome::RegionsChanged => hinder(
            "ERROR: The region configuration cannot be changed while simultaneously changing \
             usable_regions\n",
            UNCHECKED_FILE,
        ),
        Outcome::TooFewWorkers => hinder(
            "ERROR: Not enough processes exist to support the specified configuration\n",
            UNCHECKED_FILE,
        ),
        Outcome::RegionsMismatched => hinder(
            "ERROR: `three_datacenter' replication is incompatible with region configuration\n",
            UNCHECKED_TOKENS,
        ),
        Outcome::DatacenterMissing => hinder(
            "ERROR: `No storage servers in one of the specified regions\n",
            UNCHECKED_TOKENS,
        ),
        Outcome::Changed => succeed("Configuration changed\n"),
        Outcome::MigrationDisabled
        | Outcome::LockedNotNew
        | Outcome::ChangedWithoutWiggle
        | Outcome::ChangedToExperimental
        | Outcome::CreatedExperimental
        | Outcome::Registered
        | Outcome::EncryptionAlreadySet => Err(Fault::violated("a file asks for no such outcome")),
    }
}

async fn configure<D: Desk>(
    desk: &D,
    document: &Document,
    prefix: &[u8],
    caution: Caution,
) -> Result<Verdict, Fault> {
    match document.modes() {
        Err(fault) => {
            desk.tell(&format!("ERROR: {}", desk.reason(fault)));
            Ok(Verdict::Misused)
        }
        Ok(modes) => {
            let modes = [prefix, &modes].concat();
            let event = Event::info(c"ChangeConfig").by(Reporter::Nobody);
            desk.host().report(event.detail(c"Mode", &modes[..]));
            let transaction = desk.begin(Place::Cluster);
            let modes = modes.split(|byte| *byte == b' ');
            let outcome = change_to(desk.host(), &transaction, modes, caution).await?;
            report(desk, outcome)
        }
    }
}

async fn apply<D: Desk>(
    desk: &D,
    path: &[u8],
    prefix: &[u8],
    caution: Caution,
) -> Result<Verdict, Fault> {
    match Document::read(&load(desk.host(), path)?) {
        None => {
            desk.warn("ERROR: Invalid JSON\n");
            Ok(Verdict::Failed)
        }
        Some(document @ Document(Json::Object(_))) => match objections(desk, &document)? {
            Some(objections) => {
                desk.say(&objections);
                Ok(Verdict::Failed)
            }
            None => configure(desk, &document, prefix, caution).await,
        },
        Some(_) => {
            desk.warn("ERROR: Configuration file must contain a JSON object\n");
            Ok(Verdict::Failed)
        }
    }
}

pub async fn run<D: Desk>(desk: &D, words: &[Bytes]) -> Result<Verdict, Fault> {
    let path = &words[words.len() - 1];
    match &words[1..] {
        [new] | [new, _] if new == "new" => apply(desk, path, b"new", Caution::Checked).await,
        [force] | [force, _] if force == "FORCE" => apply(desk, path, b"", Caution::Forced).await,
        [_] => apply(desk, path, b"", Caution::Checked).await,
        _ => Ok(Verdict::Misused),
    }
}
