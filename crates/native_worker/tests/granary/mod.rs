#![allow(dead_code)]

use std::{
    env::temp_dir,
    fs,
    path::{Path, PathBuf},
};

use crustacean_backup::database::{Dialect, Transaction, transact};
use crustacean_blob::{
    boundary::{Change as BlobChange, Mutation, Window as Span},
    container::{Cipher, Zstd},
    materialize::{File, Granule},
};
use crustacean_cipher::key::{Details, Salt, Seal};
use crustacean_core::{error::ErrorCode, interval::Interval, key::KeyRange, version::Version};
use crustacean_encryption::key::{CheckValue, DomainId, KeyId};
use crustacean_granules::cipher::{CipherKey, CipherKeys, Unlocked};
use crustacean_native_client::{blob_ranges::Verdict, granules::Extent};
use crustacean_native_database::{
    blob_ranges::blobbify_and_wait,
    database::NativeDatabase,
    granules::{Haul, Window, collect},
    transaction::NativeTransaction,
};
use crustacean_native_network::station::Native;
use crustacean_wire::interface::granules::{
    BlobFilePointer, BlobGranuleChunk, GranuleCipherKey, GranuleCipherKeys,
};
use fastrand::Rng;

use crate::{
    diary::{Asked, Fate, Rows},
    load::visit,
    town::{Event, Town, eventually, free_port},
};

#[derive(Clone, Copy, Debug)]
pub enum Sealing {
    Open,
    WholeCluster,
}

impl Sealing {
    pub fn configuration(self) -> &'static str {
        match self {
            Self::Open => "single ssd-redwood-1",
            Self::WholeCluster => "single ssd-redwood-1 encryption_at_rest_mode=cluster_aware",
        }
    }
}

pub fn opened() -> PathBuf {
    let granary = temp_dir().join(format!("crustacean-granary-{}", free_port()));
    fs::create_dir_all(&granary).unwrap();
    fs::canonicalize(granary).unwrap()
}

pub fn is_readable(granary: &Path) -> bool {
    let marker = [b'x'; 60];
    stored(granary).iter().any(|file| {
        let contents = fs::read(file).unwrap();
        contents.windows(marker.len()).any(|part| part == marker)
    })
}

pub fn crop_rows(town: &Town) -> (Rows, Version) {
    let (rows, last) = visit(&town.folder, async |database| {
        transact(&database, async |transaction| {
            let rows = transaction.scan(&crop(), 1_000_000).await?.complete()?;
            Ok((rows, transaction.read_version().await?))
        })
        .await
        .unwrap()
    });
    let rows = rows.into_iter();
    let rows = rows.map(|row| (row.key.to_vec(), row.value.to_vec()));
    (rows.collect(), last)
}

pub fn past(asked: &[Asked], count: usize) -> Vec<Version> {
    let mut chance = Rng::with_seed(3);
    let picked = (0..count).map(|_| asked[chance.usize(..asked.len())].fate);
    let versions = picked.filter_map(|fate| match fate {
        Fate::Confirmed { version } => Some(Version(version)),
        Fate::Doubtful => None,
    });
    versions.collect()
}

pub fn agrees(town: &Town, granary: &Path, asked: &[Asked], version: Version, moment: &str) {
    let found = granules(town, granary, version);
    let expected = replayed(asked, version);
    let mut keys = found.keys().chain(expected.keys());
    let parting = keys.find(|key| found.get(*key) != expected.get(*key));
    if let Some(key) = parting {
        let shown = |rows: &Rows| {
            let value = rows.get(key)?;
            Some(String::from_utf8_lossy(&value[..value.len().min(12)]).into_owned())
        };
        let wrong = found
            .iter()
            .filter(|row| expected.get(row.0) != Some(row.1));
        let chunks = visit(&town.folder, async move |database| {
            hauled(&database, version).await.map(|haul| haul.chunks)
        });
        panic!(
            "version {} differs {moment}: {} rows, not {}, {} of them wrong, first {:?} is {:?}, not {:?}; {chunks:#?}",
            version.0,
            found.len(),
            expected.len(),
            wrong.count(),
            String::from_utf8_lossy(key),
            shown(&found),
            shown(&expected),
        );
    }
}

pub fn granted(town: &Town) {
    let verdict = visit(&town.folder, async |database| {
        blobbify_and_wait(database, None, crop()).await
    });
    assert_eq!(verdict.unwrap(), Verdict::Done);
}

pub fn serves(town: &Town, member: usize, name: &str) -> usize {
    let roles = town.events_of(member, "Role");
    let begun = |role: &&Event| role["As"] == name && role["Transition"] == "Begin";
    roles.iter().filter(begun).count()
}
struct NoCompression;

impl Zstd for NoCompression {
    fn compress(&self, _plain: &[u8]) -> Result<Vec<u8>, ErrorCode> {
        Err(ErrorCode::NOT_IMPLEMENTED)
    }

    fn expand(&self, _packed: &[u8]) -> Result<Vec<u8>, ErrorCode> {
        Err(ErrorCode::NOT_IMPLEMENTED)
    }
}

pub fn crop() -> KeyRange {
    KeyRange::new("crop/".into(), "crop0".into()).unwrap()
}

fn cipher_key(key: &GranuleCipherKey) -> CipherKey {
    CipherKey {
        seal: Seal {
            details: Details {
                domain: DomainId(key.domain),
                key: KeyId(key.id),
                salt: Salt(key.salt),
            },
            check: CheckValue(key.check_value),
        },
        base: key.key.clone(),
    }
}

struct Loaded {
    contents: Vec<u8>,
    version: Version,
    cipher: Option<Unlocked<Native>>,
}

impl Loaded {
    fn read(folder: &Path, pointer: &BlobFilePointer, host: &Native) -> Self {
        let name = String::from_utf8(pointer.name.to_vec()).unwrap();
        let whole = fs::read(folder.join(name)).unwrap();
        let (offset, length) = (pointer.offset as usize, pointer.length as usize);
        let unlock = |keys: &GranuleCipherKeys| {
            let keys = CipherKeys {
                text: cipher_key(&keys.text),
                header: cipher_key(&keys.header),
                vector: keys.initialization_vector.clone(),
            };
            keys.unlocked(host).unwrap()
        };
        Self {
            contents: whole[offset..offset + length].to_vec(),
            version: pointer.version,
            cipher: pointer.cipher_keys.as_ref().map(unlock),
        }
    }

    fn file(&self) -> File<'_> {
        File {
            version: self.version,
            bytes: &self.contents,
            cipher: self.cipher.as_ref().map(|cipher| cipher as &dyn Cipher),
        }
    }
}

fn assembled(folder: &Path, chunk: &BlobGranuleChunk, version: Version, host: &Native) -> Rows {
    let load = |pointer: &BlobFilePointer| Loaded::read(folder, pointer, host);
    let snapshot = chunk.snapshot_file.as_ref().map(load);
    let deltas: Vec<Loaded> = chunk.delta_files.iter().map(load).collect();
    let recent = chunk.new_deltas.mutations.iter().flat_map(|group| {
        let mutations = group.mutations.iter();
        mutations.map(|mutation| (group.version, mutation.expanded()))
    });
    let recent: Vec<_> = recent.filter(|(at, _)| *at <= version).collect();
    let recent = recent.iter().map(|(at, mutation)| Mutation {
        version: *at,
        change: match mutation.kind {
            0 => BlobChange::Set {
                key: &mutation.first,
                value: &mutation.second,
            },
            _ => BlobChange::clear(Interval::new(&mutation.first, &mutation.second).unwrap()),
        },
    });
    let window = Span {
        since: Version(0),
        until: version,
    };
    let files = deltas.iter().map(Loaded::file).collect();
    let snapshot = snapshot.as_ref().map(Loaded::file);
    let granule = Granule::new(window, snapshot, files, recent.collect()).unwrap();
    let range = Interval::new(chunk.range.begin(), chunk.range.end()).unwrap();
    let layers = granule.open(range, &NoCompression).unwrap();
    let found = layers.materialize().unwrap();
    let rows = found.merged.rows.iter();
    rows.map(|row| (row.key.to_vec(), row.value.to_vec()))
        .filter(|(key, _)| key.starts_with(b"crop/"))
        .collect()
}

pub async fn hauled(database: &NativeDatabase, version: Version) -> Option<Haul> {
    let transaction = NativeTransaction::begin(database, Dialect::Native);
    let window = Window {
        begin: Version(0),
        end: Some(version),
    };
    let haul = collect(transaction.attempt(), crop(), window, Extent::Everything);
    haul.await.ok()
}

pub fn granules(town: &Town, granary: &Path, version: Version) -> Rows {
    let folder = granary.to_owned();
    eventually(90, "the granules", || {
        let folder = folder.clone();
        visit(&town.folder, async move |database| {
            let haul = hauled(&database, version).await?;
            let chunks = haul.chunks.iter();
            let rows = chunks.flat_map(|chunk| assembled(&folder, chunk, version, database.host()));
            Some(rows.collect())
        })
    })
}

pub fn replayed(asked: &[Asked], until: Version) -> Rows {
    let known = asked.iter().take_while(|asked| match asked.fate {
        Fate::Confirmed { version } => version <= until.0,
        Fate::Doubtful => false,
    });
    known.fold(Rows::new(), |mut rows, asked| {
        asked.change.replay(&mut rows);
        rows
    })
}

pub fn stored(granary: &Path) -> Vec<PathBuf> {
    let entries = fs::read_dir(granary).into_iter().flatten().flatten();
    let paths = entries.map(|entry| entry.path());
    paths
        .flat_map(|path| match path.is_dir() {
            true => stored(&path),
            false => vec![path],
        })
        .collect()
}
