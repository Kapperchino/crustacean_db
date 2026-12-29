use std::{collections::BTreeMap, env, fs, path::PathBuf, process};

use bytes::Bytes;
use crustacean_core::key::KeyRange;
use crustacean_native_files::disk::Disk;
use crustacean_native_redwood::store::{NativeStore, Pantry, Sizes};
use crustacean_reactor::{
    journal::Silence,
    reactor::{Pace, Reactor},
};
use crustacean_redwood_pager::pager::Disposal;
use crustacean_redwood_tree::foundation::{Authentication, Mode, Wishes, World};
use crustacean_runtime::fault::Fault;
use crustacean_storage::table::{Limits, Order};

const WISHES: Wishes = Wishes {
    mode: Some(Mode::Disabled),
    encoding: None,
    authentication: Authentication::Absent,
    world: World::Real,
};
const EVERYTHING: Limits = Limits {
    rows: usize::MAX >> 1,
    bytes: i64::MAX >> 1,
};

type Contents = BTreeMap<Bytes, Bytes>;

struct Folder(PathBuf);

impl Folder {
    fn new(name: &str) -> Self {
        let path = env::temp_dir().join(format!("crustacean-redwood-{}-{name}", process::id()));
        fs::create_dir_all(&path).unwrap();
        Self(path)
    }

    fn store(&self) -> String {
        self.0.join("store.redwood-v1").to_str().unwrap().to_owned()
    }
}

impl Drop for Folder {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.0).unwrap_or_default();
    }
}

fn session<T: 'static, F: Future<Output = Result<T, Fault>> + 'static>(
    path: String,
    work: impl FnOnce(NativeStore<Disk>) -> F,
) -> Result<T, Fault> {
    let reactor = Reactor::new(Pace::default(), Silence).unwrap();
    let disk = Disk::new(reactor.clone()).unwrap();
    let pantry = Pantry::for_the_process(64 << 20);
    let store = NativeStore::open(disk, path, pantry, Sizes::USUAL, WISHES);
    let working = work(store.clone());
    let whole = async move {
        store.opened().await?;
        let result = working.await?;
        store.close(Disposal::Keep).await?;
        Ok(result)
    };
    reactor.block_on(whole).unwrap()
}

fn key(number: u32) -> Bytes {
    Bytes::from(format!(
        "key/{:08}",
        number.wrapping_mul(2_654_435_761) % 100_000
    ))
}

fn value(number: u32, round: u32) -> Bytes {
    let length = match number % 97 {
        0 => 30_000,
        _ => 20 + number as usize % 300,
    };
    Bytes::from(vec![(number + round) as u8; length])
}

async fn read_all(store: &NativeStore<Disk>) -> Result<Contents, Fault> {
    let rows = store.scan(&KeyRange::everything(), EVERYTHING, Order::Ascending);
    let rows = rows.await?.into_iter();
    Ok(rows.map(|row| (row.key, row.value)).collect())
}

#[test]
fn a_store_keeps_its_rows_over_restarts() {
    let folder = Folder::new("restarts");
    let mut expected = Contents::new();
    for round in 0..4 {
        let mut contents = expected.clone();
        expected = session(folder.store(), |store| async move {
            assert!(read_all(&store).await? == contents, "round {round}");
            for batch in 0..20 {
                for number in (0..200).map(|place| round * 4_000 + batch * 200 + place) {
                    let (key, value) = (key(number), value(number, round));
                    store.set(&key, &value);
                    contents.insert(key, value);
                }
                let begin = key(batch * 31 + round * 7);
                let end = Bytes::from([&begin[..], b"~"].concat());
                store.clear(&KeyRange::new(begin.clone(), end.clone()).unwrap());
                contents.retain(|key, _| *key < begin || *key >= end);
                store.commit().await?;
            }
            for (key, value) in contents.iter().step_by(50) {
                assert_eq!(store.read(key).await?.as_ref(), Some(value));
            }
            assert!(read_all(&store).await? == contents);
            Ok(contents)
        })
        .unwrap();
        assert!(expected.len() > 1000);
    }
}
