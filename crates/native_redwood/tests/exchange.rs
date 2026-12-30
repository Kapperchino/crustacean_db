mod town;

use std::thread;

use crustacean_core::key::KeyRange;
use crustacean_native_redwood::store::Sizes;

use town::{
    Change, Contents, DURABLE_AFTER, Dice, Parting, Town, assert_same, changes, natively,
    page_size_of, rows, users,
};

fn exchange(seed: u64, parting: Parting, page_size: usize) {
    let mut dice = Dice(seed);
    let mut town = Town::found_with_pages(page_size);
    let mut expected = Contents::new();
    for round in 0..3 {
        let written = changes(&mut dice, 6_000);
        written
            .iter()
            .for_each(|change| change.apply(&mut expected));
        town.write(written);
        thread::sleep(DURABLE_AFTER);
        town.kill();

        let logs = town.stores("log2-");
        assert!(!logs.is_empty());
        logs.into_iter().for_each(|log| {
            let read = natively(log, parting, async |store| {
                rows(&store, &KeyRange::everything()).await
            });
            assert!(!read.is_empty());
        });

        let [file]: [String; 1] = town.stores("storage-").try_into().unwrap();
        assert_eq!(page_size_of(&file) as usize, page_size);
        town.page_size = Sizes::USUAL.page;
        let own = changes(&mut dice, 6_000);
        let mut contents = expected.clone();
        expected = natively(file.clone(), parting, async move |store| {
            let found = rows(&store, &users()).await?;
            assert_same(&found, &contents, &format!("round {round}, written there"));
            for batch in own.chunks(500) {
                batch.iter().for_each(|change| {
                    change.apply(&mut contents);
                    match change {
                        Change::Set(key, value) => store.set(key, value),
                        Change::Clear(range) => store.clear(range),
                    }
                });
                store.commit().await?;
            }
            Ok(contents)
        });

        town.start();
        assert_same(
            &town.read(),
            &expected,
            &format!("round {round}, written here"),
        );
    }
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn an_original_and_a_native_store_take_turns_on_one_file() {
    exchange(0x9e37_79b9, Parting::Closed, Sizes::USUAL.page);
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn an_original_opens_what_a_native_store_left_behind() {
    exchange(0x7f4a_7c15, Parting::Abandoned, Sizes::USUAL.page);
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn both_take_turns_on_a_file_with_small_pages() {
    exchange(0x51af_d7ed, Parting::Abandoned, 4096);
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn both_take_turns_on_a_file_with_large_pages() {
    exchange(0x2545_f491, Parting::Abandoned, 32_768);
}
