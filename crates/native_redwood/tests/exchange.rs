mod town;

use std::thread;

use crustacean_core::key::KeyRange;

use town::{
    Change, Contents, DURABLE_AFTER, Dice, Parting, Town, assert_same, changes, natively, rows,
    users,
};

fn exchange(seed: u64, parting: Parting) {
    let mut dice = Dice(seed);
    let mut town = Town::found();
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
    exchange(0x9e37_79b9, Parting::Closed);
}

#[test]
#[ignore = "needs an original fdbserver and fdbcli"]
fn an_original_opens_what_a_native_store_left_behind() {
    exchange(0x7f4a_7c15, Parting::Abandoned);
}
