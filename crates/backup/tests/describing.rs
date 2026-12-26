mod bench;

use std::collections::BTreeMap;

use bytes::Bytes;
use crustacean_backup::{
    actor::Actor,
    database::{Database, Dialect, Isolation},
    file::{describing::last_restorable, records::last_restorable_of},
};
use crustacean_core::version::Version;

use bench::{Bench, Dice, store::Store};

#[test]
fn the_last_restorable_version_is_eight_plain_bytes() {
    let bench = Bench::new(&Dice::seeded(5));
    let store = Store::new(&bench).calm();
    let tag = Bytes::from("nightly");
    let stored = Bytes::from_static(&[0xb1, 0x7f, 0x39, 5, 0, 0, 0, 0]);
    store.fill(&BTreeMap::from([(last_restorable_of(tag.clone()), stored)]));
    let transaction = store.begin(Dialect::ReadsItsWrites);
    let [known, unknown] = [tag, Bytes::from("weekly")].map(|tag| {
        let transaction = transaction.clone();
        let reading =
            Actor::launch(
                async move { last_restorable(&transaction, &tag, Isolation::Snapshot).await },
            );
        bench.finish(&reading)
    });
    assert_eq!(known, Ok(Some(Version(87_654_321))));
    assert_eq!(unknown, Ok(None));
}
