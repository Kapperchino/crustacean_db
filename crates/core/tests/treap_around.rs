use bytes::Bytes;
use crustacean_core::{key::successor, treap::Treap};

#[test]
fn a_key_is_found_with_its_number_and_its_neighbour() {
    let keys: Vec<Bytes> = (0..300)
        .map(|number| Bytes::from(format!("{:04}", number * 7 % 900)))
        .collect();
    let tree = keys
        .iter()
        .fold(Treap::<usize, ()>::default(), |tree, key| {
            tree.insert(key.clone(), key.len())
        });
    let sought = (0..950).map(|number| Bytes::from(format!("{number:04}")));
    sought.for_each(|key| {
        let rank = tree.rank(&successor(&key));
        let around = tree.around(&key);
        assert_eq!(around.map(|found| found.index), rank.checked_sub(1));
        let expected = rank.checked_sub(1).and_then(|index| tree.nth(index));
        assert_eq!(around.map(|found| found.entry), expected);
        let next = around.and_then(|found| found.next);
        assert_eq!(next, around.and_then(|_| tree.nth(rank)));
    });
}
