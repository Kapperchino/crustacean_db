use crustacean_storage_server::shard_merging::{Plot, Tenure, estates};

const fn plot(tenure: Tenure, shard: u64) -> Plot {
    Plot {
        tenure,
        shard,
        desired: 0,
    }
}

const READABLE: Plot = plot(Tenure::Readable, 0);
const UNASSIGNED: Plot = plot(Tenure::Unassigned, 0);
const UNSETTLED: Plot = plot(Tenure::Unsettled, 0);

fn merged(plots: &[Plot]) -> Vec<(usize, usize)> {
    estates(plots)
        .map(|estate| (estate.start, estate.end))
        .collect()
}

#[test]
fn neighbours_of_one_kind_are_merged() {
    assert_eq!(
        merged(&[READABLE, READABLE, READABLE, UNASSIGNED, UNASSIGNED]),
        [(0, 3), (3, 5)]
    );
    assert_eq!(merged(&[READABLE, UNASSIGNED, READABLE]), []);
    assert_eq!(merged(&[]), []);
}

#[test]
fn unsettled_shards_stay_apart() {
    assert_eq!(
        merged(&[UNSETTLED, UNSETTLED, READABLE, READABLE, UNSETTLED]),
        [(2, 4)]
    );
}

#[test]
fn physical_shards_merge_only_with_equal_identities() {
    let moved = Plot {
        desired: 9,
        ..plot(Tenure::Readable, 7)
    };
    let shard = plot(Tenure::Readable, 7);
    assert_eq!(
        merged(&[shard, shard, moved, moved, READABLE]),
        [(0, 2), (2, 4)]
    );
}
