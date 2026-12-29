use crustacean_granules::worker::shortlist::Shortlist;

fn drained(weights: &[f64], most: usize) -> Vec<f64> {
    let mut shortlist = Shortlist::new(most);
    weights
        .iter()
        .for_each(|weight| shortlist.offer(*weight, *weight));
    std::iter::from_fn(|| shortlist.pop()).collect()
}

#[test]
fn the_newest_different_weight_rises_to_the_top() {
    assert_eq!(drained(&[1.5, 3.0], 2), [3.0, 1.5]);
    assert_eq!(drained(&[3.0, 1.5], 2), [1.5, 3.0]);
}

#[test]
fn a_full_list_only_takes_what_outweighs_its_top() {
    assert_eq!(drained(&[3.0, 1.5, 1.2], 2), [1.5, 3.0]);
    assert_eq!(drained(&[3.0, 1.5, 2.0], 2), [2.0, 3.0]);
    assert_eq!(drained(&[1.5, 3.0, 2.0], 2), [3.0, 1.5]);
}

#[test]
fn nothing_is_lost_while_there_is_room() {
    let weights = [4.0, 1.5, 2.5, 2.5, 9.0, 7.0];
    let mut left = drained(&weights, 6);
    left.sort_by(f64::total_cmp);
    assert_eq!(left, [1.5, 2.5, 2.5, 4.0, 7.0, 9.0]);
    assert!(drained(&[], 3).is_empty());
}
