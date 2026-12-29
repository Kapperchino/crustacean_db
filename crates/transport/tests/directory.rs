use crustacean_runtime::priority::Priority;
use crustacean_transport::directory::{Directory, Stream};
use crustacean_wire::uid::Uid;

const FIRST: usize = 3;

fn stream(receiver: u32) -> Stream<u32> {
    Stream {
        receiver,
        priority: Priority::DEFAULT_ENDPOINT,
    }
}

fn token(first: u64) -> Uid {
    Uid {
        first,
        second: 0xabcd_0000_0000 | 0xffff,
    }
}

fn place(token: Uid) -> u32 {
    token.second as u32
}

#[test]
fn hands_out_the_lowest_place_first_and_the_last_freed_one_next() {
    let mut directory = Directory::new(FIRST);
    let placed: Vec<Uid> = (0..4)
        .map(|receiver| directory.insert(token(10 + u64::from(receiver)), stream(receiver)))
        .collect();
    assert_eq!(
        placed.iter().map(|token| place(*token)).collect::<Vec<_>>(),
        [3, 4, 5, 6]
    );
    directory.remove(placed[1], 1);
    directory.remove(placed[0], 0);
    assert_eq!(directory.find(placed[0]), None);
    assert_eq!(directory.priority(placed[0]), None);
    assert_eq!(place(directory.insert(token(20), stream(20))), 3);
    assert_eq!(place(directory.insert(token(21), stream(21))), 4);
    assert_eq!(place(directory.insert(token(22), stream(22))), 7);
}

#[test]
fn finds_only_the_exact_token_and_forgets_only_its_owner() {
    let mut directory = Directory::new(FIRST);
    let placed = directory.insert(token(10), stream(1));
    assert_eq!(directory.find(placed), Some(1));
    assert_eq!(directory.priority(placed), Some(Priority::DEFAULT_ENDPOINT));
    assert_eq!(
        directory.find(Uid {
            first: 11,
            ..placed
        }),
        None
    );
    assert_eq!(
        directory.find(Uid {
            second: placed.second ^ (1 << 40),
            ..placed
        }),
        None
    );
    directory.remove(placed, 2);
    assert_eq!(directory.find(placed), Some(1));
}

#[test]
fn keeps_a_well_known_place_after_its_receiver_left() {
    let mut directory = Directory::new(FIRST);
    let known = Uid::well_known(1);
    directory.reserve(known, stream(1)).unwrap();
    assert!(directory.reserve(known, stream(2)).is_err());
    assert_eq!(directory.find(known), Some(1));
    assert!(directory.is_unannounced(Uid::well_known(2)));
    directory.remove(known, 1);
    assert_eq!(directory.find(known), None);
    assert_eq!(directory.priority(known), Some(Priority::DEFAULT_ENDPOINT));
    directory.reserve(known, stream(2)).unwrap();
}

#[test]
fn places_related_streams_next_to_each_other() {
    let mut directory = Directory::new(FIRST);
    let single: Vec<Uid> = (0..6)
        .map(|receiver| directory.insert(token(10 + u64::from(receiver)), stream(receiver)))
        .collect();
    for index in [1, 3, 4] {
        directory.remove(single[index], index as u32);
    }
    let placed = directory.insert_adjacent(token(0x100), &[stream(50), stream(51)]);
    assert_eq!([placed[0], placed[1]].map(place), [6, 7]);
    assert_eq!(placed[1].first, 0x1_0000_0101);
    assert_eq!(directory.find(placed[1]), Some(51));
    let after = directory.insert(token(0x200), stream(60));
    assert_eq!(place(after), 127);
}

#[test]
fn grows_at_the_end_when_no_gap_is_wide_enough() {
    let mut directory = Directory::new(FIRST);
    let placed = directory.insert_adjacent(token(0x100), &[stream(1), stream(2), stream(3)]);
    assert_eq!([placed[0], placed[1], placed[2]].map(place), [3, 4, 5]);
    directory.remove(placed[2], 3);
    let wider = directory.insert_adjacent(token(0x300), &[stream(4), stream(5)]);
    assert_eq!([wider[0], wider[1]].map(place), [5, 6]);
    assert_eq!(directory.find(placed[1]), Some(2));
}
