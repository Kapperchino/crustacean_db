use crustacean_storage_server::feed::{Audience, Clip};

fn key(index: usize) -> String {
    format!("feed/{index}")
}

fn seen_by<'a>(audience: &Audience<'a>, begin: &'a [u8], end: &'a [u8]) -> Vec<usize> {
    let visible = match audience.clip_range(begin, end) {
        Clip::Outside => None,
        Clip::Whole => Some((begin, end)),
        Clip::Part { begin, end } => Some((begin, end)),
    };
    (0..10)
        .filter(|index| {
            visible.is_some_and(|(begin, end)| {
                let key = key(*index);
                begin <= key.as_bytes() && key.as_bytes() < end
            })
        })
        .collect()
}

#[test]
fn a_reader_sees_exactly_the_part_of_a_clear_inside_its_range() {
    let pairs = || (0..10).flat_map(|begin| (begin + 1..10).map(move |end| (begin, end)));
    pairs().for_each(|(first, last)| {
        let (first_key, last_key) = (key(first), key(last));
        let audience = Audience::new(first_key.as_bytes(), last_key.as_bytes());
        pairs().for_each(|(begin, end)| {
            let (begin_key, end_key) = (key(begin), key(end));
            let seen = seen_by(&audience, begin_key.as_bytes(), end_key.as_bytes());
            let expected: Vec<_> = (begin.max(first)..end.min(last)).collect();
            assert_eq!(seen, expected, "[{begin}, {end}) for [{first}, {last})");
            let clip = audience.clip_range(begin_key.as_bytes(), end_key.as_bytes());
            assert_eq!(clip == Clip::Whole, first <= begin && end <= last);
            assert_eq!(clip == Clip::Outside, expected.is_empty());
        });
        (0..10).for_each(|index| {
            let expected = match (first..last).contains(&index) {
                true => Clip::Whole,
                false => Clip::Outside,
            };
            assert_eq!(audience.clip_key(key(index).as_bytes()), expected);
        });
    });
}

#[test]
fn a_reader_may_ask_for_keys_shorter_than_the_prefix_its_feed_shares() {
    let audience = Audience::new(b"fe", b"feed/5");
    assert_eq!(audience.clip_key(b"feed/4"), Clip::Whole);
    assert_eq!(audience.clip_key(b"feed/5"), Clip::Outside);
    assert_eq!(
        audience.clip_range(b"feed/3", b"feed/8"),
        Clip::Part {
            begin: b"feed/3",
            end: b"feed/5",
        }
    );
}
