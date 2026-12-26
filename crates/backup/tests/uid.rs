use crustacean_backup::uid::Uid;

#[test]
fn an_id_is_read_as_far_as_its_digits_reach() {
    let cases: [(&[u8], Option<[u64; 2]>); 7] = [
        (
            b"0123456789abcdef0000000000000001",
            Some([0x0123_4567_89ab_cdef, 1]),
        ),
        (b"0000000000000000000000000000001f", Some([0, 0x1f])),
        (b"000000000000000000000000000001fg", Some([0, 0x1f])),
        (b"000000000000000000000000nonsense", Some([0, 0])),
        (b"nonsense000000000000000000000000", None),
        (b"0123456789abcdef", None),
        (b"", None),
    ];
    cases.iter().for_each(|(text, halves)| {
        assert_eq!(Uid::parse(text), halves.map(Uid));
    });
}
