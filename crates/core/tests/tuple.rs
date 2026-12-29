use bytes::Bytes;
use crustacean_core::tuple::{
    Kind, LastElement, OwnKinds, described, fixed, integer, of_integer, of_real, of_single,
    offsets, real, single, string, text, truncated_integer,
};

#[test]
fn integers_are_packed_as_in_every_binding() {
    let packed = [0, 1, 255, 256, -1, -255, -256].map(of_integer);
    let expected: [&[u8]; 7] = [
        b"\x14",
        b"\x15\x01",
        b"\x15\xff",
        b"\x16\x01\x00",
        b"\x13\xfe",
        b"\x13\x00",
        b"\x12\xfe\xff",
    ];
    assert_eq!(packed.each_ref().map(|packed| &packed[..]), expected);
    assert_eq!(integer(&of_integer(-70_000)), Some(-70_000));
}

#[test]
fn reals_are_ordered_by_their_bytes() {
    let packed = [-2.5, -1.0, -0.0, 0.0, 1.5, 1e300].map(of_real);
    assert!(packed.is_sorted());
    assert_eq!(&packed[3][..], b"\x21\x80\0\0\0\0\0\0\0");
}

#[test]
fn elements_are_found_by_their_offsets() {
    let packed: &[u8] =
        b"\x01a\x00\xffb\x00\x15\x07\x00\x27\x20\x80\0\0\0\x33\0\0\0\0\0\0\0\0\0\0\0\0";
    let found = offsets(packed, LastElement::Kept, OwnKinds::Refused);
    assert_eq!(found, Some(vec![0, 6, 8, 9, 10, 15]));
    let own = b"\x14\x41rest";
    let whole = |own_kinds| offsets(own, LastElement::Whole, own_kinds);
    assert_eq!(whole(OwnKinds::Allowed), Some(vec![0, 1]));
    assert_eq!(whole(OwnKinds::Refused), None);
    assert_eq!(offsets(b"\x05", LastElement::Kept, OwnKinds::Allowed), None);
}

#[test]
fn an_element_cut_short_can_be_left_out() {
    let cases: [(&[u8], &[usize]); 5] = [
        (b"\x14\x16\x01", &[0]),
        (b"\x14\x21\0", &[0]),
        (b"\x14\x01", &[0]),
        (b"\x14\x01ab", &[0, 1]),
        (b"\x14\x01a\0\xff", &[0]),
    ];
    for (packed, whole) in cases {
        let found = |last| offsets(packed, last, OwnKinds::Refused).unwrap();
        assert_eq!(found(LastElement::Kept), [0, 1]);
        assert_eq!(found(LastElement::Whole), whole);
    }
}

#[test]
fn truncated_integers_keep_their_order() {
    let cases: [(&[u8], i64); 6] = [
        (b"\x16\x02", 512),
        (b"\x16", 256),
        (b"\x17", 65536),
        (b"\x16\x02\x03", 515),
        (b"\x14", 0),
        (b"\x12\xfe", -511),
    ];
    for (element, number) in cases {
        assert_eq!(truncated_integer(element), Some(number));
    }
    assert_eq!(truncated_integer(b"\x01"), None);
    assert_eq!(fixed(b"\x15\x07\x14"), b"\x15\x07");
    assert_eq!(fixed(b"\x16\x07"), b"\x16\x07");
}

#[test]
fn every_kind_is_packed_and_described() {
    let numbers = [-1.5f32, 0.0, 2.25].map(|number| (number, single(&of_single(number))));
    assert!(numbers.iter().all(|(number, read)| Some(*number) == *read));
    assert_eq!(real(&of_real(-2.5)), Some(-2.5));
    let word = string("a\0b".as_bytes());
    assert_eq!(
        (&word[..], text(&word).unwrap()),
        (&b"\x02a\0\xffb\0"[..], b"a\0b".to_vec())
    );
    let kinds = [0x00, 0x01, 0x02, 0x0c, 0x20, 0x21, 0x26, 0x33, 0x4f, 0x05].map(Kind::of);
    assert_eq!(kinds[8..], [Some(Kind::Own), None]);
    let tail = Bytes::from_static(b"\0\x26");
    let parts = [
        word,
        of_integer(-3),
        of_single(1.5),
        of_real(f64::NAN),
        tail,
    ];
    let packed = Bytes::from(parts.concat());
    let told = r"(u'a\x00b', -3, 1.500000, nan, NULL, false)";
    assert_eq!(described(&packed).unwrap(), told);
}
