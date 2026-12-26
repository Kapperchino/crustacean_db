use crustacean_core::tuple::{integer, of_integer, of_real};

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
