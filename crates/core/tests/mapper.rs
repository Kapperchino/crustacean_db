use bytes::Bytes;
use crustacean_core::{
    error::ErrorCode,
    mapper::{Mapper, Shape},
    tuple,
};

fn packed(texts: &[&str]) -> Bytes {
    texts
        .iter()
        .map(|text| tuple::bytes(text.as_bytes()))
        .collect::<Vec<_>>()
        .concat()
        .into()
}

fn mapped(mapper: &[&str]) -> Result<Bytes, ErrorCode> {
    Mapper::try_from(&packed(mapper))?.mapped(
        &packed(&["key-0", "key-1", "key-2"]),
        &packed(&["value-0", "value-1", "value-2"]),
    )
}

#[test]
fn a_mapped_key_mixes_literals_and_elements() {
    let mapper = ["normal", "{{escaped}}", "{K[2]}", "{V[0]}", "{...}"];
    assert_eq!(
        mapped(&mapper),
        Ok(packed(&["normal", "{escaped}", "key-2", "value-0"]))
    );
    let shape = |mapper: &[&str]| Mapper::try_from(&packed(mapper)).map(|mapper| mapper.shape());
    assert_eq!(shape(&mapper), Ok(Shape::Range));
    assert_eq!(shape(&["normal"]), Ok(Shape::Point));
}

#[test]
fn doubled_braces_stand_for_one() {
    assert_eq!(mapped(&["{{{{}}", "}}"]), Ok(packed(&["{{}", "}"])));
    assert_eq!(mapped(&["{{{"]), Ok(packed(&["{{"])));
    assert_eq!(mapped(&["{{K[0]}}"]), Ok(packed(&["{K[0]}"])));
    let text = Bytes::from_static(b"\x02{{\x00");
    let mapper = Mapper::try_from(&text).expect("an escaped text is a mapper");
    assert_eq!(
        mapper.mapped(&Bytes::new(), &Bytes::new()),
        Ok(packed(&["{"]))
    );
}

#[test]
fn an_index_is_read_as_leniently_as_upstream_does() {
    let second = Ok(packed(&["key-1"]));
    assert_eq!(mapped(&["{K[ +1]}"]), second);
    assert_eq!(mapped(&["{K[1st]}"]), second);
    assert_eq!(mapped(&["{K[]}"]), Ok(packed(&["{K[]}"])));
    let bad = Err(ErrorCode::MAPPER_BAD_INDEX);
    for text in [
        "{K[100]}",
        "{K[3]}",
        "{K[-1]}",
        "{K[not-a-number]}",
        "{K[4294967296]}",
    ] {
        assert_eq!(mapped(&[text]), bad);
    }
}

#[test]
fn a_range_ends_the_mapper() {
    assert_eq!(
        mapped(&["{...}", "last-element"]),
        Err(ErrorCode::MAPPER_BAD_RANGE_DESCRIPTOR)
    );
}

#[test]
fn only_what_is_used_must_be_a_tuple() {
    let broken = Bytes::from_static(b"\xfe");
    let whole = packed(&["a"]);
    let mapped = |text, key: &Bytes, value: &Bytes| {
        Mapper::try_from(&packed(&[text]))
            .expect("the mapper is a tuple")
            .mapped(key, value)
    };
    assert_eq!(mapped("{K[0]}", &whole, &broken), Ok(whole.clone()));
    assert_eq!(
        mapped("{K[0]}", &broken, &whole),
        Err(ErrorCode::KEY_NOT_TUPLE)
    );
    assert_eq!(
        mapped("{V[0]}", &whole, &broken),
        Err(ErrorCode::VALUE_NOT_TUPLE)
    );
    assert_eq!(Mapper::try_from(&broken), Err(ErrorCode::MAPPER_NOT_TUPLE));
}

#[test]
fn a_truncated_element_reaches_to_the_end() {
    let truncated = Bytes::from_static(b"\x01a\x00\x16\x05");
    assert_eq!(
        tuple::parsed(&truncated),
        Some(vec![
            Bytes::from_static(b"\x01a\x00"),
            Bytes::from_static(b"\x16\x05")
        ])
    );
}
