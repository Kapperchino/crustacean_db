use bytes::Bytes;
use crustacean_core::key::KeyRange;
use crustacean_runtime::event::{Event, Value};

#[test]
fn details_keep_their_bytes() {
    let range = KeyRange::new(Bytes::from_static(b"a"), Bytes::from_static(b"\xff"))
        .expect("an ordered range");
    let event = Event::info(c"Sample")
        .detail(c"Range", &range)
        .detail(c"Missing", None::<i64>)
        .detail(c"Share", 0.5);
    let values: Vec<Value> = event
        .details
        .into_iter()
        .map(|detail| detail.value)
        .collect();
    let expected = [
        Value::Text(Bytes::from_static(b"a - \xff")),
        Value::Text(Bytes::from_static(b"[not set]")),
        Value::Real(0.5),
    ];
    assert_eq!(values, expected);
}
