use bytes::Bytes;
use crustacean_telemetry::{
    packing::Packable,
    span::{Attribute, Attributes, Context, Moment, Span},
};

fn text(text: &'static str) -> Bytes {
    Bytes::from_static(text.as_bytes())
}

fn attributes(count: usize) -> Attributes {
    let attribute = Attribute {
        key: text("k"),
        value: text("v"),
    };
    Attributes(vec![attribute; count])
}

fn packed(item: &impl Packable) -> Vec<u8> {
    let mut packet = Vec::new();
    item.pack(&mut packet);
    packet
}

#[test]
fn a_span_is_an_array_of_twelve_fields() {
    let linked = Context {
        trace: [200, 201],
        span: 2,
    };
    let span = Span {
        context: Context {
            trace: [100, 101],
            span: 7,
        },
        parent: 1,
        name: text("encoded_span"),
        begin: 1.0,
        end: 2.0,
        kind: 2,
        status: 1,
        links: vec![linked],
        moments: vec![Moment {
            name: text("event1"),
            time: 100.101,
            attributes: attributes(1),
        }],
        attributes: attributes(2),
    };
    let packet = packed(&span);
    let number = |at: usize| u64::from_be_bytes(packet[at..at + 8].try_into().unwrap());
    assert_eq!(packet[0], 0x9c);
    assert_eq!([1, 10, 19, 28].map(|at| packet[at]), [0xcf; 4]);
    assert_eq!([2, 11, 20, 29].map(number), [100, 101, 7, 1]);
    assert_eq!(&packet[37..50], b"\xacencoded_span");
    assert_eq!([packet[50], packet[59]], [0xcb; 2]);
    assert_eq!([51, 60].map(|at| f64::from_bits(number(at))), [1.0, 2.0]);
    assert_eq!(&packet[68..73], [0xcc, 2, 0xcc, 1, 0x91]);
    assert_eq!([74, 83, 92].map(number), [200, 201, 2]);
    assert_eq!(&packet[100..108], b"\x91\xa6event1");
    assert_eq!(f64::from_bits(number(109)), 100.101);
    assert_eq!(&packet[117..], b"\x81\xa1k\xa1v\x82\xa1k\xa1v\xa1k\xa1v");
}

#[test]
fn many_attributes_get_a_longer_head() {
    assert_eq!(packed(&attributes(15))[0], 0x8f);
    assert_eq!(packed(&attributes(16))[..4], [0xde, 0, 16, 0xa1]);
    assert_eq!(packed(&attributes(70_000))[..5], [0xdf, 0, 1, 0x11, 0x70]);
}
