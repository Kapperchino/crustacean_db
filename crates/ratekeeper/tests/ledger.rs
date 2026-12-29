use bytes::Bytes;
use crustacean_core::error::ErrorCode;
use crustacean_ratekeeper::{
    ledger::{Cause, CauseCode, Origin, TagQuota, ThrottleKey, ThrottleValue},
    limit::Urgency,
};
use crustacean_runtime::{
    event::{Event, Severity},
    fault::Fault,
};

const INCOMPATIBLE: Fault = Fault::genuine(ErrorCode::INCOMPATIBLE_PROTOCOL_VERSION);
const INVALID_QUOTA: Fault = Fault::genuine(ErrorCode::INVALID_THROTTLE_QUOTA);
const VALUE: ThrottleValue = ThrottleValue {
    rate: 12.5,
    expiration: 300.0,
    duration: 60.0,
    cause: CauseCode(3),
};

fn key(suffix: &[u8]) -> Bytes {
    [b"\xff\x02/throttledTags/tag/".as_slice(), suffix]
        .concat()
        .into()
}

fn quota(packed: &'static [u8]) -> Result<TagQuota, Fault> {
    TagQuota::try_from(&Bytes::from_static(packed)).map_err(|rejection| rejection.fault)
}

fn quota_warning(packed: &'static [u8]) -> Option<Box<Event>> {
    TagQuota::try_from(&Bytes::from_static(packed))
        .expect_err("the quota is unusable")
        .warning
}

fn value_of(protocol: u64, fields: &[u8]) -> Result<ThrottleValue, (Fault, Option<Box<Event>>)> {
    ThrottleValue::try_from(&Bytes::from([&protocol.to_le_bytes(), fields].concat()))
        .map_err(|rejection| (rejection.fault, rejection.warning))
}

#[test]
fn throttle_keys_name_the_origin_the_priority_and_the_tag() {
    assert_eq!(
        ThrottleKey::try_from(&key(b"\x01\x01\x03foo")),
        Ok(ThrottleKey {
            origin: Origin::Automatic,
            urgency: Some(Urgency::Default),
            text: Bytes::from_static(b"foo"),
        })
    );
    assert_eq!(
        ThrottleKey::try_from(&key(b"\x00\x02\x00")),
        Ok(ThrottleKey {
            origin: Origin::Manual,
            urgency: Some(Urgency::Immediate),
            text: Bytes::new(),
        })
    );
}

#[test]
fn incomplete_throttle_keys_are_rejected() {
    [b"".as_slice(), b"\x01", b"\x01\x01", b"\x01\x01\x03fo"]
        .into_iter()
        .for_each(|suffix| assert!(ThrottleKey::try_from(&key(suffix)).is_err()));
}

#[test]
fn throttle_values_keep_the_layout_of_the_stored_format() {
    let encoded = VALUE.encoded();
    let expected = [
        b"\x01\x00\x01\x70\xb0\x00\xdb\x0f".as_slice(),
        &12.5_f64.to_le_bytes(),
        &300.0_f64.to_le_bytes(),
        &60.0_f64.to_le_bytes(),
        b"\x03",
    ]
    .concat();
    assert_eq!(encoded, expected);
    let decoded = ThrottleValue::try_from(&Bytes::from(encoded)).expect("the value is readable");
    assert_eq!(decoded, VALUE);
    assert_eq!(decoded.cause.known(), Some(Cause::BusyWrite));
}

#[test]
fn unknown_priorities_and_causes_are_kept_for_the_reader() {
    let decoded = ThrottleKey::try_from(&key(b"\x01\x07\x03foo")).expect("the key is readable");
    assert_eq!(decoded.urgency, None);
    let value = ThrottleValue {
        cause: CauseCode(9),
        ..VALUE
    };
    let decoded =
        ThrottleValue::try_from(&Bytes::from(value.encoded())).expect("the value is readable");
    assert_eq!(decoded, value);
    assert_eq!(decoded.cause.known(), None);
}

#[test]
fn older_throttle_values_have_no_cause() {
    let causeless = ThrottleValue {
        cause: Cause::Unset.into(),
        ..VALUE
    };
    let decoded = value_of(0x0FDB_00B0_6301_0000, &VALUE.encoded()[8..32]);
    assert_eq!(decoded.expect("the value is readable"), causeless);
}

#[test]
fn values_of_other_protocols_are_refused_with_a_warning() {
    let fields = &VALUE.encoded()[8..];
    assert!(value_of(0x0FDB_00B0_74FF_FFFF, fields).is_ok());
    [
        (
            0x0FDB_00A1_0000_0000,
            Severity::Alarm,
            c"InvalidSerializationVersion",
        ),
        (
            0x0FDB_00B0_7500_0000,
            Severity::Error,
            c"FutureProtocolVersion",
        ),
        (
            0x1FDB_00B0_7500_0000,
            Severity::Error,
            c"FutureProtocolVersion",
        ),
    ]
    .into_iter()
    .for_each(|(protocol, severity, kind)| {
        let (fault, warning) = value_of(protocol, fields).expect_err("the protocol is unusable");
        let warning = warning.expect("the refusal is reported");
        assert_eq!(fault, INCOMPATIBLE);
        assert_eq!((warning.severity, warning.kind), (severity, kind));
        assert_eq!(warning.fault, Some(INCOMPATIBLE));
    });
}

#[test]
fn quotas_are_packed_integers() {
    let quota_of = |reserved, total| Ok(TagQuota { reserved, total });
    assert_eq!(quota(b"\x14\x14"), quota_of(0, 0));
    assert_eq!(quota(b"\x15\x0a\x16\x01\x00"), quota_of(10, 256));
    assert_eq!(
        quota(b"\x14\x1c\x7f\xff\xff\xff\xff\xff\xff\xff"),
        quota_of(0, i64::MAX)
    );
}

#[test]
fn unusable_quotas_are_rejected() {
    [
        b"".as_slice(),
        b"\x14",
        b"\x14\x14\x14",
        b"\x15\x0b\x15\x0a",
        b"\x13\xfe\x15\x0a",
        b"\x02a\x00\x14",
    ]
    .into_iter()
    .for_each(|packed| assert_eq!(quota(packed), Err(INVALID_QUOTA)));
}

#[test]
fn unusable_quotas_are_reported_as_upstream_does() {
    let kind_of = |packed| quota_warning(packed).map(|warning| warning.kind);
    assert_eq!(kind_of(b"\x14"), None);
    assert_eq!(kind_of(b"\x14\x14\x14"), None);
    [b"\x15\x0b\x15\x0a".as_slice(), b"\x13\xfe\x15\x0a"]
        .into_iter()
        .for_each(|packed| assert_eq!(kind_of(packed), Some(c"TagQuotaValueInvalidQuotas")));
    [
        b"\x02a\x00\x14".as_slice(),
        b"\x02a\x00\xffb\x00\x14",
        b"\x14\x00",
        b"\x14\x16\x01",
    ]
    .into_iter()
    .for_each(|packed| {
        assert_eq!(quota(packed), Err(INVALID_QUOTA));
        assert_eq!(kind_of(packed), Some(c"TagQuotaValueFailedToDeserialize"));
    });
}

#[test]
fn unknown_elements_are_not_quotas() {
    let packed = b"\x14\x50";
    assert_eq!(
        quota(packed),
        Err(Fault::genuine(ErrorCode::INVALID_TUPLE_TYPE))
    );
    assert!(quota_warning(packed).is_none());
}
