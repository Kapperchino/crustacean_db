use crustacean_core::{error::ErrorCode, system::METADATA_VERSION};
use crustacean_native_client::admission::{Addressing, Atomic, Limits, Operation, Writer};

const LIMITS: Limits = Limits {
    key: 10,
    system_key: 30,
    tenant_prefix: 8,
    value: 20,
};
const STAMPED_VALUE: u32 = Operation::SetVersionstampedValue as u32;

fn writer(api_version: i32) -> Writer<'static> {
    Writer {
        api_version,
        addressing: Addressing::Plain,
        first_forbidden_key: b"\xff",
        limits: LIMITS,
    }
}

fn plain(operation: Operation) -> Result<Atomic, ErrorCode> {
    Ok(Atomic {
        operation,
        key_padding: 0,
        operand_padding: 0,
    })
}

fn stamped(position: i32) -> Vec<u8> {
    [[0; 12].as_slice(), &position.to_le_bytes()].concat()
}

#[test]
fn metadata_version_takes_only_an_empty_stamp() {
    let admit = |code, operand: &[u8]| writer(730).admit(code, METADATA_VERSION, operand);
    let refused = Err(ErrorCode::CLIENT_INVALID_OPERATION);
    assert_eq!(
        admit(STAMPED_VALUE, &[0; 14]),
        plain(Operation::SetVersionstampedValue)
    );
    assert_eq!(admit(STAMPED_VALUE, &[0; 15]), refused);
    assert_eq!(admit(Operation::Add as u32, &[0; 14]), refused);
}

#[test]
fn refusals_follow_a_fixed_order() {
    let admit = |code, key: &[u8], operand: &[u8]| writer(730).admit(code, key, operand);
    let long = [b'k'; 11];
    assert_eq!(
        admit(3, b"\xff", &[0; 21]),
        Err(ErrorCode::KEY_OUTSIDE_LEGAL_RANGE)
    );
    assert_eq!(
        admit(3, &long, &[0; 21]),
        Err(ErrorCode::INVALID_MUTATION_TYPE)
    );
    assert_eq!(admit(2, &long, &[0; 21]), Err(ErrorCode::KEY_TOO_LARGE));
    assert_eq!(admit(2, b"k", &[0; 21]), Err(ErrorCode::VALUE_TOO_LARGE));
}

#[test]
fn old_programs_keep_the_old_operations() {
    let admit = |api, operation| writer(api).admit(operation as u32, b"k", b"v");
    assert_eq!(
        admit(509, Operation::LegacyMin),
        plain(Operation::LegacyMin)
    );
    assert_eq!(admit(510, Operation::LegacyMin), plain(Operation::Min));
    assert_eq!(admit(510, Operation::LegacyAnd), plain(Operation::And));
}

#[test]
fn old_programs_have_short_positions() {
    let padding = |api, operation, operand: &[u8]| {
        writer(api)
            .admit(operation as u32, b"k", operand)
            .map(|atomic| (atomic.key_padding, atomic.operand_padding))
    };
    let key = Operation::SetVersionstampedKey;
    let value = Operation::SetVersionstampedValue;
    assert_eq!(padding(519, key, b""), Ok((2, 0)));
    assert_eq!(padding(520, key, b""), Ok((0, 0)));
    assert_eq!(padding(519, value, &[0; 10]), Ok((0, 4)));
    assert_eq!(
        padding(519, value, &[0; 9]),
        Err(ErrorCode::CLIENT_INVALID_OPERATION)
    );
}

#[test]
fn stamps_lie_inside_the_value() {
    let admit = |operand: &[u8]| writer(730).admit(STAMPED_VALUE, b"k", operand);
    let refused = Err(ErrorCode::CLIENT_INVALID_OPERATION);
    assert_eq!(admit(&stamped(2)), plain(Operation::SetVersionstampedValue));
    assert_eq!(admit(&stamped(3)), refused);
    assert_eq!(admit(&stamped(-1)), refused);
    assert_eq!(admit(&[0; 3]), refused);
}

#[test]
fn ranges_are_shortened_to_what_can_exist() {
    let long = [b'k'; 40];
    assert_eq!(
        LIMITS.shortened(b"a", &long),
        Some((b"a".as_slice(), &long[..19]))
    );
    assert_eq!(LIMITS.shortened(&long[..19], &long), None);
    assert_eq!(LIMITS.shortened(b"b", b"b"), None);
}
