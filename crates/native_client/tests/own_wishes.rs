use crustacean_native_client::{
    own_wishes::{Denial, History, OwnGrant, OwnRight},
    wishes::Parameter,
};

const NOTHING: Parameter<'static> = Parameter(None);

fn asked(option: i32, parameter: Parameter<'_>) -> Result<(OwnRight, i64), Denial> {
    OwnGrant::asked(option, parameter, History::Untouched)
        .map(|granted| (granted.right, granted.amount))
}

#[test]
fn own_writes_are_ignored_only_from_the_start() {
    let late = OwnGrant::asked(51, NOTHING, History::Used);
    let late_and_wrong = OwnGrant::asked(51, Parameter(Some(b"x")), History::Used);
    assert_eq!(asked(51, NOTHING), Ok((OwnRight::IgnoreOwnWrites, 0)));
    assert_eq!(late, Err(Denial::AlreadyUsed));
    assert_eq!(late_and_wrong, Err(Denial::BadValue));
}

#[test]
fn numbers_keep_to_their_range() {
    let number = |value: i64| value.to_le_bytes();
    let limit = |option, value| asked(option, Parameter(Some(&number(value))));
    assert_eq!(limit(500, 0), Ok((OwnRight::LimitTime, 0)));
    assert_eq!(limit(500, -1), Err(Denial::BadValue));
    assert_eq!(limit(501, -1), Ok((OwnRight::LimitRetries, -1)));
    assert_eq!(limit(501, 1 << 31), Err(Denial::BadValue));
    assert_eq!(asked(501, NOTHING), Err(Denial::BadValue));
}

#[test]
fn retry_logging_takes_any_name() {
    let logging = Ok((OwnRight::LogRetries, 0));
    assert_eq!(asked(401, NOTHING), logging);
    assert_eq!(asked(401, Parameter(Some(b"name"))), logging);
}

#[test]
fn other_options_are_left_to_the_transaction_below() {
    assert_eq!(
        asked(200, Parameter(Some(b"x"))),
        Ok((OwnRight::Nothing, 0))
    );
}
